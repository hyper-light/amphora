//! Amphora: kiln's conversation schema as an engine on `amphora::store` (one writer with a group
//! commit, durable by its flusher, readers of their own). A write is handed to the store and waited
//! for until it is durable; a read takes the session's latest page whole.

use std::collections::{HashSet, VecDeque};
use std::num::{NonZero, NonZeroUsize};
use std::path::Path;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::time::{Duration, Instant};

use amphora::db::Db;
use amphora::groups::Groups;
use amphora::store::{Checkpointed, Config, Engine, Flush, Opener};
use amphora_engine::busy::BusyWake;
use amphora_engine::storage::versioned::switch::Storage as VersionedStorage;
use amphora_engine::{
    ConnectOpts, Connection, Database, DatabaseOpts, IO, LimboError, OpenOptions, PlatformIO,
    Row as DbRow, SqliteDialect, Statement, StepResult, Value,
};

use crate::schema;
use crate::suite_db::AmphoraStorage;
use crate::{Done, Driver, Event};

pub enum Row {
    Session(String),
    Event(Event),
}

/// Validated K0 configuration for [`Amphora`], parsed once at the CLI/env boundary.
#[derive(Clone)]
pub struct AmphoraConfig {
    pub groups: NonZeroUsize,
    pub storage: AmphoraStorage,
    pub store: Config,
    pub pack_log: bool,
    pub writer_pages: Option<i64>,
    pub reader_pages: Option<i64>,
    pub sharing: amphora::db::Sharing,
}

fn parse_env_opt<T>(name: &str) -> anyhow::Result<Option<T>>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    match std::env::var(name) {
        Ok(raw) => raw
            .trim()
            .parse::<T>()
            .map(Some)
            .map_err(|e| anyhow::anyhow!("{name}={raw:?} is invalid: {e}")),
        Err(std::env::VarError::NotPresent) => Ok(None),
        Err(std::env::VarError::NotUnicode(_)) => anyhow::bail!("{name} must be valid UTF-8"),
    }
}

impl AmphoraConfig {
    /// Builds [`AmphoraConfig`] from the environment with optional CLI overrides for `--groups`
    /// and `--storage`. Invalid environment or CLI values fail fast at startup.
    pub fn resolve(
        cli_groups: Option<NonZeroUsize>,
        cli_storage: Option<AmphoraStorage>,
    ) -> anyhow::Result<Self> {
        let active_storage = AmphoraStorage::from_env()?;
        if let Some(requested) = cli_storage
            && requested != active_storage
        {
            let env = amphora_engine::storage::versioned::switch::ENV;
            match requested {
                AmphoraStorage::Versioned => anyhow::bail!(
                    "--storage versioned requires {env}=versioned in the environment (active storage is \"{}\")",
                    active_storage.as_str()
                ),
                AmphoraStorage::Row => anyhow::bail!(
                    "--storage row conflicts with {env}=versioned in the environment; unset {env} or pass --storage versioned"
                ),
            }
        }

        let groups = match cli_groups {
            Some(g) => g,
            None => parse_env_opt::<NonZeroUsize>("AMPHORA_GROUPS")?.unwrap_or(NonZeroUsize::MIN),
        };
        let defaults = Config::default();
        let store = Config {
            flushers: parse_env_opt::<usize>("AMPHORA_FLUSHERS")?.unwrap_or(defaults.flushers),
            checkpoint_every: parse_env_opt::<u64>("AMPHORA_CHECKPOINT_MS")?
                .map_or(defaults.checkpoint_every, Duration::from_millis),
            log_frames: parse_env_opt::<u64>("AMPHORA_LOG_FRAMES")?.unwrap_or(defaults.log_frames),
            commit_rows: parse_env_opt::<usize>("AMPHORA_COMMIT_ROWS")?
                .unwrap_or(defaults.commit_rows),
            ..defaults
        };
        let pack_log = match parse_env_opt::<i64>("AMPHORA_PACK_LOG")? {
            None | Some(0) => false,
            Some(1) => true,
            Some(other) => anyhow::bail!("AMPHORA_PACK_LOG={other} must be 0 or 1"),
        };
        let writer_pages = parse_env_opt::<i64>("AMPHORA_WRITER_PAGES")?;
        let reader_pages = parse_env_opt::<i64>("AMPHORA_READER_PAGES")?;
        let sharing = crate::suite_db::amphora_sharing()?;
        Ok(Self {
            groups,
            storage: active_storage,
            store,
            pack_log,
            writer_pages,
            reader_pages,
            sharing,
        })
    }
}

pub struct Convo {
    db: Db,
    rev: i64,
    reader_pages: Option<i64>,
    /// Reusable exact-arity multi-row `EVENT_UPSERT` SQL buffer (`(row_count, sql)`).
    last_batch_sql: Option<(usize, String)>,
    /// Total `EVENT_UPSERT` SQL statements executed across all commits on this group.
    event_statements: u64,
}

/// The slowest COMMIT and commit, in µs (where a slow commit waits); the first is unused.
static SLOWEST: (AtomicU64, AtomicU64, AtomicU64) =
    (AtomicU64::new(0), AtomicU64::new(0), AtomicU64::new(0));

/// Returns the exact SQL statement for upserting `rows` events without a hardcoded chunk ladder.
/// Single-row batches use the static [`schema::EVENT_UPSERT`]; larger batches reuse `cache`
/// across identical sizes and rebuild in-place when the batch size changes.
pub(crate) fn event_upsert_sql(cache: &mut Option<(usize, String)>, rows: usize) -> &str {
    if rows <= 1 {
        return schema::EVENT_UPSERT;
    }
    let needs_build = !matches!(cache, Some((n, _)) if *n == rows);
    if needs_build {
        let mut buf = cache.take().map_or_else(String::new, |(_, s)| s);
        schema::write_event_upsert_rows(&mut buf, rows);
        *cache = Some((rows, buf));
    }
    match cache {
        Some((_, text)) => text.as_str(),
        None => schema::EVENT_UPSERT,
    }
}

/// An event's thirteen columns, in the upsert's order. Static strings (`kind`) borrow without
/// allocating.
fn event_params(e: &Event, rev: i64) -> [Value; 13] {
    [
        t(&e.session),
        t(&e.id),
        Value::from_i64(i64::try_from(e.seq).unwrap_or(i64::MAX)),
        Value::from_i64(e.at),
        Value::Null,
        Value::Null,
        Value::from_text(e.kind),
        Value::Null,
        Value::Null,
        Value::Null,
        t(&e.text),
        t(&e.body),
        Value::from_i64(rev),
    ]
}

fn t(s: &str) -> Value {
    Value::from_text(s.to_owned())
}

impl Engine for Convo {
    type Row = Row;
    type Reader = Db;

    fn key(row: &Row) -> &str {
        match row {
            Row::Session(id) => id,
            Row::Event(e) => &e.session,
        }
    }

    fn row_bytes(row: &Row) -> usize {
        let owned = match row {
            Row::Session(id) => id.capacity(),
            Row::Event(e) => [&e.session, &e.id, &e.text, &e.body]
                .iter()
                .fold(0usize, |n, s| n.saturating_add(s.capacity())),
        };
        std::mem::size_of::<Row>().saturating_add(owned)
    }

    fn apply(&mut self, rows: &[Row]) -> anyhow::Result<usize> {
        let n = rows.len();
        let began = Instant::now();
        // Each row gets its sequential revision number, matching single-row statement order.
        let first = self.rev;
        let mut events: Vec<(&Event, i64)> = Vec::with_capacity(n);
        let last_batch_sql = &mut self.last_batch_sql;
        let mut stmts_ran = 0u64;
        let applied = self.db.transaction(|db| {
            let mut rev = first;
            for row in rows {
                rev = rev.saturating_add(1);
                match row {
                    Row::Session(id) => {
                        let params = [
                            t(id),
                            Value::from_text("{}"),
                            Value::Null,
                            Value::Null,
                            Value::Null,
                            Value::from_i64(0),
                            Value::from_i64(0),
                            Value::from_i64(rev),
                        ];
                        db.query(schema::SESSION_UPSERT, params, |_| Ok(true))?;
                    }
                    Row::Event(e) => events.push((e, rev)),
                }
            }
            // Emit one exact-arity statement per chunk up to SQLite's documented
            // SQLITE_MAX_VARIABLE_NUMBER bound (32,766 / 13 = 2,520 rows).
            for chunk in events.chunks(schema::MAX_EVENT_UPSERT_ROWS) {
                let sql = event_upsert_sql(last_batch_sql, chunk.len());
                let params = chunk.iter().flat_map(|(e, rev)| event_params(e, *rev));
                db.query_owned(sql, params, |_| Ok(true))?;
                stmts_ran = stmts_ran.saturating_add(1);
            }
            // The store's revision number, persisted atomically with its rows.
            db.query(
                schema::META_SET,
                [Value::from_text("rev"), Value::from_text(rev.to_string())],
                |_| Ok(true),
            )?;
            Ok((Instant::now(), rev))
        });
        let (rows_done, rev) = applied?;
        self.event_statements = self.event_statements.saturating_add(stmts_ran);
        SLOWEST.1.fetch_max(
            u64::try_from(rows_done.elapsed().as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        SLOWEST.2.fetch_max(
            u64::try_from(began.elapsed().as_micros()).unwrap_or(u64::MAX),
            Ordering::Relaxed,
        );
        self.rev = rev;
        Ok(n)
    }

    fn flusher(&self) -> Option<Flush> {
        Some(self.db.flusher())
    }

    fn opener(&self) -> Option<Opener<Db>> {
        let (open, pages) = (self.db.opener(), self.reader_pages);
        Some(Arc::new(move || {
            let r = open()?;
            if let Some(p) = pages {
                r.keep_pages(p)?;
            }
            Ok(r)
        }))
    }

    fn checkpoint(reader: &mut Db) -> anyhow::Result<Checkpointed> {
        reader.checkpoint()
    }

    fn uncopied(reader: &mut Db) -> anyhow::Result<Option<Checkpointed>> {
        Ok(Some(reader.uncopied()))
    }

    fn restart_log(&mut self) -> anyhow::Result<bool> {
        self.db.restart_log()
    }

    fn holding(&mut self) -> anyhow::Result<Option<Vec<u8>>> {
        crate::suite_db::amphora_holding(&mut self.db)
    }

    fn keep_holding(&mut self, holding: &[u8]) -> anyhow::Result<()> {
        crate::suite_db::amphora_keep_holding(&mut self.db, holding)
    }
}

/// A session's latest page, every column taken.
fn page(db: &mut Db, session: &str, limit: usize) -> anyhow::Result<usize> {
    let mut n = 0;
    let params = [
        t(session),
        Value::from_i64(i64::try_from(limit).unwrap_or(i64::MAX)),
    ];
    db.query(schema::EVENTS_LAST, params, |r| {
        let row: Vec<Value> = (0..schema::EVENT_COLUMNS)
            .map(|i| r.get_value(i).clone())
            .collect();
        std::hint::black_box(row);
        n += 1;
        Ok(true)
    })?;
    Ok(n)
}

/// A session's latest page's event ids, newest first.
fn page_ids(db: &mut Db, session: &str, limit: usize) -> anyhow::Result<Vec<String>> {
    let mut ids = Vec::new();
    let params = [
        t(session),
        Value::from_i64(i64::try_from(limit).unwrap_or(i64::MAX)),
    ];
    db.query(schema::EVENTS_LAST, params, |r| {
        ids.push(r.get_value(1).to_text().unwrap_or_default().to_owned());
        Ok(true)
    })?;
    Ok(ids)
}

fn search_on(db: &mut Db, word: &str, limit: usize) -> anyhow::Result<usize> {
    let mut n = 0;
    let params = [
        Value::from_text(format!("%{word}%")),
        Value::from_i64(i64::try_from(limit).unwrap_or(i64::MAX)),
    ];
    db.query(schema::SEARCH, params, |_| {
        n += 1;
        Ok(true)
    })?;
    Ok(n)
}

const WAIT: Duration = Duration::from_secs(60);

struct ThreadUnpark(std::thread::Thread);

impl std::task::Wake for ThreadUnpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

thread_local! {
    static LOCAL_WAKER: std::task::Waker =
        std::task::Waker::from(Arc::new(ThreadUnpark(std::thread::current())));
    static READER_SLOT_ID: usize = NEXT_READER_SLOT.fetch_add(1, Ordering::Relaxed);
}

static NEXT_READER_SLOT: AtomicUsize = AtomicUsize::new(0);

fn is_retryable_mvcc(err: &LimboError) -> bool {
    matches!(
        err,
        LimboError::Busy
            | LimboError::BusySnapshot
            | LimboError::SnapshotTooOld
            | LimboError::WriteWriteConflict
            | LimboError::SerializationFailure
            | LimboError::Conflict(_)
            | LimboError::SchemaUpdated
            | LimboError::SchemaConflict
    )
}

fn step_versioned_stmt(
    io: &dyn IO,
    stmt: &mut Statement,
    params: impl IntoIterator<Item = Value>,
    mut each: impl FnMut(&DbRow) -> anyhow::Result<bool>,
) -> Result<(), LimboError> {
    stmt.reset()?;
    for (i, p) in params.into_iter().enumerate() {
        let at = NonZero::new(i.saturating_add(1)).ok_or(LimboError::IntegerOverflow)?;
        stmt.bind_at(at, p)?;
    }
    let waker = LOCAL_WAKER
        .try_with(std::task::Waker::clone)
        .unwrap_or_else(|_| std::task::Waker::from(Arc::new(ThreadUnpark(std::thread::current()))));
    loop {
        match stmt.step_with_waker(&waker)? {
            StepResult::Row => {
                if let Some(row) = stmt.row() {
                    let keep = each(row).map_err(|e| LimboError::InternalError(e.to_string()))?;
                    if !keep {
                        return stmt.reset();
                    }
                }
            }
            StepResult::Done => {
                stmt.reset()?;
                stmt.clear_bindings();
                return Ok(());
            }
            StepResult::IO | StepResult::Yield => {
                io.step()?;
            }
            StepResult::Sleep { duration } => {
                if stmt.busy_wake() == BusyWake::Schedule {
                    let until = Instant::now()
                        .checked_add(duration)
                        .unwrap_or_else(Instant::now);
                    loop {
                        let left = until.saturating_duration_since(Instant::now());
                        if left.is_zero() {
                            break;
                        }
                        std::thread::park_timeout(left);
                    }
                } else if !duration.is_zero() {
                    std::thread::park_timeout(duration);
                }
                io.step()?;
            }
            StepResult::Busy => return Err(LimboError::Busy),
            StepResult::Interrupt => return Err(LimboError::Interrupt),
        }
    }
}

fn versioned_connect_opts() -> ConnectOpts {
    ConnectOpts::new()
        .with_versioned_storage()
        .with_memory(Arc::new(amphora::memory::StorageMemory(
            amphora::memory::process(),
        )))
}

fn open_versioned_conn(
    db: &Arc<Database>,
    io: &dyn IO,
    deferred_sync: bool,
    cache_pages: Option<i64>,
) -> anyhow::Result<Arc<Connection>> {
    let conn = db
        .connect(versioned_connect_opts())
        .map_err(|e| anyhow::anyhow!("connecting versioned database: {e}"))?;
    conn.set_statement_journals(false);
    conn.set_busy_timeout(Duration::MAX);
    if deferred_sync {
        // Internal deferred group-commit mode: flusher syncs every wave via `Storage::sync_through`
        // before acknowledging callers, keeping concurrent `FULL` readers strictly linearizable
        // with zero `F_FULLFSYNC`s.
        conn.set_versioned_deferred_sync(true);
    }
    let mut fk = conn
        .prepare("PRAGMA foreign_keys = ON")
        .map_err(|e| anyhow::anyhow!("PRAGMA foreign_keys = ON: {e}"))?;
    step_versioned_stmt(io, &mut fk, [], |_| Ok(true))
        .map_err(|e| anyhow::anyhow!("PRAGMA foreign_keys = ON: {e}"))?;
    let mut ac = conn
        .prepare("PRAGMA wal_autocheckpoint = 0")
        .map_err(|e| anyhow::anyhow!("PRAGMA wal_autocheckpoint = 0: {e}"))?;
    step_versioned_stmt(io, &mut ac, [], |_| Ok(true))
        .map_err(|e| anyhow::anyhow!("PRAGMA wal_autocheckpoint = 0: {e}"))?;
    if let Some(pages) = cache_pages {
        let mut cs = conn
            .prepare(format!("PRAGMA cache_size = {pages}"))
            .map_err(|e| anyhow::anyhow!("PRAGMA cache_size: {e}"))?;
        step_versioned_stmt(io, &mut cs, [], |_| Ok(true))
            .map_err(|e| anyhow::anyhow!("PRAGMA cache_size: {e}"))?;
    }
    Ok(conn)
}

fn fnv1a_shard(key: &str, count: usize) -> usize {
    if count <= 1 {
        return 0;
    }
    let mut h: u64 = 0xcbf2_9ce4_8422_2325;
    for &b in key.as_bytes() {
        h ^= u64::from(b);
        h = h.wrapping_mul(0x0100_0000_01b3);
    }
    usize::try_from(h)
        .unwrap_or(0)
        .checked_rem(count)
        .unwrap_or(0)
}

struct WriteJob {
    new_sessions: Vec<String>,
    events: Vec<Event>,
    seen: Arc<RwLock<HashSet<String>>>,
    done: Done,
}

#[derive(Default)]
struct WorkQueue {
    pending: VecDeque<WriteJob>,
    closed: bool,
}

struct PendingFlush {
    ts: u64,
    new_sessions: Vec<String>,
    seen: Arc<RwLock<HashSet<String>>>,
    dones: Vec<Done>,
}

#[derive(Default)]
struct FlushQueue {
    pending: Vec<PendingFlush>,
    closed: bool,
}

struct ReaderConn {
    _conn: Arc<Connection>,
    events_last: Statement,
    search: Statement,
    row_buf: Vec<Value>,
}

impl ReaderConn {
    fn open(db: &Arc<Database>, io: &dyn IO, reader_pages: Option<i64>) -> anyhow::Result<Self> {
        // Keep `PRAGMA synchronous = FULL` (default) so reads snapshot at `durable_visible`
        // with zero `F_FULLFSYNC`s and never observe undurable writes.
        let conn = open_versioned_conn(db, io, false, reader_pages)?;
        let events_last = conn
            .prepare(schema::EVENTS_LAST)
            .map_err(|e| anyhow::anyhow!("prepare EVENTS_LAST: {e}"))?;
        let search = conn
            .prepare(schema::SEARCH)
            .map_err(|e| anyhow::anyhow!("prepare SEARCH: {e}"))?;
        Ok(Self {
            _conn: conn,
            events_last,
            search,
            row_buf: Vec::with_capacity(schema::EVENT_COLUMNS),
        })
    }
}

#[repr(align(128))]
struct ReaderSlot(Mutex<Option<ReaderConn>>);

#[derive(Default)]
struct ShardStats {
    commits: AtomicU64,
    rows: AtomicU64,
    flushes: AtomicU64,
    flush_us: AtomicU64,
    apply_us: AtomicU64,
    retries: AtomicU64,
    failed: AtomicU64,
    slowest_apply_us: AtomicU64,
    slowest_flush_us: AtomicU64,
}

#[repr(align(128))]
struct WorkerQueue {
    queue: Mutex<WorkQueue>,
    cv: Condvar,
}

impl WorkerQueue {
    fn new() -> Self {
        Self {
            queue: Mutex::new(WorkQueue::default()),
            cv: Condvar::new(),
        }
    }
}

struct VersionedShard {
    io: Arc<PlatformIO>,
    db: Arc<Database>,
    storage: Arc<VersionedStorage>,
    reader_pages: Option<i64>,
    rev: AtomicU64,
    /// Per-worker cache-line-isolated queues routed by session FNV-1a hash so concurrent writers
    /// never contend on one shared queue lock or collide on the same session (`no-shared-writes`).
    worker_queues: Vec<WorkerQueue>,
    flush_queue: Mutex<FlushQueue>,
    flush_cv: Condvar,
    readers: Vec<ReaderSlot>,
    stats: ShardStats,
    workers: Mutex<Vec<std::thread::JoinHandle<()>>>,
    flusher: Mutex<Option<std::thread::JoinHandle<()>>>,
}

impl VersionedShard {
    fn open(
        path: &Path,
        group: usize,
        worker_count: usize,
        writer_pages: Option<i64>,
        reader_pages: Option<i64>,
    ) -> anyhow::Result<Arc<Self>> {
        let name = path
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("non-UTF-8 database path: {}", path.display()))?;
        let io = Arc::new(PlatformIO::new().map_err(|e| anyhow::anyhow!("PlatformIO: {e}"))?);
        let db = Database::open(
            io.clone(),
            name,
            OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true)),
        )
        .map_err(|e| anyhow::anyhow!("opening {name}: {e}"))?;
        let setup_conn = open_versioned_conn(&db, io.as_ref(), true, writer_pages)?;
        for s in schema::SCHEMA {
            let mut stmt = setup_conn
                .prepare(s)
                .map_err(|e| anyhow::anyhow!("prepare schema `{s}`: {e}"))?;
            step_versioned_stmt(io.as_ref(), &mut stmt, [], |_| Ok(true))
                .map_err(|e| anyhow::anyhow!("exec schema `{s}`: {e}"))?;
        }
        let storage = setup_conn
            .versioned_storage()
            .ok_or_else(|| anyhow::anyhow!("versioned storage was not attached on {name}"))?;
        storage
            .sync_through(storage.newest())
            .map_err(|e| anyhow::anyhow!("sync initial schema: {e}"))?;
        drop(setup_conn);

        let reader_slots = std::thread::available_parallelism()
            .map_or(1, NonZeroUsize::get)
            .saturating_mul(4)
            .max(16);
        let readers = (0..reader_slots)
            .map(|_| ReaderSlot(Mutex::new(None)))
            .collect();

        let worker_queues = (0..worker_count).map(|_| WorkerQueue::new()).collect();
        let shard = Arc::new(Self {
            io,
            db,
            storage,
            reader_pages,
            rev: AtomicU64::new(0),
            worker_queues,
            flush_queue: Mutex::new(FlushQueue::default()),
            flush_cv: Condvar::new(),
            readers,
            stats: ShardStats::default(),
            workers: Mutex::new(Vec::with_capacity(worker_count)),
            flusher: Mutex::new(None),
        });

        let flush_shard = Arc::clone(&shard);
        let flusher_handle = std::thread::Builder::new()
            .name(format!("amphora-vf-{group}"))
            .spawn(move || flusher_loop(&flush_shard))
            .map_err(|e| anyhow::anyhow!("spawning versioned flusher: {e}"))?;
        if let Ok(mut guard) = shard.flusher.lock() {
            *guard = Some(flusher_handle);
        }

        let mut worker_handles = Vec::with_capacity(worker_count);
        for w in 0..worker_count {
            let w_shard = Arc::clone(&shard);
            let handle = std::thread::Builder::new()
                .name(format!("amphora-vw-{group}-{w}"))
                .spawn(move || writer_loop(&w_shard, w, writer_pages))
                .map_err(|e| anyhow::anyhow!("spawning versioned writer {w}: {e}"))?;
            worker_handles.push(handle);
        }
        if let Ok(mut guard) = shard.workers.lock() {
            *guard = worker_handles;
        }
        Ok(shard)
    }

    fn enqueue_worker(&self, worker_idx: usize, job: WriteJob) -> anyhow::Result<()> {
        let wq = self
            .worker_queues
            .get(worker_idx)
            .ok_or_else(|| anyhow::anyhow!("versioned worker queue {worker_idx} missing"))?;
        let mut q = wq
            .queue
            .lock()
            .map_err(|_| anyhow::anyhow!("versioned work queue poisoned"))?;
        if q.closed {
            anyhow::bail!("versioned shard is closed");
        }
        q.pending.push_back(job);
        wq.cv.notify_one();
        Ok(())
    }

    fn submit(&self, job: WriteJob) -> anyhow::Result<()> {
        let n = self.worker_queues.len();
        if n <= 1 {
            return self.enqueue_worker(0, job);
        }
        // Fast path: check if all sessions and events in this job hash to the same worker (true
        // for 100% of single-session K0 writes) -> zero allocations, zero cross-worker contention.
        let mut single: Option<usize> = None;
        let mut mixed = false;
        for s in &job.new_sessions {
            let idx = fnv1a_shard(s, n);
            match single {
                None => single = Some(idx),
                Some(prev) if prev == idx => {}
                Some(_) => {
                    mixed = true;
                    break;
                }
            }
        }
        if !mixed {
            for e in &job.events {
                let idx = fnv1a_shard(&e.session, n);
                match single {
                    None => single = Some(idx),
                    Some(prev) if prev == idx => {}
                    Some(_) => {
                        mixed = true;
                        break;
                    }
                }
            }
        }
        if !mixed {
            return self.enqueue_worker(single.unwrap_or(0), job);
        }

        // Multi-session batch: split cleanly by session affinity so two workers never touch the
        // same session concurrently.
        let mut by_worker: Vec<(Vec<String>, Vec<Event>)> =
            (0..n).map(|_| (Vec::new(), Vec::new())).collect();
        for s in job.new_sessions {
            let idx = fnv1a_shard(&s, n);
            if let Some((ss, _)) = by_worker.get_mut(idx) {
                ss.push(s);
            }
        }
        for e in job.events {
            let idx = fnv1a_shard(&e.session, n);
            if let Some((_, es)) = by_worker.get_mut(idx) {
                es.push(e);
            }
        }
        let non_empty: Vec<(usize, Vec<String>, Vec<Event>)> = by_worker
            .into_iter()
            .enumerate()
            .filter(|(_, (ss, es))| !ss.is_empty() || !es.is_empty())
            .map(|(idx, (ss, es))| (idx, ss, es))
            .collect();
        if non_empty.is_empty() {
            (job.done)(Ok(()));
            return Ok(());
        }
        if non_empty.len() == 1 {
            if let Some((idx, ss, es)) = non_empty.into_iter().next() {
                return self.enqueue_worker(
                    idx,
                    WriteJob {
                        new_sessions: ss,
                        events: es,
                        seen: job.seen,
                        done: job.done,
                    },
                );
            }
            return Ok(());
        }
        let remaining = Arc::new(AtomicUsize::new(non_empty.len()));
        let first_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let final_done: Arc<Mutex<Option<Done>>> = Arc::new(Mutex::new(Some(job.done)));
        for (idx, ss, es) in non_empty {
            let rem = Arc::clone(&remaining);
            let err_slot = Arc::clone(&first_err);
            let done_slot = Arc::clone(&final_done);
            let seen_c = Arc::clone(&job.seen);
            self.enqueue_worker(
                idx,
                WriteJob {
                    new_sessions: ss,
                    events: es,
                    seen: seen_c,
                    done: Box::new(move |r| {
                        if let Err(e) = r
                            && let Ok(mut g) = err_slot.lock()
                            && g.is_none()
                        {
                            *g = Some(format!("{e:#}"));
                        }
                        if rem.fetch_sub(1, Ordering::AcqRel) == 1
                            && let Ok(mut d) = done_slot.lock()
                            && let Some(cb) = d.take()
                        {
                            let res = match err_slot.lock().ok().and_then(|mut g| g.take()) {
                                Some(msg) => Err(anyhow::anyhow!("{msg}")),
                                None => Ok(()),
                            };
                            cb(res);
                        }
                    }),
                },
            )?;
        }
        Ok(())
    }

    fn with_reader<T>(
        &self,
        mut f: impl FnMut(&mut ReaderConn, &dyn IO) -> Result<T, LimboError>,
    ) -> anyhow::Result<T> {
        let slot_idx = READER_SLOT_ID
            .try_with(|&id| id)
            .unwrap_or(0)
            .checked_rem(self.readers.len())
            .unwrap_or(0);
        let slot = self
            .readers
            .get(slot_idx)
            .ok_or_else(|| anyhow::anyhow!("missing reader slot"))?;
        let mut guard = slot
            .0
            .lock()
            .map_err(|_| anyhow::anyhow!("versioned reader slot poisoned"))?;
        if guard.is_none() {
            *guard = Some(ReaderConn::open(
                &self.db,
                self.io.as_ref(),
                self.reader_pages,
            )?);
        }
        loop {
            let reader = guard
                .as_mut()
                .ok_or_else(|| anyhow::anyhow!("reader connection missing"))?;
            match f(reader, self.io.as_ref()) {
                Ok(v) => return Ok(v),
                Err(ref e) if is_retryable_mvcc(e) => {
                    if matches!(e, LimboError::SchemaUpdated | LimboError::SchemaConflict) {
                        *guard = Some(ReaderConn::open(
                            &self.db,
                            self.io.as_ref(),
                            self.reader_pages,
                        )?);
                    }
                }
                Err(e) => return Err(anyhow::Error::new(e)),
            }
        }
    }

    fn history(&self, session: &str, limit: usize) -> anyhow::Result<usize> {
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        self.with_reader(|reader, io| {
            let mut n = 0usize;
            let row_buf = &mut reader.row_buf;
            step_versioned_stmt(
                io,
                &mut reader.events_last,
                [t(session), Value::from_i64(limit_i64)],
                |r| {
                    row_buf.clear();
                    for i in 0..schema::EVENT_COLUMNS {
                        row_buf.push(r.get_value(i).clone());
                    }
                    std::hint::black_box(&*row_buf);
                    n = n.saturating_add(1);
                    Ok(true)
                },
            )?;
            Ok(n)
        })
    }

    fn page(&self, session: &str, limit: usize) -> anyhow::Result<Vec<String>> {
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        self.with_reader(|reader, io| {
            let mut ids = Vec::new();
            step_versioned_stmt(
                io,
                &mut reader.events_last,
                [t(session), Value::from_i64(limit_i64)],
                |r| {
                    ids.push(r.get_value(1).to_text().unwrap_or_default().to_owned());
                    Ok(true)
                },
            )?;
            Ok(ids)
        })
    }

    fn search(&self, word: &str, limit: usize) -> anyhow::Result<usize> {
        let pattern = format!("%{word}%");
        let limit_i64 = i64::try_from(limit).unwrap_or(i64::MAX);
        self.with_reader(|reader, io| {
            let mut n = 0usize;
            step_versioned_stmt(
                io,
                &mut reader.search,
                [
                    Value::from_text(pattern.clone()),
                    Value::from_i64(limit_i64),
                ],
                |_| {
                    n = n.saturating_add(1);
                    Ok(true)
                },
            )?;
            Ok(n)
        })
    }

    fn shutdown(&self) {
        for wq in &self.worker_queues {
            if let Ok(mut q) = wq.queue.lock() {
                q.closed = true;
                wq.cv.notify_all();
            }
        }
        let workers = self
            .workers
            .lock()
            .map(|mut g| std::mem::take(&mut *g))
            .unwrap_or_default();
        for h in workers {
            let _ = h.join();
        }
        if let Ok(mut fq) = self.flush_queue.lock() {
            fq.closed = true;
            self.flush_cv.notify_all();
        }
        let flusher = self.flusher.lock().ok().and_then(|mut g| g.take());
        if let Some(h) = flusher {
            let _ = h.join();
        }
        for slot in &self.readers {
            if let Ok(mut guard) = slot.0.lock() {
                *guard = None;
            }
        }
    }
}

impl Drop for VersionedShard {
    fn drop(&mut self) {
        self.shutdown();
    }
}

struct WriterStmts {
    conn: Arc<Connection>,
    session_upsert: Statement,
    event_one: Statement,
    begin: Statement,
    commit: Statement,
    rollback: Statement,
    batch_sql: Option<(usize, String)>,
    /// Multi-row `EVENT_UPSERT` statements cached by row count (bounded by
    /// `schema::MAX_EVENT_UPSERT_ROWS`, derived from `SQLITE_MAX_VARIABLE_NUMBER`) so varying
    /// coalesced wave sizes never recompile SQL inside `run_wave`.
    batch_stmts: std::collections::HashMap<usize, Statement>,
}

impl WriterStmts {
    fn open(db: &Arc<Database>, io: &dyn IO, writer_pages: Option<i64>) -> anyhow::Result<Self> {
        let conn = open_versioned_conn(db, io, true, writer_pages)?;
        let session_upsert = conn
            .prepare(schema::SESSION_UPSERT)
            .map_err(|e| anyhow::anyhow!("prepare SESSION_UPSERT: {e}"))?;
        let event_one = conn
            .prepare(schema::EVENT_UPSERT)
            .map_err(|e| anyhow::anyhow!("prepare EVENT_UPSERT: {e}"))?;
        let begin = conn
            .prepare("BEGIN")
            .map_err(|e| anyhow::anyhow!("prepare BEGIN: {e}"))?;
        let commit = conn
            .prepare("COMMIT")
            .map_err(|e| anyhow::anyhow!("prepare COMMIT: {e}"))?;
        let rollback = conn
            .prepare("ROLLBACK")
            .map_err(|e| anyhow::anyhow!("prepare ROLLBACK: {e}"))?;
        Ok(Self {
            conn,
            session_upsert,
            event_one,
            begin,
            commit,
            rollback,
            batch_sql: None,
            batch_stmts: std::collections::HashMap::new(),
        })
    }

    fn event_stmt(&mut self, rows: usize) -> Result<&mut Statement, LimboError> {
        if rows <= 1 {
            return Ok(&mut self.event_one);
        }
        if !self.batch_stmts.contains_key(&rows) {
            if self.batch_stmts.len() >= schema::MAX_EVENT_UPSERT_ROWS {
                self.batch_stmts.clear();
            }
            let sql = event_upsert_sql(&mut self.batch_sql, rows);
            let stmt = self.conn.prepare(sql)?;
            self.batch_stmts.insert(rows, stmt);
        }
        match self.batch_stmts.get_mut(&rows) {
            Some(stmt) => Ok(stmt),
            None => Ok(&mut self.event_one),
        }
    }

    fn run_wave(
        &mut self,
        io: &dyn IO,
        rev_counter: &AtomicU64,
        sessions: &[String],
        events: &[&Event],
    ) -> Result<(), LimboError> {
        let count_u64 = u64::try_from(sessions.len().saturating_add(events.len())).unwrap_or(1);
        let first_rev = rev_counter.fetch_add(count_u64, Ordering::Relaxed);
        let mut rev = i64::try_from(first_rev).unwrap_or(i64::MAX);

        // Steady-state single-statement autocommit when no new sessions exist and the batch fits
        // in one multi-row `EVENT_UPSERT` (zero BEGIN/COMMIT VDBE round-trips).
        if sessions.is_empty() && events.len() <= schema::MAX_EVENT_UPSERT_ROWS {
            if events.is_empty() {
                return Ok(());
            }
            let stmt = self.event_stmt(events.len())?;
            let params = events.iter().flat_map(|e| {
                rev = rev.saturating_add(1);
                event_params(e, rev)
            });
            return step_versioned_stmt(io, stmt, params, |_| Ok(true));
        }

        step_versioned_stmt(io, &mut self.begin, [], |_| Ok(true))?;
        let res = (|| -> Result<(), LimboError> {
            for id in sessions {
                rev = rev.saturating_add(1);
                let params = [
                    t(id),
                    Value::from_text("{}"),
                    Value::Null,
                    Value::Null,
                    Value::Null,
                    Value::from_i64(0),
                    Value::from_i64(0),
                    Value::from_i64(rev),
                ];
                step_versioned_stmt(io, &mut self.session_upsert, params, |_| Ok(true))?;
            }
            for chunk in events.chunks(schema::MAX_EVENT_UPSERT_ROWS) {
                let stmt = self.event_stmt(chunk.len())?;
                let params = chunk.iter().flat_map(|e| {
                    rev = rev.saturating_add(1);
                    event_params(e, rev)
                });
                step_versioned_stmt(io, stmt, params, |_| Ok(true))?;
            }
            step_versioned_stmt(io, &mut self.commit, [], |_| Ok(true))
        })();
        if res.is_err() {
            let _ = step_versioned_stmt(io, &mut self.rollback, [], |_| Ok(true));
        }
        res
    }
}

fn writer_loop(shard: &Arc<VersionedShard>, worker_idx: usize, writer_pages: Option<i64>) {
    let Some(wq) = shard.worker_queues.get(worker_idx) else {
        return;
    };
    let mut stmts = match WriterStmts::open(&shard.db, shard.io.as_ref(), writer_pages) {
        Ok(s) => s,
        Err(e) => {
            let msg = format!("{e:#}");
            if let Ok(mut q) = wq.queue.lock() {
                while let Some(job) = q.pending.pop_front() {
                    (job.done)(Err(anyhow::anyhow!("{msg}")));
                }
            }
            return;
        }
    };

    let mut wave: Vec<WriteJob> = Vec::new();
    let mut wave_sessions: Vec<String> = Vec::new();
    let mut dedup_sessions: HashSet<String> = HashSet::new();

    loop {
        wave.clear();
        {
            let Ok(mut q) = wq.queue.lock() else {
                return;
            };
            while q.pending.is_empty() && !q.closed {
                let Ok(next) = wq.cv.wait(q) else {
                    return;
                };
                q = next;
            }
            let Some(first) = q.pending.pop_front() else {
                if q.closed {
                    return;
                }
                continue;
            };
            let mut total_events = first.events.len();
            wave.push(first);
            // Coalesce all already-queued jobs on this worker's affinity queue up to SQLite's
            // spec-derived `MAX_EVENT_UPSERT_ROWS` parameter limit (`no-picked-constants`).
            while let Some(front) = q.pending.front() {
                if total_events.saturating_add(front.events.len()) > schema::MAX_EVENT_UPSERT_ROWS {
                    break;
                }
                if let Some(job) = q.pending.pop_front() {
                    total_events = total_events.saturating_add(job.events.len());
                    wave.push(job);
                }
            }
        }

        wave_sessions.clear();
        dedup_sessions.clear();
        for job in &wave {
            for s in &job.new_sessions {
                if dedup_sessions.insert(s.clone()) {
                    wave_sessions.push(s.clone());
                }
            }
        }
        let wave_event_count: usize;
        let outcome = {
            let mut wave_events: Vec<&Event> = Vec::new();
            for job in &wave {
                for e in &job.events {
                    wave_events.push(e);
                }
            }
            wave_event_count = wave_events.len();

            let began = Instant::now();
            let deadline = began.checked_add(WAIT);
            let res = loop {
                match stmts.run_wave(shard.io.as_ref(), &shard.rev, &wave_sessions, &wave_events) {
                    Ok(()) => break Ok(()),
                    Err(e) if is_retryable_mvcc(&e) => {
                        shard.stats.retries.fetch_add(1, Ordering::Relaxed);
                        if deadline.is_some_and(|limit| Instant::now() >= limit) {
                            break Err(e);
                        }
                        if matches!(e, LimboError::SchemaUpdated | LimboError::SchemaConflict)
                            && let Ok(rebuilt) =
                                WriterStmts::open(&shard.db, shard.io.as_ref(), writer_pages)
                        {
                            stmts = rebuilt;
                        }
                    }
                    Err(e) => break Err(e),
                }
            };
            let elapsed_us = u64::try_from(began.elapsed().as_micros()).unwrap_or(u64::MAX);
            shard
                .stats
                .apply_us
                .fetch_add(elapsed_us, Ordering::Relaxed);
            shard
                .stats
                .slowest_apply_us
                .fetch_max(elapsed_us, Ordering::Relaxed);
            res
        };

        match outcome {
            Ok(()) => {
                let ts = shard.storage.newest();
                let row_count = u64::try_from(wave_sessions.len().saturating_add(wave_event_count))
                    .unwrap_or(0);
                shard.stats.commits.fetch_add(1, Ordering::Relaxed);
                shard.stats.rows.fetch_add(row_count, Ordering::Relaxed);
                let Some(seen) = wave.first().map(|j| Arc::clone(&j.seen)) else {
                    continue;
                };
                let dones: Vec<Done> = wave.drain(..).map(|j| j.done).collect();
                let pending = PendingFlush {
                    ts,
                    new_sessions: std::mem::take(&mut wave_sessions),
                    seen,
                    dones,
                };
                if let Ok(mut fq) = shard.flush_queue.lock() {
                    fq.pending.push(pending);
                    shard.flush_cv.notify_one();
                }
            }
            Err(e) => {
                let msg = format!("{e}");
                shard.stats.failed.fetch_add(1, Ordering::Relaxed);
                for job in wave.drain(..) {
                    (job.done)(Err(anyhow::anyhow!("{msg}")));
                }
            }
        }
    }
}

fn flusher_loop(shard: &Arc<VersionedShard>) {
    loop {
        let batch = {
            let Ok(mut fq) = shard.flush_queue.lock() else {
                return;
            };
            while fq.pending.is_empty() && !fq.closed {
                let Ok(next) = shard.flush_cv.wait(fq) else {
                    return;
                };
                fq = next;
            }
            if fq.pending.is_empty() && fq.closed {
                return;
            }
            std::mem::take(&mut fq.pending)
        };
        let max_ts = batch.iter().fold(0u64, |m, p| m.max(p.ts));
        let began = Instant::now();
        let res = shard.storage.sync_through(max_ts);
        let flush_us = u64::try_from(began.elapsed().as_micros()).unwrap_or(u64::MAX);
        shard.stats.flushes.fetch_add(1, Ordering::Relaxed);
        shard.stats.flush_us.fetch_add(flush_us, Ordering::Relaxed);
        shard
            .stats
            .slowest_flush_us
            .fetch_max(flush_us, Ordering::Relaxed);

        match res {
            Ok(()) => {
                for item in batch {
                    if !item.new_sessions.is_empty()
                        && let Ok(mut guard) = item.seen.write()
                    {
                        for s in item.new_sessions {
                            guard.insert(s);
                        }
                    }
                    for done in item.dones {
                        done(Ok(()));
                    }
                }
            }
            Err(e) => {
                let msg = format!("{e}");
                shard.stats.failed.fetch_add(1, Ordering::Relaxed);
                for item in batch {
                    for done in item.dones {
                        done(Err(anyhow::anyhow!("{msg}")));
                    }
                }
            }
        }
    }
}

struct MultiWriterVersioned {
    shards: Vec<Arc<VersionedShard>>,
}

impl MultiWriterVersioned {
    fn open(dir: &Path, cfg: &AmphoraConfig) -> anyhow::Result<Self> {
        let groups = cfg.groups.get();
        let workers_per_shard = std::thread::available_parallelism()
            .map_or(1, NonZeroUsize::get)
            .div_ceil(groups)
            .max(1);
        let mut shards = Vec::with_capacity(groups);
        for g in 0..groups {
            let shard = VersionedShard::open(
                &dir.join(format!("bench-{g}.db")),
                g,
                workers_per_shard,
                cfg.writer_pages,
                cfg.reader_pages,
            )?;
            shards.push(shard);
        }
        Ok(Self { shards })
    }

    fn shard_for(&self, session: &str) -> anyhow::Result<&Arc<VersionedShard>> {
        let idx = fnv1a_shard(session, self.shards.len());
        self.shards
            .get(idx)
            .ok_or_else(|| anyhow::anyhow!("versioned shard {idx} missing"))
    }

    fn write(
        &self,
        new_sessions: Vec<String>,
        events: Vec<Event>,
        seen: Arc<RwLock<HashSet<String>>>,
        done: Done,
    ) -> anyhow::Result<()> {
        if self.shards.len() == 1 {
            let shard = self
                .shards
                .first()
                .ok_or_else(|| anyhow::anyhow!("no versioned shard"))?;
            return shard.submit(WriteJob {
                new_sessions,
                events,
                seen,
                done,
            });
        }
        let mut by_shard: Vec<(Vec<String>, Vec<Event>)> = (0..self.shards.len())
            .map(|_| (Vec::new(), Vec::new()))
            .collect();
        for s in new_sessions {
            let idx = fnv1a_shard(&s, self.shards.len());
            if let Some((ss, _)) = by_shard.get_mut(idx) {
                ss.push(s);
            }
        }
        for e in events {
            let idx = fnv1a_shard(&e.session, self.shards.len());
            if let Some((_, es)) = by_shard.get_mut(idx) {
                es.push(e);
            }
        }
        let non_empty: Vec<(usize, Vec<String>, Vec<Event>)> = by_shard
            .into_iter()
            .enumerate()
            .filter(|(_, (ss, es))| !ss.is_empty() || !es.is_empty())
            .map(|(idx, (ss, es))| (idx, ss, es))
            .collect();
        if non_empty.is_empty() {
            done(Ok(()));
            return Ok(());
        }
        if non_empty.len() == 1 {
            if let Some((idx, ss, es)) = non_empty.into_iter().next()
                && let Some(shard) = self.shards.get(idx)
            {
                return shard.submit(WriteJob {
                    new_sessions: ss,
                    events: es,
                    seen,
                    done,
                });
            }
            return Ok(());
        }
        let remaining = Arc::new(AtomicUsize::new(non_empty.len()));
        let first_err: Arc<Mutex<Option<String>>> = Arc::new(Mutex::new(None));
        let final_done: Arc<Mutex<Option<Done>>> = Arc::new(Mutex::new(Some(done)));
        for (idx, ss, es) in non_empty {
            let shard = self
                .shards
                .get(idx)
                .ok_or_else(|| anyhow::anyhow!("versioned shard {idx} missing"))?;
            let rem = Arc::clone(&remaining);
            let err_slot = Arc::clone(&first_err);
            let done_slot = Arc::clone(&final_done);
            let seen_c = Arc::clone(&seen);
            shard.submit(WriteJob {
                new_sessions: ss,
                events: es,
                seen: seen_c,
                done: Box::new(move |r| {
                    if let Err(e) = r
                        && let Ok(mut g) = err_slot.lock()
                        && g.is_none()
                    {
                        *g = Some(format!("{e:#}"));
                    }
                    if rem.fetch_sub(1, Ordering::AcqRel) == 1
                        && let Ok(mut d) = done_slot.lock()
                        && let Some(cb) = d.take()
                    {
                        let res = match err_slot.lock().ok().and_then(|mut g| g.take()) {
                            Some(msg) => Err(anyhow::anyhow!("{msg}")),
                            None => Ok(()),
                        };
                        cb(res);
                    }
                }),
            })?;
        }
        Ok(())
    }

    fn stats(&self) -> serde_json::Value {
        let mut commits = 0u64;
        let mut rows = 0u64;
        let mut flushes = 0u64;
        let mut flush_us = 0u64;
        let mut apply_us = 0u64;
        let mut retries = 0u64;
        let mut failed = 0u64;
        let mut checkpoints = 0u64;
        let mut redo_flushes = 0u64;
        let mut redo_records = 0u64;
        let mut slowest_apply_us = 0u64;
        let mut slowest_flush_us = 0u64;
        for shard in &self.shards {
            commits = commits.saturating_add(shard.stats.commits.load(Ordering::Relaxed));
            rows = rows.saturating_add(shard.stats.rows.load(Ordering::Relaxed));
            flushes = flushes.saturating_add(shard.stats.flushes.load(Ordering::Relaxed));
            flush_us = flush_us.saturating_add(shard.stats.flush_us.load(Ordering::Relaxed));
            apply_us = apply_us.saturating_add(shard.stats.apply_us.load(Ordering::Relaxed));
            retries = retries.saturating_add(shard.stats.retries.load(Ordering::Relaxed));
            failed = failed.saturating_add(shard.stats.failed.load(Ordering::Relaxed));
            checkpoints = checkpoints.saturating_add(shard.storage.background_checkpoints());
            let lc = shard.storage.log_counters();
            redo_flushes = redo_flushes.saturating_add(lc.flushes);
            redo_records = redo_records.saturating_add(lc.records);
            slowest_apply_us =
                slowest_apply_us.max(shard.stats.slowest_apply_us.load(Ordering::Relaxed));
            slowest_flush_us =
                slowest_flush_us.max(shard.stats.slowest_flush_us.load(Ordering::Relaxed));
        }
        serde_json::json!({
            "storage": "versioned",
            "groups": self.shards.len(),
            "commits": commits,
            "rows": rows,
            "flushes": flushes,
            "flush_ms": flush_us / 1000,
            "apply_ms": apply_us / 1000,
            "retries": retries,
            "failed": failed,
            "checkpoints": checkpoints,
            "redo_flushes": redo_flushes,
            "redo_records": redo_records,
            "slowest_apply_us": slowest_apply_us,
            "slowest_flush_us": slowest_flush_us,
        })
    }
}

enum Backend {
    Row(Groups<Convo>),
    Versioned(MultiWriterVersioned),
}

pub struct Amphora {
    backend: Backend,
    storage: AmphoraStorage,
    seen: Arc<RwLock<HashSet<String>>>,
}

impl Amphora {
    #[cfg(test)]
    pub fn open(dir: &str) -> anyhow::Result<Self> {
        Self::open_with_config(dir, AmphoraConfig::resolve(None, None)?)
    }

    pub fn open_with_config(dir: &str, cfg: AmphoraConfig) -> anyhow::Result<Self> {
        let dir = std::path::Path::new(dir);
        let _ = std::fs::remove_dir_all(dir);
        std::fs::create_dir_all(dir)?;
        let backend = match cfg.storage {
            AmphoraStorage::Versioned => Backend::Versioned(MultiWriterVersioned::open(dir, &cfg)?),
            AmphoraStorage::Row => {
                let sharing = cfg.sharing;
                let pack_log = cfg.pack_log;
                let writer_pages = cfg.writer_pages;
                let reader_pages = cfg.reader_pages;
                let groups = Groups::start(
                    cfg.groups.get(),
                    cfg.store,
                    &dir.join("bench.retired"),
                    |g| {
                        let db = Db::open_sharing(&dir.join(format!("bench-{g}.db")), &sharing)?;
                        if pack_log {
                            db.log_format(amphora::db::LogFormat::Packed)?;
                        }
                        for s in schema::SCHEMA {
                            db.exec(s)?;
                        }
                        if let Some(p) = writer_pages {
                            db.keep_pages(p)?;
                        }
                        Ok(Convo {
                            db,
                            rev: 0,
                            reader_pages,
                            last_batch_sql: None,
                            event_statements: 0,
                        })
                    },
                )?;
                Backend::Row(groups)
            }
        };
        Ok(Self {
            backend,
            storage: cfg.storage,
            seen: Arc::new(RwLock::new(HashSet::new())),
        })
    }

    fn unseen_sessions(&self, events: &[Event]) -> anyhow::Result<Vec<String>> {
        // Fast steady-state path: shared read lock and zero String clones once sessions exist.
        let seen = self
            .seen
            .read()
            .map_err(|_| anyhow::anyhow!("seen lock poisoned"))?;
        let mut batch_seen = HashSet::new();
        let mut unseen = Vec::new();
        for e in events {
            if !seen.contains(&e.session) && batch_seen.insert(e.session.as_str()) {
                unseen.push(e.session.clone());
            }
        }
        Ok(unseen)
    }
}

impl Driver for Amphora {
    fn write(&self, events: Vec<Event>, done: Done) -> anyhow::Result<()> {
        let new_sessions = self.unseen_sessions(&events)?;
        match &self.backend {
            Backend::Versioned(mv) => mv.write(new_sessions, events, Arc::clone(&self.seen), done),
            Backend::Row(groups) => {
                let mut rows = Vec::with_capacity(new_sessions.len().saturating_add(events.len()));
                for s in &new_sessions {
                    rows.push(Row::Session(s.clone()));
                }
                rows.extend(events.into_iter().map(Row::Event));
                // Publish newly created sessions into `seen` only after the group's commit and
                // durable flush succeed so retries and simultaneous first writers never orphan an
                // event.
                let seen = Arc::clone(&self.seen);
                groups.put_then(rows, Instant::now() + WAIT, move |answer| {
                    if answer.is_ok()
                        && !new_sessions.is_empty()
                        && let Ok(mut guard) = seen.write()
                    {
                        for s in new_sessions {
                            guard.insert(s);
                        }
                    }
                    done(answer.map_err(anyhow::Error::from))
                })?;
                Ok(())
            }
        }
    }

    fn history(&self, session: &str, limit: usize) -> anyhow::Result<usize> {
        match &self.backend {
            Backend::Versioned(mv) => mv.shard_for(session)?.history(session, limit),
            Backend::Row(groups) => {
                let s: Arc<str> = Arc::from(session);
                let w = Arc::clone(&s);
                groups.read_committed(
                    session,
                    Instant::now() + WAIT,
                    move |db| page(db, &s, limit),
                    move |e| page(&mut e.db, &w, limit),
                )
            }
        }
    }

    fn page(&self, session: &str, limit: usize) -> anyhow::Result<Vec<String>> {
        match &self.backend {
            Backend::Versioned(mv) => mv.shard_for(session)?.page(session, limit),
            Backend::Row(groups) => {
                let s: Arc<str> = Arc::from(session);
                let w = Arc::clone(&s);
                groups.read_committed(
                    session,
                    Instant::now() + WAIT,
                    move |db| page_ids(db, &s, limit),
                    move |e| page_ids(&mut e.db, &w, limit),
                )
            }
        }
    }

    fn search(&self, word: &str, limit: usize) -> anyhow::Result<usize> {
        match &self.backend {
            Backend::Versioned(mv) => {
                let mut total = 0usize;
                for shard in &mv.shards {
                    total = total.saturating_add(shard.search(word, limit)?);
                }
                Ok(total.min(limit))
            }
            Backend::Row(groups) => {
                let s: Arc<str> = Arc::from(word);
                let w = Arc::clone(&s);
                let each = groups.read_each(
                    Instant::now() + WAIT,
                    true,
                    move |db| search_on(db, &s, limit),
                    move |e| search_on(&mut e.db, &w, limit),
                )?;
                Ok(each.into_iter().sum::<usize>().min(limit))
            }
        }
    }

    fn stats(&self) -> serde_json::Value {
        match &self.backend {
            Backend::Versioned(mv) => mv.stats(),
            Backend::Row(groups) => {
                let mut all = amphora::meter::Counters::default();
                let mut longest = vec![0u64; 5];
                for c in groups.counters() {
                    all.commits += c.commits;
                    all.rows += c.rows;
                    all.busy_ms = all.busy_ms.max(c.busy_ms);
                    all.apply_ms += c.apply_ms;
                    all.flushes += c.flushes;
                    all.flush_ms += c.flush_ms;
                    all.dropped += c.dropped;
                    all.failed += c.failed;
                    all.timeouts += c.timeouts;
                    all.checkpoints += c.checkpoints;
                    all.checkpoint_ms += c.checkpoint_ms;
                    all.restarts += c.restarts;
                    all.restart_wait_ms += c.restart_wait_ms;
                    all.restart_ms += c.restart_ms;
                    for (l, x) in longest.iter_mut().zip(&c.longest_us) {
                        *l = (*l).max(*x);
                    }
                }
                let c = all;
                serde_json::json!({
                    "storage": self.storage.as_str(),
                    "groups": groups.len(),
                    "commits": c.commits, "rows": c.rows, "busy_ms": c.busy_ms, "apply_ms": c.apply_ms,
                    "flushes": c.flushes, "flush_ms": c.flush_ms, "dropped": c.dropped, "failed": c.failed, "timeouts": c.timeouts,
                    "checkpoints": c.checkpoints, "checkpoint_ms": c.checkpoint_ms, "restarts": c.restarts, "restart_wait_ms": c.restart_wait_ms,
                    "restart_ms": c.restart_ms, "longest_us": longest,
                    "slowest_commit_stmt_us": SLOWEST.1.load(Ordering::Relaxed),
                    "slowest_apply_us": SLOWEST.2.load(Ordering::Relaxed),
                })
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk_event(session: &str, id: &str, seq: u64) -> Event {
        Event {
            session: session.into(),
            id: id.into(),
            seq,
            at: i64::try_from(seq).unwrap() * 10,
            kind: "user",
            text: format!("quorum-{seq}"),
            body: format!(r#"{{"seq":{seq}}}"#),
        }
    }

    // Lane Q5 (decision 40): K0's mixed phase opens on `--target amphora` and reads what it wrote.
    #[test]
    fn q5_k0_amphora_opens_and_reads_what_it_wrote() {
        let dir = tempfile::tempdir().unwrap();
        let amphora = Amphora::open(dir.path().join("k0").to_str().unwrap()).unwrap();
        let events: Vec<Event> = (0..3)
            .map(|seq| Event {
                session: "s-000001".into(),
                id: format!("e-{seq}"),
                seq,
                at: 0,
                kind: "user",
                text: "quorum".into(),
                body: "{}".into(),
            })
            .collect();
        let (tx, rx) = std::sync::mpsc::channel();
        amphora
            .write(events, Box::new(move |r| drop(tx.send(r))))
            .unwrap();
        rx.recv().unwrap().unwrap();
        assert_eq!(amphora.history("s-000001", 50).unwrap(), 3);
        assert_eq!(amphora.history("s-000002", 50).unwrap(), 0);
        assert_eq!(amphora.page("s-000001", 50).unwrap(), ["e-2", "e-1", "e-0"]);
        drop(amphora);
    }

    /// Arbitrary batch sizes (1, 7, 100, 1000) each run in exactly 1 SQL statement (no picked
    /// `CHUNKS` ladder), chunking only at SQLite's documented `MAX_EVENT_UPSERT_ROWS` (2520),
    /// with every row and `meta.rev` persisted accurately on disk.
    #[test]
    fn convo_apply_uses_exact_batch_statements_without_picked_chunk_ladder() {
        let dir = tempfile::tempdir().unwrap();
        let db =
            Db::open_sharing(&dir.path().join("batch.db"), &amphora::db::Sharing::Off).unwrap();
        for s in schema::SCHEMA {
            db.exec(s).unwrap();
        }
        let mut convo = Convo {
            db,
            rev: 0,
            reader_pages: None,
            last_batch_sql: None,
            event_statements: 0,
        };

        let mut expected_total_rows = 0usize;
        for (idx, size) in [1usize, 7, 100, 1000].into_iter().enumerate() {
            let session = format!("s-batch-{idx}");
            let mut batch = Vec::with_capacity(size + 1);
            batch.push(Row::Session(session.clone()));
            for seq in 0..size {
                batch.push(Row::Event(mk_event(
                    &session,
                    &format!("e-{seq}"),
                    seq as u64,
                )));
            }
            let stmts_before = convo.event_statements;
            let written = convo.apply(&batch).unwrap();
            assert_eq!(written, size + 1);
            assert_eq!(
                convo.event_statements - stmts_before,
                1,
                "batch size {size} must execute in exactly 1 SQL statement"
            );
            expected_total_rows += size;

            let mut count = 0i64;
            convo
                .db
                .query(
                    "SELECT COUNT(*) FROM events WHERE session = ?1",
                    [Value::from_text(session)],
                    |r| {
                        count = r.get::<i64>(0).unwrap();
                        Ok(false)
                    },
                )
                .unwrap();
            assert_eq!(count, i64::try_from(size).unwrap());
        }

        // Batch exceeding MAX_EVENT_UPSERT_ROWS (2520) chunks strictly at the SQLite spec limit:
        // 2521 events -> 2 statements (2520 + 1).
        let over = schema::MAX_EVENT_UPSERT_ROWS + 1;
        let mut over_batch = Vec::with_capacity(over + 1);
        over_batch.push(Row::Session("s-over".into()));
        for seq in 0..over {
            over_batch.push(Row::Event(mk_event(
                "s-over",
                &format!("e-{seq}"),
                seq as u64,
            )));
        }
        let stmts_before = convo.event_statements;
        convo.apply(&over_batch).unwrap();
        assert_eq!(convo.event_statements - stmts_before, 2);
        expected_total_rows += over;

        let mut persisted_rev = String::new();
        convo
            .db
            .query("SELECT value FROM meta WHERE key = 'rev'", [], |r| {
                persisted_rev = r.get_value(0).to_text().unwrap().to_owned();
                Ok(false)
            })
            .unwrap();
        assert_eq!(persisted_rev, convo.rev.to_string());
        assert_eq!(
            usize::try_from(convo.rev).unwrap(),
            expected_total_rows + 5 // 5 sessions + all events
        );
    }

    #[test]
    fn event_upsert_sql_reuses_exact_arity_buffer_and_matches_schema_writer() {
        let mut cache = None;
        assert_eq!(event_upsert_sql(&mut cache, 1), schema::EVENT_UPSERT);
        assert!(cache.is_none());

        let sql7 = event_upsert_sql(&mut cache, 7).to_owned();
        assert_eq!(sql7, schema::event_upsert_rows(7));
        assert!(sql7.contains("?91)"));
        assert!(!sql7.contains("?92"));

        let sql100 = event_upsert_sql(&mut cache, 100).to_owned();
        assert_eq!(sql100, schema::event_upsert_rows(100));
        assert!(sql100.contains("?1300)"));
    }

    #[test]
    fn amphora_config_validates_groups_and_storage_matches_active_backend() {
        let active = AmphoraStorage::active();
        let ok = AmphoraConfig::resolve(Some(NonZeroUsize::new(4).unwrap()), Some(active)).unwrap();
        assert_eq!(ok.groups.get(), 4);
        assert_eq!(ok.storage, active);

        let opposite = match active {
            AmphoraStorage::Row => AmphoraStorage::Versioned,
            AmphoraStorage::Versioned => AmphoraStorage::Row,
        };
        assert!(AmphoraConfig::resolve(None, Some(opposite)).is_err());
    }

    #[test]
    fn amphora_unseen_sessions_does_not_publish_before_durable_commit() {
        let dir = tempfile::tempdir().unwrap();
        let amphora = Amphora::open(dir.path().join("seen").to_str().unwrap()).unwrap();
        let evs = vec![mk_event("s-new", "e-1", 1), mk_event("s-new", "e-2", 2)];
        // Querying unseen_sessions must NOT publish `s-new` into `seen` before durable commit.
        let first = amphora.unseen_sessions(&evs).unwrap();
        let second = amphora.unseen_sessions(&evs).unwrap();
        assert_eq!(first, vec!["s-new".to_owned()]);
        assert_eq!(second, vec!["s-new".to_owned()]);

        let (tx, rx) = std::sync::mpsc::channel();
        amphora
            .write(evs.clone(), Box::new(move |r| drop(tx.send(r))))
            .unwrap();
        rx.recv().unwrap().unwrap();

        // Only after durable commit does `s-new` become cached as seen.
        assert!(amphora.unseen_sessions(&evs).unwrap().is_empty());
    }

    /// P0-3: Multi-writer versioned K0 driver commits concurrently across 16 writers while 4
    /// readers run `history()` + `page()` simultaneously with zero errors, zero lost writes,
    /// durable redo group-commit flushes, and exact newest-first page ordering.
    #[test]
    fn p0_versioned_multi_writer_concurrent_commits_and_reads_zero_loss() {
        let dir = tempfile::tempdir().unwrap();
        let cfg = AmphoraConfig {
            groups: NonZeroUsize::MIN,
            storage: AmphoraStorage::Versioned,
            store: Config::default(),
            pack_log: false,
            writer_pages: None,
            reader_pages: None,
            sharing: amphora::db::Sharing::Off,
        };
        let driver = Arc::new(
            Amphora::open_with_config(dir.path().join("mv").to_str().unwrap(), cfg).unwrap(),
        );
        let writers = 16usize;
        let per_writer = 8usize;
        let stop_readers = Arc::new(std::sync::atomic::AtomicBool::new(false));

        let mut reader_handles = Vec::new();
        for r in 0..4usize {
            let d = Arc::clone(&driver);
            let stop = Arc::clone(&stop_readers);
            reader_handles.push(std::thread::spawn(move || {
                let mut reads = 0usize;
                let session = format!("s-mw-{}", r % writers);
                while !stop.load(Ordering::Acquire) {
                    let count = d.history(&session, 50).unwrap();
                    assert!(count <= per_writer);
                    reads = reads.saturating_add(1);
                }
                reads
            }));
        }

        let mut writer_handles = Vec::new();
        for w in 0..writers {
            let d = Arc::clone(&driver);
            writer_handles.push(std::thread::spawn(move || {
                let session = format!("s-mw-{w}");
                for seq in 0..per_writer {
                    let ev = mk_event(&session, &format!("e-{w}-{seq}"), seq as u64);
                    let (tx, rx) = std::sync::mpsc::channel();
                    d.write(vec![ev], Box::new(move |res| drop(tx.send(res))))
                        .unwrap();
                    rx.recv().unwrap().unwrap();
                }
            }));
        }
        for h in writer_handles {
            h.join().unwrap();
        }
        stop_readers.store(true, Ordering::Release);
        for h in reader_handles {
            let _ = h.join().unwrap();
        }

        for w in 0..writers {
            let session = format!("s-mw-{w}");
            assert_eq!(driver.history(&session, 50).unwrap(), per_writer);
            let ids = driver.page(&session, 50).unwrap();
            let expected: Vec<String> = (0..per_writer)
                .rev()
                .map(|seq| format!("e-{w}-{seq}"))
                .collect();
            assert_eq!(ids, expected, "session {session} lost or misordered events");
        }
        let stats = driver.stats();
        assert_eq!(stats["storage"], "versioned");
        assert_eq!(stats["failed"], 0);
        assert!(stats["flushes"].as_u64().unwrap() >= 1);
    }
}
