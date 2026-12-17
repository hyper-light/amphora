//! Stores on Amphora's engine (`crates/engine`): a database opened the way Amphora's pipeline wants it
//! ([`Db::open`]), its readers ([`Db::reader`]), and what the store's flusher, checkpointer and
//! writer do with it ([`Db::flusher`], [`Db::checkpoint`], [`Db::restart_log`]). An engine on Turso
//! keeps a [`Db`] for its writer and gives readers their own.

use std::num::NonZero;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock};
use std::time::{Duration, Instant};

pub use amphora_engine::LogFormat;
use amphora_engine::busy::BusyWake;
use amphora_engine::storage::log_segments::SegmentId;
use amphora_engine::storage::optimistic_pages::SharedPageReads;
use amphora_engine::storage::sqlite3_ondisk::CacheSize;
use amphora_engine::storage::versioned::blink::Descender;
use amphora_engine::storage::versioned::disk::{Disk as VersionedDisk, File as VersionedFile};
use amphora_engine::storage::versioned::durable::GroupMeasure;
use amphora_engine::storage::versioned::switch::Storage as VersionedStorage;
use amphora_engine::storage::versioned::version::{ResolvedCommit, VersionedOverlay};
use amphora_engine::{
    Buffer, CheckpointMode, Completion, CompletionError, ConnectOpts, Connection, Database,
    DatabaseOpts, Dialect, IO, IOExt, LimboError, LogBefore, MemoryIO, OpenFlags, OpenOptions,
    PlatformIO, PostgresDialect, Row, SqliteDialect, Statement, StepResult, Value,
};

use crate::store::{Checkpointed, Config, Flush, Opener};

#[cfg(test)]
pub(crate) mod allocs;
mod cache;

/// The pages a process's databases share (docs/design/store.md, decision 20).
pub use amphora_engine::storage::shared_pages::{Charge, SharedPages};

/// How long opening waits for another process's hold on the file to go.
const LOCK_WAIT: Duration = Duration::from_secs(15);
/// Pages each connection keeps in memory, by what it does (docs/design/store.md, decision 5): the
/// writer keeps the inner pages of its indexes; an unshared reader (`Sharing::Off`) 2,000 (8 MiB,
/// Turso's own default), since it forgets only what commits wrote (decision 18), so its cache
/// serves the reads after them; a shared reader (`Sharing::Process`/`Pool`, where `SharedPages`
/// serves as the zero-copy L2 cache; decision 42) and the checkpointer keep the engine's
/// structural minimum (`MINIMUM_PAGE_CACHE_SIZE_IN_PAGES = 200`, `page_cache.rs`: B-tree cursor
/// depth + balance siblings + state machine minimum).
pub const WRITER_PAGES: i64 = 1024;
pub const READER_PAGES: i64 = 2000;
pub const SHARED_READER_PAGES: i64 = CacheSize::MIN;
pub const CHECKPOINTER_PAGES: i64 = CacheSize::MIN;

/// The bytes of a page of Amphora's databases (the engine's default page size): what a pool's page
/// budget is counted in.
pub(crate) const PAGE_BYTES: u64 = 4096;
/// The process's pool takes up to this part of the memory the process may use (decision 26):
/// PostgreSQL's documentation advises a quarter of a dedicated server's memory for its shared
/// buffers ("Resource Consumption", `shared_buffers`); CedarDB's buffer pool takes up to 45% and
/// DuckDB's memory limit is 80% by default, so a quarter is the cautious end of what databases
/// that size from memory take.
const MEMORY_SHARE_DIVISOR: u64 = 4;
/// The process's pool where the system doesn't say how much memory there is: 256 MiB, what
/// decision 20 measured on the suite at 200,000 rows.
const UNKNOWN_MEMORY_PAGES: usize = 65_536;
/// The process's pool at least, whatever the memory (16 MiB).
const MIN_PROCESS_PAGES: usize = 4096;

/// Whose shared pages a database's connections read through (docs/design/store.md, decisions 20,
/// 26 and 46): a page one connection read in, the others read from memory. [`Db::open`] shares
/// none; the store's owned entry points share the process's pool ([`process_pages`]).
#[derive(Clone)]
pub enum Sharing {
    /// The process's pool ([`process_pages`]), which every database opened so joins.
    Process,
    /// A pool of the caller's: one budget for the databases it gives it to.
    Pool(Arc<SharedPages>),
    /// None: each connection keeps its own cache alone (a packed log needs this; decision 16; a
    /// mixed one, decision 37, doesn't).
    Off,
}

/// The pool every database opened with [`Sharing::Process`] shares: made when the first opens,
/// with room for [`default_pages`] of the memory this process may use, and keeping no more bytes
/// of images than [`pool_bytes`] of it as the limit is read again (MB.1, `AC-MB.1.1`).
pub fn process_pages() -> Arc<SharedPages> {
    static POOL: OnceLock<Arc<SharedPages>> = OnceLock::new();
    POOL.get_or_init(|| pool_following(crate::memory::limit))
        .clone()
}

/// A pool sized by [`default_pages`] of the memory `limit` says the process may use when it is
/// made, its bytes of images [`pool_bytes`] of what `limit` says each time the pool reads it again
/// ([`SharedPages::following`]).
fn pool_following(limit: impl Fn() -> Option<u64> + Send + Sync + 'static) -> Arc<SharedPages> {
    let pages = default_pages(limit());
    Arc::new(SharedPages::following(
        pages,
        SharedPageReads::process_default(),
        Arc::new(move || pool_bytes(limit())),
    ))
}

/// The bytes of images a process's pool keeps at most, given the bytes of memory the process may
/// use: a [`MEMORY_SHARE_DIVISOR`]th of them however few (MB.1: a pool sized past its share of a
/// small limit takes memory the limit gives the rest of the process; a 16 MiB limit keeps 4 MiB,
/// never [`default_pages`]' 16 MiB floor); [`UNKNOWN_MEMORY_PAGES`] of [`PAGE_BYTES`] when the
/// system doesn't say.
#[must_use]
pub fn pool_bytes(memory: Option<u64>) -> usize {
    let bytes = match memory {
        Some(bytes) => bytes.checked_div(MEMORY_SHARE_DIVISOR).unwrap_or(0),
        None => u64::try_from(UNKNOWN_MEMORY_PAGES)
            .unwrap_or(u64::MAX)
            .saturating_mul(PAGE_BYTES),
    };
    usize::try_from(bytes).unwrap_or(usize::MAX)
}

/// The settings every connection of a store is made with: the engine's versioned storage takes its
/// memory from the process's budget, as caches, by measured use (G7 step 2, `AC-NS.2.1`; MB.1),
/// one budget for every database the process opens.
fn connect_opts() -> ConnectOpts {
    ConnectOpts::new().with_memory(Arc::new(crate::memory::StorageMemory(
        crate::memory::process(),
    )))
}

fn reader_cache_pages(conn: &Connection) -> i64 {
    if conn.get_pager().db_file.shared_pages().is_some() {
        SHARED_READER_PAGES
    } else {
        READER_PAGES
    }
}

/// A connection of `db`. A statement of it that finds the database busy (another connection
/// writing, a checkpoint) waits for the lock's release, the engine's default ([`BusyWake`]), with no
/// deadline of its own: every holder is a connection of this process, and each holder's transaction
/// ends, by its end or by its request's deadline ([`Db::deadline`]), which releases the lock (lane
/// constants-22, goal "no picked constants": the 1 ms retried 10,000 times is gone). The busy
/// timeout isn't set per request: the engine's setter makes every cached statement prepare again.
fn connect(db: &Arc<Database>) -> Result<Arc<Connection>, LimboError> {
    let conn = db.connect(connect_opts())?;
    conn.set_busy_timeout(Duration::MAX);
    Ok(conn)
}

fn connect_versioned(db: &Arc<Database>) -> Result<Arc<Connection>, LimboError> {
    let conn = db.connect(connect_opts().with_versioned_storage())?;
    conn.set_busy_timeout(Duration::MAX);
    Ok(conn)
}

/// The pages a process's pool keeps at most, given the bytes of memory the process may use: a
/// [`MEMORY_SHARE_DIVISOR`]th of them, at least [`MIN_PROCESS_PAGES`]; [`UNKNOWN_MEMORY_PAGES`]
/// when the system doesn't say.
#[must_use]
pub fn default_pages(memory: Option<u64>) -> usize {
    let pages = u64::try_from(pool_bytes(memory))
        .unwrap_or(u64::MAX)
        .checked_div(PAGE_BYTES)
        .unwrap_or(0);
    usize::try_from(pages)
        .unwrap_or(usize::MAX)
        .max(MIN_PROCESS_PAGES)
}

fn fail(e: impl std::error::Error + Send + Sync + 'static) -> anyhow::Error {
    anyhow::Error::new(e)
}

/// Whether `error` says the engine ended this read: its snapshot's log segment was taken back for
/// writes that needed the room ([`Db::end_closing_reads`]). It read nothing of another snapshot, so
/// the read asked again is the same read on a newer one.
pub(crate) fn too_old(error: &anyhow::Error) -> bool {
    error.chain().any(|cause| {
        matches!(
            cause.downcast_ref::<LimboError>(),
            Some(
                LimboError::SnapshotTooOld
                    | LimboError::CompletionError(CompletionError::SnapshotTooOld)
            )
        )
    })
}

/// Whether `error` says the engine interrupted the statement it was running.
pub(crate) fn interrupted(error: &anyhow::Error) -> bool {
    error
        .chain()
        .any(|cause| matches!(cause.downcast_ref(), Some(LimboError::Interrupt)))
}

/// Wakes the thread that made it: what a statement stepped on this thread waits on while it is busy
/// (the release of the lock it found held, [`step`]).
struct Unpark(std::thread::Thread);

thread_local! {
    /// This thread's [`Unpark`], made once: every statement stepped here shares it, since only the
    /// thread is woken and one thread waits on one statement at a time (AUDIT 1, perf-A3).
    static UNPARK: std::task::Waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
}

impl std::task::Wake for Unpark {
    fn wake(self: Arc<Self>) {
        self.0.unpark();
    }

    fn wake_by_ref(self: &Arc<Self>) {
        self.0.unpark();
    }
}

/// Parks this thread for `d` whatever wakes it: a busy statement's wait on SQLite's schedule, the
/// control ([`BusyWake::Schedule`]), whose engine wakes the waker at once and means the delay.
fn pause(d: Duration) {
    let until = Instant::now().checked_add(d).unwrap_or_else(Instant::now);
    loop {
        let left = until.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return;
        }
        std::thread::park_timeout(left);
    }
}

/// The files of the log beside the database at `path`, its two segments' (decision 45): `-wal`,
/// then `-wal2`.
pub(crate) fn log_paths(path: &Path) -> [PathBuf; 2] {
    ["-wal", "-wal2"].map(|suffix| {
        let mut file = path.as_os_str().to_owned();
        file.push(suffix);
        PathBuf::from(file)
    })
}

/// The file a restore makes of the database at `path` until it ends (docs/design/backup.md, "A failed
/// restore leaves no database"): a name no open takes ([`Unrestored`]).
pub(crate) fn restoring_path(path: &Path) -> PathBuf {
    let mut file = path.as_os_str().to_owned();
    file.push(RESTORING);
    PathBuf::from(file)
}

const RESTORING: &str = ".restoring";

/// A file of a restore that hasn't ended, or ended midway: no database.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error(
    "{} is what a restore that hasn't ended has made, no database: one ended midway (killed, or its machine stopped) is restored again once that file and its log's are removed",
    .0.display()
)]
pub struct Unrestored(pub PathBuf);

/// Refuses the file of a restore that hasn't ended, and the path it restores to while nothing is
/// there: a database made new at it would be in the restore's way.
fn ensure_restored(path: &Path) -> anyhow::Result<()> {
    let restoring = path
        .file_name()
        .is_some_and(|name| name.as_encoded_bytes().ends_with(RESTORING.as_bytes()));
    if restoring {
        return Err(Unrestored(path.to_path_buf()).into());
    }
    let making = restoring_path(path);
    if making.exists() && !path.exists() {
        return Err(Unrestored(making).into());
    }
    Ok(())
}

/// The file of one segment of the log beside the database at `path` (decision 45): `-wal` or
/// `-wal2`.
fn segment_path(path: &Path, segment: SegmentId) -> String {
    let [first, second] = log_paths(path);
    let file = match segment {
        SegmentId::First => first,
        SegmentId::Second => second,
    };
    file.display().to_string()
}

/// Makes `path`, if it doesn't exist yet, an empty file that a copy-on-write file system writes in
/// place (btrfs's no-copy-on-write flag, which takes only while a file is empty; docs/design/store.md,
/// decision 12). Turso checksums each page, so btrfs's own data checksums, which the flag turns off,
/// aren't missed. Best effort: a file that exists keeps its way, and a file system without the flag
/// declines it.
#[cfg(target_os = "linux")]
fn in_place(path: &Path) {
    use rustix::fs::{IFlags, ioctl_getflags, ioctl_setflags};
    let Ok(file) = std::fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .open(path)
    else {
        return;
    };
    if let Ok(flags) = ioctl_getflags(&file) {
        let _ = ioctl_setflags(&file, flags | IFlags::NOCOW);
    }
}

#[cfg(not(target_os = "linux"))]
fn in_place(_path: &Path) {}

/// A connection on a Turso database, with the statements it prepared kept.
pub(crate) type Pages = Vec<(u32, Vec<u8>)>;

/// Page images by page number that a preparation reads in place of the committed ones
/// (`Db::prepare_traced`): the engine's `ReadOverlay`.
#[cfg(test)]
pub(crate) type ReadOverlay = std::collections::HashMap<u32, Arc<[u8]>>;

/// What a traced preparation read (`Db::prepare_traced`): page 1 as it stood at the session's base.
#[cfg(test)]
pub(crate) struct Traced {
    pub(crate) page_one: Vec<u8>,
}

type SchemaTreeOrder = (
    u64,
    i64,
    Arc<amphora_engine::types::IndexInfo>,
    amphora_engine::storage::versioned::cursor::KeyOrder,
);

/// SQL dialect owned by a Raft-replicated `Versioned` [`crate::replication::Machine`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub(crate) enum MachineDialect {
    #[default]
    Sqlite,
    Postgres,
}

impl MachineDialect {
    fn build_engine_dialect(self) -> (Arc<dyn Dialect>, Option<Arc<ReplicatedPostgresDialect>>) {
        match self {
            Self::Sqlite => (Arc::new(SqliteDialect), None),
            Self::Postgres => {
                let pg = Arc::new(ReplicatedPostgresDialect::new());
                let dyn_dialect: Arc<dyn Dialect> = pg.clone();
                (dyn_dialect, Some(pg))
            }
        }
    }
}

fn is_internal_amphora_table(name: &str) -> bool {
    const PREFIX: &str = "__amphora_";
    name.get(..PREFIX.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(PREFIX))
}

/// Widens non-PK `INTEGER` columns on internal `__amphora_*` tables to `BIGINT` so `direct.rs`
/// under PostgreSQL dialect treats 64-bit timestamps/indices as `int8` instead of `int4`, while
/// keeping `INTEGER PRIMARY KEY` intact as SQLite's exact rowid alias.
fn widen_internal_table_body(
    body: &amphora_engine_parser::ast::CreateTableBody,
) -> amphora_engine_parser::ast::CreateTableBody {
    let mut cloned = body.clone();
    if let amphora_engine_parser::ast::CreateTableBody::ColumnsAndConstraints {
        columns,
        constraints: _,
        options: _,
    } = &mut cloned
    {
        for col in columns {
            let is_col_pk = col.constraints.iter().any(|c| {
                matches!(
                    c.constraint,
                    amphora_engine_parser::ast::ColumnConstraint::PrimaryKey { .. }
                )
            });
            if !is_col_pk
                && let Some(ty) = col.col_type.as_mut()
                && ty.name.eq_ignore_ascii_case("INTEGER")
            {
                ty.name = "BIGINT".to_string();
            }
        }
    }
    cloned
}

/// PostgreSQL 19 [`Dialect`] adapter for a Raft-replicated `Versioned` `Machine`:
/// - keeps Amphora's internal `__amphora_*` Raft metadata tables out of `pg_class` / `pg_attribute`
///   with zero `pg_next_oid` consumption (`SqliteDialect` storage SQL);
/// - gives hidden rowids from this node's own [`RowidShare`], past both the table's largest and a
///   per-table atomic counter (no global lock across B-tree seeks, pruned on DDL/snapshot install),
///   so rows two nodes insert at once, or a promoted follower inserts, never share one;
/// - serializes `pg_next_oid` raises against `CREATE TABLE` OID allocation so concurrent DDL can
///   never have its allocated OID overwritten by a stale `sync_pg_dialect(false)`.
struct ReplicatedPostgresDialect {
    inner: PostgresDialect,
    rowids: std::sync::Mutex<Rowids>,
    oid_mu: std::sync::Mutex<()>,
}

/// What [`Dialect::next_rowid`] numbers rows by: this node's share, and the last rowid it gave in
/// each table, by root page.
struct Rowids {
    share: RowidShare,
    given: std::collections::HashMap<i64, Arc<std::sync::atomic::AtomicI64>>,
}

/// The hidden rowids one node gives: those whose remainder by `members` is `place`, the node's rank
/// among the members of the configuration its replica applied. The members of one configuration so
/// never give the same rowid, whatever their IDs. Nor do two configurations: the change between them
/// is an entry no write prepared before it is rebased past (`readsets::Wrote::Opaque`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct RowidShare {
    place: u32,
    members: std::num::NonZeroU32,
}

impl RowidShare {
    /// Every rowid: what a database no configuration shares numbers its rows by, and a node its
    /// configuration doesn't name, whose writes the group refuses.
    const WHOLE: Self = Self {
        place: 0,
        members: std::num::NonZeroU32::MIN,
    };

    pub(crate) fn of(node: u64, configuration: &hyper_raft::proto::ConfState) -> Self {
        let members: std::collections::BTreeSet<u64> = [
            &configuration.voters,
            &configuration.learners,
            &configuration.voters_outgoing,
            &configuration.learners_next,
        ]
        .into_iter()
        .flatten()
        .copied()
        .collect();
        let place = members
            .iter()
            .position(|member| *member == node)
            .and_then(|place| u32::try_from(place).ok());
        let count = u32::try_from(members.len())
            .ok()
            .and_then(std::num::NonZeroU32::new);
        match (place, count) {
            (Some(place), Some(members)) => Self { place, members },
            _ => Self::WHOLE,
        }
    }

    /// The share's first rowid past `last`; `None` past the largest rowid there is.
    fn after(self, last: i64) -> Option<i64> {
        let members = i64::from(self.members.get());
        let next = last.checked_add(1)?;
        let ahead = i64::from(self.place)
            .checked_sub(next.checked_rem_euclid(members)?)?
            .checked_rem_euclid(members)?;
        next.checked_add(ahead)
    }
}

impl ReplicatedPostgresDialect {
    fn new() -> Self {
        Self {
            inner: PostgresDialect::new(),
            rowids: std::sync::Mutex::new(Rowids {
                share: RowidShare::WHOLE,
                given: std::collections::HashMap::new(),
            }),
            oid_mu: std::sync::Mutex::new(()),
        }
    }

    /// Raises `pg_next_oid` monotonically to at least `stored` without overwriting a concurrent
    /// `allocate_oid` call.
    fn raise_next_oid(&self, stored: u32) {
        if stored == 0 {
            return;
        }
        let Ok(_guard) = self.oid_mu.lock() else {
            return;
        };
        let current = self.inner.current_next_oid();
        if stored > current {
            self.inner.load_next_oid(stored);
        }
    }

    /// Sets `pg_next_oid` to `stored` atomically against concurrent DDL (used after snapshot
    /// `install()`).
    fn set_exact_next_oid(&self, stored: u32) {
        let Ok(_guard) = self.oid_mu.lock() else {
            return;
        };
        self.inner.load_next_oid(stored);
    }

    /// Evicts cached per-table rowid counters for dropped/replaced tables so `rowids` stays bounded
    /// by the live schema (`CLAUDE.md §2`).
    fn prune_rowids(&self, live_roots: &std::collections::HashSet<i64>) {
        if let Ok(mut rowids) = self.rowids.lock() {
            rowids.given.retain(|root, _| live_roots.contains(root));
        }
    }

    fn share_rowids(&self, share: RowidShare) {
        if let Ok(mut rowids) = self.rowids.lock() {
            rowids.share = share;
        }
    }
}

impl Dialect for ReplicatedPostgresDialect {
    fn name(&self) -> &'static str {
        self.inner.name()
    }

    fn parse(
        &self,
        sql: &str,
    ) -> amphora_engine::Result<(Option<amphora_engine_parser::ast::Cmd>, usize)> {
        self.inner.parse(sql)
    }

    fn parse_table_sql(
        &self,
        sql: &str,
        root_page: i64,
    ) -> amphora_engine::Result<amphora_engine::schema::BTreeTable> {
        self.inner.parse_table_sql(sql, root_page)
    }

    fn parse_table_sql_ast(
        &self,
        sql: &str,
    ) -> amphora_engine::Result<amphora_engine_parser::ast::Stmt> {
        self.inner.parse_table_sql_ast(sql)
    }

    fn table_sql_for_replay(&self, sql: &str) -> amphora_engine::Result<String> {
        self.inner.table_sql_for_replay(sql)
    }

    fn format_table_sql(
        &self,
        input: &str,
        tbl_name: &amphora_engine_parser::ast::QualifiedName,
        body: &amphora_engine_parser::ast::CreateTableBody,
    ) -> amphora_engine::Result<String> {
        if is_internal_amphora_table(tbl_name.name.as_str()) {
            let widened = widen_internal_table_body(body);
            return SqliteDialect.format_table_sql(input, tbl_name, &widened);
        }
        self.inner.format_table_sql(input, tbl_name, body)
    }

    fn format_created_table_sql(
        &self,
        conn: &Arc<Connection>,
        input: &str,
        tbl_name: &amphora_engine_parser::ast::QualifiedName,
        body: &amphora_engine_parser::ast::CreateTableBody,
    ) -> amphora_engine::Result<String> {
        if is_internal_amphora_table(tbl_name.name.as_str()) {
            let widened = widen_internal_table_body(body);
            return SqliteDialect.format_created_table_sql(conn, input, tbl_name, &widened);
        }
        let _guard = self.oid_mu.lock().map_err(|_| {
            LimboError::InternalError("replicated postgres OID lock was poisoned".to_owned())
        })?;
        self.inner
            .format_created_table_sql(conn, input, tbl_name, body)
    }

    fn next_rowid(
        &self,
        root_page: i64,
        largest: &mut dyn FnMut() -> amphora_engine::Result<Option<i64>>,
    ) -> amphora_engine::Result<Option<i64>> {
        let (share, counter) = {
            let mut rowids = self.rowids.lock().map_err(|_| {
                LimboError::InternalError(
                    "replicated postgres rowid table lock was poisoned".to_owned(),
                )
            })?;
            let share = rowids.share;
            let counter = rowids
                .given
                .entry(root_page)
                .or_insert_with(|| Arc::new(std::sync::atomic::AtomicI64::new(0)));
            (share, Arc::clone(counter))
        };
        let on_disk = largest()?.unwrap_or(0);
        let mut cur = counter.load(Ordering::Acquire);
        loop {
            let next = share
                .after(cur.max(on_disk))
                .ok_or(LimboError::DatabaseFull)?;
            match counter.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
                Ok(_) => return Ok(Some(next)),
                Err(observed) => cur = observed,
            }
        }
    }

    fn allocates_own_rowids(&self) -> bool {
        self.inner.allocates_own_rowids()
    }

    fn format_rewritten_table_sql(
        &self,
        stored_sql: &str,
        stmt: &amphora_engine_parser::ast::Stmt,
    ) -> amphora_engine::Result<String> {
        self.inner.format_rewritten_table_sql(stored_sql, stmt)
    }

    fn format_altered_table_sql(&self, canonical: String) -> amphora_engine::Result<String> {
        self.inner.format_altered_table_sql(canonical)
    }

    fn register_catalog(
        &self,
        schema: &mut amphora_engine::schema::Schema,
        enable_custom_types: bool,
    ) -> amphora_engine::Result<()> {
        self.inner.register_catalog(schema, enable_custom_types)
    }

    fn load_next_oid(&self, stored: u32) {
        self.set_exact_next_oid(stored);
    }

    fn current_next_oid(&self) -> u32 {
        self.inner.current_next_oid()
    }

    fn next_oid_after(&self, stored_sql: &str) -> amphora_engine::Result<Option<u32>> {
        self.inner.next_oid_after(stored_sql)
    }

    fn register_native_extensions(&self, options: OpenOptions) -> OpenOptions {
        self.inner.register_native_extensions(options)
    }

    fn resolve_function(
        &self,
        name: &str,
        arg_count: usize,
    ) -> amphora_engine::Result<Option<amphora_engine::Func>> {
        self.inner.resolve_function(name, arg_count)
    }

    fn exec_scalar_function(
        &self,
        conn: &Connection,
        name: &str,
        args: &[Value],
    ) -> amphora_engine::Result<Value> {
        self.inner.exec_scalar_function(conn, name, args)
    }

    fn requires_custom_types(&self) -> bool {
        self.inner.requires_custom_types()
    }

    fn qualified_column_uses_nearest_table_only(&self) -> bool {
        self.inner.qualified_column_uses_nearest_table_only()
    }

    fn new_table_pk_layout(&self, tbl_name: &str) -> amphora_engine::schema::PrimaryKeyLayout {
        if is_internal_amphora_table(tbl_name) {
            return amphora_engine::schema::PrimaryKeyLayout::Sqlite;
        }
        self.inner.new_table_pk_layout(tbl_name)
    }
}

pub struct Db {
    io: Arc<dyn IO>,
    db: Arc<Database>,
    conn: Arc<Connection>,
    path: PathBuf,
    statements: cache::Cache,
    // After the engine's handles, so dropped after them: the lease and its guards outlive them.
    owner: Option<crate::database::Owned>,
    // Shared by this owner's readers: a failed rollback may never be reused as clean state.
    fenced: Arc<AtomicBool>,
    /// The frames of log a restart keeps the log's file for ([`Db::keep_log`]).
    log_kept: u64,
    /// What a backup asks of this database's writer ([`Db::back_up`]); readers have none.
    backup: Option<Arc<crate::backup::Hooks>>,
    /// The one cross-group lock step in this writer transaction, cleared on commit or rollback.
    lock: Option<crate::xgroup::TxnId>,
    /// True while this connection is inside a wait-free MVCC `ReadOnlySnap` closure.
    in_read_only_snap: bool,
    /// Shared replicated PostgreSQL dialect handle when opened with [`MachineDialect::Postgres`].
    pg_dialect: Option<Arc<ReplicatedPostgresDialect>>,
}

/// What a reader's opener and the flusher keep of their database: the engine's handles, then the
/// owner lease and its guards, which drop after them.
struct EngineHandles {
    io: Arc<dyn IO>,
    db: Arc<Database>,
    owner: Option<crate::database::Owned>,
}

pub(crate) struct Deadline {
    connection: Arc<Connection>,
}
impl Drop for Deadline {
    fn drop(&mut self) {
        self.connection.set_progress_handler(0, None);
    }
}

/// SQLite's log format (sqlite.org/fileformat2.html, "The WAL File Format"): a 32-byte header, then
/// frames of a 24-byte header and a page.
const LOG_HEADER_BYTES: u64 = 32;
const FRAME_HEADER_BYTES: u64 = 24;

/// The frames of log a restart keeps the file for unless told otherwise (docs/design/store.md,
/// decision 31): twice the store's default bound (`Config::log_frames`, decision 4), the most a log
/// takes between restarts.
fn log_kept() -> u64 {
    Config::default().log_frames.saturating_mul(2)
}

/// The bytes of a log's file holding `frames` frames of `page_bytes`-byte pages (sqlite.org's WAL
/// format: a 32-byte header, then frames of a 24-byte header and a page): None past the largest
/// file.
fn log_room(frames: u64, page_bytes: u64) -> Option<u64> {
    page_bytes
        .checked_add(FRAME_HEADER_BYTES)
        .and_then(|frame| frame.checked_mul(frames))
        .and_then(|bytes| bytes.checked_add(LOG_HEADER_BYTES))
}

/// Copy-on-write read-only [`VersionedDisk`] backed by a real source directory.
///
/// Opens source files strictly read-only (`std::fs::File::open`) and absorbs any open-time
/// recovery/trim writes into a bounded in-memory overlay whose byte budget is shared
/// across the root directory and all opened subdirectories.
struct ReadOnlyOverlayDisk {
    dir: PathBuf,
    lanes: usize,
    budget: usize,
    held_bytes: Arc<std::sync::atomic::AtomicUsize>,
    overlay: std::sync::Mutex<ReadOnlyOverlayState>,
}

#[derive(Default)]
struct ReadOnlyOverlayState {
    files: std::collections::HashMap<String, Option<Vec<u8>>>,
    subdirs: std::collections::HashMap<String, Option<Arc<ReadOnlyOverlayDisk>>>,
    created_dirs: std::collections::HashSet<String>,
}

impl Drop for ReadOnlyOverlayDisk {
    fn drop(&mut self) {
        if let Ok(mut state) = self.overlay.lock() {
            let mut released = 0usize;
            for (_, entry) in state.files.drain() {
                if let Some(bytes) = entry {
                    released = released.saturating_add(bytes.len());
                }
            }
            if released > 0 {
                self.account_shrink(released);
            }
        }
    }
}

impl ReadOnlyOverlayDisk {
    fn open_dir(dir: PathBuf, min_lanes: usize, budget: usize) -> amphora_engine::Result<Self> {
        Self::open_dir_with_shared(
            dir,
            min_lanes,
            budget,
            Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        )
    }

    fn open_dir_with_shared(
        dir: PathBuf,
        min_lanes: usize,
        budget: usize,
        held_bytes: Arc<std::sync::atomic::AtomicUsize>,
    ) -> amphora_engine::Result<Self> {
        let mut lanes = min_lanes.max(1);
        match std::fs::read_dir(&dir) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry.map_err(|e| Self::io_err("read_dir", e))?;
                    if let Some(lane) = entry.file_name().to_str().and_then(Self::parse_redo_lane) {
                        let next = lane.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
                        lanes = lanes.max(next);
                    }
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(Self::io_err("read_dir", err)),
        }
        Ok(Self {
            dir,
            lanes,
            budget,
            held_bytes,
            overlay: std::sync::Mutex::new(ReadOnlyOverlayState::default()),
        })
    }

    fn parse_redo_lane(name: &str) -> Option<usize> {
        let rest = name.strip_prefix("redo-")?;
        let (lane, turn) = rest.split_once('-')?;
        if turn == "0" || turn == "1" {
            lane.parse().ok()
        } else {
            None
        }
    }

    fn validate_name(name: &str) -> amphora_engine::Result<()> {
        if name.is_empty()
            || name == "."
            || name == ".."
            || name.contains('/')
            || name.contains('\\')
            || name.contains('\0')
        {
            return Err(LimboError::InvalidArgument(format!(
                "readonly overlay disk: invalid entry name {name:?}"
            )));
        }
        Ok(())
    }

    fn file_name(file: VersionedFile) -> String {
        match file {
            VersionedFile::Data => "data".to_owned(),
            VersionedFile::Journal => "journal".to_owned(),
            VersionedFile::JournalNext => "journal-next".to_owned(),
            VersionedFile::Spill => "spill".to_owned(),
            VersionedFile::Redo { lane, turn } => format!("redo-{lane}-{turn}"),
        }
    }

    fn io_err(op: &'static str, err: std::io::Error) -> LimboError {
        LimboError::CompletionError(CompletionError::IOError(err.kind(), op))
    }

    fn lock_overlay(
        &self,
    ) -> amphora_engine::Result<std::sync::MutexGuard<'_, ReadOnlyOverlayState>> {
        self.overlay
            .lock()
            .map_err(|_| LimboError::InternalError("readonly overlay lock poisoned".into()))
    }

    fn account_growth(&self, add: usize) -> amphora_engine::Result<()> {
        if add == 0 {
            return Ok(());
        }
        let mut cur = self.held_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.checked_add(add).ok_or(LimboError::IntegerOverflow)?;
            if next > self.budget {
                return Err(LimboError::OutOfMemory);
            }
            match self.held_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn account_shrink(&self, sub: usize) {
        if sub == 0 {
            return;
        }
        let mut cur = self.held_bytes.load(Ordering::Acquire);
        loop {
            let next = cur.saturating_sub(sub);
            match self.held_bytes.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return,
                Err(actual) => cur = actual,
            }
        }
    }

    fn ensure_cow<'a>(
        &self,
        state: &'a mut ReadOnlyOverlayState,
        name: &str,
    ) -> amphora_engine::Result<&'a mut Vec<u8>> {
        if !state.files.contains_key(name) {
            let path = self.dir.join(name);
            let initial = match std::fs::metadata(&path) {
                Ok(meta) => {
                    let meta_len =
                        usize::try_from(meta.len()).map_err(|_| LimboError::OutOfMemory)?;
                    self.account_growth(meta_len)?;
                    match std::fs::read(&path) {
                        Ok(bytes) => {
                            if bytes.len() > meta_len {
                                if let Err(err) =
                                    self.account_growth(bytes.len().saturating_sub(meta_len))
                                {
                                    self.account_shrink(meta_len);
                                    return Err(err);
                                }
                            } else if bytes.len() < meta_len {
                                self.account_shrink(meta_len.saturating_sub(bytes.len()));
                            }
                            bytes
                        }
                        Err(err) => {
                            self.account_shrink(meta_len);
                            if err.kind() == std::io::ErrorKind::NotFound {
                                Vec::new()
                            } else {
                                return Err(Self::io_err("read", err));
                            }
                        }
                    }
                }
                Err(err) if err.kind() == std::io::ErrorKind::NotFound => Vec::new(),
                Err(err) => return Err(Self::io_err("metadata", err)),
            };
            state.files.insert(name.to_owned(), Some(initial));
        }
        let slot = state
            .files
            .entry(name.to_owned())
            .or_insert_with(|| Some(Vec::new()));
        Ok(slot.get_or_insert_with(Vec::new))
    }
}

impl VersionedDisk for ReadOnlyOverlayDisk {
    fn lanes(&self) -> usize {
        self.lanes
    }

    fn read_at(
        &self,
        file: VersionedFile,
        offset: u64,
        buf: &mut [u8],
    ) -> amphora_engine::Result<usize> {
        use std::io::{Read, Seek, SeekFrom};
        let name = Self::file_name(file);
        {
            let state = self.lock_overlay()?;
            if let Some(entry) = state.files.get(&name) {
                let Some(bytes) = entry.as_ref() else {
                    return Ok(0);
                };
                let start = match usize::try_from(offset) {
                    Ok(pos) if pos < bytes.len() => pos,
                    _ => return Ok(0),
                };
                let avail = bytes.len().saturating_sub(start);
                let n = buf.len().min(avail);
                let end = start.checked_add(n).ok_or(LimboError::IntegerOverflow)?;
                let src = bytes.get(start..end).ok_or(LimboError::IntegerOverflow)?;
                let dst = buf.get_mut(..n).ok_or(LimboError::IntegerOverflow)?;
                dst.copy_from_slice(src);
                return Ok(n);
            }
        }
        let mut handle = match std::fs::File::open(self.dir.join(&name)) {
            Ok(f) => f,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(0),
            Err(err) => return Err(Self::io_err("open", err)),
        };
        handle
            .seek(SeekFrom::Start(offset))
            .map_err(|e| Self::io_err("seek", e))?;
        let mut done = 0usize;
        while done < buf.len() {
            let rem = buf.get_mut(done..).ok_or(LimboError::IntegerOverflow)?;
            match handle.read(rem) {
                Ok(0) => break,
                Ok(n) => {
                    done = done.checked_add(n).ok_or(LimboError::IntegerOverflow)?;
                }
                Err(err) if err.kind() == std::io::ErrorKind::Interrupted => continue,
                Err(err) => return Err(Self::io_err("read", err)),
            }
        }
        Ok(done)
    }

    fn write_at(
        &self,
        file: VersionedFile,
        offset: u64,
        data: &[u8],
    ) -> amphora_engine::Result<()> {
        let name = Self::file_name(file);
        let start = usize::try_from(offset).map_err(|_| LimboError::IntegerOverflow)?;
        let end = start
            .checked_add(data.len())
            .ok_or(LimboError::IntegerOverflow)?;
        let mut state = self.lock_overlay()?;
        let prev_len = self.ensure_cow(&mut state, &name)?.len();
        if end > prev_len {
            let grow = end.saturating_sub(prev_len);
            self.account_growth(grow)?;
        }
        let buf = self.ensure_cow(&mut state, &name)?;
        if end > buf.len() {
            let grow = end.saturating_sub(buf.len());
            if buf.try_reserve(grow).is_err() {
                self.account_shrink(end.saturating_sub(prev_len));
                return Err(LimboError::OutOfMemory);
            }
            buf.resize(end, 0);
        }
        let dst = buf.get_mut(start..end).ok_or(LimboError::IntegerOverflow)?;
        dst.copy_from_slice(data);
        Ok(())
    }

    fn sync(&self, _file: VersionedFile) -> amphora_engine::Result<()> {
        Ok(())
    }

    fn len(&self, file: VersionedFile) -> amphora_engine::Result<u64> {
        let name = Self::file_name(file);
        {
            let state = self.lock_overlay()?;
            if let Some(entry) = state.files.get(&name) {
                return match entry.as_ref() {
                    Some(bytes) => {
                        u64::try_from(bytes.len()).map_err(|_| LimboError::IntegerOverflow)
                    }
                    None => Ok(0),
                };
            }
        }
        match std::fs::metadata(self.dir.join(&name)) {
            Ok(meta) => Ok(meta.len()),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(0),
            Err(err) => Err(Self::io_err("metadata", err)),
        }
    }

    fn truncate(&self, file: VersionedFile, len: u64) -> amphora_engine::Result<()> {
        let name = Self::file_name(file);
        let target = usize::try_from(len).map_err(|_| LimboError::IntegerOverflow)?;
        let mut state = self.lock_overlay()?;
        if target == 0 {
            if let Some(Some(prev)) = state.files.insert(name, Some(Vec::new())) {
                self.account_shrink(prev.len());
            }
            return Ok(());
        }
        let prev_len = self.ensure_cow(&mut state, &name)?.len();
        if target > prev_len {
            self.account_growth(target.saturating_sub(prev_len))?;
        } else {
            self.account_shrink(prev_len.saturating_sub(target));
        }
        let buf = self.ensure_cow(&mut state, &name)?;
        if target > buf.len() {
            let grow = target.saturating_sub(buf.len());
            if buf.try_reserve(grow).is_err() {
                self.account_shrink(target.saturating_sub(prev_len));
                return Err(LimboError::OutOfMemory);
            }
        }
        buf.resize(target, 0);
        Ok(())
    }

    fn preallocate(&self, _file: VersionedFile, _min_end: u64) -> amphora_engine::Result<()> {
        Ok(())
    }

    fn preallocate_materialized(
        &self,
        _file: VersionedFile,
        _target_len: u64,
    ) -> amphora_engine::Result<()> {
        Ok(())
    }

    fn create_dir(&self, name: &str) -> amphora_engine::Result<()> {
        Self::validate_name(name)?;
        let mut state = self.lock_overlay()?;
        if matches!(state.subdirs.get(name), Some(None)) {
            state.subdirs.remove(name);
        }
        state.created_dirs.insert(name.to_owned());
        Ok(())
    }

    fn open_subdir(
        &self,
        name: &str,
        lanes: usize,
    ) -> amphora_engine::Result<Arc<dyn VersionedDisk>> {
        Self::validate_name(name)?;
        let mut state = self.lock_overlay()?;
        if let Some(slot) = state.subdirs.get(name) {
            return match slot {
                Some(sub) => Ok(Arc::clone(sub) as Arc<dyn VersionedDisk>),
                None => Err(Self::io_err(
                    "open_subdir",
                    std::io::Error::from(std::io::ErrorKind::NotFound),
                )),
            };
        }
        let sub_path = self.dir.join(name);
        let exists_on_disk = sub_path.is_dir();
        if !exists_on_disk && !state.created_dirs.contains(name) {
            return Err(Self::io_err(
                "open_subdir",
                std::io::Error::from(std::io::ErrorKind::NotFound),
            ));
        }
        let sub = Arc::new(Self::open_dir_with_shared(
            sub_path,
            lanes,
            self.budget,
            Arc::clone(&self.held_bytes),
        )?);
        state
            .subdirs
            .insert(name.to_owned(), Some(Arc::clone(&sub)));
        Ok(sub as Arc<dyn VersionedDisk>)
    }

    fn write_file(&self, name: &str, data: &[u8]) -> amphora_engine::Result<()> {
        Self::validate_name(name)?;
        let mut state = self.lock_overlay()?;
        let prev = state
            .files
            .get(name)
            .and_then(|v| v.as_ref())
            .map_or(0, Vec::len);
        let grew = data.len().saturating_sub(prev);
        if grew > 0 {
            self.account_growth(grew)?;
        }
        let mut copy = Vec::new();
        if copy.try_reserve_exact(data.len()).is_err() {
            if grew > 0 {
                self.account_shrink(grew);
            }
            return Err(LimboError::OutOfMemory);
        }
        copy.extend_from_slice(data);
        if prev > data.len() {
            self.account_shrink(prev.saturating_sub(data.len()));
        }
        state.files.insert(name.to_owned(), Some(copy));
        Ok(())
    }

    fn read_file(&self, name: &str) -> amphora_engine::Result<Option<Vec<u8>>> {
        Self::validate_name(name)?;
        {
            let state = self.lock_overlay()?;
            if let Some(entry) = state.files.get(name) {
                return Ok(entry.clone());
            }
        }
        match std::fs::read(self.dir.join(name)) {
            Ok(bytes) => Ok(Some(bytes)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => Ok(None),
            Err(err) => Err(Self::io_err("read_file", err)),
        }
    }

    fn sync_file(&self, name: &str) -> amphora_engine::Result<()> {
        Self::validate_name(name)
    }

    fn rename_file(&self, from: &str, to: &str) -> amphora_engine::Result<()> {
        Self::validate_name(from)?;
        Self::validate_name(to)?;
        let bytes = self.read_file(from)?.ok_or_else(|| {
            Self::io_err(
                "rename_file",
                std::io::Error::from(std::io::ErrorKind::NotFound),
            )
        })?;
        self.write_file(to, &bytes)?;
        self.remove_file(from)
    }

    fn remove_file(&self, name: &str) -> amphora_engine::Result<()> {
        Self::validate_name(name)?;
        let mut state = self.lock_overlay()?;
        if let Some(Some(prev)) = state.files.insert(name.to_owned(), None) {
            self.account_shrink(prev.len());
        }
        Ok(())
    }

    fn remove_dir_all(&self, name: &str) -> amphora_engine::Result<()> {
        Self::validate_name(name)?;
        let mut state = self.lock_overlay()?;
        state.created_dirs.remove(name);
        state.subdirs.insert(name.to_owned(), None);
        Ok(())
    }

    fn list_entries(&self) -> amphora_engine::Result<Vec<String>> {
        let mut names = std::collections::BTreeSet::new();
        match std::fs::read_dir(&self.dir) {
            Ok(entries) => {
                for entry in entries {
                    let entry = entry.map_err(|e| Self::io_err("list_entries", e))?;
                    if let Some(s) = entry.file_name().to_str() {
                        names.insert(s.to_owned());
                    }
                }
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(err) => return Err(Self::io_err("list_entries", err)),
        }
        let state = self.lock_overlay()?;
        for k in &state.created_dirs {
            names.insert(k.clone());
        }
        for (k, v) in &state.files {
            if v.is_some() {
                names.insert(k.clone());
            } else {
                names.remove(k);
            }
        }
        for (k, v) in &state.subdirs {
            if v.is_some() {
                names.insert(k.clone());
            } else {
                names.remove(k);
            }
        }
        Ok(names.into_iter().collect())
    }

    fn sync_dir(&self) -> amphora_engine::Result<()> {
        Ok(())
    }
}

/// In-memory [`IO`] shim that binds [`Database::do_open`] directly to an existing staged
/// [`VersionedStorage`] without opening any host files, touching the process registry, or
/// allocating a second storage instance.
struct StagedStorageIo {
    inner: MemoryIO,
    storage: Arc<VersionedStorage>,
}

impl amphora_engine::io::Clock for StagedStorageIo {
    fn current_time_monotonic(&self) -> amphora_engine::io::clock::MonotonicInstant {
        self.inner.current_time_monotonic()
    }

    fn current_time_wall_clock(&self) -> amphora_engine::io::clock::WallClockInstant {
        self.inner.current_time_wall_clock()
    }
}

impl IO for StagedStorageIo {
    fn open_file(
        &self,
        path: &str,
        flags: OpenFlags,
        direct: bool,
    ) -> amphora_engine::Result<Arc<dyn amphora_engine::io::File>> {
        self.inner
            .open_file(path, flags | OpenFlags::Create, direct)
    }

    fn remove_file(&self, path: &str) -> amphora_engine::Result<()> {
        self.inner.remove_file(path)
    }

    fn is_memory(&self) -> bool {
        true
    }

    fn page_read_backend(&self) -> Option<&'static str> {
        self.inner.page_read_backend()
    }

    fn versioned_kept(&self, _path: &str) -> bool {
        true
    }

    fn versioned_beside(
        &self,
        _path: &str,
        _make: &mut dyn FnMut() -> amphora_engine::Result<Arc<VersionedStorage>>,
    ) -> amphora_engine::Result<Option<Arc<VersionedStorage>>> {
        Ok(Some(Arc::clone(&self.storage)))
    }
}

impl Db {
    /// Read-only source inspection on `Versioned` storage without creating or modifying any files
    /// in the source directory (all open-time recovery/trim writes stay in a bounded in-memory
    /// copy-on-write overlay).
    pub(crate) fn open_versioned_readonly(path: &Path) -> anyhow::Result<Self> {
        ensure_restored(path)?;
        let name = path
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("the database path is not UTF-8"))?;
        let mut vdir_os = path.as_os_str().to_os_string();
        vdir_os.push("-versioned");
        let vdir = PathBuf::from(vdir_os);
        let budget = crate::memory::process()
            .image_room()
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        let overlay = Arc::new(ReadOnlyOverlayDisk::open_dir(vdir, 1, budget).map_err(fail)?);
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let opts = OpenOptions::new(Arc::new(SqliteDialect))
            .flags(OpenFlags::ReadOnly)
            .db_opts(
                DatabaseOpts::new()
                    .with_without_rowid(true)
                    .with_views(true),
            )
            .with_versioned_disk(overlay)
            .with_memory(Arc::new(crate::memory::StorageMemory(
                crate::memory::process(),
            )));
        let db = Database::do_open(Arc::clone(&io), name, opts).map_err(fail)?;
        let conn = connect_versioned(&db).map_err(fail)?;
        conn.set_statement_journals(false);
        conn.set_query_only(true);
        Ok(Self {
            io,
            db,
            conn,
            path: path.to_path_buf(),
            statements: cache::Cache::default(),
            owner: None,
            fenced: Arc::new(AtomicBool::new(false)),
            log_kept: log_kept(),
            backup: None,
            lock: None,
            in_read_only_snap: false,
            pg_dialect: None,
        })
    }

    /// Opens a database directly on `Versioned` storage charged to the process's memory budget,
    /// creating parent directories as needed.
    pub fn open_versioned(path: &Path) -> anyhow::Result<Self> {
        Self::open_versioned_with_dialect(path, MachineDialect::Sqlite)
    }

    pub(crate) fn open_versioned_with_dialect(
        path: &Path,
        dialect: MachineDialect,
    ) -> anyhow::Result<Self> {
        if let Some(dir) = path.parent()
            && !dir.as_os_str().is_empty()
        {
            std::fs::create_dir_all(dir)?;
        }
        Self::open_versioned_made_with_dialect(path, dialect)
    }

    /// Opens a writable SQL handle bound directly to an unpublished disk-backed staged
    /// [`VersionedStorage`] generation (used inside `Storage::install_snapshot_validated` to
    /// validate and initialize snapshot catalogs before swapping `CURRENT`, with `O(page_size)`
    /// RAM and `1x` write amplification). Callers must drop this handle before returning from the
    /// validator so no reference to the staged storage escapes.
    pub(crate) fn open_versioned_staged_with_dialect(
        storage: Arc<VersionedStorage>,
        dialect: MachineDialect,
    ) -> anyhow::Result<Self> {
        let io: Arc<dyn IO> = Arc::new(StagedStorageIo {
            inner: MemoryIO::new(),
            storage,
        });
        let (engine_dialect, pg_dialect) = dialect.build_engine_dialect();
        let opts = OpenOptions::new(engine_dialect)
            .db_opts(
                DatabaseOpts::new()
                    .with_without_rowid(true)
                    .with_views(true),
            )
            .with_versioned_storage()
            .with_memory(Arc::new(crate::memory::StorageMemory(
                crate::memory::process(),
            )));
        let db = Database::do_open(Arc::clone(&io), ":memory:", opts).map_err(fail)?;
        let conn = connect_versioned(&db).map_err(fail)?;
        conn.set_statement_journals(false);
        conn.set_versioned_deferred_sync(true);
        let d = Self {
            io,
            db,
            conn,
            path: PathBuf::from(":staged:"),
            statements: cache::Cache::default(),
            owner: None,
            fenced: Arc::new(AtomicBool::new(false)),
            log_kept: log_kept(),
            backup: None,
            lock: None,
            in_read_only_snap: false,
            pg_dialect,
        };
        d.exec("PRAGMA foreign_keys = ON")?;
        Ok(d)
    }

    /// Opens a database directly on `Versioned` storage in an existing directory (`SyncMode::Full`
    /// by default; replicated machines explicitly opt into deferred sync via [`Db::set_deferred_sync`]).
    pub(crate) fn open_versioned_made_with_dialect(
        path: &Path,
        dialect: MachineDialect,
    ) -> anyhow::Result<Self> {
        ensure_restored(path)?;
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().map_err(fail)?);
        Self::open_versioned_any(path, io, None, false, dialect)
    }

    /// Opens a database directly on `Versioned` storage backed by a custom [`VersionedDisk`]
    /// (e.g. `Simulated` disk for power-cut testing), bypassing the process-wide registry so every
    /// reopen recovers cleanly from `disk`.
    #[cfg(test)]
    pub(crate) fn open_versioned_with_disk(
        path: &Path,
        disk: Arc<dyn VersionedDisk>,
    ) -> anyhow::Result<Self> {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        Self::open_versioned_any(path, io, Some(disk), true, MachineDialect::Sqlite)
    }

    fn open_versioned_any(
        path: &Path,
        io: Arc<dyn IO>,
        disk: Option<Arc<dyn VersionedDisk>>,
        bypass_registry: bool,
        dialect: MachineDialect,
    ) -> anyhow::Result<Self> {
        let name = path
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("the path isn't UTF-8: {}", path.display()))?;
        let (engine_dialect, pg_dialect) = dialect.build_engine_dialect();
        let mut opts = OpenOptions::new(engine_dialect)
            .db_opts(
                DatabaseOpts::new()
                    .with_without_rowid(true)
                    .with_views(true),
            )
            .with_versioned_storage()
            .with_memory(Arc::new(crate::memory::StorageMemory(
                crate::memory::process(),
            )));
        if let Some(custom_disk) = disk {
            opts = opts.with_versioned_disk(custom_disk);
        }
        let db = if bypass_registry {
            Database::do_open(Arc::clone(&io), name, opts)
                .map_err(|e| anyhow::anyhow!("opening {name}: {e}"))?
        } else {
            let until = Instant::now()
                .checked_add(LOCK_WAIT)
                .unwrap_or_else(Instant::now);
            loop {
                match Database::open(Arc::clone(&io), name, opts.clone()) {
                    Err(LimboError::LockingError(_)) if Instant::now() < until => {
                        pause(Duration::from_millis(100));
                    }
                    opened => break opened.map_err(|e| anyhow::anyhow!("opening {name}: {e}"))?,
                }
            }
        };
        let conn =
            connect_versioned(&db).map_err(|e| anyhow::anyhow!("connecting to {name}: {e}"))?;
        conn.set_statement_journals(false);
        let d = Self {
            io,
            db,
            conn,
            path: path.to_path_buf(),
            statements: cache::Cache::default(),
            owner: None,
            fenced: Arc::new(AtomicBool::new(false)),
            log_kept: log_kept(),
            backup: None,
            lock: None,
            in_read_only_snap: false,
            pg_dialect,
        };
        d.exec("PRAGMA foreign_keys = ON")?;
        Ok(d)
    }

    /// Underlying engine [`Database`] handle (shared with PG wire sessions in replicated PG 19).
    pub(crate) fn engine_database(&self) -> Arc<Database> {
        Arc::clone(&self.db)
    }

    /// Synchronizes `PostgresDialect`'s in-memory monotonic `pg_next_oid` floor from live
    /// `Versioned` `HeaderMetadata` after `apply_resolved` (`exact_oid == false`) or snapshot
    /// `install()` (`exact_oid == true`).
    pub(crate) fn sync_pg_dialect(&self, exact_oid: bool) {
        let Some(storage) = self.conn.versioned_storage() else {
            return;
        };
        let stored = storage.header_metadata().pg_next_oid;
        if let Some(pg) = &self.pg_dialect {
            if exact_oid {
                pg.set_exact_next_oid(stored);
            } else {
                pg.raise_next_oid(stored);
            }
        } else if exact_oid {
            self.db.dialect().load_next_oid(stored);
        } else if stored > 0 {
            let current = self.db.dialect().current_next_oid();
            self.db.dialect().load_next_oid(stored.max(current));
        }
    }

    /// Numbers the rows this node inserts from here on by its place in `configuration`.
    pub(crate) fn share_rowids(&self, node: u64, configuration: &hyper_raft::proto::ConfState) {
        if let Some(pg) = &self.pg_dialect {
            pg.share_rowids(RowidShare::of(node, configuration));
        }
    }

    /// Reparses `sqlite_schema` from live `Versioned` storage into the shared engine `Database`
    /// schema after `apply_resolved` DDL or snapshot `install()` so sibling connections immediately
    /// observe the new schema version, table definitions, and `pg_class` OIDs, and prunes
    /// [`ReplicatedPostgresDialect`]'s cached per-table rowid counters against live table roots.
    pub(crate) fn refresh_schema_from_versioned(&self, force: bool) -> anyhow::Result<()> {
        // Run `maybe_reparse_schema` first so `Switch::refresh_if_needed()` synchronizes any
        // `install_snapshot` generation advance (`schema_gen_stale` + `replace_schema_for_gen`)
        // before `force_reparse_schema` scans `sqlite_schema`.
        self.conn.maybe_reparse_schema().map_err(fail)?;
        if force {
            self.conn.force_reparse_schema().map_err(fail)?;
        }
        self.conn.maybe_update_schema();
        if let Some(pg) = &self.pg_dialect {
            let schema = self.conn.current_schema();
            let live_roots: std::collections::HashSet<i64> = schema
                .tables
                .values()
                .filter_map(|table| table.btree().map(|btree| btree.root_page))
                .collect();
            pg.prune_rowids(&live_roots);
        }
        Ok(())
    }

    /// Bound SQL VM work by the request's absolute deadline. The owning caller drops this guard
    /// before COMMIT/ROLLBACK cleanup, so cancellation cannot interrupt recovery of its session.
    pub(crate) fn deadline(&self, until: Instant) -> Deadline {
        self.deadline_on(until, Instant::now)
    }

    /// [`Db::deadline`] on `clock`: a replicated owner's, which its shell gives it
    /// (replication.md, "The owner's time").
    pub(crate) fn deadline_on(
        &self,
        until: Instant,
        clock: impl Fn() -> Instant + Send + Sync + 'static,
    ) -> Deadline {
        // An administrative cancellation quantum, not a throughput tuning claim. A SQL VM can
        // execute at most 1024 further instructions between deadline checks. A read the log's owner
        // ended ([`Db::end_closing_reads`]) ends at the same step, whatever it is reading: one that
        // works in memory alone looks no page up, and would hold nothing back otherwise.
        let ended = Arc::downgrade(&self.conn);
        self.conn.set_progress_handler(
            1024,
            Some(Box::new(move || {
                clock() >= until
                    || ended
                        .upgrade()
                        .is_some_and(|conn| conn.get_pager().read_ended())
            })),
        );
        Deadline {
            connection: Arc::clone(&self.conn),
        }
    }

    /// The database at `path`, made as needed, for a store's writer: a commit writes the log and
    /// doesn't flush it (the store's flusher does, [`Db::flusher`]), and no checkpoint runs in a
    /// commit (the store's checkpointer copies the log, [`Db::checkpoint`]). A checkpoint still
    /// flushes the log before it copies it and the file after. Its statements keep no statement
    /// journal: a transaction ([`Db::transaction`]) is committed whole or rolled back whole, so one
    /// that fails is never undone alone (docs/design/store.md, decision 7).
    pub fn open(path: &Path) -> anyhow::Result<Self> {
        Self::open_sharing(path, &Sharing::Off)
    }

    /// [`Db::open`], its connections reading through `sharing`'s pages.
    pub fn open_sharing(path: &Path, sharing: &Sharing) -> anyhow::Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        Self::open_made(path, sharing)
    }

    /// [`Db::open_sharing`] with the PostgreSQL SQL dialect (`PostgresDialect`), its connections
    /// reading through `sharing`'s pages.
    pub fn open_postgres_sharing(path: &Path, sharing: &Sharing) -> anyhow::Result<Self> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir)?;
        }
        Self::open_made_with_dialect(path, sharing, Arc::new(PostgresDialect::new()))
    }

    /// [`Db::open_sharing`] in a directory that exists: it makes none.
    pub(crate) fn open_made(path: &Path, sharing: &Sharing) -> anyhow::Result<Self> {
        Self::open_made_with_dialect(path, sharing, Arc::new(SqliteDialect))
    }

    fn open_made_with_dialect(
        path: &Path,
        sharing: &Sharing,
        dialect: Arc<dyn Dialect>,
    ) -> anyhow::Result<Self> {
        ensure_restored(path)?;
        in_place(path);
        let [first, _] = log_paths(path);
        in_place(&first);
        Self::open_any(
            path,
            Arc::new(PlatformIO::new().map_err(fail)?),
            sharing,
            dialect,
        )
    }

    /// [`Db::open`] on `io`: the system's files, or a simulator's disk.
    pub fn open_with(path: &Path, io: Arc<dyn IO>) -> anyhow::Result<Self> {
        Self::open_with_sharing(path, io, &Sharing::Off)
    }

    /// The file a restore makes ([`restoring_path`]), opened by that restore to replay its log.
    pub(crate) fn open_restoring(path: &Path) -> anyhow::Result<Self> {
        let io = Arc::new(PlatformIO::new().map_err(fail)?);
        Self::open_any(path, io, &Sharing::Off, Arc::new(SqliteDialect))
    }

    /// [`Db::open_with`], its connections reading through `sharing`'s pages. A pool the caller
    /// names that the database refuses is an error; the process's pool, refused (a storage that
    /// can't share), leaves each connection its own cache, and says so.
    pub fn open_with_sharing(
        path: &Path,
        io: Arc<dyn IO>,
        sharing: &Sharing,
    ) -> anyhow::Result<Self> {
        ensure_restored(path)?;
        Self::open_any(path, io, sharing, Arc::new(SqliteDialect))
    }

    fn open_any(
        path: &Path,
        io: Arc<dyn IO>,
        sharing: &Sharing,
        dialect: Arc<dyn Dialect>,
    ) -> anyhow::Result<Self> {
        let name = path
            .to_str()
            .ok_or_else(|| anyhow::anyhow!("the path isn't UTF-8: {}", path.display()))?;
        let until = Instant::now()
            .checked_add(LOCK_WAIT)
            .unwrap_or_else(Instant::now);
        let db = loop {
            match Database::open(
                io.clone(),
                name,
                OpenOptions::new(Arc::clone(&dialect))
                    .db_opts(DatabaseOpts::new().with_without_rowid(true)),
            ) {
                Err(LimboError::LockingError(_)) if Instant::now() < until => {
                    pause(Duration::from_millis(100));
                }
                opened => break opened.map_err(|e| anyhow::anyhow!("opening {name}: {e}"))?,
            }
        };
        let conn = connect(&db).map_err(|e| anyhow::anyhow!("connecting to {name}: {e}"))?;
        conn.set_statement_journals(false);
        let d = Self {
            io,
            db,
            conn,
            path: path.to_path_buf(),
            statements: cache::Cache::default(),
            owner: None,
            fenced: Arc::new(AtomicBool::new(false)),
            log_kept: log_kept(),
            backup: None,
            lock: None,
            in_read_only_snap: false,
            pg_dialect: None,
        };
        d.db.keep_wal_writes(
            d.kept_log_bytes(),
            Arc::new(crate::memory::StorageMemory(crate::memory::process())),
        );
        // On versioned storage, `PRAGMA synchronous = NORMAL` still syncs every commit inline;
        // defer durability to `Db::flusher` / `Db::settled_flusher` (which flush versioned redo
        // via `Database::flush_wal` before settling tickets) via internal deferred sync mode so
        // concurrent `FULL` readers (`Db::reader` / `Db::opener`) stay strictly linearizable with
        // zero flushes and never expose un-durable rows across a power cut.
        if d.conn.versioned_storage().is_some() {
            d.conn.set_versioned_deferred_sync(true);
        } else {
            d.exec("PRAGMA synchronous = NORMAL")?;
        }
        d.exec("PRAGMA foreign_keys = ON")?;
        d.exec("PRAGMA wal_autocheckpoint = 0")?;
        d.exec(&format!("PRAGMA cache_size = {WRITER_PAGES}"))?;
        // A commit logs its pages' changes (docs/design/store.md, decision 37).
        d.log_format(LogFormat::Mixed)?;
        match sharing {
            Sharing::Process => {
                if let Err(e) = d.share_pages_in(&process_pages()) {
                    tracing::info!(target: "amphora.store", event = "pages_unshared", error = %format!("{e:#}"), "the database's connections each keep their own pages");
                }
            }
            Sharing::Pool(pool) => d.share_pages_in(pool)?,
            Sharing::Off => {}
        }
        Ok(d)
    }

    /// Keeps `pages` of the database in this connection's memory.
    pub fn keep_pages(&self, pages: i64) -> anyhow::Result<()> {
        self.exec(&format!("PRAGMA cache_size = {pages}"))
    }

    /// This connection's page cache as `PRAGMA cache_size` states it: pages, or KiB when negative.
    #[cfg(test)]
    pub(crate) fn cache_pages(&self) -> anyhow::Result<i64> {
        let mut pages = None;
        self.query("PRAGMA cache_size", [], |row| {
            pages = Some(row.get::<i64>(0).map_err(fail)?);
            Ok(false)
        })?;
        pages.ok_or_else(|| anyhow::anyhow!("PRAGMA cache_size answered no row"))
    }

    fn open_peer(&self, pages: Option<i64>) -> anyhow::Result<Self> {
        self.ensure_unfenced()?;
        let is_versioned = self.conn.versioned_storage().is_some();
        let conn = if is_versioned {
            connect_versioned(&self.db).map_err(fail)?
        } else {
            connect(&self.db).map_err(fail)?
        };
        let peer = Self {
            io: self.io.clone(),
            db: self.db.clone(),
            conn,
            path: self.path.clone(),
            statements: cache::Cache::default(),
            owner: self.owner.clone(),
            fenced: Arc::clone(&self.fenced),
            log_kept: self.log_kept,
            backup: None,
            lock: None,
            in_read_only_snap: false,
            pg_dialect: self.pg_dialect.clone(),
        };
        if !is_versioned {
            let keep = pages.unwrap_or_else(|| reader_cache_pages(&peer.conn));
            peer.keep_pages(keep)?;
        }
        Ok(peer)
    }

    /// Underlying `Versioned` [`VersionedStorage`] if this `Db` runs on versioned storage.
    #[must_use]
    pub(crate) fn versioned_storage(&self) -> Option<Arc<VersionedStorage>> {
        self.conn.versioned_storage()
    }

    /// Clears this connection's prepared-statement cache (e.g. after schema or snapshot install).
    pub(crate) fn clear_statement_cache(&mut self) -> anyhow::Result<()> {
        self.statements.clear()?;
        Ok(())
    }

    /// Reads one raw row record `(tree, key)` at the current committed `Versioned` snapshot.
    pub(crate) fn read_versioned_row(
        &self,
        tree: u64,
        key: &[u8],
    ) -> anyhow::Result<Option<Vec<u8>>> {
        let storage = self
            .conn
            .versioned_storage()
            .ok_or_else(|| anyhow::anyhow!("versioned storage required"))?;
        let generation = storage.current_generation();
        let snap = generation.db.snapshot().map_err(fail)?;
        let mut d = Descender::new();
        let res = generation.db.get(&mut d, &snap, tree, key).map_err(fail);
        generation.db.close_snapshot(snap);
        res
    }

    /// Whether `tree` positively exists in applied `Versioned` storage as a raw lexicographical
    /// byte-ordered tree (returns `Some(false)` conservatively for unknown/unapplied trees or any
    /// tree with a custom recorded SQLite comparator).
    pub(crate) fn versioned_tree_is_byte_order(&self, tree: u64) -> Option<bool> {
        let storage = self.conn.versioned_storage()?;
        let generation = storage.current_generation();
        if generation.db.tree_root(tree).is_err() {
            return Some(false);
        }
        Some(!generation.db.has_recorded_order(tree))
    }

    /// The unique indexes among `trees` whose entries end in their row's rowid, so that two rows'
    /// entries under one key are different keys of the tree. An integer key's are the same key.
    pub(crate) fn unique_indexes(
        &self,
        trees: &std::collections::BTreeSet<u64>,
    ) -> anyhow::Result<std::collections::BTreeMap<u64, amphora_engine::types::IndexInfo>> {
        let schema = self.conn.current_schema();
        let mut unique = std::collections::BTreeMap::new();
        for index in schema.indexes.values().flatten() {
            let tree = u64::try_from(index.root_page)?;
            if index.unique
                && index.has_rowid
                && trees.contains(&tree)
                && !schema.index_is_unique_int_be8(index)
            {
                let info = amphora_engine::types::IndexInfo::new_from_index(index)
                    .map_err(|e| anyhow::anyhow!("index info allocation: {e}"))?;
                unique.insert(tree, info);
            }
        }
        Ok(unique)
    }

    #[cfg(test)]
    pub(crate) fn record_speculative_escrow(
        &self,
        spec: amphora_engine::storage::versioned::escrow_bamboo::EscrowSpec,
        resolved_record: Vec<u8>,
        eligibility: amphora_engine::storage::versioned::escrow_bamboo::EscrowEligibility,
    ) -> anyhow::Result<bool> {
        self.conn
            .record_speculative_escrow(spec, resolved_record, eligibility)
            .map_err(fail)
    }

    /// Unconditionally measures `tree`'s logical used bytes and optional split point on `Versioned`.
    pub(crate) fn versioned_measure_and_split(&self, tree: u64) -> anyhow::Result<GroupMeasure> {
        let storage = self
            .conn
            .versioned_storage()
            .ok_or_else(|| anyhow::anyhow!("versioned storage required"))?;
        storage.measure_and_split(tree).map_err(fail)
    }

    /// Effective private page-cache size in pages for a new reader opened on this database right
    /// now: [`SHARED_READER_PAGES`] when attached to a [`SharedPages`] pool, else
    /// [`READER_PAGES`].
    #[must_use]
    pub fn reader_pages(&self) -> i64 {
        reader_cache_pages(&self.conn)
    }

    /// Queries [`Db::reader_pages`] dynamically from any thread without opening a connection or
    /// extending the database handle's lifetime. Reflects late [`Db::share_pages_in`] attachment.
    #[cfg(test)]
    pub(crate) fn reader_pages_probe(&self) -> Arc<dyn Fn() -> i64 + Send + Sync> {
        let db_file = Arc::downgrade(&self.conn.get_pager().db_file);
        Arc::new(move || {
            if db_file
                .upgrade()
                .is_some_and(|file| file.shared_pages().is_some())
            {
                SHARED_READER_PAGES
            } else {
                READER_PAGES
            }
        })
    }

    /// Another connection on the same database, for reading: each read sees what was committed
    /// before it. Uses [`SHARED_READER_PAGES`] when `SharedPages` is attached, else
    /// [`READER_PAGES`].
    pub fn reader(&self) -> anyhow::Result<Self> {
        self.open_peer(None)
    }

    /// Another connection on the same database sized for background checkpointing
    /// ([`CHECKPOINTER_PAGES`], even when `Sharing::Off`).
    pub fn checkpointer(&self) -> anyhow::Result<Self> {
        self.open_peer(Some(CHECKPOINTER_PAGES))
    }

    fn peer_opener(&self, fixed_pages: Option<i64>) -> Opener<Self> {
        let held = EngineHandles {
            io: self.io.clone(),
            db: self.db.clone(),
            owner: self.owner.clone(),
        };
        let path = self.path.clone();
        let fenced = Arc::clone(&self.fenced);
        let log_kept = self.log_kept;
        let is_versioned = self.conn.versioned_storage().is_some();
        Arc::new(move || {
            // The whole of `held` is captured, so its fields drop in their declared order.
            let held = &held;
            Self::check_fence(&fenced)?;
            let conn = if is_versioned {
                connect_versioned(&held.db).map_err(fail)?
            } else {
                connect(&held.db).map_err(fail)?
            };
            let r = Self {
                io: held.io.clone(),
                db: held.db.clone(),
                conn,
                path: path.clone(),
                statements: cache::Cache::default(),
                owner: held.owner.clone(),
                fenced: Arc::clone(&fenced),
                log_kept,
                backup: None,
                lock: None,
                in_read_only_snap: false,
                pg_dialect: None,
            };
            if !is_versioned {
                let keep = fixed_pages.unwrap_or_else(|| reader_cache_pages(&r.conn));
                r.keep_pages(keep)?;
            }
            Ok(r)
        })
    }

    /// Opens readers on this database from any thread.
    #[must_use]
    pub fn opener(&self) -> Opener<Self> {
        self.peer_opener(None)
    }

    /// Opens background checkpointer connections on this database from any thread, always sized to
    /// [`CHECKPOINTER_PAGES`].
    #[must_use]
    pub fn checkpointer_opener(&self) -> Opener<Self> {
        self.peer_opener(Some(CHECKPOINTER_PAGES))
    }

    /// Flushes the log, through the file its writes go to: what was committed before the flush
    /// began is written from memory (decision 47) and made durable once this flush and every one
    /// begun before it by any caller of the database ended well, and never after one failed, every
    /// later flush then refused (decision 9, [`Database::flush_wal`]). Its data only (`fdatasync`;
    /// on macOS `F_FULLFSYNC`, its `fsync` leaving the disk's cache): the log keeps its length
    /// across restarts (within [`Db::keep_log`]), so once it has been as long as it gets, a flush
    /// writes no metadata.
    pub fn flusher(&self) -> Flush {
        if let Some(storage) = self.conn.versioned_storage() {
            let held = EngineHandles {
                io: self.io.clone(),
                db: self.db.clone(),
                owner: self.owner.clone(),
            };
            return Box::new(move || {
                let _held = &held;
                storage
                    .sync_through(storage.latest_published())
                    .map_err(|e| std::io::Error::other(e.to_string()))
            });
        }
        let held = EngineHandles {
            io: self.io.clone(),
            db: self.db.clone(),
            owner: self.owner.clone(),
        };
        Box::new(move || {
            // The whole of `held` is captured, so its fields drop in their declared order.
            let EngineHandles { db, .. } = &held;
            db.flush_wal()
                .map_err(|e| std::io::Error::other(e.to_string()))
        })
    }

    /// [`Db::flusher`], each flush returning once its own flush of the log ended rather than once
    /// it settled, its [`crate::store::Settle`] told how it settled
    /// ([`Database::flush_wal_settled`]): a store's flushers begin the next flush while an older
    /// one, of any caller of the database, still runs, and acknowledge nothing it doesn't settle.
    pub fn settled_flusher(&self) -> crate::store::SettledFlush {
        let held = EngineHandles {
            io: self.io.clone(),
            db: self.db.clone(),
            owner: self.owner.clone(),
        };
        Box::new(move |settle: crate::store::Settle| {
            // The whole of `held` is captured, so its fields drop in their declared order.
            let EngineHandles { db, .. } = &held;
            db.flush_wal_settled(Box::new(move |settled| {
                settle(settled.map_err(|e| std::io::Error::other(e.to_string())))
            }))
            .map_err(|e| std::io::Error::other(e.to_string()))
        })
    }

    /// Copies what the log holds into the file without waiting for anyone: what the log holds
    /// after, for the store to start it again once it is past its bound ([`Db::restart_log`]). A
    /// checkpoint already under way (busy) copies nothing and reports nothing. Once a flush has
    /// made some of the log durable ([`Db::flusher`]), only that is copied, and the log isn't
    /// flushed again for it.
    pub fn checkpoint(&mut self) -> anyhow::Result<Checkpointed> {
        self.ensure_unfenced()?;
        if let Some(storage) = self.conn.versioned_storage() {
            let before = self.log_frames_in_use().unwrap_or(0);
            match storage.checkpoint(CheckpointMode::Passive {
                upper_bound_inclusive: None,
            }) {
                Ok(()) => {
                    let after = self.log_frames_in_use().unwrap_or(0);
                    return Ok(Checkpointed {
                        log: before,
                        left: after,
                    });
                }
                Err(LimboError::Busy) => return Ok(Checkpointed::default()),
                Err(e) => return Err(fail(e)),
            }
        }
        match self.conn.checkpoint(CheckpointMode::Passive {
            upper_bound_inclusive: self.db.wal_durable_frame(),
        }) {
            Ok(copied) => Ok(Checkpointed {
                log: copied.wal_max_frame,
                left: copied
                    .wal_max_frame
                    .saturating_sub(copied.wal_total_backfilled),
            }),
            Err(LimboError::Busy) => Ok(Checkpointed::default()),
            Err(e) => Err(fail(e)),
        }
    }

    /// What a checkpoint would find, copying nothing: the frames the log holds and those of them
    /// not yet in the file.
    #[must_use]
    pub fn uncopied(&self) -> Checkpointed {
        let (log, backfilled) = self.db.wal_backfill();
        Checkpointed {
            log,
            left: log.saturating_sub(backfilled),
        }
    }

    /// Copies what the reads under way let it, then starts the log again by switching the writer
    /// to its free segment (docs/design/store.md, decision 45): whether it did. The current
    /// segment is flushed and closes; reads under way keep reading it. It waits for no read:
    /// false while another connection writes, while a read still counts on the segment the last
    /// switch closed, or before a pass has copied the first page that keeps plain SQLite out (a
    /// file opened without it), and the caller asks again at its next turn. Past the room a restart
    /// keeps ([`Db::keep_log`]), the reads that count on that segment are ended first, each
    /// answered that its snapshot is too old ([`Db::end_closing_reads`]). A segment switched to is
    /// cut to nothing first if it holds room for more frames than [`Db::keep_log`] keeps
    /// (decision 31).
    ///
    /// A database backed up ([`Db::back_up`]) starts its log again only once the backup has shipped
    /// all of it, until the log is past what a restart keeps (decision 31): then it starts again
    /// and the backup is told its log broke there (docs/design/backup.md).
    pub fn restart_log(&mut self) -> anyhow::Result<bool> {
        self.start_log_again(true)
    }

    /// [`Db::restart_log`]'s switch alone, copying nothing: for a writer whose passes run on
    /// another thread. What the segment it closes still holds uncopied, the next pass copies
    /// ([`Db::checkpoint`]): the closing segment first (decision 45).
    #[cfg(test)]
    pub(crate) fn switch_log(&mut self) -> anyhow::Result<bool> {
        if let Some(storage) = self.conn.versioned_storage() {
            self.ensure_unfenced()?;
            match storage.checkpoint(CheckpointMode::Passive {
                upper_bound_inclusive: None,
            }) {
                Ok(()) => return Ok(true),
                Err(LimboError::Busy) => return Ok(false),
                Err(e) => return Err(fail(e)),
            }
        }
        self.start_log_again(false)
    }

    fn start_log_again(&mut self, copy: bool) -> anyhow::Result<bool> {
        self.ensure_unfenced()?;
        // The frames in the file, and those its writes still keep in memory (decision 47).
        let over = self.log_frames()?.max(self.db.wal_end().1) > self.log_kept;
        let (seq, frame) = self.db.wal_end();
        let shipped = match &self.backup {
            Some(hooks) => hooks.fence.holds(seq, frame)?,
            None => true,
        };
        if !shipped && !over {
            return Ok(false);
        }
        // The segment switched to is cut to nothing if it holds room for more frames than a
        // restart keeps (decision 31, at each segment's reuse).
        let cut_past = log_room(self.log_kept, self.page_bytes());
        // What the reads let a pass copy, the closing segment's and then the current one's: with
        // no read under way every frame is in the file, as before. The switch needs the closing
        // segment reset, which a read still on it holds off (the writer asks again at its next
        // turn).
        if copy {
            // Past the room a restart keeps, the next one is needed, and the reads that hold the
            // segment the last one closed keep it from the log: they end, all at once, and none
            // while there is room (Ada, 2026-11-24: one slow read never holds up a write).
            if over {
                let _ended = self.end_closing_reads();
            }
            let _closing = self.checkpoint()?;
            let _current = self.checkpoint()?;
        }
        let switch = || self.db.switch_log(cut_past).map_err(fail);
        match &self.backup {
            Some(hooks) => hooks.fence.restart(seq, frame, !shipped, switch),
            None => switch(),
        }
    }

    /// Backs this database up through `hooks` (docs/design/backup.md): each commit made on this
    /// connection is stamped, and its log starts again only once shipped ([`Db::restart_log`]).
    /// Only the writer is backed up: it makes every commit.
    ///
    /// The engine, as SQLite does, starts a log every frame of which is in the file again by
    /// itself at the writer's next write, and empties it when its last connection closes: both
    /// would overwrite frames the backup hasn't shipped, a break in its log. A backed-up writer
    /// turns both off, so its log starts again only through [`Db::restart_log`] (CP-T1.12,
    /// T-T1.12.D1). Its checkpoints after commits are off already (`wal_autocheckpoint = 0`).
    pub fn back_up(&mut self, hooks: Arc<crate::backup::Hooks>) {
        self.hold_log();
        self.backup = Some(hooks);
    }

    /// The backup's hooks this writer stamps its commits by; none unbacked and for a reader.
    pub(crate) fn stamps(&self) -> Option<&Arc<crate::backup::Hooks>> {
        self.backup.as_ref()
    }

    /// Turns off the engine's own restart of the log at this connection's next write and its
    /// emptying of the log when this connection closes last ([`Db::back_up`]).
    pub(crate) fn hold_log(&self) {
        self.conn.wal_auto_actions_disable();
    }

    /// The frames of log a restart keeps the log's file for ([`Db::keep_log`]): the most a log
    /// holds between restarts.
    pub(crate) fn log_kept_frames(&self) -> u64 {
        self.log_kept
    }

    /// Stamps the commit that just ended, if this database is backed up and one did.
    fn marked(&self) -> anyhow::Result<()> {
        if let Some(hooks) = &self.backup
            && self.conn.get_auto_commit()
        {
            let (seq, frame) = self.db.wal_end();
            if frame > 0 {
                hooks.marks.committed(seq, frame)?;
            }
        }
        Ok(())
    }

    /// The lock step whose publication clock the writer must record with its pages (T-T1.9.R30).
    pub(crate) fn locking(&mut self, txn: crate::xgroup::TxnId) -> anyhow::Result<()> {
        if !self.conn.get_auto_commit() {
            anyhow::ensure!(
                self.lock.is_none_or(|old| old == txn),
                "two cross-group lock steps in one writer transaction"
            );
            self.lock = Some(txn);
        }
        Ok(())
    }

    pub(crate) fn pending_lock(&self) -> Option<crate::xgroup::TxnId> {
        self.lock
    }

    /// The log's generation and its last committed frame.
    pub(crate) fn log_end(&self) -> (u32, u64) {
        self.db.wal_end()
    }

    /// `len` bytes of `segment`'s file of the log from `offset` (decision 45); None when there is
    /// no such file. The writer may switch at any moment, so a caller that reads a generation's
    /// frames names the segment its header was in ([`Db::log_header`]), never the one current now.
    pub(crate) fn read_log(
        &self,
        segment: SegmentId,
        offset: u64,
        len: usize,
    ) -> anyhow::Result<Option<Vec<u8>>> {
        self.read_at(&segment_path(&self.path, segment), offset, len)
    }

    /// The segment current now and the header its file of the log holds ([`Db::segment_header`]):
    /// its own, or that of the generation the file held before, until its first commit writes its
    /// own.
    pub(crate) fn log_header(&self) -> anyhow::Result<Option<(SegmentId, Vec<u8>)>> {
        let segment = self.db.wal_segment();
        Ok(self
            .segment_header(segment)?
            .map(|header| (segment, header)))
    }

    /// The header `segment`'s file of the log holds (decision 45). None while the file holds none,
    /// which is no failure: a switch makes the file, or cuts it to nothing, and the segment's first
    /// commit writes its header; a log folded whole is emptied too.
    pub(crate) fn segment_header(&self, segment: SegmentId) -> anyhow::Result<Option<Vec<u8>>> {
        let len = usize::try_from(LOG_HEADER_BYTES)?;
        Ok(self
            .read_to(&segment_path(&self.path, segment), 0, len)?
            .filter(|header| header.len() == len))
    }

    /// How the log's generation before the current one ended, where the segment the last switch left
    /// still holds it (decision 45), and how many of its frames the file holds.
    pub(crate) fn log_before(&self) -> Option<LogBefore> {
        self.db.wal_before()
    }

    /// Whether the file holds every frame committed before the log's current segment (decision
    /// 45): what a copy of the file needs before it begins in the current generation.
    pub(crate) fn closing_copied(&self) -> bool {
        self.db.wal_closing_copied()
    }

    /// `len` bytes of the database's file from `offset`.
    pub(crate) fn read_file(&self, offset: u64, len: usize) -> anyhow::Result<Vec<u8>> {
        self.read_at(&self.path.display().to_string(), offset, len)?
            .ok_or_else(|| anyhow::anyhow!("{} is gone", self.path.display()))
    }

    /// The pages of the database now, those only its log holds yet among them: the file a restore
    /// of it makes.
    pub(crate) fn pages(&self) -> anyhow::Result<u64> {
        let mut pages = None;
        self.query("PRAGMA page_count", [], |row| {
            pages = Some(row.get::<i64>(0).map_err(fail)?);
            Ok(false)
        })?;
        let pages = pages.ok_or_else(|| anyhow::anyhow!("PRAGMA page_count answered no row"))?;
        Ok(u64::try_from(pages)?)
    }

    /// The bytes the database's file holds.
    pub(crate) fn file_bytes(&self) -> anyhow::Result<u64> {
        let file = self
            .io
            .open_file(&self.path.display().to_string(), OpenFlags::NoLock, false)
            .map_err(fail)?;
        file.size().map_err(fail)
    }

    /// `len` bytes of `path` from `offset`; None when there is no such file, and refused when it
    /// holds fewer.
    fn read_at(&self, path: &str, offset: u64, len: usize) -> anyhow::Result<Option<Vec<u8>>> {
        let bytes = self.read_to(path, offset, len)?;
        if let Some(bytes) = &bytes
            && bytes.len() != len
        {
            anyhow::bail!("{path} held {} bytes at {offset}, not {len}", bytes.len());
        }
        Ok(bytes)
    }

    /// What `path` holds of the `len` bytes from `offset`, fewer past its end; None when there is
    /// no such file.
    fn read_to(&self, path: &str, offset: u64, len: usize) -> anyhow::Result<Option<Vec<u8>>> {
        let file = match self.io.open_file(path, OpenFlags::NoLock, false) {
            Ok(file) => file,
            Err(LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::NotFound,
                _,
            ))) => return Ok(None),
            Err(e) => return Err(fail(e)),
        };
        if len == 0 {
            return Ok(Some(Vec::new()));
        }
        let got: Arc<std::sync::Mutex<Option<Vec<u8>>>> = Arc::default();
        let into = Arc::clone(&got);
        let completion = Completion::new_read(Arc::new(Buffer::new_temporary(len)), move |read| {
            if let Ok((buffer, n)) = read
                && let Ok(n) = usize::try_from(n)
                && let Some(bytes) = buffer.as_slice().get(..n)
                && let Ok(mut slot) = into.lock()
            {
                *slot = Some(bytes.to_vec());
            }
            None
        });
        let completion = file.pread(offset, completion).map_err(fail)?;
        self.io.wait_for_completion(completion).map_err(fail)?;
        let bytes = got
            .lock()
            .map_err(|_| anyhow::anyhow!("a read's lock was poisoned"))?
            .take()
            .ok_or_else(|| anyhow::anyhow!("reading {path} failed"))?;
        Ok(Some(bytes))
    }

    /// Copies the whole log into the file and empties it, with no reader reading: a restore's
    /// replay of one generation (docs/design/backup.md).
    pub(crate) fn fold_log(&mut self) -> anyhow::Result<()> {
        self.ensure_unfenced()?;
        self.conn
            .checkpoint(CheckpointMode::Truncate {
                upper_bound_inclusive: None,
            })
            .map(|_| ())
            .map_err(fail)
    }

    /// Closes the database cleanly, this its only connection: its log folded into the file, which
    /// plain SQLite then reads (docs/design/store.md, decision 45).
    pub fn close(self) -> anyhow::Result<()> {
        self.ensure_unfenced()?;
        self.conn.close().map_err(fail)
    }

    /// Folds the log into the file through `frame` (inclusive), leaving the rest in the log and the
    /// log as it is: a replay in parts, each a step a paced check can pause after (T-T1.12.C8). The
    /// engine's passive checkpoint, bounded (`CheckpointMode::Passive`'s `upper_bound_inclusive`).
    pub(crate) fn fold_log_through(&mut self, frame: u64) -> anyhow::Result<()> {
        self.ensure_unfenced()?;
        self.conn
            .checkpoint(CheckpointMode::Passive {
                upper_bound_inclusive: Some(frame),
            })
            .map(|_| ())
            .map_err(fail)
    }

    /// [`Db::query`] uncached, `between` called each time the statement waits on the device: a long
    /// statement (`PRAGMA integrity_check`) a paced check can pause inside (T-T1.12.C8).
    pub(crate) fn query_between(
        &self,
        sql: &str,
        each: impl FnMut(&Row) -> anyhow::Result<bool>,
        between: &mut dyn FnMut() -> anyhow::Result<()>,
    ) -> anyhow::Result<()> {
        self.ensure_unfenced()?;
        let mut stmt = self.conn.prepare(sql).map_err(fail)?;
        step_between(self.io.as_ref(), &mut stmt, [], each, between)
    }

    /// The frames the log's current segment holds now, from the log's shared state. This
    /// connection's own view is no count of it: a switch (decision 45, [`Db::restart_log`]) leaves
    /// that view on the segment it closed until the connection's next transaction, so a replica
    /// past its room would refuse every submit after the restart that brought it back within.
    pub(crate) fn log_frames_in_use(&self) -> anyhow::Result<u64> {
        if let Some(storage) = self.conn.versioned_storage() {
            let bytes: u64 = storage
                .inspect_redo_segments()
                .map_err(fail)?
                .into_iter()
                .fold(0u64, |acc, seg| acc.saturating_add(seg.byte_len));
            return Ok(bytes.div_ceil(PAGE_BYTES));
        }
        Ok(self.db.wal_backfill().0)
    }

    /// Whether the log's owner ended this connection's last read ([`Db::end_closing_reads`]).
    pub(crate) fn read_ended(&self) -> bool {
        self.conn.get_pager().was_read_ended()
    }

    /// Ends the reads under way that count on the log's closing segment, and says how many: what
    /// keeps that segment from the writes is then its copy alone (decision 45). Each finds it at
    /// its next page ([`too_old`]).
    pub(crate) fn end_closing_reads(&self) -> usize {
        self.db.end_closing_reads()
    }

    /// The reads that count on the log's closing segment, none when no segment closes.
    #[cfg(test)]
    pub(crate) fn closing_reads(&self) -> u64 {
        self.db.closing_reads()
    }

    /// The frames of log a restart keeps the log's file for: past them, it cuts the file to nothing
    /// (decision 31). By default twice the store's default bound. A caller using a nondefault
    /// `Config::log_frames` may pass twice that bound here; changing Config alone does not set it.
    pub fn keep_log(&mut self, frames: u64) {
        self.log_kept = frames;
        self.db.set_kept_wal_bound(self.kept_log_bytes());
    }

    /// The most bytes of writes to the log kept in memory until the next flush writes them
    /// (decision 47): those of the frames a restart keeps the log for, of this database's pages,
    /// never more than the log's file holds between restarts. Past the largest file, unbounded
    /// here: every kept byte is charged to the process's memory budget ([`crate::memory::process`])
    /// as well, whose room bounds them then.
    fn kept_log_bytes(&self) -> u64 {
        log_room(self.log_kept, self.page_bytes()).unwrap_or(u64::MAX)
    }

    /// The bytes of a page of this database.
    fn page_bytes(&self) -> u64 {
        u64::from(self.conn.get_page_size().get())
    }

    /// The last frame of the log a flush made durable in its current generation, if any: what a
    /// pass copies through ([`Db::checkpoint`]).
    pub(crate) fn durable_frame(&self) -> Option<u64> {
        self.db.wal_durable_frame()
    }

    /// The frames the log's file holds room for: none without a log.
    pub(crate) fn log_frames(&self) -> anyhow::Result<u64> {
        let wal = segment_path(&self.path, self.db.wal_segment());
        let bytes = match self.io.open_file(&wal, OpenFlags::NoLock, false) {
            Ok(file) => file.size().map_err(fail)?,
            Err(LimboError::CompletionError(CompletionError::IOError(
                std::io::ErrorKind::NotFound,
                _,
            ))) => 0,
            Err(e) => return Err(fail(e)),
        };
        let frame = self
            .page_bytes()
            .checked_add(FRAME_HEADER_BYTES)
            .ok_or_else(|| anyhow::anyhow!("a frame's bytes overflow"))?;
        // A file shorter than its header holds no frame.
        Ok(bytes
            .saturating_sub(LOG_HEADER_BYTES)
            .checked_div(frame)
            .unwrap_or(0))
    }

    /// The file.
    #[must_use]
    pub fn path(&self) -> &Path {
        &self.path
    }

    pub(crate) fn hold_owner(&mut self, owner: crate::database::Owned) {
        self.owner = Some(owner);
    }

    /// The format the log's generations take from the next one written (docs/design/store.md,
    /// decisions 16, 17 and 37): mixed as opened, commits logged as records of their changes and
    /// spills as pages. A generation keeps the format it began with. A packed log's pages aren't
    /// shared: a database that packs it is opened with [`Sharing::Off`].
    pub fn log_format(&self, format: LogFormat) -> anyhow::Result<()> {
        self.db
            .wal_format(format)
            .map_err(|e| anyhow::anyhow!("setting {}'s log format: {e}", self.path.display()))
    }

    /// Shares the pages this database's connections read among them, `pages` at most
    /// (docs/design/store.md, decision 20): a page one reader read in, the others read from
    /// memory. For a database opened with [`Sharing::Off`]; one that shares already refuses.
    pub fn share_pages(&self, pages: usize) -> anyhow::Result<()> {
        self.db
            .share_pages(pages)
            .map_err(|e| anyhow::anyhow!("sharing {}'s pages: {e}", self.path.display()))
    }

    /// Shares this database's pages in `pool`, with every database that shares it: one budget for
    /// a process's databases (docs/design/store.md, decision 20). For a database opened with
    /// [`Sharing::Off`]; one that shares already refuses.
    pub fn share_pages_in(&self, pool: &Arc<SharedPages>) -> anyhow::Result<()> {
        self.db
            .share_pages_in(pool)
            .map_err(|e| anyhow::anyhow!("sharing {}'s pages: {e}", self.path.display()))
    }

    /// Statements that answer nothing, one after another.
    pub fn exec(&self, sql: &str) -> anyhow::Result<()> {
        self.ensure_unfenced()?;
        // The engine's parser knows where a statement ends, including trigger bodies and quoted
        // semicolons. U05: splitting text on ';' corrupts valid migration scripts.
        let result = self.conn.prepare_execute_batch(sql).map_err(fail);
        // A failed script may have executed DDL before refusing. Invalidate on its actual schema,
        // including rollback and raw-image reparses, without flushing every BEGIN/COMMIT.
        self.statements.schema(&self.conn.current_schema())?;
        self.marked()?;
        result
    }

    /// [`Db::exec`] of an online schema change's own statement (CP-T1.12): the engine lets only
    /// the change's own `ALTER COLUMN` redefine a column it holds. The mark is off again however
    /// the statement ends.
    pub(crate) fn exec_as_change(&self, sql: &str) -> anyhow::Result<()> {
        self.conn.set_online_change_own(true);
        let result = self.exec(sql);
        self.conn.set_online_change_own(false);
        result
    }

    /// Owned/dynamic SQL without an unbounded statement cache (U05). The caller bounds results.
    /// It keeps its cache entry's validation mark and never sets one: only the session validates.
    pub fn query_owned(
        &self,
        sql: &str,
        params: impl IntoIterator<Item = Value>,
        mut each: impl FnMut(&Row) -> anyhow::Result<bool>,
    ) -> anyhow::Result<()> {
        self.ensure_unfenced()?;
        let (prepared_gen, cached, mut stmt, marked) =
            match self.statements.take_for_conn(sql, &self.conn)? {
                (gen_id, Some(taken)) => (
                    gen_id,
                    Some((taken.text, taken.taken_epoch)),
                    taken.statement,
                    taken.validated,
                ),
                (_, None) => {
                    let stmt = Box::new(self.conn.prepare(sql).map_err(fail)?);
                    (self.conn.local_schema_generation(), None, stmt, false)
                }
            };
        if stmt.is_direct_point_select() {
            let mut iter = params.into_iter();
            let first = iter.next();
            let second = if first.is_some() { iter.next() } else { None };
            if second.is_none() {
                match stmt
                    .try_query_direct_point_once(first.as_ref(), &mut each)
                    .map_err(fail)?
                {
                    Some(cb_res) => cb_res?,
                    None => step(self.io.as_ref(), &mut stmt, first, each)?,
                }
            } else {
                let chained = first.into_iter().chain(second).chain(iter);
                step(self.io.as_ref(), &mut stmt, chained, each)?;
            }
        } else {
            step(self.io.as_ref(), &mut stmt, params, each)?;
        }
        // A callback can change schema and run another query. The cache never keeps this
        // checked-out statement under that later schema's cache identity.
        self.statements
            .put_for_conn(sql, cached, stmt, marked, prepared_gen, &self.conn)?;
        self.marked()
    }

    pub fn changes(&self) -> i64 {
        self.conn.changes()
    }

    /// Keeps its cache entry's validation mark and never sets one, as [`Db::query_owned`].
    pub fn column_count(&self, sql: &str) -> anyhow::Result<usize> {
        self.ensure_unfenced()?;
        let schema = self.conn.current_schema();
        let (text, stmt, marked) = match self.statements.take(sql, &schema)? {
            Some(taken) => (Some(taken.text), taken.statement, taken.validated),
            None => (None, Box::new(self.conn.prepare(sql).map_err(fail)?), false),
        };
        let columns = stmt.num_columns();
        self.statements
            .put(sql, text, stmt, marked, &schema, &schema)?;
        Ok(columns)
    }

    /// Takes `sql`'s statement out of the cache, with its validation mark, for a caller that runs
    /// it again and again with [`Db::run_held`] until [`Db::give_back`] returns it
    /// (docs/design/store.md, decisions 34 and 36). While it's held, the same text is prepared
    /// anew for anyone else.
    pub(crate) fn cached(&self, sql: &str) -> anyhow::Result<Option<Held>> {
        self.ensure_unfenced()?;
        let schema = self.conn.current_schema();
        Ok(self.statements.take(sql, &schema)?.map(|taken| Held {
            sql: sql.to_owned(),
            statement: taken.statement,
            schema,
            validated: taken.validated,
        }))
    }

    /// Prepares `sql` for a caller that holds it as [`Db::cached`] says, unmarked.
    pub(crate) fn prepare_held(&self, sql: &str) -> anyhow::Result<Held> {
        self.ensure_unfenced()?;
        let schema = self.conn.current_schema();
        self.statements.schema(&schema)?;
        Ok(Held {
            sql: sql.to_owned(),
            statement: Box::new(self.conn.prepare(sql).map_err(fail)?),
            schema,
            validated: false,
        })
    }

    /// Runs a held statement as [`Db::query_owned`] runs one, preparing it again first if the
    /// schema changed since it was prepared.
    pub(crate) fn run_held(
        &self,
        held: &mut Held,
        params: impl IntoIterator<Item = Value>,
        each: impl FnMut(&Row) -> anyhow::Result<bool>,
    ) -> anyhow::Result<()> {
        self.ensure_unfenced()?;
        let schema = self.conn.current_schema();
        self.statements.schema(&schema)?;
        if !same_schema(&held.schema, &schema) {
            *held.statement = self.conn.prepare(&held.sql).map_err(fail)?;
            held.schema = schema;
        }
        step(self.io.as_ref(), &mut held.statement, params, each)
    }

    /// Returns a held statement to the cache with its mark, kept for the next caller while the
    /// schema is the one it was prepared under.
    pub(crate) fn give_back(&self, held: Held) -> anyhow::Result<()> {
        let current = self.conn.current_schema();
        self.statements.put(
            &held.sql,
            None,
            held.statement,
            held.validated,
            &held.schema,
            &current,
        )?;
        Ok(())
    }

    pub fn last_insert_rowid(&self) -> i64 {
        self.conn.last_insert_rowid()
    }

    /// Validates imported rows using the engine's resolved FK metadata. The engine currently
    /// implements foreign_key_list and enforcement, but not PRAGMA foreign_key_check; an unknown
    /// PRAGMA returns no rows and therefore cannot prove a restored database consistent.
    pub(crate) fn validate_foreign_keys(&self) -> anyhow::Result<()> {
        self.ensure_unfenced()?;
        let schema = self.conn.current_schema();
        let quote = |name: &str| format!("\"{}\"", name.replace('"', "\"\""));
        for table in schema.tables.values() {
            let Some(table) = table.btree() else { continue };
            for fk in schema.resolved_fks_for_child(&table.name).map_err(fail)? {
                let mut present = Vec::new();
                let mut equal = Vec::new();
                for (child, parent) in fk.fk.child_columns.iter().zip(fk.parent_cols.iter()) {
                    present.push(format!("c.{} IS NOT NULL", quote(child)));
                    // Parent on the left gives its declared affinity and collation, as FK
                    // enforcement requires; a NULL in any child column exempts that row.
                    equal.push(format!("p.{} = c.{}", quote(parent), quote(child)));
                }
                let sql = format!(
                    "SELECT 1 FROM {} AS c WHERE {} AND NOT EXISTS (SELECT 1 FROM {} AS p WHERE {}) LIMIT 1",
                    quote(&table.name),
                    present.join(" AND "),
                    quote(&fk.fk.parent_table),
                    equal.join(" AND ")
                );
                let mut invalid = false;
                self.query_owned(&sql, [], |_| {
                    invalid = true;
                    Ok(false)
                })?;
                if invalid {
                    anyhow::bail!(
                        "foreign key validation failed: {} referencing {}",
                        table.name,
                        fk.fk.parent_table
                    );
                }
            }
        }
        Ok(())
    }

    fn check_fence(fenced: &AtomicBool) -> anyhow::Result<()> {
        if fenced.load(Ordering::Acquire) {
            return Err(amphora_api::Refusal::Fenced(
                "compaction rollback did not reset the writer; reopen after recovery".into(),
            )
            .into());
        }
        Ok(())
    }

    fn ensure_unfenced(&self) -> anyhow::Result<()> {
        Self::check_fence(&self.fenced)
    }

    fn verify_compaction_reset(&self) -> anyhow::Result<()> {
        if !self.conn.get_auto_commit() || self.conn.get_pager().dirty_page_count() != 0 {
            self.fenced.store(true, Ordering::Release);
        }
        self.ensure_unfenced()
    }

    /// The page fence applies to all modifications, including catalogs, indexes and durable GC
    /// progress. Only deterministic compaction work is retried, and only after a whole rollback.
    pub(crate) fn compaction_attempt<R>(
        &mut self,
        pages: usize,
        prepare: bool,
        f: impl FnOnce(&mut Self) -> anyhow::Result<R>,
    ) -> anyhow::Result<(R, Pages)> {
        self.ensure_unfenced()?;
        self.verify_compaction_reset()?;
        if pages == 0 {
            return Err(amphora_api::invalid("compaction page limit", "must be nonzero").into());
        }
        if self.conn.get_page_size().get() != 4096 {
            return Err(
                amphora_api::invalid("bounded compaction", "requires 4096-byte pages").into(),
            );
        }
        let pager = self.conn.get_pager();
        pager.set_transaction_page_limit(pages).map_err(fail)?;
        // Always release the admission fence before rollback restoration, including BEGIN errors.
        let result = (|| {
            self.exec("BEGIN IMMEDIATE")?;
            let answer = f(self)?;
            let image = if prepare {
                pager
                    .transaction_image(
                        pages
                            .checked_mul(4096)
                            .ok_or_else(|| anyhow::anyhow!("compaction image size overflow"))?,
                    )
                    .map_err(fail)?
            } else {
                Vec::new()
            };
            if !prepare {
                self.exec("COMMIT")?;
            }
            Ok((answer, image))
        })();
        pager.set_transaction_page_limit(0).map_err(fail)?;
        if !self.conn.get_auto_commit()
            && let Err(error) = self.exec("ROLLBACK")
        {
            self.fenced.store(true, Ordering::Release);
            return Err(amphora_api::Refusal::Fenced(format!(
                "compaction rollback failed: {error:#}; reopen after recovery"
            ))
            .into());
        }
        self.verify_compaction_reset()?;
        result
    }

    #[cfg(test)]
    pub(crate) fn prepare_traced<R>(
        &mut self,
        max_bytes: usize,
        bound: u64,
        overlay: Option<Arc<ReadOverlay>>,
        f: impl FnOnce(&mut Self) -> anyhow::Result<R>,
    ) -> anyhow::Result<(R, Pages, Traced)> {
        let pager = self.conn.get_pager();
        if let Some(overlay) = overlay {
            pager.set_read_overlay(overlay).map_err(fail)?;
        }
        let result = self.exec("BEGIN IMMEDIATE").and_then(|()| {
            self.lock = None;
            let page_one = self.page_one()?;
            pager.record_access(bound).map_err(fail)?;
            let answer = f(self)?;
            let _access = pager.take_access().map_err(fail)?;
            let pages = pager.transaction_image(max_bytes).map_err(fail)?;
            Ok((answer, pages, Traced { page_one }))
        });
        self.lock = None;
        pager.end_access();
        // A prepared transaction never leaves an engine commit marker, even when capture fails.
        // Skip ROLLBACK if BEGIN failed or the statement already rolled back to autocommit (e.g.
        // `INSERT OR ROLLBACK`), so the primary error is preserved and the overlay always clears.
        let rolled_back = if self.conn.get_auto_commit() {
            Ok(())
        } else {
            self.exec("ROLLBACK")
        };
        let ended = match (result, rolled_back) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(_), Err(rollback)) => Err(rollback),
            (Err(err), Ok(())) => Err(err),
            (Err(err), Err(rollback)) => {
                Err(err.context(format!("cleanup ROLLBACK also failed: {rollback:#}")))
            }
        };
        match (ended, pager.clear_read_overlay().map_err(fail)) {
            (Ok(value), Ok(())) => Ok(value),
            (Ok(_), Err(cleared)) => Err(cleared),
            (Err(err), Ok(())) => Err(err),
            (Err(err), Err(cleared)) => Err(err.context(format!(
                "clearing the read overlay also failed: {cleared:#}"
            ))),
        }
    }

    /// Page 1's bytes in the transaction under way.
    #[cfg(test)]
    fn page_one(&self) -> anyhow::Result<Vec<u8>> {
        let pager = self.conn.get_pager();
        let (page, completion) = self.io.block(|| pager.read_page(1))?;
        if let Some(completion) = completion {
            self.io.wait_for_completion(completion).map_err(fail)?;
        }
        if !page.is_loaded() {
            anyhow::bail!("page 1 was not loaded");
        }
        Ok(page.get_contents().as_ptr().to_vec())
    }

    /// The root page of table `name`: the replica's marker table's, which every apply writes.
    pub(crate) fn root_page(&self, name: &str) -> anyhow::Result<u32> {
        let mut root = None;
        self.query_owned(
            "SELECT rootpage FROM sqlite_schema WHERE type = 'table' AND name = ?1",
            [Value::from_text(name.to_string())],
            |row| {
                root = Some(row.get::<i64>(0)?);
                Ok(false)
            },
        )?;
        let root = root.ok_or_else(|| anyhow::anyhow!("table {name} has no root page"))?;
        Ok(u32::try_from(root)?)
    }

    /// The pages an image of this database holds now, and their bytes.
    #[cfg(test)]
    fn image_extent(&self) -> anyhow::Result<(u32, usize)> {
        let pager = self.conn.get_pager();
        let count = self
            .io
            .block(|| pager.with_header(|h| h.database_size.get()))?;
        let page_size = usize::try_from(self.conn.get_page_size().get())?;
        let size = usize::try_from(count)?
            .checked_mul(page_size)
            .ok_or_else(|| anyhow::anyhow!("snapshot size overflow"))?;
        Ok((count, size))
    }

    /// The bytes an image of this database would hold now, as `image_pages` counts them.
    #[cfg(test)]
    pub(crate) fn image_bytes(&mut self) -> anyhow::Result<usize> {
        self.on_snapshot(|db| db.image_extent().map(|(_, size)| size))
    }

    #[cfg(test)]
    pub(crate) fn image_pages(&mut self, max_bytes: usize) -> anyhow::Result<Pages> {
        self.on_snapshot(|db| {
            let (count, size) = db.image_extent()?;
            if size > max_bytes {
                anyhow::bail!("snapshot exceeds its byte budget");
            }
            let pager = db.conn.get_pager();
            let mut pages = Vec::with_capacity(usize::try_from(count)?);
            for id in 1..=count {
                let (page, completion) = db.io.block(|| pager.read_page(i64::from(id)))?;
                if let Some(completion) = completion {
                    db.io.wait_for_completion(completion).map_err(fail)?;
                }
                if !page.is_loaded() {
                    anyhow::bail!("snapshot page was not loaded");
                }
                pages.push((id, page.get_contents().as_ptr().to_vec()));
            }
            Ok(pages)
        })
    }

    /// `f` in a read transaction on one snapshot of what was committed when it began. `BEGIN` is
    /// deferred: it takes no snapshot until a statement reads, and a raw page read is no statement.
    /// Without one the connection looks a page up in the log as its last transaction left it, and
    /// that view knows no segment a switch has closed since (store.md, decision 45): its pages
    /// would be read from the file, stale or not there yet.
    #[cfg(test)]
    fn on_snapshot<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.exec("BEGIN")?;
        let result = self
            .query("SELECT 1 FROM sqlite_schema LIMIT 1", [], |_| Ok(false))
            .and_then(|()| f(self));
        self.exec("ROLLBACK")?;
        result
    }

    /// Applies resolved pages and the caller's applied-index update in one WAL transaction.
    /// Raw pages have no commit marker; only the final SQL marker update publishes the batch.
    #[cfg(test)]
    pub(crate) fn apply_pages<R>(
        &mut self,
        pages: &[(u32, Vec<u8>)],
        finish: impl FnOnce(&mut Self) -> anyhow::Result<R>,
    ) -> anyhow::Result<R> {
        self.statements.clear()?;
        self.ensure_unfenced()?;
        self.conn.wal_insert_begin().map_err(fail)?;
        let result = (|| {
            let mut frame_no = self.conn.wal_state().map_err(fail)?.max_frame;
            for (page, bytes) in pages {
                if *page == 0 || bytes.len() != usize::try_from(self.conn.get_page_size().get())? {
                    anyhow::bail!("invalid replicated page");
                }
                frame_no = frame_no
                    .checked_add(1)
                    .ok_or_else(|| anyhow::anyhow!("frame number overflow"))?;
                let mut frame = Vec::with_capacity(
                    bytes
                        .len()
                        .checked_add(24)
                        .ok_or_else(|| anyhow::anyhow!("frame size overflow"))?,
                );
                frame.extend_from_slice(&page.to_be_bytes());
                frame.extend_from_slice(&[0; 20]);
                frame.extend_from_slice(bytes);
                self.conn.wal_insert_frame(frame_no, &frame).map_err(fail)?;
            }
            self.conn.reparse_unpublished_schema().map_err(fail)?;
            finish(self)
        })();
        match result {
            Ok(answer) => {
                self.conn.wal_insert_end(true).map_err(fail)?;
                self.marked()?;
                // An installed image can replace a catalog at an equal or older schema cookie.
                // Publish that exact committed schema so readers cannot re-adopt the old one.
                self.conn
                    .publish_schema_after_external_restore()
                    .map_err(fail)?;
                self.statements.clear()?;
                Ok(answer)
            }
            Err(error) => {
                self.conn.wal_insert_end(false).map_err(fail)?;
                self.conn.force_reparse_schema().map_err(fail)?;
                self.statements.clear()?;
                Err(error)
            }
        }
    }

    /// Runs `sql` with `params`, its statement prepared the first time and kept, handing each row
    /// to `each` until it says stop (false).
    /// The bytes of page `pgno` of the database as its pager holds them (CP-T1.9, T-T1.9.R19: a
    /// group's size cut reads its position index's root page alone). Asked inside a transaction
    /// that has read, so the page is that transaction's.
    pub(crate) fn page(&self, pgno: i64) -> anyhow::Result<Vec<u8>> {
        let pager = self.conn.get_pager();
        let (page, completion) = pager
            .io
            .block(|| pager.read_page(pgno))
            .map_err(|e| anyhow::anyhow!("{e}"))?;
        if let Some(completion) = completion {
            pager
                .io
                .wait_for_completion(completion)
                .map_err(|e| anyhow::anyhow!("{e}"))?;
        }
        Ok(page.get_contents().as_ptr().to_vec())
    }

    pub fn query(
        &self,
        sql: &'static str,
        params: impl IntoIterator<Item = Value>,
        each: impl FnMut(&Row) -> anyhow::Result<bool>,
    ) -> anyhow::Result<()> {
        self.query_owned(sql, params, each)
    }

    /// The schema cookie moved on and this writer's schema read again inside its transaction, for an
    /// online schema change's state rows (`amphora_engine::schema::INDEX_STATES_TABLE`) to take:
    /// the writer sees them at once, every other connection at the cookie when this commits
    /// (CP-T1.12, docs/design/online-schema.md). The caller holds the write transaction.
    pub(crate) fn restage_schema(&self) -> anyhow::Result<()> {
        let mut version = None;
        self.query("PRAGMA schema_version", [], |row| {
            version = Some(row.get::<i64>(0).map_err(fail)?);
            Ok(false)
        })?;
        // The cookie is a 32-bit field of the database header (sqlite.org/fileformat2.html, offset
        // 40), which the engine's SetCookie writes as an i32.
        let next = version
            .and_then(|v| v.checked_add(1))
            .filter(|v| i32::try_from(*v).is_ok())
            .and_then(|v| u32::try_from(v).ok())
            .ok_or_else(|| anyhow::anyhow!("the schema cookie can't move past {version:?}"))?;
        // Not `PRAGMA schema_version = n`: the engine makes that a no-op (SQLite's defensive mode),
        // so the cookie would stay, and readers would keep the schema from before the step. This
        // writes the header's cookie, marks the transaction's schema changed (published to every
        // connection when it commits) and reads this writer's schema again.
        self.conn.write_schema_version(next).map_err(fail)?;
        self.statements.schema(&self.conn.current_schema())?;
        Ok(())
    }

    /// One batch of a write-only index's backfill (CP-T1.12): the rows after rowid `after`, at most
    /// `rows`, each given its entry. The last rowid it visited (None: none was past `after`) and
    /// how many it visited. The caller holds the write transaction.
    pub(crate) fn index_backfill(
        &self,
        index: &str,
        after: Option<i64>,
        rows: u64,
    ) -> anyhow::Result<(Option<i64>, u64)> {
        self.ensure_unfenced()?;
        let mut stmt = self
            .conn
            .prepare_index_backfill(index, after, rows)
            .map_err(fail)?;
        let mut answer = None;
        step(self.io.as_ref(), &mut stmt, [], |row| {
            let last = match row.get::<&Value>(0).map_err(fail)? {
                Value::Null => None,
                _ => Some(row.get::<i64>(0).map_err(fail)?),
            };
            let visited = u64::try_from(row.get::<i64>(1).map_err(fail)?)?;
            answer = Some((last, visited));
            // Run on to its Halt: a write statement stopped at its row is abandoned unfinished,
            // and the engine then refuses the transaction's commit.
            Ok(true)
        })?;
        answer.ok_or_else(|| anyhow::anyhow!("the backfill of {index} answered nothing"))
    }

    /// `f` in one transaction: committed if it returns Ok and the commit goes through, rolled back
    /// whole if not (a commit that fails can leave the transaction open; the next would then
    /// refuse to begin).
    pub fn transaction<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        // A session can read before it writes. Reserve this owner's writer at the start so
        // checkpoint/coordinator changes cannot invalidate a deferred snapshot mid-closure;
        // an FnOnce session cannot be replayed after an upgrade fails.
        self.query("BEGIN IMMEDIATE", [], |_| Ok(true))?;
        self.lock = None;
        let result = f(self);
        let lock = self.lock.take();
        let done = result.and_then(|v| {
            if let (Some(txn), Some(hooks)) = (lock, self.stamps()) {
                hooks.marks.publish_lock(|at| {
                    crate::xgroup::sql::keep_lock_stamp(self, txn, at)?;
                    // publish_lock holds the clock through COMMIT and records this WAL end itself.
                    self.conn.prepare_execute_batch("COMMIT").map_err(fail)?;
                    Ok(self.log_end())
                })?;
            } else {
                self.query("COMMIT", [], |_| Ok(true))?;
            }
            Ok(v)
        });
        if done.is_err() && !self.conn.get_auto_commit() {
            // What the failure already says is what the caller hears; a rollback that fails too
            // leaves the connection to refuse the next transaction, which says so.
            let _ = self.query("ROLLBACK", [], |_| Ok(true));
        }
        done
    }

    /// Captures a speculative `Versioned` transaction layered on optional frozen `parent` overlay
    /// without publishing to live storage, running the engine's non-publishing commit-verdict
    /// checks before freezing the [`ResolvedCommit`].
    pub(crate) fn prepare_speculative<R>(
        &mut self,
        parent: Option<Arc<VersionedOverlay>>,
        f: impl FnOnce(&mut Self) -> anyhow::Result<R>,
    ) -> anyhow::Result<(R, ResolvedCommit, Option<crate::xgroup::TxnId>, u32)> {
        self.ensure_unfenced()?;
        let storage = self
            .conn
            .versioned_storage()
            .ok_or_else(|| anyhow::anyhow!("prepare_speculative requires versioned storage"))?;
        let orig_schema_cookie = parent.as_ref().map_or_else(
            || storage.header_metadata().schema_cookie,
            |ov| ov.effective_header().schema_cookie,
        );
        let _shared = self.conn.begin_speculative(parent).map_err(fail)?;
        if let Err(err) = self.exec("BEGIN IMMEDIATE") {
            let _ = self.conn.abort_speculative();
            let _ = self.statements.schema(&self.conn.current_schema());
            return Err(err);
        }
        self.lock = None;
        let answer = f(self);
        let lock = self.lock.take();
        let post_schema = self.conn.current_schema();
        match answer {
            Ok(value) => match self.conn.finish_speculative() {
                Ok(mut resolved) => {
                    let order_result = Self::append_missing_made_tree_orders(
                        post_schema.as_ref(),
                        &mut resolved.ops,
                    );
                    let rolled_back = if self.conn.get_auto_commit() {
                        Ok(())
                    } else {
                        self.exec("ROLLBACK")
                    };
                    if resolved.header_delta.is_some_and(|d| {
                        (d.mask
                            & amphora_engine::storage::versioned::txn_arena::HeaderDelta::BIT_SCHEMA_COOKIE)
                            != 0
                    }) {
                        let _ = self.statements.clear();
                    } else {
                        let _ = self.statements.schema(&self.conn.current_schema());
                    }
                    rolled_back?;
                    order_result?;
                    Ok((value, resolved, lock, orig_schema_cookie))
                }
                Err(err) => {
                    if !self.conn.get_auto_commit() {
                        let _ = self.exec("ROLLBACK");
                    }
                    let _ = self.conn.abort_speculative();
                    let _ = self.statements.clear();
                    Err(fail(err))
                }
            },
            Err(err) => {
                if !self.conn.get_auto_commit() {
                    let _ = self.exec("ROLLBACK");
                }
                let _ = self.conn.abort_speculative();
                let _ = self.statements.clear();
                Err(err)
            }
        }
    }

    /// Computes `(tree_id, IndexInfo, KeyOrder)` for every `WITHOUT ROWID` table and index in
    /// `schema`.
    fn collect_schema_tree_orders(
        schema: &amphora_engine::schema::Schema,
    ) -> anyhow::Result<Vec<SchemaTreeOrder>> {
        use amphora_engine::schema::Table;
        use amphora_engine::storage::versioned::cursor::KeyOrder;
        use amphora_engine::types::{IndexInfo, KeyInfo};

        let mut entries = Vec::new();
        for table in schema.tables.values() {
            if let Table::BTree(bt) = table.as_ref()
                && !bt.has_rowid
                && let Ok(tree) = u64::try_from(bt.root_page)
            {
                let mut key_info = Vec::with_capacity(bt.primary_key_columns.len());
                for (col_name, sort_order) in &bt.primary_key_columns {
                    let (_, column) = bt.get_column(col_name).ok_or_else(|| {
                        anyhow::anyhow!(
                            "WITHOUT ROWID table '{}' missing primary key column '{col_name}'",
                            bt.name
                        )
                    })?;
                    let pk_collation = bt
                        .unique_sets
                        .iter()
                        .find(|us| us.is_primary_key)
                        .and_then(|us| us.columns.iter().find(|c| c.name == *col_name))
                        .and_then(|c| c.collation);
                    let collation = pk_collation
                        .or_else(|| column.collation_opt())
                        .unwrap_or_default();
                    key_info.push(KeyInfo {
                        sort_order: *sort_order,
                        collation,
                        nulls_order: None,
                    });
                }
                let info = Arc::new(
                    IndexInfo::new(key_info, false, bt.primary_key_columns.len(), true)
                        .map_err(|e| anyhow::anyhow!("index info allocation: {e}"))?,
                );
                let order = KeyOrder::index(Arc::clone(&info));
                entries.push((tree, bt.root_page, info, order));
            }
        }
        for list in schema.indexes.values() {
            for index in list {
                if let Ok(tree) = u64::try_from(index.root_page) {
                    let unique_int_be8 = schema.index_is_unique_int_be8(index);
                    let physical_index;
                    let target_index = if !index.has_rowid
                        && let Some(table) = schema.get_btree_table(&index.table_name)
                    {
                        physical_index = index.physical_index(table.as_ref()).map_err(fail)?;
                        &physical_index
                    } else {
                        index.as_ref()
                    };
                    let info = Arc::new(
                        IndexInfo::new_from_index(target_index)
                            .map_err(|e| anyhow::anyhow!("index info allocation: {e}"))?
                            .with_unique_int_be8(unique_int_be8),
                    );
                    let order = if info.unique_int_be8 {
                        KeyOrder::unique_int_be8(Arc::clone(&info))
                    } else {
                        KeyOrder::index(Arc::clone(&info))
                    };
                    entries.push((tree, index.root_page, info, order));
                }
            }
        }
        Ok(entries)
    }

    /// Emits [`Op::Ordered`] for every newly created `WITHOUT ROWID` table or index tree in `ops`
    /// that did not already record its [`KeyOrder`], so `apply_resolved` and recovery construct
    /// the B-link tree with the exact SQLite record comparator instead of raw rowid byte order.
    pub(crate) fn append_missing_made_tree_orders(
        schema: &amphora_engine::schema::Schema,
        ops: &mut Vec<amphora_engine::storage::versioned::redo::Op>,
    ) -> anyhow::Result<()> {
        use amphora_engine::storage::versioned::redo::Op;
        use amphora_engine::storage::versioned::switch::encode_order;

        let mut made = Vec::new();
        let mut ordered = Vec::new();
        let mut dropped = Vec::new();
        for op in ops.iter() {
            match op {
                Op::Made { tree } => made.push(*tree),
                Op::Ordered { tree, .. } => ordered.push(*tree),
                Op::Dropped { tree } => dropped.push(*tree),
                Op::Put { .. }
                | Op::Remove { .. }
                | Op::EscrowAdd { .. }
                | Op::Header(_)
                | Op::EpochSeal { .. } => {}
            }
        }
        if made.is_empty() {
            return Ok(());
        }
        let schema_orders = Self::collect_schema_tree_orders(schema)?;
        let mut extra = Vec::new();
        for tree in made {
            if ordered.contains(&tree) || dropped.contains(&tree) {
                continue;
            }
            if let Some((_, _, _, order)) = schema_orders.iter().find(|(t, _, _, _)| *t == tree) {
                let encoded = encode_order(order).map_err(fail)?;
                ordered.push(tree);
                extra.push(Op::Ordered {
                    tree,
                    order: encoded,
                });
            }
        }
        ops.extend(extra);
        Ok(())
    }

    /// Initializes every `WITHOUT ROWID` table and index `OrderSlot` in live `Versioned` memory,
    /// and when `persist` is true also records `Op::Ordered` in the redo log so crash-reopen
    /// preserves exact SQLite record comparators before any `apply_resolved` runs.
    pub(crate) fn warm_schema_tree_orders(&self, persist: bool) -> anyhow::Result<()> {
        use amphora_engine::storage::versioned::durable::CommitDurability;
        use amphora_engine::storage::versioned::redo::Op;
        use amphora_engine::storage::versioned::switch::{
            CursorIntent, Opening, Switch, encode_order,
        };

        let Some(storage) = self.conn.versioned_storage() else {
            return Ok(());
        };
        let schema = self.conn.current_schema();
        let entries = Self::collect_schema_tree_orders(schema.as_ref())?;
        if entries.is_empty() {
            return Ok(());
        }
        let pager = self.conn.get_pager();
        let mut ops = if persist {
            Vec::with_capacity(entries.len())
        } else {
            Vec::new()
        };
        {
            let switch = Switch::new(Arc::clone(&storage));
            for (tree, root_page, info, order) in entries {
                let _cursor = switch
                    .cursor_with_access(
                        root_page,
                        Some(info),
                        Arc::clone(&pager),
                        CursorIntent::ReadOnly,
                        Opening::Autocommit,
                    )
                    .map_err(fail)?;
                if persist {
                    ops.push(Op::Ordered {
                        tree,
                        order: encode_order(&order).map_err(fail)?,
                    });
                }
            }
        }
        if persist && !ops.is_empty() {
            storage
                .apply_resolved(&ops, CommitDurability::Deferred)
                .map_err(fail)?;
        }
        Ok(())
    }

    /// Enables deferred sync on this connection so speculative prepares and schema reparses never
    /// force an inline `Versioned` redo flush before Raft durability requires it.
    pub(crate) fn set_deferred_sync(&self) {
        if self.conn.versioned_storage().is_some() {
            self.conn.set_versioned_deferred_sync(true);
        }
    }

    /// Runs `f` inside a wait-free MVCC `ReadOnlySnap` on `Versioned` storage (zero
    /// `publish_gate.write()` calls).
    pub(crate) fn with_read_only_snap<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.with_read_only_snap_for_gen(0, 0, f)
    }

    /// Runs `f` inside a wait-free MVCC `ReadOnlySnap` pinned at `>= min_ts` on generation
    /// `target_gen`, cleanly succeeding with the active generation's sealed snapshot if an
    /// `install_snapshot` already superseded `target_gen` with a lower replacement clock.
    pub(crate) fn with_read_only_snap_for_gen<T, F>(
        &mut self,
        target_gen: u64,
        min_ts: u64,
        f: F,
    ) -> anyhow::Result<T>
    where
        F: FnOnce(&mut Self) -> anyhow::Result<T>,
    {
        self.ensure_unfenced()?;
        if self.in_read_only_snap {
            return f(self);
        }
        let storage = self
            .conn
            .versioned_storage()
            .ok_or_else(|| anyhow::anyhow!("with_read_only_snap requires versioned storage"))?;
        let conn = Arc::clone(&self.conn);
        let mut cell = Some(f);
        let use_min_ts = min_ts > 0 && storage.storage_gen() <= target_gen;
        let run_once = |db: &mut Self, pin_ts: Option<u64>, cell: &mut Option<F>| {
            let previous = db.in_read_only_snap;
            db.in_read_only_snap = true;
            let outcome = match pin_ts {
                Some(ts) => conn.with_read_only_snap_at(ts, |_| match cell.take() {
                    Some(closure) => Ok(closure(db)),
                    None => Ok(Err(anyhow::anyhow!("read-only snap closure already ran"))),
                }),
                None => conn.with_read_only_snap(|_| match cell.take() {
                    Some(closure) => Ok(closure(db)),
                    None => Ok(Err(anyhow::anyhow!("read-only snap closure already ran"))),
                }),
            };
            db.in_read_only_snap = previous;
            outcome
        };
        let pin_ts = if use_min_ts { Some(min_ts) } else { None };
        let first = run_once(self, pin_ts, &mut cell);
        match first {
            Ok(inner) => inner,
            Err(_) if use_min_ts && cell.is_some() && storage.storage_gen() > target_gen => {
                self.clear_statement_cache()?;
                run_once(self, None, &mut cell).map_err(fail)?
            }
            Err(err) => Err(fail(err)),
        }
    }

    /// `f` in one read transaction (`BEGIN`, deferred), its statements on one snapshot of what was
    /// committed when it began, with every statement that writes refused (the engine's
    /// `query_only`) and the transaction ended by a rollback, so nothing it did stays: a query
    /// beside the writer (docs/design/store.md, decision 33).
    pub(crate) fn query_transaction<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        if self.in_read_only_snap {
            return self.query_only(f);
        }
        if self.conn.versioned_storage().is_some() {
            return self.with_read_only_snap(|db| db.query_only(f));
        }
        self.conn.set_query_only(true);
        let done = self.query("BEGIN", [], |_| Ok(true)).and_then(|()| f(self));
        let ended = if self.conn.get_auto_commit() {
            Ok(())
        } else {
            self.query("ROLLBACK", [], |_| Ok(true))
        };
        self.conn.set_query_only(false);
        let value = done?;
        ended?;
        Ok(value)
    }

    /// `f` with every statement that writes refused (the engine's `query_only`), in the
    /// transaction under way: a replicated query's session (`Database::query`).
    pub(crate) fn query_only<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> anyhow::Result<T>,
    ) -> anyhow::Result<T> {
        self.conn.set_query_only(true);
        let done = f(self);
        self.conn.set_query_only(false);
        done
    }

    /// `f` on each of `batches`, in order, in one transaction ([`Db::transaction`]) that ends
    /// before a batch its cache might not hold: once the pages written so far, and as many again
    /// as the last batch wrote, pass what the cache holds before it spills written pages into the
    /// log (docs/design/store.md, decision 23). The first batch always goes in. How many it
    /// committed: the rest are the caller's to hand to the next.
    pub fn transaction_while_room<B>(
        &mut self,
        batches: impl IntoIterator<Item = B>,
        mut f: impl FnMut(&mut Self, B) -> anyhow::Result<()>,
    ) -> anyhow::Result<usize> {
        self.transaction(|db| {
            let mut done = 0usize;
            let mut last = 0usize;
            for batch in batches {
                if done > 0 {
                    let written = db.conn.dirty_pages();
                    let grew = written.saturating_sub(last);
                    if written.saturating_add(grew) > db.conn.pages_before_spill() {
                        break;
                    }
                    last = written;
                }
                f(db, batch)?;
                done = done.saturating_add(1);
            }
            Ok(done)
        })
    }
}

/// A statement held by its caller between executes: its text, the schema it was prepared under,
/// and whether the session's validation accepted the text.
pub(crate) struct Held {
    sql: String,
    statement: Box<Statement>,
    schema: Arc<amphora_engine::schema::Schema>,
    validated: bool,
}

impl Held {
    pub(crate) fn columns(&self) -> usize {
        self.statement.num_columns()
    }

    /// Its result columns' names, in order.
    pub(crate) fn column_names(&self) -> Vec<String> {
        (0..self.statement.num_columns())
            .map(|i| self.statement.get_column_name(i).into_owned())
            .collect()
    }

    pub(crate) fn validated(&self) -> bool {
        self.validated
    }

    /// The session's validation accepted the text: only `sql::validate`'s success calls this.
    pub(crate) fn mark(&mut self) {
        self.validated = true;
    }
}

/// The same schema, not another at the same address: the cache's own test (`cache::Cache::schema`).
fn same_schema(
    held: &Arc<amphora_engine::schema::Schema>,
    current: &Arc<amphora_engine::schema::Schema>,
) -> bool {
    Arc::ptr_eq(held, current) && held.schema_version == current.schema_version
}

/// Runs `stmt` with `params` to its end, handing each row to `each` until it says stop (false).
pub fn step(
    io: &dyn IO,
    stmt: &mut Statement,
    params: impl IntoIterator<Item = Value>,
    each: impl FnMut(&Row) -> anyhow::Result<bool>,
) -> anyhow::Result<()> {
    step_between(io, stmt, params, each, &mut || Ok(()))
}

/// [`step`], `between` called each time the statement waits on the device, before it does: a long
/// statement's points to pause at (T-T1.12.C8).
fn step_between(
    io: &dyn IO,
    stmt: &mut Statement,
    params: impl IntoIterator<Item = Value>,
    mut each: impl FnMut(&Row) -> anyhow::Result<bool>,
    between: &mut dyn FnMut() -> anyhow::Result<()>,
) -> anyhow::Result<()> {
    stmt.reset().map_err(fail)?;
    for (i, p) in params.into_iter().enumerate() {
        let at = NonZero::new(i.saturating_add(1)).ok_or_else(|| anyhow::anyhow!("parameter 0"))?;
        stmt.bind_at(at, p).map_err(fail)?;
    }
    // The engine wakes this thread when a lock the statement found held is released, and the
    // statement tries again then: no delay of its own between tries (lane constants-22).
    // Borrow the thread-local waker directly (zero Arc refcount churn per query); fall back to an
    // owned waker only while thread-locals are tearing down.
    let mut step_loop = |waker: &std::task::Waker| -> anyhow::Result<()> {
        loop {
            match stmt.step_with_waker(waker).map_err(fail)? {
                StepResult::Row => {
                    if let Some(row) = stmt.row()
                        && !each(row)?
                    {
                        return stmt.reset().map_err(fail);
                    }
                }
                StepResult::Done => return Ok(()),
                StepResult::IO | StepResult::Yield => {
                    between()?;
                    io.step().map_err(fail)?;
                }
                // Busy: until the waker is woken (a release), or the deadline the duration says. A
                // park that ends early for no reason only tries the step again.
                StepResult::Sleep { duration } => {
                    if stmt.busy_wake() == BusyWake::Schedule {
                        pause(duration);
                    } else if !duration.is_zero() {
                        std::thread::park_timeout(duration);
                    }
                    io.step().map_err(fail)?;
                }
                StepResult::Busy => {
                    anyhow::bail!("the database stayed busy")
                }
                StepResult::Interrupt => return Err(fail(LimboError::Interrupt)),
            }
        }
    };
    match UNPARK.try_with(|waker| step_loop(waker)) {
        Ok(res) => res,
        Err(_) => {
            let waker = std::task::Waker::from(Arc::new(Unpark(std::thread::current())));
            step_loop(&waker)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Counts its wakes and unparks the thread that made it.
    struct Woken {
        thread: std::thread::Thread,
        wakes: std::sync::atomic::AtomicUsize,
    }
    impl std::task::Wake for Woken {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.wakes.fetch_add(1, Ordering::SeqCst);
            self.thread.unpark();
        }
    }

    /// Do: number rows on every member of configurations whose IDs run from 1 to `u64::MAX`, each from
    /// the same largest rowid. Expect: no two members give one rowid, each member's rise, and the
    /// last rowid there is is never passed. A node its configuration doesn't name numbers alone.
    #[test]
    fn rowid_shares_of_one_configuration_never_meet() {
        use super::RowidShare;
        use hyper_raft::proto::ConfState;
        for voters in [vec![1], vec![1, 2, 3], vec![7, u64::MAX, 1 << 40, 2, 900]] {
            let configuration = ConfState {
                learners: vec![5_000_000_000],
                voters: voters.clone(),
                ..ConfState::default()
            };
            let mut given = std::collections::BTreeSet::new();
            let mut count = 0;
            for member in voters.iter().chain(&configuration.learners) {
                let share = RowidShare::of(*member, &configuration);
                let mut last = 41;
                for _ in 0..100 {
                    let next = share.after(last).unwrap();
                    assert!(next > last);
                    assert!(given.insert(next), "two members gave rowid {next}");
                    last = next;
                    count += 1;
                }
                assert_eq!(share.after(i64::MAX), None);
            }
            assert_eq!(given.len(), count);
            let stranger = RowidShare::of(4, &configuration);
            assert_eq!(stranger.after(41), Some(42));
        }
    }

    /// A failed write's own cleanup cannot be the event it waits for.
    #[test]
    fn busy_write_does_not_wake_itself_on_cleanup() {
        let dir = tempfile::tempdir().unwrap();
        let holder = Db::open(&dir.path().join("busy.db")).unwrap();
        holder.exec("CREATE TABLE t(x)").unwrap();
        let waiter = holder.reader().unwrap();
        waiter.conn.set_busy_wake(BusyWake::Release);
        holder.exec("BEGIN IMMEDIATE").unwrap();
        holder.exec("INSERT INTO t VALUES (1)").unwrap();
        let task = Arc::new(Woken {
            thread: std::thread::current(),
            wakes: Default::default(),
        });
        let waker = std::task::Waker::from(task);
        let mut stmt = waiter.conn.prepare("INSERT INTO t VALUES (2)").unwrap();
        let mut waits = Vec::new();
        while waits.len() < 4 {
            match stmt.step_with_waker(&waker).unwrap() {
                StepResult::IO | StepResult::Yield => waiter.io.step().unwrap(),
                StepResult::Sleep { duration } => {
                    waits.push(duration);
                    if !duration.is_zero() {
                        break;
                    }
                }
                other => panic!("expected a blocked write, got {other:?}"),
            }
        }
        eprintln!("busy writer sleeps with the same holder: {waits:?}");
        holder.exec("COMMIT").unwrap();
        assert!(waits.iter().any(|d| !d.is_zero()), "{waits:?}");
    }

    /// T-QB.1.14 (lane constants-22; goal dfabffcc, "every wait wakes on an event"): a write busy
    /// on another connection's write lock wakes on its release. One connection holds the write lock; the
    /// other's insert finds it held and parks, saying so; then the first commits. Under the release
    /// wake (the default) nothing woke the waiter before the commit, and the commit's release does;
    /// under SQLite's schedule (the control) the engine woke it at once, before any release, and it
    /// tries again on the schedule's delays. Each prints the time from the commit to the waiter's
    /// insert done (its wake latency, for the A/B; nothing here asserts a time).
    #[test]
    fn constants_22_a_busy_write_wakes_on_the_write_locks_release() {
        for wake in [BusyWake::Release, BusyWake::Schedule] {
            let dir = tempfile::tempdir().unwrap();
            let holder = Db::open(&dir.path().join("busy.db")).unwrap();
            holder.exec("CREATE TABLE t (x INTEGER)").unwrap();
            let waiter = holder.reader().unwrap();
            waiter.conn.set_busy_wake(wake);
            holder.exec("BEGIN IMMEDIATE").unwrap();
            holder.exec("INSERT INTO t VALUES (1)").unwrap();
            let (parked_tx, parked) = std::sync::mpsc::channel();
            let conn = Arc::clone(&waiter.conn);
            let io = Arc::clone(&waiter.io);
            let thread = std::thread::spawn(move || {
                let woken = Arc::new(Woken {
                    thread: std::thread::current(),
                    wakes: std::sync::atomic::AtomicUsize::new(0),
                });
                let waker = std::task::Waker::from(Arc::clone(&woken));
                let mut stmt = conn.prepare("INSERT INTO t VALUES (2)").unwrap();
                let mut woken_before = None;
                loop {
                    match stmt.step_with_waker(&waker).unwrap() {
                        StepResult::Done => break,
                        StepResult::IO | StepResult::Yield => io.step().unwrap(),
                        StepResult::Sleep { duration } => {
                            // The first wait it holds (a zero sleep is a try again at once).
                            if woken_before.is_none() && !duration.is_zero() {
                                woken_before = Some(woken.wakes.load(Ordering::SeqCst));
                                parked_tx.send(()).unwrap();
                            }
                            if wake == BusyWake::Schedule {
                                pause(duration);
                            } else if !duration.is_zero() {
                                std::thread::park_timeout(duration);
                            }
                            io.step().unwrap();
                        }
                        other => panic!("the waiting insert stepped to {other:?}"),
                    }
                }
                (
                    Instant::now(),
                    woken_before,
                    woken.wakes.load(Ordering::SeqCst),
                )
            });
            parked.recv().unwrap();
            let committed = Instant::now();
            holder.exec("COMMIT").unwrap();
            let (done, woken_before, wakes) = thread.join().unwrap();
            eprintln!(
                "constants-22 wake={wake:?} commit_to_done={:?} woken_before_release={woken_before:?} wakes={wakes}",
                done.saturating_duration_since(committed)
            );
            match wake {
                BusyWake::Release => {
                    assert_eq!(
                        woken_before,
                        Some(0),
                        "nothing wakes a busy write before a release"
                    );
                    assert!(wakes >= 1, "the commit's release woke the waiter");
                }
                BusyWake::Schedule => {
                    assert_eq!(
                        woken_before,
                        Some(1),
                        "the schedule wakes the waker at once"
                    );
                }
            }
            let mut rows = 0;
            waiter
                .query("SELECT x FROM t", [], |_| {
                    rows += 1;
                    Ok(true)
                })
                .unwrap();
            assert_eq!(rows, 2, "both inserts committed");
        }
    }

    /// Says, as it drops, how many strong handles its engine still has.
    struct EngineWitness {
        engine: std::sync::Weak<Database>,
        dropped: std::sync::mpsc::Sender<usize>,
    }
    impl Drop for EngineWitness {
        fn drop(&mut self) {
            self.dropped.send(self.engine.strong_count()).unwrap();
        }
    }

    #[test]
    fn the_owner_guards_drop_after_the_engine_in_every_holder() {
        // CP-T1.5 (U05), local-owner-transport.md "Owner guards": a reader, a reader's opener
        // and the flusher each keep the owner's guards until they drop, and drop the engine's
        // handles before them. Each holder is made the last, then dropped: the guards drop
        // then, with no engine handle left.
        type Holder = Box<dyn FnOnce(&Db) -> Box<dyn std::any::Any>>;
        let holders: [(&str, Holder); 3] = [
            ("reader", Box::new(|db| Box::new(db.reader().unwrap()))),
            ("opener", Box::new(|db| Box::new(db.opener()))),
            ("flusher", Box::new(|db| Box::new(db.flusher()))),
        ];
        for (name, hold) in holders {
            let dir = tempfile::tempdir().unwrap();
            let mut db = Db::open(&dir.path().join("db")).unwrap();
            let (sender, dropped) = std::sync::mpsc::channel();
            let witness = EngineWitness {
                engine: Arc::downgrade(&db.db),
                dropped: sender,
            };
            db.hold_owner(crate::database::Owned::unbudgeted(
                Arc::new(std::fs::File::create(dir.path().join("lease")).unwrap()),
                Some(crate::database::Guards::new([7; 32], Arc::new(witness))),
            ));
            let holder = hold(&db);
            drop(db);
            assert!(
                dropped.try_recv().is_err(),
                "{name}: the guards dropped early"
            );
            drop(holder);
            assert_eq!(
                dropped.try_recv().unwrap(),
                0,
                "{name}: the guards dropped before the engine's handles"
            );
        }
    }

    /// CP-T1.8, decision 20: a replicated batch's pages are written into the log under the
    /// writer's pager (`apply_pages`, `Pager::wal_insert_frame`) over the page its cache keeps,
    /// which on the plain page path holds the very buffer the shared pages hold for every
    /// connection (decision 42). Do: through one pool on the plain page path, a reader reads a
    /// table in, a second reads it holding its snapshot open, a writer reads it; then the writer
    /// applies a new image of the table's root page, refused (rolled back), then committed, reading
    /// the table again between.
    /// Expect: the held snapshot reads the first image throughout; a reader that begins after the
    /// refused batch reads the first image; one that begins after the committed batch, the new.
    #[test]
    fn apply_pages_never_writes_over_a_page_the_shared_pages_hold() {
        let dir = tempfile::tempdir().unwrap();
        let sharing = Sharing::Pool(Arc::new(SharedPages::new(4096)));
        let db = Db::open_sharing(&dir.path().join("applied.db"), &sharing).unwrap();
        db.exec("CREATE TABLE t(v TEXT); INSERT INTO t VALUES ('first-image')")
            .unwrap();
        let mut root = None;
        db.query(
            "SELECT rootpage FROM sqlite_schema WHERE name = 't'",
            [],
            |row| {
                root = Some(row.get::<i64>(0).map_err(fail)?);
                Ok(false)
            },
        )
        .unwrap();
        let root = root.unwrap();
        let plain = |db: &Db| {
            db.conn
                .get_pager()
                .set_page_path(amphora_engine::PagePath::Plain)
        };
        let value = |db: &Db| {
            let mut value = None;
            db.query("SELECT v FROM t", [], |row| {
                value = Some(row.get::<String>(0).map_err(fail)?);
                Ok(false)
            })
            .unwrap();
            value.unwrap()
        };
        plain(&db);
        let seed = db.reader().unwrap();
        plain(&seed);
        assert_eq!(value(&seed), "first-image");
        let pinned = db.reader().unwrap();
        plain(&pinned);
        pinned.exec("BEGIN").unwrap();
        assert_eq!(value(&pinned), "first-image");
        let first = pinned.page(root).unwrap();
        // The new image is a database's own page, so its checks hold as a replicated one's do.
        let source = Db::open(&dir.path().join("source.db")).unwrap();
        source
            .exec("CREATE TABLE t(v TEXT); INSERT INTO t VALUES ('after-image')")
            .unwrap();
        source.exec("BEGIN").unwrap();
        assert_eq!(value(&source), "after-image");
        let second = source.page(root).unwrap();
        source.exec("ROLLBACK").unwrap();
        assert!(second != first);
        let fresh = |db: &Db| {
            let reader = db.reader().unwrap();
            plain(&reader);
            reader.exec("BEGIN").unwrap();
            let read = (value(&reader), reader.page(root).unwrap());
            reader.exec("ROLLBACK").unwrap();
            read
        };
        let pages = [(u32::try_from(root).unwrap(), second.clone())];
        // The batch's writer reads the table through the pool: its cache holds the pool's buffer
        // (the connection that made the table holds an image of its own).
        let mut writer = db.reader().unwrap();
        plain(&writer);
        assert_eq!(value(&writer), "first-image");
        let refused: anyhow::Result<()> =
            writer.apply_pages(&pages, |_| anyhow::bail!("refuse the batch"));
        assert!(refused.is_err());
        assert!(
            pinned.page(root).unwrap() == first,
            "the held snapshot's page changed under it"
        );
        let (late, late_page) = fresh(&db);
        assert_eq!(
            late, "first-image",
            "a refused batch's image reached the pool"
        );
        assert!(late_page == first);
        assert_eq!(value(&writer), "first-image");
        writer
            .apply_pages(&pages, |db| db.exec("CREATE TABLE applied(n)"))
            .unwrap();
        assert!(
            pinned.page(root).unwrap() == first,
            "the held snapshot's page changed under it"
        );
        assert_eq!(value(&pinned), "first-image");
        let (later, later_page) = fresh(&db);
        assert_eq!(later, "after-image");
        assert!(later_page != first);
        pinned.exec("ROLLBACK").unwrap();
    }

    /// U15/CP-T1.8: failure after raw pages and schema refresh must expose neither the imported
    /// catalog nor its rows. A later successful apply persists both through the real flusher.
    #[test]
    fn raw_page_failure_restores_catalog_and_success_persists_the_same_image() {
        let dir = tempfile::tempdir().unwrap();
        let mut source = Db::open(&dir.path().join("source.db")).unwrap();
        source
            .exec("CREATE TABLE replacement(value TEXT); INSERT INTO replacement VALUES ('seed')")
            .unwrap();
        let image = source.image_pages(1 << 20).unwrap();
        let target_path = dir.path().join("target.db");
        let mut target = Db::open(&target_path).unwrap();
        target
            .exec("CREATE TABLE original(value TEXT); INSERT INTO original VALUES ('retained'); CREATE TABLE discarded_one(n); CREATE TABLE discarded_two(n)")
            .unwrap();
        target.flusher()().unwrap();
        let failed: anyhow::Result<()> = target.apply_pages(&image, |db| {
            db.query("SELECT value FROM replacement", [], |row| {
                assert_eq!(row.get::<String>(0).unwrap(), "seed");
                Ok(false)
            })?;
            anyhow::bail!("refuse before imported pages receive their commit marker")
        });
        assert!(failed.is_err());
        target
            .query("SELECT value FROM original", [], |row| {
                assert_eq!(row.get::<String>(0).unwrap(), "retained");
                Ok(false)
            })
            .unwrap();
        assert!(
            target
                .query("SELECT value FROM replacement", [], |_| Ok(false))
                .is_err()
        );
        target
            .apply_pages(&image, |db| {
                db.exec("INSERT INTO replacement VALUES ('committed')")
            })
            .unwrap();
        target.flusher()().unwrap();
        let reader = target.reader().unwrap();
        reader
            .query("SELECT value FROM replacement WHERE rowid = 1", [], |row| {
                assert_eq!(row.get::<String>(0).unwrap(), "seed");
                Ok(false)
            })
            .unwrap();
        drop(reader);
        drop(target);
        let target = Db::open(&target_path).unwrap();
        let mut rows = Vec::new();
        target
            .query("SELECT value FROM replacement ORDER BY rowid", [], |row| {
                rows.push(row.get::<String>(0).unwrap());
                Ok(true)
            })
            .unwrap();
        assert_eq!(rows, ["seed", "committed"]);
        assert!(
            target
                .query("SELECT value FROM original", [], |_| Ok(false))
                .is_err()
        );
        // U05, CP-T1.8 (replication.md, "Raising the floor", d): a floor this group's members
        // didn't prove never enters replicated mode. An image carrying one where joins aren't
        // tracked is refused at install, rolled back before its marker; a database holding one
        // is refused as a replica at open.
        crate::database::bootstrap_db(&source).unwrap();
        source
            .exec("CREATE TABLE __amphora_application_floor (singleton INTEGER PRIMARY KEY, application TEXT NOT NULL, version INTEGER NOT NULL)")
            .unwrap();
        source
            .exec("INSERT INTO __amphora_application_floor VALUES(1, 'kiln.host-store', 6)")
            .unwrap();
        source.flusher()().unwrap();
        let floor_image = postcard::to_allocvec(&source.image_pages(1 << 20).unwrap()).unwrap();
        let mut replica = crate::replication::Machine::open(
            &dir.path().join("replica.db"),
            hyper_raft::proto::ConfState::default(),
        )
        .unwrap();
        let before = hyper_durable::StateMachine::durable(&replica);
        assert!(
            hyper_durable::StateMachine::install(
                &mut replica,
                &floor_image,
                hyper_durable::Point { index: 2, term: 1 },
                &hyper_raft::proto::ConfState::default(),
            )
            .is_err()
        );
        assert_eq!(hyper_durable::StateMachine::durable(&replica), before);
        assert_eq!(
            replica
                .read_db(|db| crate::database::installed_floor(db))
                .unwrap(),
            None
        );
        drop(replica);
        drop(source);
        let refusal = crate::replication::Machine::open(
            &dir.path().join("source.db"),
            hyper_raft::proto::ConfState::default(),
        )
        .err()
        .unwrap();
        assert!(
            matches!(&refusal, amphora_api::Refusal::Fenced(reason) if reason == "a floor not proven by this group's members; raise it again once joins are tracked"),
            "{refusal:?}"
        );
    }

    /// CP-T1.1 (store.md, decision 47): a reload of the log after an external restore is refused
    /// while the second segment is current, and otherwise drops what the replaced files kept and
    /// wraps both segments' files again. Do: a write in each segment, then one back on the first;
    /// a reload while the second is current, then one on the first; the mark put back, a switch
    /// into the second segment, a write and a flush. Expect: the first reload refused typed, the
    /// second done, the switch and the writes succeed, and every row is read back.
    #[test]
    fn a_restore_is_refused_while_the_second_segment_is_current_and_wraps_both_segments_again() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Db::open(&dir.path().join("restored.db")).unwrap();
        db.exec("CREATE TABLE t(x)").unwrap();
        db.exec("INSERT INTO t VALUES (1)").unwrap();
        db.flusher()().unwrap();
        assert!(db.restart_log().unwrap(), "into the second segment");
        assert_eq!(db.db.wal_segment(), SegmentId::Second);
        db.exec("INSERT INTO t VALUES (2)").unwrap();
        db.flusher()().unwrap();
        assert!(
            matches!(
                db.db.reload_wal_after_external_restore(),
                Err(LimboError::InvalidArgument(_))
            ),
            "refused while the second segment is current"
        );
        assert!(db.restart_log().unwrap(), "back into the first");
        assert_eq!(db.db.wal_segment(), SegmentId::First);
        db.exec("INSERT INTO t VALUES (3)").unwrap();
        db.flusher()().unwrap();
        // A pass frees the second segment the switch closed: a restore needs it free.
        db.checkpoint().unwrap();
        // The restore: the database's files as they are, the log's last frames in `-wal`.
        db.db.reload_wal_after_external_restore().unwrap();
        // A restore takes the mark that keeps plain SQLite out as absent (decision 45): a change
        // to page 1, copied into the file, puts it back before the log may switch again.
        db.exec("CREATE TABLE u(y)").unwrap();
        db.exec("INSERT INTO t VALUES (4)").unwrap();
        db.flusher()().unwrap();
        assert!(db.restart_log().unwrap(), "into the second segment again");
        assert_eq!(db.db.wal_segment(), SegmentId::Second);
        db.exec("INSERT INTO t VALUES (5)").unwrap();
        db.flusher()().unwrap();
        let mut rows = Vec::new();
        db.query("SELECT x FROM t ORDER BY x", [], |row| {
            rows.push(row.get::<i64>(0).unwrap());
            Ok(true)
        })
        .unwrap();
        assert_eq!(rows, vec![1, 2, 3, 4, 5]);
    }

    /// CP-T1.1 (store.md, decisions 45 and 47): a reload after an external restore is refused
    /// while the second segment is closing, the first current. Do: a write in the second segment,
    /// a read held on it, a switch back into the first. Expect: the reload refused typed.
    #[test]
    fn a_restore_is_refused_while_the_second_segment_is_closing() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Db::open(&dir.path().join("closing.db")).unwrap();
        db.exec("CREATE TABLE t(x)").unwrap();
        db.exec("INSERT INTO t VALUES (1)").unwrap();
        db.flusher()().unwrap();
        assert!(db.restart_log().unwrap(), "into the second segment");
        db.exec("INSERT INTO t VALUES (2)").unwrap();
        db.flusher()().unwrap();
        // A pass frees the first segment the switch closed: the read counts on the second alone.
        db.checkpoint().unwrap();
        let reader = db.reader().unwrap();
        reader.exec("BEGIN").unwrap();
        reader
            .query("SELECT count(*) FROM t", [], |_| Ok(true))
            .unwrap();
        assert!(db.restart_log().unwrap(), "back into the first");
        assert_eq!(db.db.wal_segment(), SegmentId::First);
        assert!(db.closing_reads() > 0, "the read holds the second closing");
        assert!(
            matches!(
                db.db.reload_wal_after_external_restore(),
                Err(LimboError::InvalidArgument(_))
            ),
            "refused while the second segment is closing"
        );
        reader.exec("COMMIT").unwrap();
    }

    /// CP-T1.1 (store.md, decisions 45 and 47): after an external restore the free second segment
    /// holds nothing of the log before it. Do: a write in the second segment, a switch back into
    /// the first and a write there, then a reload. Expect: before it, the second segment's
    /// generation reported as the one before the current; after it, none.
    #[test]
    fn after_a_restore_the_second_segment_reports_no_generation_before_the_restored_one() {
        let dir = tempfile::tempdir().unwrap();
        let mut db = Db::open(&dir.path().join("before.db")).unwrap();
        db.exec("CREATE TABLE t(x)").unwrap();
        db.exec("INSERT INTO t VALUES (1)").unwrap();
        db.flusher()().unwrap();
        assert!(db.restart_log().unwrap(), "into the second segment");
        db.exec("INSERT INTO t VALUES (2)").unwrap();
        db.flusher()().unwrap();
        assert!(db.restart_log().unwrap(), "back into the first");
        db.exec("INSERT INTO t VALUES (3)").unwrap();
        db.flusher()().unwrap();
        db.checkpoint().unwrap();
        assert!(
            db.db.wal_before().is_some(),
            "the second segment holds the generation before"
        );
        db.db.reload_wal_after_external_restore().unwrap();
        assert!(db.db.wal_before().is_none());
    }

    /// Flushes of a log's file by the order they began: held while their number is in `held`,
    /// failed once let go if it is in `failing`.
    #[derive(Default)]
    struct Gate {
        began: u64,
        held: Vec<u64>,
        failing: Vec<u64>,
    }

    /// Memory, its logs' files' flushes held and failed by the test ([`Gate`]).
    struct GatedIo {
        io: Arc<amphora_engine::MemoryIO>,
        gate: Arc<(std::sync::Mutex<Gate>, std::sync::Condvar)>,
    }

    struct GatedFile {
        file: Arc<dyn amphora_engine::File>,
        gate: Arc<(std::sync::Mutex<Gate>, std::sync::Condvar)>,
    }

    impl GatedIo {
        fn hold(&self, n: u64) {
            self.gate.0.lock().unwrap().held.push(n);
        }
        fn fail(&self, n: u64) {
            self.gate.0.lock().unwrap().failing.push(n);
        }
        fn let_go(&self, n: u64) {
            self.gate.0.lock().unwrap().held.retain(|&h| h != n);
            self.gate.1.notify_all();
        }
        fn began(&self) -> u64 {
            self.gate.0.lock().unwrap().began
        }
        /// Waits for `n` flushes to have begun.
        fn wait_began(&self, n: u64) {
            let mut gate = self.gate.0.lock().unwrap();
            while gate.began < n {
                gate = self.gate.1.wait(gate).unwrap();
            }
        }
    }

    impl amphora_engine::Clock for GatedIo {
        fn current_time_monotonic(&self) -> amphora_engine::MonotonicInstant {
            amphora_engine::Clock::current_time_monotonic(&*self.io)
        }
        fn current_time_wall_clock(&self) -> amphora_engine::WallClockInstant {
            amphora_engine::Clock::current_time_wall_clock(&*self.io)
        }
    }

    impl IO for GatedIo {
        fn open_file(
            &self,
            path: &str,
            flags: OpenFlags,
            direct: bool,
        ) -> amphora_engine::Result<Arc<dyn amphora_engine::File>> {
            let file = self.io.open_file(path, flags, direct)?;
            if !path.ends_with("-wal") {
                return Ok(file);
            }
            Ok(Arc::new(GatedFile {
                file,
                gate: Arc::clone(&self.gate),
            }))
        }
        fn remove_file(&self, path: &str) -> amphora_engine::Result<()> {
            self.io.remove_file(path)
        }
    }

    impl amphora_engine::File for GatedFile {
        fn lock_file(&self, exclusive: bool) -> amphora_engine::Result<()> {
            self.file.lock_file(exclusive)
        }
        fn unlock_file(&self) -> amphora_engine::Result<()> {
            self.file.unlock_file()
        }
        fn pread(&self, pos: u64, c: Completion) -> amphora_engine::Result<Completion> {
            self.file.pread(pos, c)
        }
        fn pwrite(
            &self,
            pos: u64,
            buffer: Arc<Buffer>,
            c: Completion,
        ) -> amphora_engine::Result<Completion> {
            self.file.pwrite(pos, buffer, c)
        }
        fn pwritev(
            &self,
            pos: u64,
            buffers: Vec<Arc<Buffer>>,
            c: Completion,
        ) -> amphora_engine::Result<Completion> {
            self.file.pwritev(pos, buffers, c)
        }
        fn sync(
            &self,
            c: Completion,
            sync_type: amphora_engine::io::FileSyncType,
        ) -> amphora_engine::Result<Completion> {
            let failing = {
                let (lock, moved) = &*self.gate;
                let mut gate = lock.lock().unwrap();
                let n = gate.began;
                gate.began += 1;
                moved.notify_all();
                while gate.held.contains(&n) {
                    gate = moved.wait(gate).unwrap();
                }
                gate.failing.contains(&n)
            };
            if failing {
                return Err(LimboError::CompletionError(CompletionError::IOError(
                    std::io::ErrorKind::Other,
                    "injected flush failure",
                )));
            }
            self.file.sync(c, sync_type)
        }
        fn size(&self) -> amphora_engine::Result<u64> {
            self.file.size()
        }
        fn truncate(&self, len: u64, c: Completion) -> amphora_engine::Result<Completion> {
            self.file.truncate(len, c)
        }
    }

    /// CP-T1.1 (store.md, decision 9; `rev-w2-wb-r3-agy` P0 #1): the flushes of one database by
    /// different flushers (a store's, a shipper's) are ordered together, and a synchronous one
    /// (`Local::keep_holding`'s, a shipper's) returns only once every older one settled. Do: a
    /// store's flush held on the disk; a commit; a shipper's flush, waiting for the held one's sync
    /// of the log's file (decision 47); the held flush failing; then another flush. Expect: nothing
    /// made durable past the held flush while it runs or after it fails; the shipper's flush
    /// refused once the held one fails, never well; the later flush refused.
    #[test]
    fn flushes_by_every_flusher_of_a_database_are_ordered_together() {
        let io = Arc::new(GatedIo {
            io: Arc::new(amphora_engine::MemoryIO::new()),
            gate: Arc::default(),
        });
        let db = Db::open_with(Path::new("ordered.db"), io.clone()).unwrap();
        db.exec("CREATE TABLE t(x)").unwrap();
        db.flusher()().unwrap();
        let durable = db.durable_frame();
        assert!(durable.is_some());
        db.exec("INSERT INTO t VALUES (1)").unwrap();
        let held = io.began();
        io.hold(held);
        let store = db.flusher();
        let store = std::thread::spawn(store);
        io.wait_began(held + 1);
        db.exec("INSERT INTO t VALUES (2)").unwrap();
        let shipped = std::thread::spawn(db.flusher());
        assert_eq!(
            db.durable_frame(),
            durable,
            "the shipper's flush began behind the store's, still under way"
        );
        io.fail(held);
        io.let_go(held);
        assert!(store.join().unwrap().is_err());
        assert!(
            shipped.join().unwrap().is_err(),
            "the shipper's flush settles behind the store's failed one: refused"
        );
        assert_eq!(
            db.durable_frame(),
            durable,
            "nothing durable past the failed flush"
        );
        assert!(db.flusher()().is_err(), "every later flush is refused");
    }

    /// A store's engine over a [`Db`]: each row a value inserted, its flushes settled apart.
    struct Values {
        db: Db,
    }

    impl crate::store::Engine for Values {
        type Row = String;
        type Reader = ();
        fn key(row: &String) -> &str {
            row
        }
        fn row_bytes(_: &String) -> usize {
            0
        }
        fn apply(&mut self, rows: &[String]) -> anyhow::Result<usize> {
            for row in rows {
                self.db.exec(&format!("INSERT INTO t VALUES ('{row}')"))?;
            }
            Ok(rows.len())
        }
        fn settled_flusher(&self) -> Option<crate::store::SettledFlush> {
            Some(self.db.settled_flusher())
        }
    }

    /// CP-T1.1 (store.md, decision 9; `rev-w2-wb-r3-agy` P0 #1): a store's flush settles only
    /// behind every older flush of its database, a shipper's too. Do: a shipper's flush held on
    /// the disk, failing; a store on the same database, its flush of a put waiting for the
    /// shipper's sync of the log's file (decision 47); the shipper's flush let go. Expect: the put
    /// never acknowledged durable, refused (`Refused::Disk`) once the shipper's flush failed.
    #[test]
    fn a_store_acknowledges_nothing_an_older_failed_flush_of_a_shipper_dropped() {
        let io = Arc::new(GatedIo {
            io: Arc::new(amphora_engine::MemoryIO::new()),
            gate: Arc::default(),
        });
        let db = Db::open_with(Path::new("shipped.db"), io.clone()).unwrap();
        db.exec("CREATE TABLE t(x)").unwrap();
        db.flusher()().unwrap();
        db.exec("INSERT INTO t VALUES ('shipped')").unwrap();
        let held = io.began();
        io.hold(held);
        io.fail(held);
        let shipper = std::thread::spawn(db.flusher());
        io.wait_began(held + 1);
        let store =
            crate::store::Store::start(Values { db }, crate::store::Config::default()).unwrap();
        let put = store.put(vec!["stored".to_owned()]).unwrap();
        // A hang guard only: the put commits while the shipper's flush is held.
        store
            .committed(Some("stored"), Instant::now() + Duration::from_secs(3600))
            .unwrap();
        let asked = std::thread::spawn({
            let store = store.clone();
            // A hang guard only: the answer comes once the shipper's flush fails.
            move || store.durable(&put, Instant::now() + Duration::from_secs(3600))
        });
        io.let_go(held);
        assert!(
            shipper.join().unwrap().is_err(),
            "the shipper's flush failed"
        );
        assert_eq!(asked.join().unwrap(), Err(crate::store::Refused::Disk));
    }

    /// AC-T1.8.D1, T-T1.10.L4 (store.md, decision 45): an image is the database as of when it is
    /// taken, whichever segment of the log holds its pages. Do: a database whose file holds one
    /// table; a second table, of more pages than the file holds, committed and not copied; the log
    /// switched, so that the segment holding it closes uncopied; an image taken on the writer's own
    /// connection, after a write to it, and applied to a new database. Expect: its bytes are its
    /// pages', and every row of both tables is there.
    #[test]
    fn an_image_holds_the_pages_of_a_closing_segment_not_yet_copied() {
        let dir = tempfile::tempdir().unwrap();
        let mut source = Db::open(&dir.path().join("source.db")).unwrap();
        source.exec("CREATE TABLE kept(value)").unwrap();
        source.flusher()().unwrap();
        source.checkpoint().unwrap();
        source.exec("CREATE TABLE spread(data)").unwrap();
        source
            .exec("INSERT INTO spread SELECT zeroblob(3000) FROM (WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x<200) SELECT x FROM n)")
            .unwrap();
        assert!(source.switch_log().unwrap(), "the log didn't switch");
        assert!(!source.closing_copied(), "the closing segment was copied");
        source.exec("INSERT INTO kept VALUES (7)").unwrap();
        let bytes = source.image_bytes().unwrap();
        let image = source.image_pages(1 << 30).unwrap();
        assert_eq!(
            bytes,
            image.iter().map(|(_, page)| page.len()).sum::<usize>()
        );
        let mut target = Db::open(&dir.path().join("target.db")).unwrap();
        target
            .apply_pages(&image, |db| db.exec("CREATE TABLE applied(n)"))
            .unwrap();
        let count = |sql: &'static str| {
            let mut count = 0;
            target
                .query(sql, [], |row| {
                    count = row.get::<i64>(0).unwrap();
                    Ok(false)
                })
                .unwrap();
            count
        };
        assert_eq!(count("SELECT count(*) FROM spread"), 200);
        assert_eq!(count("SELECT value FROM kept"), 7);
    }

    /// U05/U15, bug 68a308b7: Db::exec of a statement its deadline interrupts reports the
    /// engine's interrupt, never busy, which is another connection's activity
    /// (sqlite.org/rescode.html: SQLITE_INTERRUPT, SQLITE_BUSY). Do: exec a long insert under a
    /// deadline already past, then the same through Db::query's own runner. Expect:
    /// LimboError::Interrupt from both, nothing of either inserted, and the writer usable after.
    #[test]
    fn exec_and_query_report_a_deadline_interrupt_as_an_interrupt() {
        let mut db = Db::open_with(
            Path::new(":memory:interrupt"),
            Arc::new(amphora_engine::MemoryIO::new()),
        )
        .unwrap();
        db.exec("CREATE TABLE numbers(n)").unwrap();
        const LONG: &str = "INSERT INTO numbers WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM n WHERE x < 10000000) SELECT x FROM n";
        let exec = db.transaction(|db| {
            let _deadline = db.deadline(Instant::now());
            db.exec(LONG)
        });
        let error = exec.unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<LimboError>(),
                Some(LimboError::Interrupt)
            ),
            "{error:#}"
        );
        let query = db.transaction(|db| {
            let _deadline = db.deadline(Instant::now());
            db.query(LONG, [], |_| Ok(true))
        });
        let error = query.unwrap_err();
        assert!(
            matches!(
                error.downcast_ref::<LimboError>(),
                Some(LimboError::Interrupt)
            ),
            "{error:#}"
        );
        db.transaction(|db| db.exec("INSERT INTO numbers VALUES (1)"))
            .unwrap();
        let mut count = 0;
        db.query("SELECT count(*) FROM numbers", [], |row| {
            count = row.get::<i64>(0).unwrap();
            Ok(false)
        })
        .unwrap();
        assert_eq!(count, 1);
    }

    /// U05/U15: an expired SQL VM is interrupted and the guard clears before rollback,
    /// leaving the same writer usable for the next transaction.
    #[test]
    fn deadline_interrupts_sql_and_cleanup_remains_usable() {
        let mut db = Db::open_with(
            Path::new(":memory:deadline"),
            Arc::new(amphora_engine::MemoryIO::new()),
        )
        .unwrap();
        db.exec("CREATE TABLE retained(n)").unwrap();
        let result = db.transaction(|db| {
            let _deadline = db.deadline(Instant::now());
            db.query_owned("WITH RECURSIVE numbers(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM numbers WHERE n < 10000000) SELECT sum(n) FROM numbers", [], |_| Ok(true))
        });
        assert!(result.unwrap_err().to_string().contains("interrupt"));
        db.transaction(|db| db.exec("INSERT INTO retained VALUES (42)"))
            .unwrap();
        db.query("SELECT n FROM retained", [], |row| {
            assert_eq!(row.get::<i64>(0).unwrap(), 42);
            Ok(false)
        })
        .unwrap();

        // A hard page refusal rolls the entire attempt back before the writer is reused.
        let refused = db.compaction_attempt(1, false, |db| {
            db.exec("CREATE TABLE oversized(payload BLOB); INSERT INTO oversized VALUES (zeroblob(65536))")
        }).unwrap_err();
        assert!(matches!(
            refused.downcast_ref::<LimboError>(),
            Some(LimboError::TransactionPageLimit { .. })
        ));
        assert!(
            db.query("SELECT * FROM oversized", [], |_| Ok(false))
                .is_err()
        );
        db.transaction(|db| db.exec("INSERT INTO retained VALUES (43)"))
            .unwrap();

        // An actual cleanup interruption fences every later SQL route, including a reader
        // created before the failure. Clearing the interrupt cannot clear owner fencing.
        let reader = db.reader().unwrap();
        let failed: anyhow::Result<((), Pages)> = db.compaction_attempt(100, false, |db| {
            db.exec("INSERT INTO retained VALUES (44)")?;
            db.conn.set_progress_handler(1, Some(Box::new(|| true)));
            anyhow::bail!("force rollback after the application error")
        });
        assert!(matches!(
            failed.unwrap_err().downcast_ref::<amphora_api::Refusal>(),
            Some(amphora_api::Refusal::Fenced(_))
        ));
        db.conn.set_progress_handler(0, None);
        assert!(db.exec("INSERT INTO retained VALUES (45)").is_err());
        assert!(
            db.query_owned("SELECT n FROM retained", [], |_| Ok(false))
                .is_err()
        );
        assert!(db.column_count("SELECT n FROM retained").is_err());
        assert!(db.reader().is_err());
        assert!(
            reader
                .query("SELECT n FROM retained", [], |_| Ok(false))
                .is_err()
        );
        assert!(db.apply_pages(&[], |_| Ok(())).is_err());
    }

    /// MB.1 (decision 26): the bytes of images the process's pool keeps are a quarter of the limit
    /// however small, while its pages keep `default_pages`' floor. Do: size for 64 MiB, 16 MiB,
    /// 4 MiB, none said and `u64::MAX`. Expect: 16 MiB, 4 MiB, 1 MiB, 256 MiB, and no overflow.
    #[test]
    fn mb_1_the_process_pool_keeps_a_quarter_of_its_memory_in_bytes() {
        assert_eq!(pool_bytes(Some(64 << 20)), 16 << 20);
        assert_eq!(pool_bytes(Some(16 << 20)), 4 << 20);
        assert_eq!(pool_bytes(Some(4 << 20)), 1 << 20);
        assert_eq!(pool_bytes(None), 256 << 20);
        assert!(pool_bytes(Some(u64::MAX)) > 0);
    }

    /// One integer `sql` answers through a fresh reader of `db`.
    fn one(db: &Db, sql: &'static str) -> i64 {
        let reader = db.reader().unwrap();
        let mut got = 0i64;
        reader
            .query(sql, [], |row| {
                got = row.get::<i64>(0).unwrap();
                Ok(false)
            })
            .unwrap();
        got
    }

    /// MB.1 (`AC-MB.1.1`, `AC-MB.1.2`): a database of 64 KiB pages and one of 4 KiB pages share
    /// the pool a 64 MiB modeled process limit makes. Do: write 24 MB into each and read both
    /// whole through fresh readers; lower the limit to 4 MiB and read both whole again. Expect:
    /// whole answers, at most 16 MiB of images kept (by count, 1,102 64 KiB images, 72,220,672
    /// bytes, were), then at most 1 MiB once the limit has fallen.
    #[test]
    fn mb_1_mixed_page_sizes_share_a_pool_within_a_quarter_of_a_modeled_limit() {
        let modeled = Arc::new(std::sync::atomic::AtomicU64::new(64 << 20));
        let said = modeled.clone();
        let pool = pool_following(move || Some(said.load(Ordering::SeqCst)));
        assert_eq!(pool.capacity(), 4096);
        assert_eq!(pool.byte_limit(), 16 << 20);
        let dir = tempfile::tempdir().unwrap();
        let mut dbs = Vec::new();
        for (name, page_size, rows, row_bytes) in [
            ("large.db", 65_536i64, 400i64, 60_000i64),
            ("small.db", 4096, 6000, 4000),
        ] {
            let path = dir.path().join(name);
            {
                let mut db = Db::open(&path).unwrap();
                db.exec(&format!("PRAGMA page_size = {page_size}")).unwrap();
                db.exec("CREATE TABLE items(id INTEGER PRIMARY KEY, v BLOB)")
                    .unwrap();
                db.exec(&format!(
                    "INSERT INTO items(id, v) \
                     WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < {rows}) \
                     SELECT x, randomblob({row_bytes}) FROM n"
                ))
                .unwrap();
                db.flusher()().unwrap();
                let _ = db.checkpoint().unwrap();
            }
            let db = Db::open(&path).unwrap();
            assert_eq!(one(&db, "PRAGMA page_size"), page_size);
            db.share_pages_in(&pool).unwrap();
            dbs.push((db, rows * row_bytes));
        }
        let scan = "SELECT SUM(length(v)) FROM items";
        for (db, written) in &dbs {
            assert_eq!(one(db, scan), *written);
            assert!(pool.bytes() <= 16 << 20, "{} bytes kept", pool.bytes());
        }
        assert!(pool.counts().added > 0 && pool.bytes() > 1 << 20);
        modeled.store(4 << 20, Ordering::SeqCst);
        for (db, written) in &dbs {
            assert_eq!(one(db, scan), *written);
        }
        assert_eq!(pool.byte_limit(), 1 << 20);
        assert!(
            pool.bytes() <= 1 << 20,
            "{} bytes kept after the fall",
            pool.bytes()
        );
    }

    /// Decision 46: `Db::open` keeps its pages to itself while the process's entry points share.
    /// Do: open two databases with `Db::open`; share one's pages in a pool of 128, pack the
    /// other's log; write and read a row in each; share the first again. Expect: each reads its
    /// row back, and the second share is refused.
    #[test]
    fn db_open_still_shares_on_request_and_packs_its_log() {
        let dir = tempfile::tempdir().unwrap();
        let shared = Db::open(&dir.path().join("shared.db")).unwrap();
        shared.share_pages(128).unwrap();
        let packed = Db::open(&dir.path().join("packed.db")).unwrap();
        packed.log_format(LogFormat::Packed).unwrap();
        for db in [&shared, &packed] {
            db.exec("CREATE TABLE t(x INTEGER); INSERT INTO t VALUES (7)")
                .unwrap();
            db.flusher()().unwrap();
            assert_eq!(one(db, "SELECT x FROM t"), 7);
        }
        assert!(shared.share_pages(128).is_err());
    }

    /// Do: size the process's pool for 32 GiB, for 16 MiB, for none said and for more than a
    /// `usize` holds. Expect: a quarter in 4 KiB pages, the floor, the fallback, and no overflow
    /// (decision 26; AC-T1.13.4: reads at their latency).
    #[test]
    fn the_process_pool_is_a_quarter_of_its_memory() {
        assert_eq!(default_pages(Some(32 << 30)), (8 << 30) / 4096);
        assert_eq!(default_pages(Some(16 << 20)), MIN_PROCESS_PAGES);
        assert_eq!(default_pages(None), UNKNOWN_MEMORY_PAGES);
        assert!(default_pages(Some(u64::MAX)) >= MIN_PROCESS_PAGES);
    }

    /// W3E red-first: a long-lived snapshot reader held open across 1,000 single-row overwrites
    /// and WAL restarts sees its original snapshot intact while `SharedPages` reclaims every
    /// superseded WAL frame and retired generation (bounded resident bytes, never hoarding 1,000
    /// dead frame versions for a 2-page table).
    #[test]
    fn w3e_snapshot_reader_vs_1000_overwrites_bounds_shared_pages_across_wal_restarts() {
        let query_i64 = |conn: &Db, sql: &'static str| -> i64 {
            let mut got = 0i64;
            conn.query(sql, [], |row| {
                got = row.get::<i64>(0).unwrap();
                Ok(false)
            })
            .unwrap();
            got
        };
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedPages::new(16_384));
        let sharing = Sharing::Pool(Arc::clone(&pool));
        let mut writer = Db::open_sharing(&dir.path().join("overwrites.db"), &sharing).unwrap();
        writer
            .exec(
                "CREATE TABLE kv(id INTEGER PRIMARY KEY, v INTEGER); INSERT INTO kv VALUES (1, 0)",
            )
            .unwrap();
        writer.flusher()().unwrap();
        let _ = writer.checkpoint().unwrap();

        // Snapshot reader pins v = 1 while the writer performs 1,000 overwrites.
        writer.exec("UPDATE kv SET v = 1 WHERE id = 1").unwrap();
        let snapshot_reader = writer.reader().unwrap();
        snapshot_reader.exec("BEGIN").unwrap();
        assert_eq!(
            query_i64(&snapshot_reader, "SELECT v FROM kv WHERE id = 1"),
            1
        );

        let live_reader = writer.reader().unwrap();
        let mut checkpointer = writer.reader().unwrap();
        for n in 2..=1000i64 {
            writer
                .exec(&format!("UPDATE kv SET v = {n} WHERE id = 1"))
                .unwrap();
            assert_eq!(query_i64(&live_reader, "SELECT v FROM kv WHERE id = 1"), n);
            if n % 250 == 0 {
                writer.flusher()().unwrap();
                let _ = checkpointer.checkpoint().unwrap();
                let _ = writer.restart_log().unwrap();
            }
        }

        // Snapshot isolation: the long-lived reader still observes its pinned snapshot v = 1.
        assert_eq!(
            query_i64(&snapshot_reader, "SELECT v FROM kv WHERE id = 1"),
            1
        );
        snapshot_reader.exec("COMMIT").unwrap();

        // Now release the old generation via flush + checkpoint + restart.
        writer.flusher()().unwrap();
        let _ = checkpointer.checkpoint().unwrap();
        let _ = writer.restart_log().unwrap();
        let _ = checkpointer.checkpoint().unwrap();
        assert_eq!(
            query_i64(&live_reader, "SELECT v FROM kv WHERE id = 1"),
            1000
        );

        // A 2-page table must not retain hundreds of dead superseded WAL frames in SharedPages.
        let page_count = usize::try_from(query_i64(&live_reader, "PRAGMA page_count")).unwrap();
        let max_expected_pages = page_count.saturating_mul(2).max(4);
        assert!(
            pool.len() <= max_expected_pages,
            "SharedPages hoarded {} entries ({} bytes) for a {page_count}-page table",
            pool.len(),
            pool.bytes()
        );
        assert!(
            pool.bytes() <= max_expected_pages * 4096,
            "SharedPages retained {} bytes for a {page_count}-page table",
            pool.bytes()
        );
    }

    /// W3E: proves a reader's `PageCache` drops superseded WAL-frame `Arc<Buffer>` references on
    /// snapshot advance (and idle-reader backfill/restart sweep) so strong count reaches 0, while
    /// retaining hot clean `Version::File` pages across unrelated queries (Decision 42).
    #[test]
    fn w3e_reader_wal_frame_buffer_drops_on_snapshot_advance_preserving_clean_file_pages() {
        let query_i64 = |conn: &Db, sql: &'static str| -> i64 {
            let mut got = 0i64;
            conn.query(sql, [], |row| {
                got = row.get::<i64>(0).unwrap();
                Ok(false)
            })
            .unwrap();
            got
        };
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedPages::new(16_384));
        let sharing = Sharing::Pool(Arc::clone(&pool));
        let mut writer = Db::open_sharing(&dir.path().join("buf_drop.db"), &sharing).unwrap();
        writer
            .exec(
                "CREATE TABLE cold(id INTEGER PRIMARY KEY, v INTEGER); \
                 INSERT INTO cold VALUES (1, 111); \
                 CREATE TABLE hot(id INTEGER PRIMARY KEY, v INTEGER); \
                 INSERT INTO hot VALUES (1, 1);",
            )
            .unwrap();
        writer.flusher()().unwrap();
        let _ = writer.checkpoint().unwrap();
        let _ = writer.restart_log().unwrap();
        let _ = writer.checkpoint().unwrap();

        let cold_root = usize::try_from(query_i64(
            &writer,
            "SELECT rootpage FROM sqlite_schema WHERE name = 'cold'",
        ))
        .unwrap();
        let hot_root = usize::try_from(query_i64(
            &writer,
            "SELECT rootpage FROM sqlite_schema WHERE name = 'hot'",
        ))
        .unwrap();

        // Commit a WAL frame for `hot` so readers load `hot_root` as a WAL frame and `cold_root` as File.
        writer.exec("UPDATE hot SET v = 2 WHERE id = 1").unwrap();

        let active_reader = writer.reader().unwrap();
        let idle_reader = writer.reader().unwrap();
        assert_eq!(
            query_i64(&active_reader, "SELECT v FROM cold WHERE id = 1"),
            111
        );
        assert_eq!(
            query_i64(&active_reader, "SELECT v FROM hot WHERE id = 1"),
            2
        );
        assert_eq!(query_i64(&idle_reader, "SELECT v FROM hot WHERE id = 1"), 2);

        // Capture a weak ref to the exact WAL-frame Arc<Buffer> cached in `active_reader` and `SharedPages`.
        let old_wal_weak = {
            let page = active_reader
                .conn
                .get_pager()
                .cache_get(hot_root)
                .unwrap()
                .expect("hot root page should be cached in reader");
            assert!(page.has_shared_wal_version());
            Arc::downgrade(page.get().buffer().expect("loaded buffer"))
        };
        assert!(old_wal_weak.upgrade().is_some());

        // Overwrite `hot`: `SharedPages` evicts the superseded WAL frame immediately.
        writer.exec("UPDATE hot SET v = 3 WHERE id = 1").unwrap();

        // Advance `active_reader`'s snapshot via a `cold` query: drops superseded `hot` WAL buffer
        // while keeping `cold_root` cached in `active_reader`'s private PageCache.
        assert_eq!(
            query_i64(&active_reader, "SELECT v FROM cold WHERE id = 1"),
            111
        );
        assert!(
            active_reader
                .conn
                .get_pager()
                .cache_get(cold_root)
                .unwrap()
                .is_some(),
            "clean Version::File page must remain cached in reader PageCache"
        );
        assert!(
            active_reader
                .conn
                .get_pager()
                .cache_get(hot_root)
                .unwrap()
                .is_none(),
            "superseded WAL page must be dropped from active reader PageCache"
        );

        // Flush + checkpoint backfill sweeps idle readers too -> old WAL Arc<Buffer> strong_count == 0.
        writer.flusher()().unwrap();
        let mut checkpointer = writer.reader().unwrap();
        let _ = checkpointer.checkpoint().unwrap();
        assert!(
            old_wal_weak.upgrade().is_none(),
            "superseded WAL-frame Arc<Buffer> must drop to strong_count == 0 after advance & backfill"
        );
        assert_eq!(query_i64(&idle_reader, "SELECT v FROM hot WHERE id = 1"), 3);
    }

    /// W3E: `Db::open_postgres_sharing` opens a PostgreSQL-dialect database with shared pages,
    /// `keep_wal_writes`, concurrent readers, and clean reopen persistence.
    #[test]
    fn w3e_open_postgres_sharing_supports_dialect_shared_pool_wal_writes_and_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("pg_shared.db");
        let pool = Arc::new(SharedPages::new(4096));

        {
            let db = Db::open_postgres_sharing(&path, &Sharing::Pool(Arc::clone(&pool))).unwrap();
            db.exec(
                "CREATE TABLE pg_items (id int4 PRIMARY KEY, active boolean NOT NULL, name text NOT NULL)",
            )
            .unwrap();
            db.exec("INSERT INTO pg_items VALUES (1, true, 'alpha'), (2, false, 'beta')")
                .unwrap();

            // Verify PostgreSQL catalog metadata and type validation are live under PostgresDialect.
            let mut rel_count = 0i64;
            db.query(
                "SELECT count(*) FROM pg_class WHERE relname = 'pg_items'",
                [],
                |row| {
                    rel_count = row.get::<i64>(0).unwrap();
                    Ok(false)
                },
            )
            .unwrap();
            assert_eq!(rel_count, 1);
            assert!(
                db.exec("CREATE TABLE bad_pg_type (x nonexistent_pg_type_xyz)")
                    .is_err(),
                "PostgresDialect must reject unknown column types"
            );

            // Reader shares pages through the pool and sees committed rows.
            let reader = db.reader().unwrap();
            let mut rows = Vec::new();
            reader
                .query("SELECT id, name FROM pg_items ORDER BY id", [], |row| {
                    rows.push((row.get::<i64>(0).unwrap(), row.get::<String>(1).unwrap()));
                    Ok(true)
                })
                .unwrap();
            assert_eq!(
                rows,
                vec![(1, "alpha".to_string()), (2, "beta".to_string())]
            );
            assert!(
                pool.counts().added > 0,
                "reader must share pages through the pool"
            );

            // Flush durable WAL writes (`keep_wal_writes`) before closing.
            db.flusher()().unwrap();
        }
        assert_eq!(
            pool.len(),
            0,
            "closing the PostgreSQL Db must release all its pages from the pool"
        );

        // Reopen with Sharing::Process and verify persisted PostgreSQL schema and rows.
        let reopened = Db::open_postgres_sharing(&path, &Sharing::Process).unwrap();
        let mut names = Vec::new();
        reopened
            .query("SELECT name FROM pg_items WHERE active = true", [], |row| {
                names.push(row.get::<String>(0).unwrap());
                Ok(true)
            })
            .unwrap();
        assert_eq!(names, vec!["alpha".to_string()]);
    }

    /// W3E-3b: shared-mode `Db::reader()` and `Db::opener()` size private L1 `PageCache` to
    /// `CacheSize::MIN` (`MINIMUM_PAGE_CACHE_SIZE_IN_PAGES = 200`), while `Sharing::Off` retains
    /// `READER_PAGES` (`2000`).
    #[test]
    fn w3e3b_shared_readers_use_minimum_page_cache_while_unshared_keeps_reader_pages() {
        let min_pages = amphora_engine::storage::sqlite3_ondisk::CacheSize::MIN;
        let dir = tempfile::tempdir().unwrap();

        // Sharing::Off keeps READER_PAGES (2000) for readers while checkpointer uses CHECKPOINTER_PAGES (200).
        let unshared = Db::open(&dir.path().join("off.db")).unwrap();
        assert_eq!(
            unshared.reader().unwrap().cache_pages().unwrap(),
            READER_PAGES
        );
        assert_eq!(
            unshared.opener()().unwrap().cache_pages().unwrap(),
            READER_PAGES
        );
        assert_eq!(
            unshared.checkpointer().unwrap().cache_pages().unwrap(),
            CHECKPOINTER_PAGES
        );

        // Enabling sharing later via `share_pages_in` switches new readers/openers to `min_pages`.
        let late_pool = Arc::new(SharedPages::new(4096));
        unshared.share_pages_in(&late_pool).unwrap();
        assert_eq!(unshared.reader().unwrap().cache_pages().unwrap(), min_pages);
        assert_eq!(
            unshared.opener()().unwrap().cache_pages().unwrap(),
            min_pages
        );

        // Sharing::Pool uses `min_pages`.
        let pool = Arc::new(SharedPages::new(4096));
        let pooled = Db::open_sharing(&dir.path().join("pool.db"), &Sharing::Pool(pool)).unwrap();
        assert_eq!(pooled.reader().unwrap().cache_pages().unwrap(), min_pages);
        assert_eq!(pooled.opener()().unwrap().cache_pages().unwrap(), min_pages);

        // Sharing::Process uses `min_pages`.
        let process = Db::open_sharing(&dir.path().join("proc.db"), &Sharing::Process).unwrap();
        assert_eq!(process.reader().unwrap().cache_pages().unwrap(), min_pages);
        assert_eq!(
            process.opener()().unwrap().cache_pages().unwrap(),
            min_pages
        );
    }

    /// W3E-3b: 20 back-to-back full-table `LIKE` scans over a 20,000-row table through a shared
    /// `Db::reader()` keep `SharedPages` strictly bounded (not promoting the whole table).
    #[test]
    fn w3e3b_twenty_like_scans_on_shared_db_reader_keep_pool_bounded() {
        let dir = tempfile::tempdir().unwrap();
        let pool = Arc::new(SharedPages::new((1 << 30) / 4096));
        let mut writer = Db::open_sharing(
            &dir.path().join("scans.db"),
            &Sharing::Pool(Arc::clone(&pool)),
        )
        .unwrap();
        writer
            .exec("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL)")
            .unwrap();
        writer
            .exec(
                "INSERT INTO t(id, v) \
                 WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 20000) \
                 SELECT x, hex(zeroblob(100)) FROM n",
            )
            .unwrap();
        writer.flusher()().unwrap();
        let _ = writer.checkpoint().unwrap();

        let reader = writer.reader().unwrap();
        for _ in 0..20 {
            let mut count = -1i64;
            reader
                .query(
                    "SELECT count(*), sum(length(v)) FROM t WHERE v LIKE '%zzz%'",
                    [],
                    |row| {
                        count = row.get::<i64>(0).unwrap();
                        Ok(false)
                    },
                )
                .unwrap();
            assert_eq!(count, 0);
        }
        assert!(
            pool.len() <= 2 * 256,
            "20 LIKE scans promoted {} pages in SharedPages (expected <= 512)",
            pool.len()
        );
    }

    /// W3E-3b R2: `Db::reader_pages()`, `Db::reader_pages_probe()`, and `Db::checkpointer_opener()`
    /// track live `SharedPages` attachment (including late `share_pages_in`), while
    /// `checkpointer_opener()` always sizes to `CHECKPOINTER_PAGES`.
    #[test]
    fn w3e3b_r2_reader_pages_probe_and_checkpointer_opener() {
        let dir = tempfile::tempdir().unwrap();
        let unshared = Db::open(&dir.path().join("off.db")).unwrap();
        let probe = unshared.reader_pages_probe();
        assert_eq!(unshared.reader_pages(), READER_PAGES);
        assert_eq!(probe(), READER_PAGES);
        assert_eq!(
            unshared.checkpointer_opener()()
                .unwrap()
                .cache_pages()
                .unwrap(),
            CHECKPOINTER_PAGES
        );

        let pool = Arc::new(SharedPages::new(4096));
        unshared.share_pages_in(&pool).unwrap();
        assert_eq!(unshared.reader_pages(), SHARED_READER_PAGES);
        assert_eq!(probe(), SHARED_READER_PAGES);
        assert_eq!(
            unshared.checkpointer_opener()()
                .unwrap()
                .cache_pages()
                .unwrap(),
            CHECKPOINTER_PAGES
        );
        drop(unshared);
        assert_eq!(probe(), READER_PAGES);
    }

    fn c4_ints(db: &Db, sql: &'static str) -> Vec<i64> {
        let mut out = Vec::new();
        db.query(sql, [], |row| {
            out.push(row.get::<i64>(0)?);
            Ok(true)
        })
        .unwrap();
        out
    }

    /// One write of a batch as the leader stages it: in a transaction of its own over `overlay`,
    /// whose pages, if it wrote any, join the overlay for the writes after it.
    fn c4_stage(
        db: &mut Db,
        overlay: &mut ReadOverlay,
        cap: usize,
        sql: &str,
    ) -> anyhow::Result<(Pages, Traced)> {
        let (_, pages, traced) =
            db.prepare_traced(cap, 1024, Some(Arc::new(overlay.clone())), |tx| {
                tx.exec(sql)
            })?;
        for (page, image) in &pages {
            overlay.insert(*page, Arc::from(image.as_slice()));
        }
        Ok((pages, traced))
    }

    /// C4 (replication.md, "Decision (C4)"; AC-T1.10.R4 for the no-op): with process-shared pages,
    /// under both page paths, do stage a batch on one `Db`, each write in a transaction of its own
    /// reading the pages of the writes before it through the overlay: two increments of one row;
    /// an `INSERT OR ROLLBACK` and a plain `UNIQUE` conflict; a zero-match `UPDATE`; two writes
    /// each near the byte cap and one past it; then apply the writes that wrote, in order, as the
    /// log does. Expect: each failure its own error with the overlay unchanged; the no-op no
    /// pages; the cap charged to each write alone; page 1 as the overlay held it before a write;
    /// nothing committed before the apply; and after it, both increments and every successful
    /// write, nothing of the failed ones.
    #[test]
    fn c4_isolated_overlay_writes_chain_and_fail_alone() {
        for path in [
            amphora_engine::PagePath::Today,
            amphora_engine::PagePath::Plain,
        ] {
            let dir = tempfile::tempdir().unwrap();
            let mut db = Db::open_sharing(&dir.path().join("c4.db"), &Sharing::Process).unwrap();
            db.conn.get_pager().set_page_path(path);
            db.exec("CREATE TABLE c(id INTEGER PRIMARY KEY, n INTEGER NOT NULL)")
                .unwrap();
            db.exec("CREATE TABLE u(k INTEGER PRIMARY KEY, b BLOB)")
                .unwrap();
            db.exec("INSERT INTO c VALUES (1, 0)").unwrap();
            db.exec("INSERT INTO u VALUES (1, x'00')").unwrap();
            db.exec("CREATE TABLE m(x INTEGER NOT NULL)").unwrap();
            db.exec("INSERT INTO m VALUES (0)").unwrap();
            let cap = 64 * 1024;
            let mut overlay = ReadOverlay::new();
            let increment = "UPDATE c SET n = n + 1 WHERE id = 1";
            let (a, _) = c4_stage(&mut db, &mut overlay, cap, increment).unwrap();
            let (b, _) = c4_stage(&mut db, &mut overlay, cap, increment).unwrap();
            assert!(!a.is_empty() && !b.is_empty());

            let before = overlay.clone();
            for failing in [
                "INSERT OR ROLLBACK INTO u VALUES (1, x'01')",
                "INSERT INTO u VALUES (1, x'02')",
            ] {
                let err = c4_stage(&mut db, &mut overlay, cap, failing)
                    .err()
                    .expect("the write fails");
                let limbo = err
                    .downcast_ref::<amphora_engine::LimboError>()
                    .expect("an engine error");
                assert!(
                    matches!(limbo, amphora_engine::LimboError::Constraint(_)),
                    "{failing}: {limbo:?}"
                );
                assert_eq!(overlay, before, "{failing} left the overlay as it was");
            }
            let (noop, _) = c4_stage(
                &mut db,
                &mut overlay,
                cap,
                "UPDATE c SET n = n + 100 WHERE id = 999",
            )
            .unwrap();
            assert!(
                noop.is_empty(),
                "a write that matched nothing wrote nothing"
            );
            assert_eq!(overlay, before);

            let near = |k: i64| format!("INSERT INTO u VALUES ({k}, zeroblob({}))", cap / 2);
            let (first, _) = c4_stage(&mut db, &mut overlay, cap, &near(2)).unwrap();
            let held = overlay.get(&1).cloned();
            let (second, traced) = c4_stage(&mut db, &mut overlay, cap, &near(3)).unwrap();
            if let Some(held) = held {
                assert_eq!(
                    traced.page_one.as_slice(),
                    &held[..],
                    "page 1 before the write"
                );
            }
            let charged = |pages: &Pages| pages.iter().map(|(_, image)| image.len()).sum::<usize>();
            assert!(
                charged(&first) + charged(&second) > cap,
                "together past the cap"
            );
            let before = overlay.clone();
            let past = format!("INSERT INTO u VALUES (4, zeroblob({}))", cap * 2);
            assert!(c4_stage(&mut db, &mut overlay, cap, &past).is_err());
            assert_eq!(overlay, before, "the oversized write failed alone");

            assert_eq!(
                c4_ints(&db, "SELECT n FROM c"),
                vec![0],
                "nothing committed"
            );
            assert_eq!(c4_ints(&db, "SELECT k FROM u ORDER BY k"), vec![1]);
            // Each apply ends with its marker's write, as a replica's does: its commit frame.
            for pages in [&a, &b, &first, &second] {
                db.apply_pages(pages, |tx| tx.exec("UPDATE m SET x = x + 1"))
                    .unwrap();
            }
            assert_eq!(c4_ints(&db, "SELECT x FROM m"), vec![4]);
            assert_eq!(c4_ints(&db, "SELECT n FROM c"), vec![2], "both increments");
            assert_eq!(c4_ints(&db, "SELECT k FROM u ORDER BY k"), vec![1, 2, 3]);
            assert_eq!(
                c4_ints(&db, "SELECT hex(b) = '00' FROM u WHERE k = 1"),
                vec![1]
            );
            assert_eq!(
                c4_ints(&db, "SELECT length(b) FROM u WHERE k > 1 ORDER BY k"),
                vec![i64::try_from(cap / 2).unwrap(); 2]
            );
        }
    }

    /// P0-2 (`AC-NS.2.1`, `T-T1.3.1`): `Db` + `Store` on versioned storage buffers writer commits
    /// under `PRAGMA synchronous = OFF` and batches them into `Db::flusher()` / `Database::flush_wal`
    /// redo syncs, preserving every acknowledged row across reopen.
    #[test]
    fn p0_store_on_versioned_group_commits_through_flusher_and_survives_reopen() {
        struct KvEngine(Db);

        impl crate::store::Engine for KvEngine {
            type Row = (i64, String);
            type Reader = Db;

            fn key(row: &Self::Row) -> &str {
                &row.1
            }

            fn row_bytes(row: &Self::Row) -> usize {
                std::mem::size_of::<Self::Row>().saturating_add(row.1.capacity())
            }

            fn apply(&mut self, rows: &[Self::Row]) -> anyhow::Result<usize> {
                self.0.transaction(|db| {
                    for (k, v) in rows {
                        db.query(
                            "INSERT INTO kv (k, v) VALUES (?1, ?2)",
                            [Value::from_i64(*k), Value::from_text(v.clone())],
                            |_| Ok(true),
                        )?;
                    }
                    Ok(())
                })?;
                Ok(rows.len())
            }

            fn flusher(&self) -> Option<Flush> {
                Some(self.0.flusher())
            }

            fn settled_flusher(&self) -> Option<crate::store::SettledFlush> {
                Some(self.0.settled_flusher())
            }

            fn opener(&self) -> Option<Opener<Db>> {
                Some(self.0.opener())
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ver-store.db");
        let name = path.to_str().unwrap();

        let open_versioned = |p: &Path| -> Db {
            let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
            let db = Database::open(
                io.clone(),
                p.to_str().unwrap(),
                OpenOptions::new(Arc::new(SqliteDialect))
                    .db_opts(DatabaseOpts::new().with_without_rowid(true)),
            )
            .unwrap();
            let conn = db.connect(connect_opts().with_versioned_storage()).unwrap();
            conn.set_statement_journals(false);
            let d = Db {
                io,
                db,
                conn,
                path: p.to_path_buf(),
                statements: cache::Cache::default(),
                owner: None,
                fenced: Arc::new(AtomicBool::new(false)),
                log_kept: log_kept(),
                backup: None,
                lock: None,
                in_read_only_snap: false,
                pg_dialect: None,
            };
            d.db.keep_wal_writes(
                d.kept_log_bytes(),
                Arc::new(crate::memory::StorageMemory(crate::memory::process())),
            );
            assert!(d.conn.versioned_storage().is_some());
            d.conn.set_versioned_deferred_sync(true);
            d.exec("PRAGMA foreign_keys = ON").unwrap();
            d.exec("PRAGMA wal_autocheckpoint = 0").unwrap();
            d
        };

        // Part 1: Direct Db::flusher() batches 10 versioned commits into 1 single redo flush.
        {
            let db = open_versioned(&path);
            db.exec("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT NOT NULL)")
                .unwrap();
            db.flusher()().unwrap();
            let before = db.conn.versioned_storage().unwrap();
            let before_counters = before.log_counters();
            for k in 1..=10i64 {
                db.exec(&format!("INSERT INTO kv VALUES ({k}, 'v{k}')"))
                    .unwrap();
            }
            let after_writes = before.log_counters();
            assert_eq!(
                after_writes, before_counters,
                "versioned Store writer must not sync inline on every commit"
            );
            // A FULL Db::reader() opened beside buffered deferred writes must do zero redo
            // flushes and never expose un-flushed rows across a power cut.
            let reader = db.reader().unwrap();
            let mut seen_before_flush = -1i64;
            reader
                .query("SELECT COUNT(*) FROM kv", [], |row| {
                    seen_before_flush = row.get::<i64>(0).map_err(fail)?;
                    Ok(false)
                })
                .unwrap();
            assert_eq!(
                seen_before_flush, 0,
                "FULL Db::reader() exposed un-flushed deferred rows before flusher barrier"
            );
            assert_eq!(
                before.log_counters(),
                before_counters,
                "FULL Db::reader() triggered a redo flush beside deferred writes"
            );
            db.flusher()().unwrap();
            let after_flush = before.log_counters();
            assert_eq!(
                after_flush.flushes,
                before_counters.flushes + 1,
                "Db::flusher() must flush all 10 buffered versioned commits in 1 redo sync"
            );
            assert_eq!(
                after_flush.records,
                before_counters.records + 10,
                "Db::flusher() must persist all 10 redo records"
            );
            let mut seen_after_flush = -1i64;
            reader
                .query("SELECT COUNT(*) FROM kv", [], |row| {
                    seen_after_flush = row.get::<i64>(0).map_err(fail)?;
                    Ok(false)
                })
                .unwrap();
            assert_eq!(
                seen_after_flush, 10,
                "FULL Db::reader() must see all 10 durable rows immediately after flusher barrier"
            );
            assert_eq!(
                before.log_counters(),
                after_flush,
                "FULL Db::reader() triggered a redo flush after barrier"
            );
            drop(reader);

            // Part 2: Store async group-commit through settled_flusher on versioned storage.
            let store = crate::store::Store::start(KvEngine(db), Config::default()).unwrap();
            let mut rxs = Vec::new();
            for k in 11..=42i64 {
                let (tx, rx) = std::sync::mpsc::channel();
                let _ticket = store
                    .put_then(
                        vec![(k, format!("s{k}"))],
                        Instant::now() + Duration::from_secs(10),
                        move |r| {
                            let _ = tx.send(r);
                        },
                    )
                    .unwrap();
                rxs.push(rx);
            }
            for rx in rxs {
                rx.recv().unwrap().unwrap();
            }
            let counters = store.counters();
            assert!(
                counters.flushes > 0,
                "Store on versioned must execute async flushes (got {counters:?})"
            );
            assert!(
                counters.commits >= 1,
                "Store on versioned must record commits (got {counters:?})"
            );
            let read_count = store
                .read_committed(
                    Instant::now() + Duration::from_secs(10),
                    |r| {
                        let mut n = 0i64;
                        r.query("SELECT COUNT(*) FROM kv", [], |row| {
                            n = row.get::<i64>(0).map_err(fail)?;
                            Ok(false)
                        })?;
                        Ok(n)
                    },
                    |e| {
                        let mut n = 0i64;
                        e.0.query("SELECT COUNT(*) FROM kv", [], |row| {
                            n = row.get::<i64>(0).map_err(fail)?;
                            Ok(false)
                        })?;
                        Ok(n)
                    },
                )
                .unwrap();
            assert_eq!(read_count, 42);
            drop(store);
        }

        // Part 3: Reopen from disk and confirm all 42 rows persisted cleanly.
        let io: Arc<dyn IO> = Arc::new(PlatformIO::new().unwrap());
        let reopened = Database::open(
            io,
            name,
            OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true)),
        )
        .unwrap();
        let conn = reopened
            .connect(connect_opts().with_versioned_storage())
            .unwrap();
        let mut stmt = conn.prepare("SELECT COUNT(*) FROM kv").unwrap();
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(rows, vec![vec![Value::from_i64(42)]]);
    }
}
