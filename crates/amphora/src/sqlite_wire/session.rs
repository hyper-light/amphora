use std::collections::HashMap;
use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use amphora_api::{Refusal, Statement as WireStatement, Value};
use amphora_engine::storage::versioned::switch::{ReadBurstGuard, Storage};
use amphora_engine::{
    Connection, LimboError, Statement, StatementStatusCounter, StepResult, ValueRef,
};

use super::SqliteVersionedDb;
use super::db::Durable;
use super::frames::{FrameWriter, TableFrame, encode_columns};
use crate::memory::{Budget, Use};
use crate::serve::Table;

/// Cached column metadata for a compiled statement, invalidated whenever the database schema
/// cookie, the statement's reprepare count, or its compiled `PreparedProgram` identity changes.
struct ColumnMeta {
    schema_cookie: u32,
    reprepares: u64,
    prepared_ptr: usize,
    names: Vec<String>,
    encoded: Vec<u8>,
}

impl ColumnMeta {
    fn from_statement(statement: &Statement, schema_cookie: u32) -> Self {
        let count = statement.num_columns();
        let mut names = Vec::with_capacity(count);
        for i in 0..count {
            names.push(statement.get_column_name(i).into_owned());
        }
        let encoded = encode_columns(&names);
        Self {
            schema_cookie,
            reprepares: statement.stmt_status(StatementStatusCounter::Reprepare),
            prepared_ptr: Arc::as_ptr(statement.get_program().prepared()) as usize,
            names,
            encoded,
        }
    }

    #[inline]
    fn is_fresh(&self, statement: &Statement, schema_cookie: u32) -> bool {
        self.schema_cookie == schema_cookie
            && self.reprepares == statement.stmt_status(StatementStatusCounter::Reprepare)
            && self.prepared_ptr == Arc::as_ptr(statement.get_program().prepared()) as usize
    }

    fn byte_size(&self) -> usize {
        let name_bytes = self.names.iter().fold(0usize, |sum, name| {
            sum.saturating_add(name.capacity())
                .saturating_add(std::mem::size_of::<String>())
        });
        name_bytes.saturating_add(self.encoded.capacity())
    }
}

/// Session-scoped memory charged to `Use::Sessions`, released automatically on drop.
struct SessionCharge {
    budget: Arc<Budget>,
    bytes: u64,
}

impl SessionCharge {
    fn new(budget: Arc<Budget>, bytes: u64) -> Self {
        Self { budget, bytes }
    }

    fn cover(&mut self, bytes: usize) -> Result<(), Refusal> {
        let target = u64::try_from(bytes).unwrap_or(u64::MAX);
        match target.checked_sub(self.bytes) {
            Some(0) => return Ok(()),
            Some(more) => self.budget.hold(Use::Sessions, more)?,
            None => self
                .budget
                .give(Use::Sessions, self.bytes.saturating_sub(target)),
        }
        self.bytes = target;
        Ok(())
    }
}

impl Drop for SessionCharge {
    fn drop(&mut self) {
        self.budget.give(Use::Sessions, self.bytes);
    }
}

/// A compiled statement cached by SQL text, charged to `Use::Sessions`.
struct Cached {
    statement: Statement,
    used: u64,
    reads: bool,
    bound_params: usize,
    needs_reset: bool,
    base_bytes: usize,
    columns: ColumnMeta,
    charge: SessionCharge,
}

/// A statement prepared by id (`SqlRequest::Prepare`), held until closed or connection teardown.
struct Prepared {
    statement: Statement,
    reads: bool,
    bound_params: usize,
    needs_reset: bool,
    base_bytes: usize,
    columns: ColumnMeta,
    charge: SessionCharge,
}

/// A session's prepared statements by id. Closed ids are reused (LIFO) before growing the table;
/// the slot arrays themselves are charged to `Use::Sessions`.
#[derive(Default)]
struct Slots {
    slots: Vec<Option<Box<Prepared>>>,
    free: Vec<u32>,
    charge: Option<SessionCharge>,
}

const SLOT_BYTES: usize = std::mem::size_of::<Option<Box<Prepared>>>() + std::mem::size_of::<u32>();

impl Slots {
    fn insert(&mut self, budget: &Arc<Budget>, prepared: Prepared) -> Result<u32, Refusal> {
        if let Some(id) = self.free.pop() {
            let slot = usize::try_from(id)
                .ok()
                .and_then(|at| self.slots.get_mut(at))
                .ok_or_else(|| {
                    Refusal::Unavailable("a closed prepared id past its table".into())
                })?;
            *slot = Some(Box::new(prepared));
            return Ok(id);
        }
        let id = u32::try_from(self.slots.len())
            .map_err(|_| amphora_api::invalid("prepared statements", "more than u32 ids"))?;
        if self.slots.len() == self.slots.capacity() {
            let grown = self.slots.capacity().saturating_mul(2).max(1);
            let bytes = grown.saturating_mul(SLOT_BYTES);
            match &mut self.charge {
                Some(charge) => charge.cover(bytes)?,
                None => {
                    let mut charge = SessionCharge::new(Arc::clone(budget), 0);
                    charge.cover(bytes)?;
                    self.charge = Some(charge);
                }
            }
            let more = grown.saturating_sub(self.slots.len());
            self.slots.reserve_exact(more);
            self.free
                .reserve_exact(grown.saturating_sub(self.free.len()));
        }
        self.slots.push(Some(Box::new(prepared)));
        Ok(id)
    }

    fn get_mut(&mut self, id: u32) -> Option<&mut Prepared> {
        usize::try_from(id)
            .ok()
            .and_then(|at| self.slots.get_mut(at))
            .and_then(Option::as_deref_mut)
    }

    fn remove(&mut self, id: u32) -> Option<Box<Prepared>> {
        let removed = usize::try_from(id)
            .ok()
            .and_then(|at| self.slots.get_mut(at))
            .and_then(Option::take)?;
        self.free.push(id);
        if self.free.len() == self.slots.len() {
            *self = Self::default();
        }
        Some(removed)
    }
}

/// Whether a statement may write.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Read,
    Write,
}

/// One statement of a request: SQL text or a prepared id with its parameters.
#[derive(Clone, Copy)]
pub(crate) enum Op<'a> {
    Sql(&'a WireStatement),
    Prepared(u32, &'a [Value]),
}

/// What a request's statements are given as.
pub(crate) trait AsOp {
    fn op(&self) -> Op<'_>;
}

impl AsOp for WireStatement {
    fn op(&self) -> Op<'_> {
        Op::Sql(self)
    }
}

impl AsOp for (u32, Vec<Value>) {
    fn op(&self) -> Op<'_> {
        Op::Prepared(self.0, &self.1)
    }
}

/// Outcome of attempting to stream a point lookup inside a [`ReadBurst`].
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum BurstStep {
    /// Encoded directly into `FrameWriter` via borrowed `ValueRef`s.
    Encoded,
    /// Matched row exceeded `RESULT_MAX`; parameters remain bound on the statement for fallback.
    TooLargeFrame,
    /// Statement or snapshot was not eligible for fast streaming; parameters remain bound for VDBE.
    Fallback,
}

/// How a request's transaction ended when it did not commit.
enum Failed {
    Conflict(LimboError),
    Refused(Refusal),
}

impl Failed {
    fn of(ran: Ran, idx: usize) -> Self {
        match ran {
            Ran::Engine(error) if conflicts(&error) => Self::Conflict(error),
            ran => Self::Refused(ran.refusal(idx)),
        }
    }
}

struct Controls {
    begin: Statement,
    commit: Statement,
    rollback: Statement,
}

#[derive(Clone, Copy)]
enum Control {
    Begin,
    Commit,
    Rollback,
}

/// Per-session compiled statement state, stored disjointly from `Connection` so hot-path execution
/// borrows `&self.conn` and `&mut self.statements` with zero `Arc::clone` refcount churn.
struct Statements {
    budget: Arc<Budget>,
    cache: HashMap<String, Cached>,
    prepared: Slots,
    clock: u64,
}

impl Statements {
    fn new(budget: Arc<Budget>) -> Self {
        Self {
            budget,
            cache: HashMap::new(),
            prepared: Slots::default(),
            clock: 0,
        }
    }

    fn charge(&mut self, bytes: usize) -> Result<SessionCharge, Ran> {
        let mut held = SessionCharge::new(Arc::clone(&self.budget), 0);
        loop {
            match held.cover(bytes) {
                Ok(()) => return Ok(held),
                Err(refusal) => {
                    let Some(oldest) = self
                        .cache
                        .iter()
                        .min_by_key(|(_, cached)| cached.used)
                        .map(|(key, _)| key.clone())
                    else {
                        return Err(Ran::Refused(refusal));
                    };
                    self.cache.remove(&oldest);
                }
            }
        }
    }

    fn refresh_prepared_columns(
        prepared: &mut Prepared,
        schema_cookie: u32,
    ) -> Result<(), Refusal> {
        if prepared
            .columns
            .is_fresh(&prepared.statement, schema_cookie)
        {
            return Ok(());
        }
        let next = ColumnMeta::from_statement(&prepared.statement, schema_cookie);
        let total = prepared.base_bytes.saturating_add(next.byte_size());
        prepared.charge.cover(total)?;
        prepared.columns = next;
        Ok(())
    }

    fn refresh_cached_columns(cached: &mut Cached, schema_cookie: u32) -> Result<(), Refusal> {
        if cached.columns.is_fresh(&cached.statement, schema_cookie) {
            return Ok(());
        }
        let next = ColumnMeta::from_statement(&cached.statement, schema_cookie);
        let total = cached.base_bytes.saturating_add(next.byte_size());
        cached.charge.cover(total)?;
        cached.columns = next;
        Ok(())
    }

    fn compile(&mut self, conn: &Arc<Connection>, storage: &Storage, sql: &str) -> Result<(), Ran> {
        if self.cache.contains_key(sql) {
            return Ok(());
        }
        crate::sql::validate_autocommit(sql).map_err(Ran::Sql)?;
        let reads = crate::sql::selects(sql).map_err(Ran::Sql)?;
        let base_bytes = sql.len().saturating_add(std::mem::size_of::<Cached>());
        let pre_charge = self.charge(base_bytes)?;
        let statement = conn.prepare(sql).map_err(Ran::Engine)?;
        let schema_cookie = storage.header_metadata().schema_cookie;
        let columns = ColumnMeta::from_statement(&statement, schema_cookie);
        let total_bytes = base_bytes.saturating_add(columns.byte_size());
        drop(pre_charge);
        let charge = self.charge(total_bytes)?;
        self.cache.insert(
            sql.to_owned(),
            Cached {
                statement,
                used: self.clock,
                reads,
                bound_params: 0,
                needs_reset: false,
                base_bytes,
                columns,
                charge,
            },
        );
        Ok(())
    }

    fn touch_cached_mut(&mut self, sql: &str) -> Result<&mut Cached, Ran> {
        self.clock = self.clock.saturating_add(1);
        let clock = self.clock;
        let cached = self
            .cache
            .get_mut(sql)
            .ok_or_else(|| Ran::Refused(Refusal::Unavailable("statement left the cache".into())))?;
        cached.used = clock;
        Ok(cached)
    }

    fn prepared_mut(&mut self, id: u32) -> Result<&mut Prepared, Ran> {
        self.prepared
            .get_mut(id)
            .ok_or_else(|| Ran::Refused(crate::serve::unprepared(id)))
    }
}

/// Active read burst pinned on one engine-chosen snapshot for adjacent buffered point lookups.
/// Dropped before any write, control request, non-fast-path read, or socket read so burst
/// snapshots never span two socket reads.
pub(crate) struct ReadBurst<'s> {
    conn: &'s Arc<Connection>,
    storage: &'s Storage,
    statements: &'s mut Statements,
    guard: ReadBurstGuard<'s>,
    timeout: Duration,
}

impl ReadBurst<'_> {
    /// Streams prepared point lookup `id` directly into `writer` on the burst's pinned snapshot,
    /// moving owned `params` directly into `Statement::bind_at` with zero `value.clone()`.
    pub(crate) fn try_stream_prepared(
        &mut self,
        id: u32,
        params: Vec<Value>,
        writer: &mut FrameWriter,
    ) -> Result<BurstStep, Refusal> {
        let prepared = self
            .statements
            .prepared_mut(id)
            .map_err(|ran| ran.refusal(0))?;
        if !prepared.reads {
            return Err(amphora_api::invalid(
                "SQL read",
                "a read runs no statement that writes",
            ));
        }
        let cookie = self.guard.schema_cookie_at_pin();
        Statements::refresh_prepared_columns(prepared, cookie)?;
        stream_in_burst(
            CompiledSlot {
                statement: &mut prepared.statement,
                bound_params: &mut prepared.bound_params,
                needs_reset: &mut prepared.needs_reset,
                columns: &prepared.columns,
            },
            params,
            &self.guard,
            self.timeout,
            writer,
        )
    }

    /// Streams ad-hoc SQL point lookup `sql` directly into `writer` on the burst's pinned
    /// snapshot, moving owned `params` into `Statement::bind_at` with zero `value.clone()`.
    pub(crate) fn try_stream_sql(
        &mut self,
        sql: &str,
        params: Vec<Value>,
        writer: &mut FrameWriter,
    ) -> Result<BurstStep, Refusal> {
        self.statements
            .compile(self.conn, self.storage, sql)
            .map_err(|ran| ran.refusal(0))?;
        let cached = self
            .statements
            .touch_cached_mut(sql)
            .map_err(|ran| ran.refusal(0))?;
        if !cached.reads {
            return Err(amphora_api::invalid(
                "SQL read",
                "a read runs no statement that writes",
            ));
        }
        let cookie = self.guard.schema_cookie_at_pin();
        Statements::refresh_cached_columns(cached, cookie)?;
        stream_in_burst(
            CompiledSlot {
                statement: &mut cached.statement,
                bound_params: &mut cached.bound_params,
                needs_reset: &mut cached.needs_reset,
                columns: &cached.columns,
            },
            params,
            &self.guard,
            self.timeout,
            writer,
        )
    }

    /// Validates SSI and returns the exact commit timestamp the burst's answers depend on, or
    /// `None` when the engine selected an already-durable snapshot.
    pub(crate) fn finish(self) -> Result<Option<u64>, LimboError> {
        self.guard.finish()
    }
}

/// One `Q` connection's SQL session on a [`SqliteVersionedDb`]: its own engine connection owned by
/// the shard task serving that connection, compiled statements, and zero-lock exact durability
/// fencing delegated to the engine (`Connection::begin_read_burst` + `last_dependency_ts`).
pub(crate) struct Session {
    conn: Arc<Connection>,
    storage: Arc<Storage>,
    controls: Box<Controls>,
    statements: Statements,
    timeout_ms: u64,
}

impl Session {
    pub(crate) fn new(db: &SqliteVersionedDb, budget: Arc<Budget>) -> Result<Self, Refusal> {
        let conn = db.connect()?;
        let storage = conn.versioned_storage().ok_or_else(|| {
            Refusal::Unavailable("SQLite database: connection is not on versioned storage".into())
        })?;
        conn.set_versioned_deferred_sync(true);
        let compile = |sql: &str| conn.prepare(sql).map_err(|e| Ran::Engine(e).refusal(0));
        let controls = Box::new(Controls {
            begin: compile("BEGIN")?,
            commit: compile("COMMIT")?,
            rollback: compile("ROLLBACK")?,
        });
        Ok(Self {
            conn,
            storage,
            controls,
            statements: Statements::new(budget),
            timeout_ms: 0,
        })
    }

    /// Sets the connection-level query timeout once per pipeline burst instead of per query.
    #[inline]
    pub(crate) fn set_burst_timeout(&mut self, timeout: Duration) {
        let ms = if timeout.is_zero() {
            0
        } else {
            u64::try_from(timeout.as_millis())
                .unwrap_or(u64::MAX)
                .max(1)
        };
        if ms != self.timeout_ms {
            self.conn.set_query_timeout(Duration::from_millis(ms));
            self.timeout_ms = ms;
        }
    }

    /// Pins an engine-chosen snapshot for adjacent buffered point lookups. Returns `Ok(None)` when
    /// a transaction is open, the schema cookie is not yet cached, or SSI requires VDBE tracking.
    pub(crate) fn try_begin_read_burst(
        &mut self,
        timeout: Duration,
    ) -> Result<Option<ReadBurst<'_>>, Refusal> {
        if !self.conn.get_auto_commit() {
            return Ok(None);
        }
        self.set_burst_timeout(timeout);
        let Some(guard) = self
            .conn
            .begin_read_burst()
            .map_err(|e| Ran::Engine(e).refusal(0))?
        else {
            return Ok(None);
        };
        Ok(Some(ReadBurst {
            conn: &self.conn,
            storage: &self.storage,
            statements: &mut self.statements,
            guard,
            timeout,
        }))
    }

    /// The newest commit this session has made: taken before a request so [`Self::fence`] detects
    /// commits made by that request.
    #[inline]
    pub(crate) fn mark(&self) -> u64 {
        self.conn.last_versioned_commit_ts()
    }

    /// Exact lock-free durability fence for a request whose `mark` was captured before it ran:
    /// delegates snapshot selection and dependency tracking to the engine (`last_dependency_ts`,
    /// `last_read_snapshot_ts`, `last_versioned_commit_ts`), never touching `storage.newest()`.
    #[inline]
    pub(crate) fn fence(&self, mark: u64) -> Option<u64> {
        let committed = self.conn.last_versioned_commit_ts();
        let dep = self.conn.last_dependency_ts();
        let snap = self.conn.last_read_snapshot_ts();
        let needed = committed.max(dep).max(snap);
        if committed > mark {
            return Some(needed);
        }
        if needed > self.storage.durable_published() {
            Some(needed)
        } else {
            None
        }
    }

    /// The newest commit durable on disk.
    #[inline]
    pub(crate) fn durable(&self) -> u64 {
        self.storage.durable_published()
    }

    /// Event-driven future resolving once commit `ts` is durable via
    /// [`Storage::register_durable_waker`], or [`Refusal::UnknownOutcome`] on flush failure.
    pub(crate) fn durable_through(&self, ts: u64) -> Durable<'_> {
        Durable::new(&self.storage, ts)
    }

    /// Wakes the storage's built-in group-commit flusher immediately when an answer is fenced.
    #[inline]
    pub(crate) fn kick_flusher(&self) {
        self.storage.kick_durable_flusher();
    }

    /// Compiles and validates `sql` into a prepared statement id, charging `Use::Sessions`.
    pub(crate) fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<String>), Refusal> {
        crate::sql::validate_autocommit(sql).map_err(|e| Ran::Sql(e).refusal(0))?;
        let reads = crate::sql::selects(sql).map_err(|e| Ran::Sql(e).refusal(0))?;
        let base_bytes = sql.len().saturating_add(std::mem::size_of::<Prepared>());
        let pre_charge = self
            .statements
            .charge(base_bytes)
            .map_err(|ran| ran.refusal(0))?;
        let statement = self
            .conn
            .prepare(sql)
            .map_err(|e| Ran::Engine(e).refusal(0))?;
        let schema_cookie = self.storage.header_metadata().schema_cookie;
        let columns = ColumnMeta::from_statement(&statement, schema_cookie);
        crate::serve::columns_fit(&columns.names)?;
        let out_columns = columns.names.clone();
        let total_bytes = base_bytes.saturating_add(columns.byte_size());
        drop(pre_charge);
        let charge = self
            .statements
            .charge(total_bytes)
            .map_err(|ran| ran.refusal(0))?;
        let id = self.statements.prepared.insert(
            &self.statements.budget,
            Prepared {
                statement,
                reads,
                bound_params: 0,
                needs_reset: false,
                base_bytes,
                columns,
                charge,
            },
        )?;
        Ok((id, out_columns))
    }

    /// Drops prepared statement `id`, releasing its `Use::Sessions` charge.
    pub(crate) fn close(&mut self, id: u32) -> Result<(), Refusal> {
        self.statements
            .prepared
            .remove(id)
            .map(drop)
            .ok_or_else(|| crate::serve::unprepared(id))
    }

    /// Runs one read-only statement in autocommit until `until`.
    pub(crate) async fn read(&mut self, op: Op<'_>, until: Instant) -> Result<Table, Refusal> {
        self.roll_back().await?;
        let ran = self
            .one(op, Access::Read, until, &mut Rows::default())
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))
    }

    /// Runs prepared statement `id` directly into `writer` (trying an engine-chosen durable burst
    /// point lookup first, then falling back to VDBE with cached column names).
    pub(crate) async fn read_into(
        &mut self,
        id: u32,
        params: &[Value],
        writer: &mut FrameWriter,
        until: Instant,
    ) -> Result<bool, Refusal> {
        self.roll_back().await?;
        let left = left(until).map_err(|ran| ran.refusal(0))?;
        enum LocalBurst {
            Done(Result<bool, Refusal>),
            FallbackBound,
            FallbackStep,
        }
        let start = writer.len();
        let outcome = match self.try_begin_read_burst(left)? {
            Some(mut burst) => {
                let owned_params: Vec<Value> = params.to_vec();
                match burst.try_stream_prepared(id, owned_params, writer) {
                    Ok(BurstStep::Encoded) => match burst.finish() {
                        Ok(_) => LocalBurst::Done(Ok(true)),
                        Err(LimboError::SerializationFailure) => {
                            writer.truncate(start);
                            LocalBurst::FallbackStep
                        }
                        Err(err) => {
                            writer.truncate(start);
                            LocalBurst::Done(Err(Ran::Engine(err).refusal(0)))
                        }
                    },
                    Ok(BurstStep::TooLargeFrame) => {
                        let _ = burst.finish();
                        LocalBurst::Done(Ok(false))
                    }
                    Ok(BurstStep::Fallback) => {
                        let _ = burst.finish();
                        LocalBurst::FallbackBound
                    }
                    Err(refusal) => {
                        let _ = burst.finish();
                        LocalBurst::Done(Err(refusal))
                    }
                }
            }
            None => LocalBurst::FallbackStep,
        };
        match outcome {
            LocalBurst::Done(res) => return res,
            LocalBurst::FallbackBound => {
                return self.read_into_bound_prepared(id, writer, until).await;
            }
            LocalBurst::FallbackStep => {}
        }
        let mut table = writer.begin_table()?;
        let ran = self
            .step_prepared_ref(id, params, Access::Read, until, &mut table)
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))?;
        let cookie = self.storage.header_metadata().schema_cookie;
        let prepared = self
            .statements
            .prepared_mut(id)
            .map_err(|ran| ran.refusal(0))?;
        Statements::refresh_prepared_columns(prepared, cookie)?;
        table.end_encoded(&prepared.columns.encoded, 0, 0)
    }

    /// Runs prepared statement `id` with owned `params` (zero `value.clone()`), encoding straight
    /// into `writer` via cached column names.
    pub(crate) async fn read_into_owned(
        &mut self,
        id: u32,
        params: Vec<Value>,
        writer: &mut FrameWriter,
        until: Instant,
    ) -> Result<bool, Refusal> {
        self.roll_back().await?;
        let mut table = writer.begin_table()?;
        let ran = self
            .step_prepared_owned(id, params, Access::Read, until, &mut table)
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))?;
        let cookie = self.storage.header_metadata().schema_cookie;
        let prepared = self
            .statements
            .prepared_mut(id)
            .map_err(|ran| ran.refusal(0))?;
        Statements::refresh_prepared_columns(prepared, cookie)?;
        table.end_encoded(&prepared.columns.encoded, 0, 0)
    }

    /// Runs ad-hoc SQL `request` with owned `params` straight into `writer` via cached column
    /// names (zero `Vec<Vec<Value>>` materialization when the frame fits `RESULT_MAX`).
    pub(crate) async fn read_sql_into_owned(
        &mut self,
        request: WireStatement,
        writer: &mut FrameWriter,
        until: Instant,
    ) -> Result<bool, Refusal> {
        self.roll_back().await?;
        let sql = request.sql;
        let mut table = writer.begin_table()?;
        let ran = self
            .step_sql_owned(&sql, request.params, Access::Read, until, &mut table)
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))?;
        let cookie = self.storage.header_metadata().schema_cookie;
        let cached = self
            .statements
            .touch_cached_mut(&sql)
            .map_err(|ran| ran.refusal(0))?;
        Statements::refresh_cached_columns(cached, cookie)?;
        table.end_encoded(&cached.columns.encoded, 0, 0)
    }

    /// Runs prepared statement `id` whose parameters are already bound (after `BurstStep::Fallback`)
    /// on the VDBE straight into `writer` with zero parameter cloning.
    pub(crate) async fn read_into_bound_prepared(
        &mut self,
        id: u32,
        writer: &mut FrameWriter,
        until: Instant,
    ) -> Result<bool, Refusal> {
        self.roll_back().await?;
        let mut table = writer.begin_table()?;
        let ran = self
            .step_already_bound_prepared(id, Access::Read, until, &mut table)
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))?;
        let cookie = self.storage.header_metadata().schema_cookie;
        let prepared = self
            .statements
            .prepared_mut(id)
            .map_err(|ran| ran.refusal(0))?;
        Statements::refresh_prepared_columns(prepared, cookie)?;
        table.end_encoded(&prepared.columns.encoded, 0, 0)
    }

    /// Runs cached SQL `sql` whose parameters are already bound (after `BurstStep::Fallback`) on
    /// the VDBE straight into `writer`.
    pub(crate) async fn read_into_bound_sql(
        &mut self,
        sql: &str,
        writer: &mut FrameWriter,
        until: Instant,
    ) -> Result<bool, Refusal> {
        self.roll_back().await?;
        let mut table = writer.begin_table()?;
        let ran = self
            .step_already_bound_sql(sql, Access::Read, until, &mut table)
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))?;
        let cookie = self.storage.header_metadata().schema_cookie;
        let cached = self
            .statements
            .touch_cached_mut(sql)
            .map_err(|ran| ran.refusal(0))?;
        Statements::refresh_cached_columns(cached, cookie)?;
        table.end_encoded(&cached.columns.encoded, 0, 0)
    }

    /// Materializes a table for prepared statement `id` whose parameters are already bound (only
    /// invoked when a single table frame exceeded `RESULT_MAX`).
    pub(crate) async fn read_bound_table_prepared(
        &mut self,
        id: u32,
        until: Instant,
    ) -> Result<Table, Refusal> {
        self.roll_back().await?;
        let mut rows = Rows::default();
        let ran = self
            .step_already_bound_prepared(id, Access::Read, until, &mut rows)
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))?;
        let cookie = self.storage.header_metadata().schema_cookie;
        let prepared = self
            .statements
            .prepared_mut(id)
            .map_err(|ran| ran.refusal(0))?;
        Statements::refresh_prepared_columns(prepared, cookie)?;
        Ok(Table {
            columns: prepared.columns.names.clone(),
            rows: rows.rows,
            affected: 0,
            last_insert_rowid: 0,
        })
    }

    /// Materializes a table for cached SQL `sql` whose parameters are already bound (only invoked
    /// when a single table frame exceeded `RESULT_MAX`).
    pub(crate) async fn read_bound_table_sql(
        &mut self,
        sql: &str,
        until: Instant,
    ) -> Result<Table, Refusal> {
        self.roll_back().await?;
        let mut rows = Rows::default();
        let ran = self
            .step_already_bound_sql(sql, Access::Read, until, &mut rows)
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))?;
        let cookie = self.storage.header_metadata().schema_cookie;
        let cached = self
            .statements
            .touch_cached_mut(sql)
            .map_err(|ran| ran.refusal(0))?;
        Statements::refresh_cached_columns(cached, cookie)?;
        Ok(Table {
            columns: cached.columns.names.clone(),
            rows: rows.rows,
            affected: 0,
            last_insert_rowid: 0,
        })
    }

    /// Runs `ops` atomically as one transaction, retrying conflicts until `until`.
    pub(crate) async fn write<T: AsOp>(
        &mut self,
        ops: &[T],
        until: Instant,
    ) -> Result<Vec<Table>, Refusal> {
        self.roll_back().await?;
        let mut conflicted: Option<String> = None;
        loop {
            let ran = self.transact(ops, until).await;
            self.end_open_transaction("SQL write").await?;
            let why = match ran {
                Ok(tables) => return Ok(tables),
                Err(Failed::Refused(Refusal::Timeout)) if conflicted.is_some() => {
                    conflicted.take().unwrap_or_default()
                }
                Err(Failed::Refused(refusal)) => return Err(refusal),
                Err(Failed::Conflict(error)) if Instant::now() < until => {
                    conflicted = Some(error.to_string());
                    yield_now().await;
                    continue;
                }
                Err(Failed::Conflict(error)) => error.to_string(),
            };
            return Err(Refusal::Serialization {
                what: "SQL write".into(),
                why,
            });
        }
    }

    /// Runs a single prepared write with owned `params`, moving TEXT/BLOB buffers straight into
    /// `Statement::bind_at` once (preserving them across `reset`/`reprepare` on conflict retries).
    pub(crate) async fn write_exec_owned(
        &mut self,
        id: u32,
        params: Vec<Value>,
        until: Instant,
    ) -> Result<Vec<Table>, Refusal> {
        self.roll_back().await?;
        let returns_rows = {
            let prepared = self
                .statements
                .prepared_mut(id)
                .map_err(|ran| ran.refusal(0))?;
            bind_owned(&mut prepared.statement, &mut prepared.bound_params, params)
                .map_err(|ran| ran.refusal(0))?;
            prepared.statement.num_columns() > 0
        };
        self.retry_single_bound_write(BoundTarget::Prepared(id), returns_rows, until)
            .await
    }

    /// Runs an owned `SqlRequest::Write` moving parameters without cloning when single-statement.
    pub(crate) async fn write_sql_owned(
        &mut self,
        mut statements: Vec<WireStatement>,
        until: Instant,
    ) -> Result<Vec<Table>, Refusal> {
        if statements.len() != 1 {
            return self.write(&statements, until).await;
        }
        let Some(only) = statements.pop() else {
            return self.write(&statements, until).await;
        };
        self.roll_back().await?;
        self.statements
            .compile(&self.conn, &self.storage, &only.sql)
            .map_err(|ran| ran.refusal(0))?;
        let returns_rows = {
            let cached = self
                .statements
                .touch_cached_mut(&only.sql)
                .map_err(|ran| ran.refusal(0))?;
            bind_owned(&mut cached.statement, &mut cached.bound_params, only.params)
                .map_err(|ran| ran.refusal(0))?;
            cached.statement.num_columns() > 0
        };
        self.retry_single_bound_write(BoundTarget::Sql(&only.sql), returns_rows, until)
            .await
    }

    /// Runs an owned `SqlRequest::ExecWriteTx` moving parameters without cloning when length 1.
    pub(crate) async fn write_tx_owned(
        &mut self,
        mut ops: Vec<(u32, Vec<Value>)>,
        until: Instant,
    ) -> Result<Vec<Table>, Refusal> {
        if ops.len() == 1
            && let Some((id, params)) = ops.pop()
        {
            return self.write_exec_owned(id, params, until).await;
        }
        self.write(&ops, until).await
    }

    async fn retry_single_bound_write(
        &mut self,
        target: BoundTarget<'_>,
        returns_rows: bool,
        until: Instant,
    ) -> Result<Vec<Table>, Refusal> {
        let mut conflicted: Option<String> = None;
        loop {
            let ran = self
                .transact_single_bound(target, returns_rows, until)
                .await;
            self.end_open_transaction("SQL write").await?;
            let why = match ran {
                Ok(table) => return Ok(vec![table]),
                Err(Failed::Refused(Refusal::Timeout)) if conflicted.is_some() => {
                    conflicted.take().unwrap_or_default()
                }
                Err(Failed::Refused(refusal)) => return Err(refusal),
                Err(Failed::Conflict(error)) if Instant::now() < until => {
                    conflicted = Some(error.to_string());
                    yield_now().await;
                    continue;
                }
                Err(Failed::Conflict(error)) => error.to_string(),
            };
            return Err(Refusal::Serialization {
                what: "SQL write".into(),
                why,
            });
        }
    }

    async fn transact_single_bound(
        &mut self,
        target: BoundTarget<'_>,
        returns_rows: bool,
        until: Instant,
    ) -> Result<Table, Failed> {
        let mut rows = Rows::default();
        if !returns_rows {
            return self
                .one_bound(target, Access::Write, until, &mut rows)
                .await
                .map_err(|ran| Failed::of(ran, 0));
        }
        self.control(Control::Begin, Some(until))
            .await
            .map_err(|ran| Failed::Refused(ran.refusal(0)))?;
        let ran = self
            .one_bound(target, Access::Write, until, &mut rows)
            .await
            .map_err(|ran| Failed::of(ran, 0));
        let committed = match ran {
            Ok(table) => self
                .control(Control::Commit, Some(until))
                .await
                .map(|()| table)
                .map_err(|ran| Failed::of(ran, 1)),
            Err(failed) => Err(failed),
        };
        if committed.is_err() {
            self.roll_back().await.map_err(Failed::Refused)?;
        }
        committed
    }

    async fn transact<T: AsOp>(
        &mut self,
        statements: &[T],
        until: Instant,
    ) -> Result<Vec<Table>, Failed> {
        if let [only] = statements
            && !self
                .returns_rows(only.op())
                .map_err(|ran| Failed::of(ran, 0))?
        {
            return match self
                .one(only.op(), Access::Write, until, &mut Rows::default())
                .await
            {
                Ok(table) => Ok(vec![table]),
                Err(ran) => Err(Failed::of(ran, 0)),
            };
        }
        self.control(Control::Begin, Some(until))
            .await
            .map_err(|ran| Failed::Refused(ran.refusal(0)))?;
        let ran = self.run_in_transaction(statements, until).await;
        let committed = match ran {
            Ok(tables) => self
                .control(Control::Commit, Some(until))
                .await
                .map(|()| tables)
                .map_err(|ran| Failed::of(ran, statements.len())),
            Err(failed) => Err(failed),
        };
        if committed.is_err() {
            self.roll_back().await.map_err(Failed::Refused)?;
        }
        committed
    }

    async fn run_in_transaction<T: AsOp>(
        &mut self,
        statements: &[T],
        until: Instant,
    ) -> Result<Vec<Table>, Failed> {
        let mut tables = Vec::with_capacity(statements.len());
        let mut spent = Rows::default();
        for (idx, statement) in statements.iter().enumerate() {
            let table = self
                .one(statement.op(), Access::Write, until, &mut spent)
                .await
                .map_err(|ran| Failed::of(ran, idx))?;
            tables.push(table);
        }
        Ok(tables)
    }

    async fn roll_back(&mut self) -> Result<(), Refusal> {
        if self.conn.get_auto_commit() {
            return Ok(());
        }
        let ran = self.control(Control::Rollback, None).await;
        if self.conn.get_auto_commit() {
            return Ok(());
        }
        let why = match ran {
            Ok(()) => "the rollback left it open".to_owned(),
            Err(ran) => ran.refusal(0).to_string(),
        };
        tracing::error!(target: "amphora.sqlite_wire", event = "rollback_failed", %why);
        Err(Refusal::Unavailable(format!(
            "SQL session: its transaction could not be rolled back: {why}"
        )))
    }

    async fn end_open_transaction(&mut self, what: &str) -> Result<(), Refusal> {
        if self.conn.get_auto_commit() {
            return Ok(());
        }
        self.roll_back().await?;
        Err(amphora_api::invalid(
            what,
            "a statement left a transaction open: rolled back",
        ))
    }

    async fn control(&mut self, control: Control, until: Option<Instant>) -> Result<(), Ran> {
        let Controls {
            begin,
            commit,
            rollback,
        } = &mut *self.controls;
        let statement = match control {
            Control::Begin => begin,
            Control::Commit => commit,
            Control::Rollback => rollback,
        };
        let timeout = until.map(left).transpose()?;
        statement.reset().map_err(Ran::Engine)?;
        statement.set_query_timeout_override(Some(timeout));
        let mut sink = Rows::default();
        let conn = &self.conn;
        let before = conn.last_versioned_commit_ts();
        let mut stepping = Stepping {
            statement,
            ran: false,
        };
        let ran = poll_fn(|cx| drive(stepping.statement, &mut sink, cx)).await;
        stepping.ran = ran.is_ok();
        drop(stepping);
        settled(conn, before, ran)
    }

    async fn one(
        &mut self,
        op: Op<'_>,
        access: Access,
        until: Instant,
        rows: &mut Rows,
    ) -> Result<Table, Ran> {
        let columns = match op {
            Op::Sql(request) => {
                self.step_sql_ref(&request.sql, &request.params, access, until, rows)
                    .await?;
                let cookie = self.storage.header_metadata().schema_cookie;
                let cached = self.statements.touch_cached_mut(&request.sql)?;
                Statements::refresh_cached_columns(cached, cookie).map_err(Ran::Refused)?;
                cached.columns.names.clone()
            }
            Op::Prepared(id, params) => {
                self.step_prepared_ref(id, params, access, until, rows)
                    .await?;
                let cookie = self.storage.header_metadata().schema_cookie;
                let prepared = self.statements.prepared_mut(id)?;
                Statements::refresh_prepared_columns(prepared, cookie).map_err(Ran::Refused)?;
                prepared.columns.names.clone()
            }
        };
        let (affected, last_insert_rowid) = match access {
            Access::Read => (0, 0),
            Access::Write => (
                u64::try_from(self.conn.changes()).unwrap_or(0),
                self.conn.last_insert_rowid(),
            ),
        };
        Ok(Table {
            columns,
            rows: std::mem::take(&mut rows.rows),
            affected,
            last_insert_rowid,
        })
    }

    async fn one_bound(
        &mut self,
        target: BoundTarget<'_>,
        access: Access,
        until: Instant,
        rows: &mut Rows,
    ) -> Result<Table, Ran> {
        let columns = match target {
            BoundTarget::Prepared(id) => {
                self.step_already_bound_prepared(id, access, until, rows)
                    .await?;
                let cookie = self.storage.header_metadata().schema_cookie;
                let prepared = self.statements.prepared_mut(id)?;
                Statements::refresh_prepared_columns(prepared, cookie).map_err(Ran::Refused)?;
                prepared.columns.names.clone()
            }
            BoundTarget::Sql(sql) => {
                self.step_already_bound_sql(sql, access, until, rows)
                    .await?;
                let cookie = self.storage.header_metadata().schema_cookie;
                let cached = self.statements.touch_cached_mut(sql)?;
                Statements::refresh_cached_columns(cached, cookie).map_err(Ran::Refused)?;
                cached.columns.names.clone()
            }
        };
        let (affected, last_insert_rowid) = match access {
            Access::Read => (0, 0),
            Access::Write => (
                u64::try_from(self.conn.changes()).unwrap_or(0),
                self.conn.last_insert_rowid(),
            ),
        };
        Ok(Table {
            columns,
            rows: std::mem::take(&mut rows.rows),
            affected,
            last_insert_rowid,
        })
    }

    fn returns_rows(&mut self, op: Op<'_>) -> Result<bool, Ran> {
        match op {
            Op::Sql(request) => {
                self.statements
                    .compile(&self.conn, &self.storage, &request.sql)?;
                let cached = self.statements.touch_cached_mut(&request.sql)?;
                Ok(cached.statement.num_columns() > 0)
            }
            Op::Prepared(id, _) => {
                let prepared = self.statements.prepared_mut(id)?;
                Ok(prepared.statement.num_columns() > 0)
            }
        }
    }

    async fn step_prepared_ref(
        &mut self,
        id: u32,
        params: &[Value],
        access: Access,
        until: Instant,
        sink: &mut impl Sink,
    ) -> Result<(), Ran> {
        let conn = &self.conn;
        let prepared = self.statements.prepared_mut(id)?;
        if access == Access::Read && !prepared.reads {
            return Err(Ran::Refused(amphora_api::invalid(
                "SQL read",
                "a read runs no statement that writes",
            )));
        }
        let left = left(until)?;
        bind_ref(&mut prepared.statement, &mut prepared.bound_params, params)?;
        step_statement(
            conn,
            &mut prepared.statement,
            &mut prepared.needs_reset,
            left,
            sink,
        )
        .await
    }

    async fn step_prepared_owned(
        &mut self,
        id: u32,
        params: Vec<Value>,
        access: Access,
        until: Instant,
        sink: &mut impl Sink,
    ) -> Result<(), Ran> {
        let conn = &self.conn;
        let prepared = self.statements.prepared_mut(id)?;
        if access == Access::Read && !prepared.reads {
            return Err(Ran::Refused(amphora_api::invalid(
                "SQL read",
                "a read runs no statement that writes",
            )));
        }
        let left = left(until)?;
        bind_owned(&mut prepared.statement, &mut prepared.bound_params, params)?;
        step_statement(
            conn,
            &mut prepared.statement,
            &mut prepared.needs_reset,
            left,
            sink,
        )
        .await
    }

    async fn step_sql_ref(
        &mut self,
        sql: &str,
        params: &[Value],
        access: Access,
        until: Instant,
        sink: &mut impl Sink,
    ) -> Result<(), Ran> {
        self.statements.compile(&self.conn, &self.storage, sql)?;
        let conn = &self.conn;
        let cached = self.statements.touch_cached_mut(sql)?;
        if access == Access::Read && !cached.reads {
            return Err(Ran::Refused(amphora_api::invalid(
                "SQL read",
                "a read runs no statement that writes",
            )));
        }
        let left = left(until)?;
        bind_ref(&mut cached.statement, &mut cached.bound_params, params)?;
        step_statement(
            conn,
            &mut cached.statement,
            &mut cached.needs_reset,
            left,
            sink,
        )
        .await
    }

    async fn step_sql_owned(
        &mut self,
        sql: &str,
        params: Vec<Value>,
        access: Access,
        until: Instant,
        sink: &mut impl Sink,
    ) -> Result<(), Ran> {
        self.statements.compile(&self.conn, &self.storage, sql)?;
        let conn = &self.conn;
        let cached = self.statements.touch_cached_mut(sql)?;
        if access == Access::Read && !cached.reads {
            return Err(Ran::Refused(amphora_api::invalid(
                "SQL read",
                "a read runs no statement that writes",
            )));
        }
        let left = left(until)?;
        bind_owned(&mut cached.statement, &mut cached.bound_params, params)?;
        step_statement(
            conn,
            &mut cached.statement,
            &mut cached.needs_reset,
            left,
            sink,
        )
        .await
    }

    async fn step_already_bound_prepared(
        &mut self,
        id: u32,
        access: Access,
        until: Instant,
        sink: &mut impl Sink,
    ) -> Result<(), Ran> {
        let conn = &self.conn;
        let prepared = self.statements.prepared_mut(id)?;
        if access == Access::Read && !prepared.reads {
            return Err(Ran::Refused(amphora_api::invalid(
                "SQL read",
                "a read runs no statement that writes",
            )));
        }
        let left = left(until)?;
        step_statement(
            conn,
            &mut prepared.statement,
            &mut prepared.needs_reset,
            left,
            sink,
        )
        .await
    }

    async fn step_already_bound_sql(
        &mut self,
        sql: &str,
        access: Access,
        until: Instant,
        sink: &mut impl Sink,
    ) -> Result<(), Ran> {
        let conn = &self.conn;
        let cached = self.statements.touch_cached_mut(sql)?;
        if access == Access::Read && !cached.reads {
            return Err(Ran::Refused(amphora_api::invalid(
                "SQL read",
                "a read runs no statement that writes",
            )));
        }
        let left = left(until)?;
        step_statement(
            conn,
            &mut cached.statement,
            &mut cached.needs_reset,
            left,
            sink,
        )
        .await
    }
}

#[derive(Clone, Copy)]
enum BoundTarget<'a> {
    Prepared(u32),
    Sql(&'a str),
}

struct CompiledSlot<'a> {
    statement: &'a mut Statement,
    bound_params: &'a mut usize,
    needs_reset: &'a mut bool,
    columns: &'a ColumnMeta,
}

fn stream_in_burst(
    slot: CompiledSlot<'_>,
    params: Vec<Value>,
    guard: &ReadBurstGuard<'_>,
    timeout: Duration,
    writer: &mut FrameWriter,
) -> Result<BurstStep, Refusal> {
    let CompiledSlot {
        statement,
        bound_params,
        needs_reset,
        columns,
    } = slot;
    if *needs_reset {
        statement.reset().map_err(|e| Ran::Engine(e).refusal(0))?;
        *needs_reset = false;
    }
    bind_owned(statement, bound_params, params).map_err(|ran| ran.refusal(0))?;
    if timeout < Duration::from_millis(1) {
        statement.set_query_timeout_override(Some(Some(timeout)));
    }
    let mut frame = writer.begin_point_table(&columns.encoded, columns.names.len())?;
    let mut visit_refusal: Option<Refusal> = None;
    let outcome = statement.try_stream_point_fast_in_burst(guard, |index, value: ValueRef<'_>| {
        if let Err(refusal) = frame.push_column(index, value) {
            visit_refusal = Some(refusal);
            return Err(LimboError::Interrupt);
        }
        Ok(())
    });
    match outcome {
        Ok(Some(found)) => {
            if frame.finish(found)? {
                Ok(BurstStep::Encoded)
            } else {
                Ok(BurstStep::TooLargeFrame)
            }
        }
        Ok(None) => Ok(BurstStep::Fallback),
        Err(err) => {
            drop(frame);
            finish(statement);
            *needs_reset = true;
            if let Some(refusal) = visit_refusal {
                Err(refusal)
            } else {
                Err(Ran::Engine(err).refusal(0))
            }
        }
    }
}

fn native_owned(value: Value) -> amphora_engine::Value {
    match value {
        Value::Null => amphora_engine::Value::Null,
        Value::Integer(n) => amphora_engine::Value::from_i64(n),
        Value::Real(n) => amphora_engine::Value::from_f64(n),
        Value::Text(text) => amphora_engine::Value::from_text(text),
        Value::Blob(bytes) => amphora_engine::Value::from_blob(bytes),
    }
}

fn bind_owned(
    statement: &mut Statement,
    bound_params: &mut usize,
    params: Vec<Value>,
) -> Result<(), Ran> {
    let count = params.len();
    if *bound_params > count {
        statement.clear_bindings();
    }
    for (at, value) in params.into_iter().enumerate() {
        let index = at
            .checked_add(1)
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| Ran::Refused(amphora_api::invalid("parameters", "too many")))?;
        statement
            .bind_at(index, native_owned(value))
            .map_err(Ran::Engine)?;
    }
    *bound_params = count;
    Ok(())
}

fn bind_ref(
    statement: &mut Statement,
    bound_params: &mut usize,
    params: &[Value],
) -> Result<(), Ran> {
    let count = params.len();
    if *bound_params > count {
        statement.clear_bindings();
    }
    for (at, value) in params.iter().enumerate() {
        let index = at
            .checked_add(1)
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| Ran::Refused(amphora_api::invalid("parameters", "too many")))?;
        let native = match value {
            Value::Null => amphora_engine::Value::Null,
            Value::Integer(n) => amphora_engine::Value::from_i64(*n),
            Value::Real(n) => amphora_engine::Value::from_f64(*n),
            Value::Text(text) => amphora_engine::Value::from_text(text.clone()),
            Value::Blob(bytes) => amphora_engine::Value::from_blob(bytes.clone()),
        };
        statement.bind_at(index, native).map_err(Ran::Engine)?;
    }
    *bound_params = count;
    Ok(())
}

async fn step_statement(
    conn: &Connection,
    statement: &mut Statement,
    needs_reset: &mut bool,
    left: Duration,
    sink: &mut impl Sink,
) -> Result<(), Ran> {
    *needs_reset = true;
    statement.reset().map_err(Ran::Engine)?;
    statement.set_query_timeout_override(Some(Some(left)));
    let before = conn.last_versioned_commit_ts();
    let mut stepping = Stepping {
        statement,
        ran: false,
    };
    let ran = poll_fn(|cx| drive(stepping.statement, sink, cx)).await;
    stepping.ran = ran.is_ok();
    drop(stepping);
    settled(conn, before, ran)
}

/// What stopped a statement.
enum Ran {
    Engine(LimboError),
    Sql(crate::sql::Error),
    Refused(Refusal),
}

impl Ran {
    fn refusal(self, idx: usize) -> Refusal {
        match self {
            Self::Refused(refusal) | Self::Sql(crate::sql::Error::Refusal(refusal)) => refusal,
            Self::Sql(other) => {
                amphora_api::invalid(&format!("statement {idx}"), &other.to_string())
            }
            Self::Engine(LimboError::Interrupt) => Refusal::Timeout,
            Self::Engine(error) if conflicts(&error) => Refusal::Serialization {
                what: format!("statement {idx}"),
                why: error.to_string(),
            },
            Self::Engine(error) => {
                amphora_api::invalid(&format!("statement {idx}"), &format!("{error:#}"))
            }
        }
    }
}

/// Where a statement's rows go as it is stepped.
trait Sink {
    fn row(&mut self, row: &amphora_engine::Row) -> Result<(), Refusal>;
}

#[derive(Default)]
struct Rows {
    rows: Vec<Vec<amphora_api::Value>>,
    bytes: usize,
}

impl Sink for Rows {
    fn row(&mut self, row: &amphora_engine::Row) -> Result<(), Refusal> {
        amphora_api::bound(
            "a SQL answer's rows",
            self.rows.len().saturating_add(1),
            super::frames::ROWS_MAX,
        )?;
        let row: Vec<_> = row.get_values().map(crate::sql::owned).collect();
        let size = crate::sql::row_bytes(&row).unwrap_or(usize::MAX);
        self.bytes = self.bytes.saturating_add(size);
        amphora_api::bound("a SQL answer", self.bytes, amphora_api::RESULT_MAX)?;
        self.rows.push(row);
        Ok(())
    }
}

impl Sink for TableFrame<'_> {
    fn row(&mut self, row: &amphora_engine::Row) -> Result<(), Refusal> {
        self.encode_row(row.len(), || row.get_values())
    }
}

fn conflicts(error: &LimboError) -> bool {
    matches!(
        error,
        LimboError::Busy
            | LimboError::BusySnapshot
            | LimboError::WriteWriteConflict
            | LimboError::SerializationFailure
            | LimboError::SchemaConflict
            | LimboError::RowTaken(_)
            | LimboError::Conflict(_)
    )
}

struct Stepping<'s> {
    statement: &'s mut Statement,
    ran: bool,
}

impl Drop for Stepping<'_> {
    fn drop(&mut self) {
        if !self.ran {
            finish(self.statement);
        }
    }
}

fn left(until: Instant) -> Result<Duration, Ran> {
    until
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or(Ran::Refused(Refusal::Timeout))
}

fn finish(statement: &mut Statement) {
    if let Err(error) = statement.reset() {
        tracing::error!(target: "amphora.sqlite_wire", event = "statement_not_reset", %error);
    }
}

fn settled(conn: &Connection, before: u64, ran: Result<(), Ran>) -> Result<(), Ran> {
    match ran {
        Err(Ran::Engine(error)) if conn.last_versioned_commit_ts() > before => {
            tracing::error!(target: "amphora.sqlite_wire", event = "commit_not_durable", %error);
            Err(Ran::Refused(Refusal::UnknownOutcome))
        }
        ran => ran,
    }
}

fn drive(
    statement: &mut Statement,
    sink: &mut impl Sink,
    cx: &mut Context<'_>,
) -> Poll<Result<(), Ran>> {
    loop {
        match statement.step_with_waker(cx.waker()) {
            Ok(StepResult::Row) => {
                let Some(row) = statement.row() else {
                    return Poll::Ready(Err(Ran::Refused(Refusal::Unavailable(
                        "a row is missing".into(),
                    ))));
                };
                if let Err(refusal) = sink.row(row) {
                    return Poll::Ready(Err(Ran::Refused(refusal)));
                }
            }
            Ok(StepResult::Done) => return Poll::Ready(Ok(())),
            Ok(StepResult::IO) => {
                if let Err(error) = statement.get_pager().io.step() {
                    return Poll::Ready(Err(Ran::Engine(error)));
                }
            }
            Ok(StepResult::Yield | StepResult::Sleep { .. }) => {
                if let Err(error) = statement.get_pager().io.step() {
                    return Poll::Ready(Err(Ran::Engine(error)));
                }
                cx.waker().wake_by_ref();
                return Poll::Pending;
            }
            Ok(StepResult::Busy) => return Poll::Ready(Err(Ran::Engine(LimboError::Busy))),
            Ok(StepResult::Interrupt) => {
                return Poll::Ready(Err(Ran::Engine(LimboError::Interrupt)));
            }
            Err(error) => return Poll::Ready(Err(Ran::Engine(error))),
        }
    }
}

async fn yield_now() {
    let mut yielded = false;
    poll_fn(|cx| {
        if yielded {
            Poll::Ready(())
        } else {
            yielded = true;
            cx.waker().wake_by_ref();
            Poll::Pending
        }
    })
    .await;
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::task::{Wake, Waker};
    use std::time::Duration;

    use super::*;
    use crate::serve::SqlAnswer;

    struct Unpark(std::thread::Thread);

    impl Wake for Unpark {
        fn wake(self: Arc<Self>) {
            self.0.unpark();
        }
    }

    fn block_on<F: Future>(future: F) -> F::Output {
        let waker = Waker::from(Arc::new(Unpark(std::thread::current())));
        let mut cx = Context::from_waker(&waker);
        let mut future = std::pin::pin!(future);
        loop {
            if let Poll::Ready(out) = future.as_mut().poll(&mut cx) {
                return out;
            }
            std::thread::park();
        }
    }

    fn far() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    fn sql(sql: &str) -> WireStatement {
        WireStatement {
            sql: sql.into(),
            params: vec![],
        }
    }

    fn read_encoded(session: &mut Session, budget: &Arc<Budget>, id: u32, key: i64) -> Table {
        let mut writer = FrameWriter::new(Arc::clone(budget));
        assert!(
            block_on(session.read_into(id, &[Value::Integer(key)], &mut writer, far())).unwrap()
        );
        let bytes = writer.bytes();
        let len = u32::from_le_bytes(bytes[..4].try_into().unwrap()) as usize;
        assert_eq!(bytes.len(), 4 + len, "one frame");
        let SqlAnswer::Tables(mut tables) = postcard::from_bytes(&bytes[4..]).unwrap() else {
            panic!("an ExecRead answered no tables");
        };
        assert_eq!(tables.len(), 1);
        tables.pop().unwrap()
    }

    #[test]
    fn prepared_statements_run_by_id_follow_a_schema_change_and_give_their_charge_back() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let until = Instant::now() + Duration::from_secs(30);
        {
            let mut other = Session::new(&db, Arc::clone(&budget)).unwrap();
            block_on(other.write(
                &[sql(
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT NOT NULL)",
                )],
                until,
            ))
            .unwrap();
        }
        assert_eq!(
            budget.held(Use::Sessions),
            0,
            "nothing prepared, nothing held"
        );

        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        let (insert, columns) = session
            .prepare("INSERT INTO t (id, v) VALUES (?1, ?2)")
            .unwrap();
        assert!(columns.is_empty());
        let (update, _) = session
            .prepare("UPDATE t SET v = ?2 WHERE id = ?1")
            .unwrap();
        let (select, columns) = session.prepare("SELECT * FROM t WHERE id = ?1").unwrap();
        assert_eq!(columns, ["id", "v"]);
        assert!(
            budget.held(Use::Sessions) > 0,
            "prepared statements are charged"
        );

        let mark = session.mark();
        let tables = block_on(session.write(
            &[(insert, vec![Value::Integer(1), Value::Text("a".into())])],
            until,
        ))
        .unwrap();
        assert_eq!(tables[0].affected, 1);
        let fence = session.fence(mark).expect("a commit's answer waits on it");
        block_on(session.durable_through(fence)).unwrap();
        assert!(session.durable() >= fence);

        let tables = block_on(session.write(
            &[
                (insert, vec![Value::Integer(2), Value::Text("b".into())]),
                (update, vec![Value::Integer(1), Value::Text("a2".into())]),
            ],
            until,
        ))
        .unwrap();
        assert_eq!(
            tables.iter().map(|t| t.affected).collect::<Vec<_>>(),
            [1, 1]
        );
        let refused = block_on(session.write(
            &[
                (update, vec![Value::Integer(2), Value::Text("lost".into())]),
                (
                    insert,
                    vec![Value::Integer(1), Value::Text("duplicate".into())],
                ),
            ],
            until,
        ));
        assert!(
            matches!(refused, Err(Refusal::Invalid { .. })),
            "{refused:?}"
        );

        let one = read_encoded(&mut session, &budget, select, 1);
        assert_eq!(one.columns, ["id", "v"]);
        assert_eq!(one.rows, [[Value::Integer(1), Value::Text("a2".into())]]);
        let two = read_encoded(&mut session, &budget, select, 2);
        assert_eq!(
            two.rows,
            [[Value::Integer(2), Value::Text("b".into())]],
            "the refused transaction wrote nothing"
        );
        let materialized =
            block_on(session.read(Op::Prepared(select, &[Value::Integer(2)]), far())).unwrap();
        assert_eq!(
            two, materialized,
            "encoded straight equals encoded by serde"
        );

        {
            let mut other = Session::new(&db, Arc::clone(&budget)).unwrap();
            block_on(other.write(
                &[sql("ALTER TABLE t ADD COLUMN w INTEGER NOT NULL DEFAULT 7")],
                until,
            ))
            .unwrap();
        }
        let widened = read_encoded(&mut session, &budget, select, 1);
        assert_eq!(widened.columns, ["id", "v", "w"]);
        assert_eq!(
            widened.rows,
            [[
                Value::Integer(1),
                Value::Text("a2".into()),
                Value::Integer(7)
            ]]
        );

        for id in [insert, update, select] {
            session.close(id).unwrap();
        }
        assert_eq!(
            budget.held(Use::Sessions),
            0,
            "every prepared statement's charge given back"
        );
        assert!(matches!(
            block_on(session.read(Op::Prepared(select, &[Value::Integer(1)]), far())),
            Err(Refusal::Invalid { .. })
        ));
        assert!(matches!(
            session.close(select),
            Err(Refusal::Invalid { .. })
        ));
    }

    fn count(db: &SqliteVersionedDb, budget: &Arc<Budget>, table: &str) -> i64 {
        let mut fresh = Session::new(db, Arc::clone(budget)).unwrap();
        let counted = block_on(fresh.read(
            Op::Sql(&sql(&format!("SELECT count(*) FROM {table}"))),
            far(),
        ))
        .unwrap();
        match counted.rows.as_slice() {
            [row] => match row.as_slice() {
                [Value::Integer(n)] => *n,
                other => panic!("a count answered {other:?}"),
            },
            other => panic!("a count answered {other:?}"),
        }
    }

    #[test]
    fn savepoint_control_is_refused_and_the_write_after_it_commits() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let until = Instant::now() + Duration::from_secs(30);
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        block_on(session.write(&[sql("CREATE TABLE t (id INTEGER PRIMARY KEY)")], until)).unwrap();
        for control in ["SAVEPOINT s1", "RELEASE s1", "ROLLBACK TO s1"] {
            let written = block_on(session.write(&[sql(control)], until));
            assert!(
                matches!(written, Err(Refusal::Invalid { .. })),
                "{control}: {written:?}"
            );
            let prepared = session.prepare(control);
            assert!(
                matches!(prepared, Err(Refusal::Invalid { .. })),
                "{control}: {prepared:?}"
            );
        }
        block_on(session.write(&[sql("INSERT INTO t (id) VALUES (1)")], until)).unwrap();
        assert_eq!(count(&db, &budget, "t"), 1, "the insert committed");
    }

    #[test]
    fn a_returning_write_refused_too_large_writes_nothing() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let until = Instant::now() + Duration::from_secs(60);
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        let keys: Vec<String> = (1..=40).map(|x| format!("({x})")).collect();
        block_on(session.write(
            &[
                sql("CREATE TABLE s (x INTEGER PRIMARY KEY)"),
                sql("CREATE TABLE b (id INTEGER PRIMARY KEY, v BLOB)"),
                sql(&format!("INSERT INTO s (x) VALUES {}", keys.join(", "))),
            ],
            until,
        ))
        .unwrap();
        let big = "INSERT INTO b (v) SELECT zeroblob(1048576) FROM s RETURNING v";
        let alone = block_on(session.write(&[sql(big)], until));
        assert!(
            matches!(alone, Err(Refusal::TooLarge { .. })),
            "alone: {alone:?}"
        );
        let behind =
            block_on(session.write(&[sql("INSERT INTO b (v) VALUES (x'01')"), sql(big)], until));
        assert!(
            matches!(behind, Err(Refusal::TooLarge { .. })),
            "behind another: {behind:?}"
        );
        let (id, _) = session.prepare(big).unwrap();
        let by_id = block_on(session.write(&[(id, Vec::new())], until));
        assert!(
            matches!(by_id, Err(Refusal::TooLarge { .. })),
            "by id: {by_id:?}"
        );
        session.close(id).unwrap();
        block_on(session.write(&[sql("INSERT INTO b (v) VALUES (x'02')")], until)).unwrap();
        drop(session);
        assert_eq!(
            count(&db, &budget, "b"),
            1,
            "only the insert after the refused writes committed"
        );
    }

    #[test]
    fn a_read_refuses_a_write_and_reports_no_change() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let until = Instant::now() + Duration::from_secs(30);
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        block_on(session.write(
            &[sql("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")],
            until,
        ))
        .unwrap();
        for write in [
            "INSERT INTO t (id, v) VALUES (5, 'x')",
            "UPDATE t SET v = 'y'",
            "CREATE TABLE u (x INTEGER)",
        ] {
            let read = block_on(session.read(Op::Sql(&sql(write)), far()));
            assert!(
                matches!(read, Err(Refusal::Invalid { .. })),
                "{write}: {read:?}"
            );
            let (id, _) = session.prepare(write).unwrap();
            let mut writer = FrameWriter::new(Arc::clone(&budget));
            let encoded = block_on(session.read_into(id, &[], &mut writer, far()));
            assert!(
                matches!(encoded, Err(Refusal::Invalid { .. })),
                "{write}: {encoded:?}"
            );
            assert_eq!(writer.len(), 0, "{write}: a refused read encodes nothing");
            session.close(id).unwrap();
        }
        assert_eq!(count(&db, &budget, "t"), 0, "no read wrote a row");
        assert!(
            block_on(session.read(Op::Sql(&sql("SELECT count(*) FROM u")), far())).is_err(),
            "no read made a table"
        );
        block_on(session.write(&[sql("INSERT INTO t (id, v) VALUES (9, 'z')")], until)).unwrap();
        let after =
            block_on(session.read(Op::Sql(&sql("SELECT v FROM t WHERE id = 9")), far())).unwrap();
        assert_eq!(after.rows, [[Value::Text("z".into())]]);
        assert_eq!(
            (after.affected, after.last_insert_rowid),
            (0, 0),
            "a read changes no row and inserts no rowid"
        );
    }

    #[test]
    fn a_transaction_a_stopped_request_left_open_is_undone_before_the_next() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        block_on(session.write(&[sql("CREATE TABLE t (id INTEGER PRIMARY KEY)")], far())).unwrap();
        for next in ["read", "write"] {
            session.conn.execute("BEGIN").unwrap();
            session
                .conn
                .execute("INSERT INTO t (id) VALUES (100)")
                .unwrap();
            if next == "read" {
                let read = block_on(session.read(Op::Sql(&sql("SELECT count(*) FROM t")), far()));
                let rows = read.map(|table| table.rows);
                assert!(
                    matches!(rows.as_deref(), Ok([row]) if row.as_slice() == [Value::Integer(0)]),
                    "{rows:?}"
                );
            } else {
                block_on(session.write(&[sql("INSERT INTO t (id) VALUES (1)")], far())).unwrap();
            }
            assert!(session.conn.get_auto_commit(), "{next}: none left open");
        }
        assert_eq!(
            count(&db, &budget, "t"),
            1,
            "only the write after it committed"
        );
    }

    #[test]
    fn a_write_conflicting_until_its_deadline_is_refused_serialization() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        block_on(session.write(
            &[
                sql("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)"),
                sql("INSERT INTO t (id, v) VALUES (1, 'a')"),
            ],
            far(),
        ))
        .unwrap();
        let other = db.connect().unwrap();
        other.execute("BEGIN").unwrap();
        other
            .execute("UPDATE t SET v = 'held' WHERE id = 1")
            .unwrap();
        for _ in 0..20 {
            let until = Instant::now() + Duration::from_millis(20);
            let written =
                block_on(session.write(&[sql("UPDATE t SET v = 'b' WHERE id = 1")], until));
            assert!(
                matches!(written, Err(Refusal::Serialization { .. })),
                "{written:?}"
            );
            assert!(session.conn.get_auto_commit());
        }
        other.execute("ROLLBACK").unwrap();
    }

    #[test]
    fn a_read_runs_a_recursive_select_and_refuses_a_write_behind_with() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        block_on(session.write(
            &[
                sql("CREATE TABLE t (id INTEGER PRIMARY KEY)"),
                sql("INSERT INTO t (id) VALUES (1)"),
            ],
            far(),
        ))
        .unwrap();
        let counted = block_on(session.read(
            Op::Sql(&sql(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c WHERE x < 5) \
                 SELECT count(*) FROM c",
            )),
            far(),
        ))
        .unwrap();
        assert_eq!(counted.rows, [[Value::Integer(5)]]);
        for write in [
            "WITH v(x) AS (SELECT 2) INSERT INTO t (id) SELECT x FROM v",
            "WITH v(x) AS (SELECT 1) UPDATE t SET id = 3 WHERE id IN (SELECT x FROM v)",
            "WITH v(x) AS (SELECT 1) DELETE FROM t WHERE id IN (SELECT x FROM v)",
        ] {
            let read = block_on(session.read(Op::Sql(&sql(write)), far()));
            assert!(
                matches!(read, Err(Refusal::Invalid { .. })),
                "{write}: {read:?}"
            );
            let (id, _) = session.prepare(write).unwrap();
            let mut writer = FrameWriter::new(Arc::clone(&budget));
            let encoded = block_on(session.read_into(id, &[], &mut writer, far()));
            assert!(
                matches!(encoded, Err(Refusal::Invalid { .. })),
                "{write}: {encoded:?}"
            );
            assert_eq!(writer.len(), 0, "{write}: a refused read encodes nothing");
            session.close(id).unwrap();
        }
        let left = block_on(session.read(Op::Sql(&sql("SELECT id FROM t")), far())).unwrap();
        assert_eq!(left.rows, [[Value::Integer(1)]]);
    }

    #[test]
    fn a_read_past_the_decoded_bound_is_refused_not_run_again() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        let (id, _) = session
            .prepare(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT NULL FROM c",
            )
            .unwrap();
        let mut writer = FrameWriter::new(Arc::clone(&budget));
        let encoded = block_on(session.read_into(id, &[], &mut writer, far()));
        assert!(
            matches!(encoded, Err(Refusal::TooLarge { .. })),
            "{encoded:?}"
        );
        assert_eq!(writer.len(), 0, "a refused read encodes nothing");
    }

    #[test]
    fn a_schema_conflict_is_run_again_as_a_conflict() {
        assert!(matches!(
            Failed::of(Ran::Engine(LimboError::SchemaConflict), 0),
            Failed::Conflict(_)
        ));
        assert!(matches!(
            Ran::Engine(LimboError::SchemaConflict).refusal(0),
            Refusal::Serialization { .. }
        ));
    }

    #[test]
    fn a_statement_past_its_deadline_is_answered_timeout() {
        let (sent, answered) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
            let (budget, _guard) = crate::memory::tests::budget(&fed);
            let dir = tempfile::tempdir().unwrap();
            let db =
                SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
            let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
            let endless = sql(
                "WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) \
                 SELECT count(*) FROM c",
            );
            let until = Instant::now() + Duration::from_millis(200);
            let ran = block_on(session.write(std::slice::from_ref(&endless), until));
            sent.send(ran.map(drop)).unwrap();
            let until = Instant::now() + Duration::from_millis(200);
            let read = block_on(session.read(Op::Sql(&endless), until));
            sent.send(read.map(drop)).unwrap();
            let after = block_on(session.read(Op::Sql(&sql("SELECT 1")), far()));
            sent.send(after.map(drop)).unwrap();
        });
        let answer = || {
            answered
                .recv_timeout(Duration::from_secs(60))
                .expect("the statement was never answered")
        };
        let write = answer();
        assert!(matches!(write, Err(Refusal::Timeout)), "write: {write:?}");
        let read = answer();
        assert!(matches!(read, Err(Refusal::Timeout)), "read: {read:?}");
        let after = answer();
        assert!(after.is_ok(), "the session goes on after: {after:?}");
    }

    /// W2-5 (T-T1.3.1): while a parallel-epoch deferred commit is unflushed, a pure point burst
    /// read has 0 fence and all bytes immediately ready; reading the held commit (via VDBE or via
    /// an acknowledged `synchronous=OFF` write floor) emits 0 ready bytes until flush release,
    /// then exact rows once durable.
    #[test]
    fn held_parallel_commit_emits_zero_ready_bytes_until_flush_while_pure_point_read_is_immediate()
    {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let mut setup = Session::new(&db, Arc::clone(&budget)).unwrap();
        let mark = setup.mark();
        block_on(setup.write(
            &[
                sql("CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)"),
                sql("INSERT INTO t (id, v) VALUES (1, 100)"),
            ],
            far(),
        ))
        .unwrap();
        let seed_ts = setup.fence(mark).unwrap();
        block_on(setup.durable_through(seed_ts)).unwrap();

        let mut reader = Session::new(&db, Arc::clone(&budget)).unwrap();
        let (sel, _) = reader.prepare("SELECT v FROM t WHERE id = ?1").unwrap();
        assert_eq!(
            read_encoded(&mut reader, &budget, sel, 1).rows,
            [[Value::Integer(100)]]
        );

        let writer_conn = db.connect().unwrap();
        writer_conn.set_versioned_deferred_sync(true);
        writer_conn
            .execute("UPDATE t SET v = 200 WHERE id = 1")
            .unwrap();
        let deferred_ts = writer_conn.last_versioned_commit_ts();
        assert!(deferred_ts > reader.durable());

        let mut point_writer = FrameWriter::new(Arc::clone(&budget));
        let at = point_writer.len();
        let mut burst = reader
            .try_begin_read_burst(Duration::from_secs(30))
            .unwrap()
            .expect("burst pins durable snapshot");
        assert!(matches!(
            burst.try_stream_prepared(sel, vec![Value::Integer(1)], &mut point_writer),
            Ok(BurstStep::Encoded)
        ));
        let burst_fence = burst.finish().unwrap();
        assert_eq!(
            burst_fence, None,
            "pure point read selects durable snapshot"
        );
        point_writer.answered(at, burst_fence);
        assert_eq!(
            point_writer.ready(reader.durable()),
            point_writer.len(),
            "all bytes immediately ready with 0 durability wait"
        );
        let SqlAnswer::Tables(mut pt_tables) =
            postcard::from_bytes(&point_writer.bytes()[4..]).unwrap()
        else {
            panic!("expected tables");
        };
        assert_eq!(pt_tables.pop().unwrap().rows, [[Value::Integer(100)]]);

        let mut vdbe_reader = Session::new(&db, Arc::clone(&budget)).unwrap();
        let mut vdbe_writer = FrameWriter::new(Arc::clone(&budget));
        let at = vdbe_writer.len();
        let mark = vdbe_reader.mark();
        let (cnt_id, _) = vdbe_reader
            .prepare("SELECT count(*) FROM t WHERE v = 200")
            .unwrap();
        assert!(
            block_on(vdbe_reader.read_into_owned(cnt_id, vec![], &mut vdbe_writer, far())).unwrap()
        );
        let vdbe_fence = vdbe_reader
            .fence(mark)
            .expect("observing undurable commit must fence");
        assert!(vdbe_fence >= deferred_ts);
        vdbe_writer.answered(at, Some(vdbe_fence));
        assert_eq!(
            vdbe_writer.ready(vdbe_reader.durable()),
            0,
            "0 bytes emitted before flush release"
        );
        block_on(vdbe_reader.durable_through(vdbe_fence)).unwrap();
        assert_eq!(
            vdbe_writer.ready(vdbe_reader.durable()),
            vdbe_writer.len(),
            "all bytes ready once flush completes"
        );
        let SqlAnswer::Tables(mut vdbe_tables) =
            postcard::from_bytes(&vdbe_writer.bytes()[4..]).unwrap()
        else {
            panic!("expected tables");
        };
        assert_eq!(vdbe_tables.pop().unwrap().rows, [[Value::Integer(1)]]);

        let off_conn = db.connect().unwrap();
        off_conn.set_sync_mode(amphora_engine::SyncMode::Off);
        off_conn
            .execute("UPDATE t SET v = 300 WHERE id = 1")
            .unwrap();
        let off_ts = off_conn.last_versioned_commit_ts();
        assert!(off_ts > reader.durable());
        let mut off_writer = FrameWriter::new(Arc::clone(&budget));
        let at = off_writer.len();
        let mut burst = reader
            .try_begin_read_burst(Duration::from_secs(30))
            .unwrap()
            .expect("burst pins latest on OFF floor");
        assert!(matches!(
            burst.try_stream_prepared(sel, vec![Value::Integer(1)], &mut off_writer),
            Ok(BurstStep::Encoded)
        ));
        let off_fence = burst
            .finish()
            .unwrap()
            .expect("OFF floor must produce durability fence");
        assert!(off_fence >= off_ts);
        off_writer.answered(at, Some(off_fence));
        assert_eq!(
            off_writer.ready(reader.durable()),
            0,
            "0 bytes emitted before OFF commit flushes"
        );
        block_on(reader.durable_through(off_fence)).unwrap();
        assert_eq!(off_writer.ready(reader.durable()), off_writer.len());
        let SqlAnswer::Tables(mut off_tables) =
            postcard::from_bytes(&off_writer.bytes()[4..]).unwrap()
        else {
            panic!("expected tables");
        };
        assert_eq!(off_tables.pop().unwrap().rows, [[Value::Integer(300)]]);
    }
}
