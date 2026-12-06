use std::collections::HashMap;
use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use amphora_api::{Refusal, Statement as WireStatement, Value};
use amphora_engine::storage::versioned::switch::Storage;
use amphora_engine::{Connection, LimboError, Statement, StepResult};

use super::SqliteVersionedDb;
use super::db::{Durability, Durable};
use super::frames::{FrameWriter, TableFrame};
use crate::memory::{Budget, Charge, Use};
use crate::serve::Table;

/// A compiled statement a session keeps, charged to the process's `Use::Sessions` budget for the
/// bytes it holds. The engine prepares it again itself when the schema changes under it, and its
/// columns are read from it at each answer, so an entry never answers with a stale shape.
struct Cached {
    statement: Statement,
    used: u64,
    reads: bool,
    _charge: Charge,
}

/// A statement the client prepared (`SqlRequest::Prepare`), held until it closes it or the
/// connection ends: never evicted, since the client runs it by id.
struct Prepared {
    statement: Statement,
    reads: bool,
    _charge: Charge,
}

/// A session's prepared statements by id. A closed id is reused (the last closed first) before
/// the table grows, so the table is as long as the most statements held open at once; its own
/// bytes are charged to `Use::Sessions` as it grows.
#[derive(Default)]
struct Slots {
    slots: Vec<Option<Box<Prepared>>>,
    /// Closed ids, each a `None` slot; never longer than `slots`, so kept at its capacity.
    free: Vec<u32>,
    _charge: Option<Charge>,
}

/// What one slot of [`Slots`] holds in its two tables.
const SLOT_BYTES: usize = std::mem::size_of::<Option<Box<Prepared>>>() + std::mem::size_of::<u32>();

impl Slots {
    /// `prepared` held under a free id, else a new one: its id.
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
            let bytes = u64::try_from(grown.saturating_mul(SLOT_BYTES)).unwrap_or(u64::MAX);
            let charge = budget.try_take(Use::Sessions, bytes)?;
            let more = grown.saturating_sub(self.slots.len());
            self.slots.reserve_exact(more);
            self.free
                .reserve_exact(grown.saturating_sub(self.free.len()));
            self._charge = Some(charge);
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

    /// Drops statement `id`, its id free for the next: `None` when no statement holds it. With
    /// every statement closed the table itself goes, its charge given back.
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

/// Whether a statement may write: a read refuses one that would, as the store's read-only
/// connections do.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Read,
    Write,
}

/// One statement of a request: its SQL (compiled into the session's cache on a miss) or the id it
/// was prepared as, and its parameters.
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

/// How a request's transaction ended when it didn't commit.
enum Failed {
    /// Another transaction wrote what this one did first, or committed under what it read: nothing
    /// of it was written, and the same request asked again runs on the newer state.
    Conflict(LimboError),
    /// Refused for what it is: nothing of it was written, unless the refusal is
    /// [`Refusal::UnknownOutcome`].
    Refused(Refusal),
}

impl Failed {
    /// How the statement at `idx` (or the `COMMIT` after them) ended the transaction.
    fn of(ran: Ran, idx: usize) -> Self {
        match ran {
            Ran::Engine(error) if conflicts(&error) => Self::Conflict(error),
            ran => Self::Refused(ran.refusal(idx)),
        }
    }
}

/// Amphora's own transaction-control statements, compiled once per session. Never validated: no
/// client sent them.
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

/// One `Q` connection's SQL session on a [`SqliteVersionedDb`]: its own engine connection, used
/// only by the task that owns the session (on the shard that accepted the connection), and the
/// statements it has compiled. Reads run in autocommit. Its commits return once made, before they
/// are durable (the engine's deferred group commit), so the connection runs the requests behind a
/// write meanwhile; every answer that may show a commit is held until the engine's flusher has
/// made it durable (`F_FULLFSYNC`, `fdatasync`, `FlushFileBuffers`): [`Self::fence`].
pub(crate) struct Session {
    conn: Arc<Connection>,
    storage: Arc<Storage>,
    durability: Arc<Durability>,
    budget: Arc<Budget>,
    /// Boxed: three compiled statements would make a session, and what holds one, kilobytes wide.
    controls: Box<Controls>,
    cache: HashMap<String, Cached>,
    prepared: Slots,
    clock: u64,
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
            durability: db.durability(),
            budget,
            controls,
            cache: HashMap::new(),
            prepared: Slots::default(),
            clock: 0,
        })
    }

    /// The newest commit this session has made: taken before a request, [`Self::fence`] tells
    /// whether the request committed.
    pub(crate) fn mark(&self) -> u64 {
        self.conn.last_versioned_commit_ts()
    }

    /// The commit whose durability a request's answer waits on, the session's newest commit at
    /// `mark` before it: the request's own commit when it made one (every commit before it is
    /// durable with it); else, when an undurable commit exists, the newest one, which the
    /// request may have read; else none.
    pub(crate) fn fence(&self, mark: u64) -> Option<u64> {
        let committed = self.conn.last_versioned_commit_ts();
        if committed > mark {
            return Some(committed);
        }
        let newest = self.storage.newest();
        if newest > self.storage.durable_published() {
            Some(newest)
        } else {
            None
        }
    }

    /// The newest commit made durable.
    pub(crate) fn durable(&self) -> u64 {
        self.storage.durable_published()
    }

    /// Ready once commit `ts` is durable; [`Refusal::UnknownOutcome`] once a flush failed, the
    /// commits it held neither durable nor undone.
    pub(crate) fn durable_through(&self, ts: u64) -> Durable<'_> {
        self.durability.durable(ts)
    }

    /// Has the storage's flusher start making this session's commits durable now: an answer
    /// waits on one.
    pub(crate) fn kick_flusher(&self) {
        self.durability.kick();
    }

    /// `sql` validated and compiled for the client to run by id: the id and its columns' names.
    /// Its memory is charged to `Use::Sessions`, statements compiled for SQL sent whole making
    /// room for it (oldest used first); past that, the budget's refusal.
    pub(crate) fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<String>), Refusal> {
        crate::sql::validate_autocommit(sql).map_err(|e| Ran::Sql(e).refusal(0))?;
        let reads = crate::sql::selects(sql).map_err(|e| Ran::Sql(e).refusal(0))?;
        let bytes = sql.len().saturating_add(std::mem::size_of::<Prepared>());
        let charge = self.charge(bytes).map_err(|ran| ran.refusal(0))?;
        let statement = self
            .conn
            .prepare(sql)
            .map_err(|e| Ran::Engine(e).refusal(0))?;
        let columns: Vec<String> = (0..statement.num_columns())
            .map(|i| statement.get_column_name(i).into_owned())
            .collect();
        crate::serve::columns_fit(&columns)?;
        let id = self.prepared.insert(
            &self.budget,
            Prepared {
                statement,
                reads,
                _charge: charge,
            },
        )?;
        Ok((id, columns))
    }

    /// Drops prepared statement `id`, its memory given back.
    pub(crate) fn close(&mut self, id: u32) -> Result<(), Refusal> {
        self.prepared
            .remove(id)
            .map(drop)
            .ok_or_else(|| crate::serve::unprepared(id))
    }

    /// Runs one statement that writes nothing on the newest committed state, in autocommit, until
    /// `until` (past it, [`Refusal::Timeout`]): no transaction is begun for it and none is left
    /// open. A statement that would write is refused [`Refusal::Invalid`], as on the store.
    pub(crate) async fn read(&mut self, op: Op<'_>, until: Instant) -> Result<Table, Refusal> {
        self.roll_back().await?;
        let ran = self
            .one(op, Access::Read, until, &mut Rows::default())
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))
    }

    /// Runs prepared statement `id` as [`Self::read`] does, its table encoded into `writer` as it
    /// is stepped (no table is built): `false`, nothing encoded, when the table's frame passes
    /// the API's result bound, for the caller to answer it as [`Self::read`]'s, in frames of rows.
    /// Refused (past the rows or bytes a client decodes, or the budget's room), nothing encoded,
    /// and nothing is encoded either when its future is dropped part way ([`TableFrame`]).
    pub(crate) async fn read_into(
        &mut self,
        id: u32,
        params: &[Value],
        writer: &mut FrameWriter,
        until: Instant,
    ) -> Result<bool, Refusal> {
        self.roll_back().await?;
        let mut table = writer.begin_table()?;
        let ran = self
            .step(Op::Prepared(id, params), Access::Read, until, &mut table)
            .await;
        self.end_open_transaction("SQL read").await?;
        let columns = ran.map_err(|ran| ran.refusal(0))?;
        table.end(&columns, 0, 0)
    }

    /// Runs `ops` in order as one transaction: all of them or, refused, none. A transaction
    /// another one wrote under first is run again on the newer state until `until`; past it the
    /// request is refused [`Refusal::Serialization`], as it is when a run after a conflict is
    /// stopped at `until`. A request that met no conflict and is still running at `until` is
    /// stopped and refused [`Refusal::Timeout`]. Its answer waits on its commit's durability
    /// ([`Self::fence`]).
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
                // Run again for a conflict until its deadline: refused as the conflict it met.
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

    /// One statement alone runs in autocommit, unless it answers rows: a write's `RETURNING`
    /// rows refused past the answer bound must leave its writes undone, and only a transaction
    /// of the session's own ends undone once its statement is reset (a reset in autocommit
    /// commits a write that returned a row: `Statement::reset`).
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

    /// The statements' tables, their rows together bounded by the API's answer bound.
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

    /// Ends the session's open transaction undone, if one is open. A rollback that fails would
    /// leave every later request inside it, so it is refused, and logged.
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

    /// Every request ends in autocommit: a transaction a request left open (none of the
    /// statements a session runs opens one; [`crate::sql::validate_autocommit`]) is rolled back
    /// and the request refused, its writes undone.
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

    /// Runs `control`, stopped at `until` when it has one (past it, [`Refusal::Timeout`]); a
    /// rollback has none, so it always ends what it undoes.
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

    /// Runs `op`, its rows collected: its table. A read reports no row changed and no rowid
    /// inserted, as the store's reads do.
    async fn one(
        &mut self,
        op: Op<'_>,
        access: Access,
        until: Instant,
        rows: &mut Rows,
    ) -> Result<Table, Ran> {
        let columns = self.step(op, access, until, rows).await?;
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

    /// Whether `op`'s statement answers rows: a `SELECT`, or a write with `RETURNING`.
    fn returns_rows(&mut self, op: Op<'_>) -> Result<bool, Ran> {
        Ok(self.statement(op)?.0.num_columns() > 0)
    }

    /// `op`'s compiled statement (compiled into the cache on a miss), its parameters, and whether
    /// it is a `SELECT` (the one kind a read runs: [`crate::sql::selects`], as on the store).
    fn statement<'o>(&mut self, op: Op<'o>) -> Result<(&mut Statement, &'o [Value], bool), Ran> {
        if let Op::Sql(request) = op {
            self.compile(&request.sql)?;
        }
        self.clock = self.clock.saturating_add(1);
        let clock = self.clock;
        match op {
            Op::Sql(request) => {
                let cached = self.cache.get_mut(request.sql.as_str()).ok_or_else(|| {
                    Ran::Refused(Refusal::Unavailable("statement left the cache".into()))
                })?;
                cached.used = clock;
                Ok((
                    &mut cached.statement,
                    request.params.as_slice(),
                    cached.reads,
                ))
            }
            Op::Prepared(id, params) => {
                let prepared = self
                    .prepared
                    .get_mut(id)
                    .ok_or_else(|| Ran::Refused(crate::serve::unprepared(id)))?;
                Ok((&mut prepared.statement, params, prepared.reads))
            }
        }
    }

    /// Steps `op` to its end, each row into `sink`, stopped at `until`: its columns' names as it
    /// ended. A statement that ends early is reset, so none is left running.
    async fn step(
        &mut self,
        op: Op<'_>,
        access: Access,
        until: Instant,
        sink: &mut impl Sink,
    ) -> Result<Vec<String>, Ran> {
        let conn = Arc::clone(&self.conn);
        let (statement, params, reads) = self.statement(op)?;
        if access == Access::Read && !reads {
            return Err(Ran::Refused(amphora_api::invalid(
                "SQL read",
                "a read runs no statement that writes",
            )));
        }
        let left = left(until)?;
        statement.reset().map_err(Ran::Engine)?;
        statement.clear_bindings();
        for (at, value) in params.iter().enumerate() {
            let index = at
                .checked_add(1)
                .and_then(NonZeroUsize::new)
                .ok_or_else(|| Ran::Refused(amphora_api::invalid("parameters", "too many")))?;
            let value = crate::sql::native(value.clone()).map_err(Ran::Sql)?;
            statement.bind_at(index, value).map_err(Ran::Engine)?;
        }
        statement.set_query_timeout_override(Some(Some(left)));
        let before = conn.last_versioned_commit_ts();
        let mut stepping = Stepping {
            statement,
            ran: false,
        };
        let ran = poll_fn(|cx| drive(stepping.statement, sink, cx)).await;
        let columns = (0..stepping.statement.num_columns())
            .map(|i| stepping.statement.get_column_name(i).into_owned())
            .collect();
        stepping.ran = ran.is_ok();
        drop(stepping);
        settled(&conn, before, ran)?;
        Ok(columns)
    }

    /// Compiles `sql` into the session's cache unless it is there: validated once, on the miss.
    fn compile(&mut self, sql: &str) -> Result<(), Ran> {
        if self.cache.contains_key(sql) {
            return Ok(());
        }
        crate::sql::validate_autocommit(sql).map_err(Ran::Sql)?;
        let reads = crate::sql::selects(sql).map_err(Ran::Sql)?;
        let charge = self.charge(sql.len().saturating_add(std::mem::size_of::<Cached>()))?;
        let statement = self.conn.prepare(sql).map_err(Ran::Engine)?;
        self.cache.insert(
            sql.to_owned(),
            Cached {
                statement,
                used: self.clock,
                reads,
                _charge: charge,
            },
        );
        Ok(())
    }

    /// `bytes` charged to `Use::Sessions`, the cache's oldest used statements dropped while the
    /// budget has no room; past them, its refusal.
    fn charge(&mut self, bytes: usize) -> Result<Charge, Ran> {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        loop {
            match self.budget.try_take(Use::Sessions, bytes) {
                Ok(charge) => return Ok(charge),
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
}

/// What stopped a statement.
enum Ran {
    Engine(LimboError),
    Sql(crate::sql::Error),
    Refused(Refusal),
}

impl Ran {
    /// The refusal the wire sends, matching what the store's path sends for the same statement.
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

/// A statement's rows, bounded by the API's answer bound: `bytes` counts every row of the request
/// (a transaction's statements share one bound), and one table holds at most the rows a client's
/// decoder takes (`transport::bounded::rows`).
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

/// A statement's rows encoded straight into its answer's frame, bounded by the API's answer bound.
impl Sink for TableFrame<'_> {
    fn row(&mut self, row: &amphora_engine::Row) -> Result<(), Refusal> {
        self.encode_row(row.len(), || row.get_values())
    }
}

/// Whether `error` says another transaction wrote first, or (`SerializationFailure`, the versioned
/// storage's validation at `COMMIT`) committed under what this one read.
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

/// A statement being stepped, ended ([`finish`]) when dropped before it ran to its end: refused,
/// timed out, failed, or its future dropped mid-step.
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

/// The time left before `until`: none left, [`Refusal::Timeout`].
fn left(until: Instant) -> Result<std::time::Duration, Ran> {
    until
        .checked_duration_since(Instant::now())
        .filter(|left| !left.is_zero())
        .ok_or(Ran::Refused(Refusal::Timeout))
}

/// Ends a statement stopped before its end (refused, timed out, or failed), so it holds no
/// transaction and counts as no active statement. Inside a transaction of the session's own its
/// writes stay undone with it; in autocommit no statement that returned rows wrote
/// ([`Session::transact`]), so the reset ends its transaction undone. A reset that fails is
/// logged: the request is answered refused either way, and the session's requests end any
/// transaction left open ([`Session::end_open_transaction`]).
fn finish(statement: &mut Statement) {
    if let Err(error) = statement.reset() {
        tracing::error!(target: "amphora.sqlite_wire", event = "statement_not_reset", %error);
    }
}

/// How a step that began at commit `before` ended: one that failed after taking its commit may
/// have written it, so it is answered [`Refusal::UnknownOutcome`], never as refused.
fn settled(conn: &Connection, before: u64, ran: Result<(), Ran>) -> Result<(), Ran> {
    match ran {
        Err(Ran::Engine(error)) if conn.last_versioned_commit_ts() > before => {
            tracing::error!(target: "amphora.sqlite_wire", event = "commit_not_durable", %error);
            Err(Ran::Refused(Refusal::UnknownOutcome))
        }
        ran => ran,
    }
}

/// Steps `statement` to its end, its rows into `sink`. A commit returns once made (the session's
/// connection commits deferred): its durability is waited on by its answer ([`Session::fence`]).
/// Any `IO` is the engine's own and is driven here. Where the engine yields (`Yield`, `Sleep`)
/// the task yields too, so the shard's other connections run meanwhile; the statement's own
/// deadline ([`Session::step`]) stops one that never ends.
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

/// Lets the shard run its other tasks once before this one goes on.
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

    /// A deadline no test statement reaches: a hang guard, not a timing.
    fn far() -> Instant {
        Instant::now() + Duration::from_secs(60)
    }

    fn sql(sql: &str) -> WireStatement {
        WireStatement {
            sql: sql.into(),
            params: vec![],
        }
    }

    /// `ExecRead` of `id` at `key`, its table encoded straight into a frame and read back through
    /// postcard's decoder.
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

    /// Protocol 4 (SQLITE-W3B, T-T1.3.1; CLAUDE.md §2): statements prepared once run by id as a
    /// read, a write and a transaction; a write's answer waits on its own commit's durability; a
    /// column another connection adds shows in the next run; and closing each prepared statement
    /// gives its `Use::Sessions` charge back. Expect exact rows, the transaction all-or-nothing,
    /// and the budget's sessions charge back at 0 with every statement closed.
    #[test]
    fn prepared_statements_run_by_id_follow_a_schema_change_and_give_their_charge_back() {
        // A test input: a machine whose limit reads 4 GiB, nothing resident yet.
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

    /// A fresh session's `SELECT count(*) FROM <table>`.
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

    /// V1 P0 #1 (T-T1.3.1, CLAUDE.md §3): a session runs each single-statement request in
    /// autocommit, so a savepoint, its release or a rollback to it would open or end a transaction
    /// no request ends, and every write after it would be answered uncommitted. Send each as a
    /// write and prepare each; expect each refused `Invalid`, and the insert sent after them
    /// committed: a fresh session counts its row.
    #[test]
    fn savepoint_control_is_refused_and_the_write_after_it_commits() {
        // A test input: a machine whose limit reads 4 GiB, nothing resident yet.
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

    /// V1 P0 #2, V2 P0 #1 (T-T1.3.1, CLAUDE.md §3): a write whose `RETURNING` rows pass the API's
    /// answer bound is refused `TooLarge`, and a refused write writes nothing. Send one alone, one
    /// behind another insert in one request, and one prepared and run by id (then closed); expect
    /// each refused `TooLarge`, an insert after them on the same session to commit, and a fresh
    /// session to count exactly that one row.
    #[test]
    fn a_returning_write_refused_too_large_writes_nothing() {
        // A test input: a machine whose limit reads 4 GiB, nothing resident yet.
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
        // 40 rows of 1 MiB each: past RESULT_MAX (32 MiB) by construction.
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

    /// V1 P1 #4, V2 P0 #1 (T-T1.3.1; the store's parity): a read runs on the newest committed
    /// state and writes nothing. Send an insert, an update and a `CREATE TABLE` as reads, by SQL and
    /// prepared by id (encoded straight into a frame); expect each refused `Invalid` with nothing
    /// encoded and nothing written, and a read after a write on the same session to report no row
    /// changed and no rowid inserted, as the store's reads do.
    #[test]
    fn a_read_refuses_a_write_and_reports_no_change() {
        // A test input: a machine whose limit reads 4 GiB, nothing resident yet.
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

    /// R2 P0 #2 (T-T1.3.1, CLAUDE.md §3): a request stopped part way (its future dropped inside
    /// its transaction) leaves that transaction open on the session's connection. Open one there
    /// as such a request leaves it, an insert in it uncommitted. Expect the next read answered on
    /// the newest committed state (not the stopped request's insert), the next write answered and
    /// committed, and the stopped request's insert never committed.
    #[test]
    fn a_transaction_a_stopped_request_left_open_is_undone_before_the_next() {
        // A test input: a machine whose limit reads 4 GiB, nothing resident yet.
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

    /// R2 P0 #2 (T-T1.3.1, AC-T1.8.R2): a write that meets another transaction's uncommitted
    /// write of its row on every run, until its deadline. Expect it refused `Serialization` each
    /// time (it is run again until its deadline, and a client retries it as a conflict), never
    /// `Timeout`; the 20 ms deadlines are inputs, not timings asserted.
    #[test]
    fn a_write_conflicting_until_its_deadline_is_refused_serialization() {
        // A test input: a machine whose limit reads 4 GiB, nothing resident yet.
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

    /// R2 P3 (T-T1.3.1; the store's parity): a read runs a `WITH RECURSIVE ... SELECT` and
    /// refuses a `WITH ... INSERT`, `UPDATE` or `DELETE`, by SQL and prepared by id (encoded
    /// straight into a frame). Expect the select's count, each write refused `Invalid` with
    /// nothing encoded, and the table's one row as it was.
    #[test]
    fn a_read_runs_a_recursive_select_and_refuses_a_write_behind_with() {
        // A test input: a machine whose limit reads 4 GiB, nothing resident yet.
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

    /// R2 P3 (T-T1.3.1): a prepared read whose rows pass the bytes a client's decoder takes once
    /// decoded. Expect it refused `TooLarge` with nothing encoded, never `false` (which has its
    /// caller run the statement a second time only to be refused the same).
    #[test]
    fn a_read_past_the_decoded_bound_is_refused_not_run_again() {
        // A test input: a machine whose limit reads 4 GiB, nothing resident yet.
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        let (id, _) = session
            .prepare("WITH RECURSIVE c(x) AS (SELECT 1 UNION ALL SELECT x + 1 FROM c) SELECT NULL FROM c")
            .unwrap();
        let mut writer = FrameWriter::new(Arc::clone(&budget));
        let encoded = block_on(session.read_into(id, &[], &mut writer, far()));
        assert!(
            matches!(encoded, Err(Refusal::TooLarge { .. })),
            "{encoded:?}"
        );
        assert_eq!(writer.len(), 0, "a refused read encodes nothing");
    }

    /// V1 P1 #5 (AC-T1.8.R2): a statement that met another connection's schema change ended for
    /// another's commit, as a write-write conflict does: it is run again, and past its deadline
    /// answered `Serialization`, never `Invalid`.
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

    /// V1 P1 #6, V2 P1 #7 (CLAUDE.md §2: every wait has a bound): a statement that never ends (a
    /// recursive CTE without a stop) sent with a deadline 200 ms away. Expect it answered `Timeout`
    /// rather than run forever on its shard; the 60 s receive only guards the test against a hang.
    #[test]
    fn a_statement_past_its_deadline_is_answered_timeout() {
        let (sent, answered) = std::sync::mpsc::channel();
        std::thread::spawn(move || {
            // A test input: a machine whose limit reads 4 GiB, nothing resident yet.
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
}
