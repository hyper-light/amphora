use std::collections::HashMap;
use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::Instant;

use amphora_api::{Refusal, Statement as WireStatement};
use amphora_engine::storage::versioned::switch::Storage;
use amphora_engine::{Connection, LimboError, Statement, StepResult};

use super::SqliteVersionedDb;
use crate::memory::{Budget, Charge, Use};
use crate::serve::Table;

/// A compiled statement a session keeps, charged to the process's `Use::Sessions` budget for the
/// bytes it holds. The engine prepares it again itself when the schema changes under it, and its
/// columns are read from it at each answer, so an entry never answers with a stale shape.
struct Cached {
    statement: Statement,
    used: u64,
    _charge: Charge,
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
/// statements it has compiled. Reads run in autocommit; a write is answered once the engine's
/// flusher has made its commit durable (`F_FULLFSYNC`, `fdatasync`, `FlushFileBuffers`).
pub(crate) struct Session {
    conn: Arc<Connection>,
    storage: Arc<Storage>,
    budget: Arc<Budget>,
    /// Boxed: three compiled statements would make a session, and what holds one, kilobytes wide.
    controls: Box<Controls>,
    cache: HashMap<String, Cached>,
    clock: u64,
}

impl Session {
    pub(crate) fn new(db: &SqliteVersionedDb, budget: Arc<Budget>) -> Result<Self, Refusal> {
        let conn = db.connect()?;
        let storage = conn.versioned_storage().ok_or_else(|| {
            Refusal::Unavailable("SQLite database: connection is not on versioned storage".into())
        })?;
        let compile = |sql: &str| conn.prepare(sql).map_err(|e| Ran::Engine(e).refusal(0));
        let controls = Box::new(Controls {
            begin: compile("BEGIN")?,
            commit: compile("COMMIT")?,
            rollback: compile("ROLLBACK")?,
        });
        Ok(Self {
            conn,
            storage,
            budget,
            controls,
            cache: HashMap::new(),
            clock: 0,
        })
    }

    /// Runs one statement on the newest committed state, in autocommit: no transaction is begun
    /// for it and none is left open.
    pub(crate) async fn read(&mut self, statement: WireStatement) -> Result<Table, Refusal> {
        let mut tables = self.run(std::slice::from_ref(&statement)).await?;
        tables
            .pop()
            .ok_or_else(|| Refusal::Unavailable("a read answered no table".into()))
    }

    /// Runs `statements` in order as one transaction, answered once it is durable: all of them or,
    /// refused, none. A transaction another one wrote under first is run again on the newer state
    /// until `until`; past it the request is refused [`Refusal::Serialization`].
    pub(crate) async fn write(
        &mut self,
        statements: Vec<WireStatement>,
        until: Instant,
    ) -> Result<Vec<Table>, Refusal> {
        loop {
            match self.transact(&statements).await {
                Ok(tables) => return Ok(tables),
                Err(Failed::Refused(refusal)) => return Err(refusal),
                Err(Failed::Conflict(error)) if Instant::now() >= until => {
                    return Err(Refusal::Serialization {
                        what: "SQL write".into(),
                        why: error.to_string(),
                    });
                }
                Err(Failed::Conflict(_)) => yield_now().await,
            }
        }
    }

    async fn transact(&mut self, statements: &[WireStatement]) -> Result<Vec<Table>, Failed> {
        if let [only] = statements {
            return match self.one(only).await {
                Ok(table) => Ok(vec![table]),
                Err(ran) => Err(Failed::of(ran, 0)),
            };
        }
        self.control(Control::Begin)
            .await
            .map_err(|ran| Failed::Refused(ran.refusal(0)))?;
        let ran = self.run_in_transaction(statements).await;
        let committed = match ran {
            Ok(tables) => self
                .control(Control::Commit)
                .await
                .map(|()| tables)
                .map_err(|ran| Failed::of(ran, statements.len())),
            Err(failed) => Err(failed),
        };
        if committed.is_err() {
            self.roll_back().await;
        }
        committed
    }

    async fn run_in_transaction(
        &mut self,
        statements: &[WireStatement],
    ) -> Result<Vec<Table>, Failed> {
        let mut tables = Vec::with_capacity(statements.len());
        for (idx, statement) in statements.iter().enumerate() {
            let table = self
                .one(statement)
                .await
                .map_err(|ran| Failed::of(ran, idx))?;
            tables.push(table);
        }
        Ok(tables)
    }

    async fn run(&mut self, statements: &[WireStatement]) -> Result<Vec<Table>, Refusal> {
        let mut tables = Vec::with_capacity(statements.len());
        for (idx, statement) in statements.iter().enumerate() {
            let table = self.one(statement).await.map_err(|ran| ran.refusal(idx))?;
            tables.push(table);
        }
        Ok(tables)
    }

    async fn roll_back(&mut self) {
        if !self.conn.get_auto_commit() {
            // The transaction is refused already; a rollback that fails leaves nothing committed.
            let _ = self.control(Control::Rollback).await;
        }
    }

    async fn control(&mut self, control: Control) -> Result<(), Ran> {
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
        statement.reset().map_err(Ran::Engine)?;
        let mut sink = Rows::default();
        let (conn, storage) = (&self.conn, &self.storage);
        let before = conn.last_versioned_commit_ts();
        let ran = poll_fn(|cx| drive(conn, storage, statement, before, &mut sink, cx)).await;
        settled(conn, before, ran)
    }

    async fn one(&mut self, request: &WireStatement) -> Result<Table, Ran> {
        let sql = request.sql.as_str();
        self.prepare(sql)?;
        self.clock = self.clock.saturating_add(1);
        let clock = self.clock;
        let (conn, storage) = (&self.conn, &self.storage);
        let cached = self
            .cache
            .get_mut(sql)
            .ok_or_else(|| Ran::Refused(Refusal::Unavailable("statement left the cache".into())))?;
        cached.used = clock;
        let statement = &mut cached.statement;
        statement.reset().map_err(Ran::Engine)?;
        statement.clear_bindings();
        for (at, value) in request.params.iter().enumerate() {
            let index = at
                .checked_add(1)
                .and_then(NonZeroUsize::new)
                .ok_or_else(|| Ran::Refused(amphora_api::invalid("parameters", "too many")))?;
            let value = crate::sql::native(value.clone()).map_err(Ran::Sql)?;
            statement.bind_at(index, value).map_err(Ran::Engine)?;
        }
        let before = conn.last_versioned_commit_ts();
        let mut rows = Rows::default();
        let ran = poll_fn(|cx| drive(conn, storage, statement, before, &mut rows, cx)).await;
        let columns = (0..statement.num_columns())
            .map(|i| statement.get_column_name(i).into_owned())
            .collect();
        settled(conn, before, ran)?;
        Ok(Table {
            columns,
            rows: rows.rows,
            affected: u64::try_from(conn.changes()).unwrap_or(0),
            last_insert_rowid: conn.last_insert_rowid(),
        })
    }

    /// Compiles `sql` into the session's cache unless it is there: validated once, on the miss.
    fn prepare(&mut self, sql: &str) -> Result<(), Ran> {
        if self.cache.contains_key(sql) {
            return Ok(());
        }
        crate::sql::validate(sql, false).map_err(Ran::Sql)?;
        let statement = self.conn.prepare(sql).map_err(Ran::Engine)?;
        let bytes = u64::try_from(sql.len()).unwrap_or(u64::MAX);
        let charge = loop {
            match self.budget.take(Use::Sessions, bytes) {
                Ok(charge) => break charge,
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
        };
        self.cache.insert(
            sql.to_owned(),
            Cached {
                statement,
                used: self.clock,
                _charge: charge,
            },
        );
        Ok(())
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

/// A statement's rows, bounded by the API's answer bound.
#[derive(Default)]
struct Rows {
    rows: Vec<Vec<amphora_api::Value>>,
    bytes: usize,
}

impl Rows {
    fn push(&mut self, row: Vec<amphora_api::Value>) -> Result<(), Refusal> {
        let size = crate::sql::row_bytes(&row).unwrap_or(usize::MAX);
        self.bytes = self.bytes.saturating_add(size);
        amphora_api::bound("a SQL answer", self.bytes, amphora_api::RESULT_MAX)?;
        self.rows.push(row);
        Ok(())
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
            | LimboError::RowTaken(_)
            | LimboError::Conflict(_)
    )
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

/// Steps `statement` to its end. Its commit's durability is the engine's to wait for: stepped with
/// the task's waker, a commit returns `IO` until the flusher has made it durable and wakes the task
/// when it has, so the shard serves other connections meanwhile. Any other `IO` is the engine's own
/// and is driven here.
fn drive(
    conn: &Connection,
    storage: &Storage,
    statement: &mut Statement,
    before: u64,
    rows: &mut Rows,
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
                let values = row.get_values().map(crate::sql::owned).collect();
                if let Err(refusal) = rows.push(values) {
                    return Poll::Ready(Err(Ran::Refused(refusal)));
                }
            }
            Ok(StepResult::Done) => return Poll::Ready(Ok(())),
            Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
                let committed = conn.last_versioned_commit_ts();
                if committed > before && storage.durable_published() < committed {
                    return Poll::Pending;
                }
                if let Err(error) = statement.get_pager().io.step() {
                    return Poll::Ready(Err(Ran::Engine(error)));
                }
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
