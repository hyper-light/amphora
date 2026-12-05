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
use super::db::Durability;
use super::frames::{FrameWriter, TableFrame};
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

/// A statement the client prepared (`SqlRequest::Prepare`), held until it closes it or the
/// connection ends: never evicted, since the client runs it by id.
struct Prepared {
    statement: Statement,
    _charge: Charge,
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
    /// By id: a closed id's slot is reused by the next prepared.
    prepared: Vec<Option<Prepared>>,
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
            prepared: Vec::new(),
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
    pub(crate) fn poll_durable(&self, ts: u64, cx: &mut Context<'_>) -> Poll<Result<(), Refusal>> {
        self.durability.poll(ts, cx)
    }

    /// `sql` validated and compiled for the client to run by id: the id and its columns' names.
    /// Its memory is charged to `Use::Sessions`, statements compiled for SQL sent whole making
    /// room for it (oldest used first); past that, the budget's refusal.
    pub(crate) fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<String>), Refusal> {
        crate::sql::validate(sql, false).map_err(|e| Ran::Sql(e).refusal(0))?;
        let statement = self
            .conn
            .prepare(sql)
            .map_err(|e| Ran::Engine(e).refusal(0))?;
        let bytes = sql
            .len()
            .saturating_add(std::mem::size_of::<Option<Prepared>>());
        let charge = self.charge(bytes).map_err(|ran| ran.refusal(0))?;
        let columns = (0..statement.num_columns())
            .map(|i| statement.get_column_name(i).into_owned())
            .collect();
        let at = match self.prepared.iter().position(Option::is_none) {
            Some(at) => at,
            None => {
                self.prepared.push(None);
                self.prepared.len().saturating_sub(1)
            }
        };
        let id = u32::try_from(at)
            .map_err(|_| amphora_api::invalid("prepared statements", "more than u32 ids"))?;
        if let Some(slot) = self.prepared.get_mut(at) {
            *slot = Some(Prepared {
                statement,
                _charge: charge,
            });
        }
        Ok((id, columns))
    }

    /// Drops prepared statement `id`, its memory given back.
    pub(crate) fn close(&mut self, id: u32) -> Result<(), Refusal> {
        usize::try_from(id)
            .ok()
            .and_then(|at| self.prepared.get_mut(at))
            .and_then(Option::take)
            .map(drop)
            .ok_or_else(|| crate::serve::unprepared(id))
    }

    /// Runs one statement on the newest committed state, in autocommit: no transaction is begun
    /// for it and none is left open.
    pub(crate) async fn read(&mut self, op: Op<'_>) -> Result<Table, Refusal> {
        self.one(op, &mut Rows::default())
            .await
            .map_err(|ran| ran.refusal(0))
    }

    /// Runs prepared statement `id` as [`Self::read`] does, its table encoded into `writer` as it
    /// is stepped (no table is built): `false`, nothing encoded, when the table passes one frame,
    /// for the caller to answer it as [`Self::read`]'s.
    pub(crate) async fn read_into(
        &mut self,
        id: u32,
        params: &[Value],
        writer: &mut FrameWriter,
    ) -> Result<bool, Refusal> {
        let at = writer.len();
        let table = writer.begin_table();
        let mut sink = Encoding { writer, table };
        let ran = self.step(Op::Prepared(id, params), &mut sink).await;
        let Encoding { writer, table } = sink;
        let ended = ran.and_then(|statement_columns| {
            writer
                .end_table(
                    table,
                    statement_columns.iter(),
                    u64::try_from(self.conn.changes()).unwrap_or(0),
                    self.conn.last_insert_rowid(),
                )
                .map_err(Ran::Refused)
        });
        match ended {
            Ok(()) => Ok(true),
            Err(Ran::Refused(Refusal::TooLarge { .. })) => {
                writer.truncate(at);
                Ok(false)
            }
            Err(ran) => {
                writer.truncate(at);
                Err(ran.refusal(0))
            }
        }
    }

    /// Runs `ops` in order as one transaction: all of them or, refused, none. A transaction
    /// another one wrote under first is run again on the newer state until `until`; past it the
    /// request is refused [`Refusal::Serialization`]. Its answer waits on its commit's
    /// durability ([`Self::fence`]).
    pub(crate) async fn write<T: AsOp>(
        &mut self,
        ops: &[T],
        until: Instant,
    ) -> Result<Vec<Table>, Refusal> {
        loop {
            match self.transact(ops).await {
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

    async fn transact<T: AsOp>(&mut self, statements: &[T]) -> Result<Vec<Table>, Failed> {
        if let [only] = statements {
            return match self.one(only.op(), &mut Rows::default()).await {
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

    async fn run_in_transaction<T: AsOp>(
        &mut self,
        statements: &[T],
    ) -> Result<Vec<Table>, Failed> {
        let mut tables = Vec::with_capacity(statements.len());
        for (idx, statement) in statements.iter().enumerate() {
            let table = self
                .one(statement.op(), &mut Rows::default())
                .await
                .map_err(|ran| Failed::of(ran, idx))?;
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
        let conn = &self.conn;
        let before = conn.last_versioned_commit_ts();
        let ran = poll_fn(|cx| drive(statement, &mut sink, cx)).await;
        settled(conn, before, ran)
    }

    /// Runs `op`, its rows collected: its table.
    async fn one(&mut self, op: Op<'_>, rows: &mut Rows) -> Result<Table, Ran> {
        let columns = self.step(op, rows).await?;
        Ok(Table {
            columns,
            rows: std::mem::take(&mut rows.rows),
            affected: u64::try_from(self.conn.changes()).unwrap_or(0),
            last_insert_rowid: self.conn.last_insert_rowid(),
        })
    }

    /// Steps `op` to its end, each row into `sink`: its columns' names as it ended.
    async fn step(&mut self, op: Op<'_>, sink: &mut impl Sink) -> Result<Vec<String>, Ran> {
        if let Op::Sql(request) = op {
            self.compile(&request.sql)?;
        }
        self.clock = self.clock.saturating_add(1);
        let clock = self.clock;
        let Self {
            conn,
            cache,
            prepared,
            ..
        } = self;
        let (statement, params) = match op {
            Op::Sql(request) => {
                let cached = cache.get_mut(request.sql.as_str()).ok_or_else(|| {
                    Ran::Refused(Refusal::Unavailable("statement left the cache".into()))
                })?;
                cached.used = clock;
                (&mut cached.statement, request.params.as_slice())
            }
            Op::Prepared(id, params) => {
                let slot = usize::try_from(id)
                    .ok()
                    .and_then(|at| prepared.get_mut(at))
                    .and_then(Option::as_mut)
                    .ok_or_else(|| Ran::Refused(crate::serve::unprepared(id)))?;
                (&mut slot.statement, params)
            }
        };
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
        let before = conn.last_versioned_commit_ts();
        let ran = poll_fn(|cx| drive(statement, sink, cx)).await;
        let columns = (0..statement.num_columns())
            .map(|i| statement.get_column_name(i).into_owned())
            .collect();
        settled(conn, before, ran)?;
        Ok(columns)
    }

    /// Compiles `sql` into the session's cache unless it is there: validated once, on the miss.
    fn compile(&mut self, sql: &str) -> Result<(), Ran> {
        if self.cache.contains_key(sql) {
            return Ok(());
        }
        crate::sql::validate(sql, false).map_err(Ran::Sql)?;
        let statement = self.conn.prepare(sql).map_err(Ran::Engine)?;
        let charge = self.charge(sql.len())?;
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

    /// `bytes` charged to `Use::Sessions`, the cache's oldest used statements dropped while the
    /// budget has no room; past them, its refusal.
    fn charge(&mut self, bytes: usize) -> Result<Charge, Ran> {
        let bytes = u64::try_from(bytes).unwrap_or(u64::MAX);
        loop {
            match self.budget.take(Use::Sessions, bytes) {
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

/// A statement's rows, bounded by the API's answer bound.
#[derive(Default)]
struct Rows {
    rows: Vec<Vec<amphora_api::Value>>,
    bytes: usize,
}

impl Sink for Rows {
    fn row(&mut self, row: &amphora_engine::Row) -> Result<(), Refusal> {
        let row: Vec<_> = row.get_values().map(crate::sql::owned).collect();
        let size = crate::sql::row_bytes(&row).unwrap_or(usize::MAX);
        self.bytes = self.bytes.saturating_add(size);
        amphora_api::bound("a SQL answer", self.bytes, amphora_api::RESULT_MAX)?;
        self.rows.push(row);
        Ok(())
    }
}

/// A statement's rows encoded straight into its answer's frame, bounded by the API's answer bound.
struct Encoding<'w> {
    writer: &'w mut FrameWriter,
    table: TableFrame,
}

impl Sink for Encoding<'_> {
    fn row(&mut self, row: &amphora_engine::Row) -> Result<(), Refusal> {
        self.writer
            .row(&mut self.table, row.len(), row.get_values())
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

/// Steps `statement` to its end, its rows into `sink`. A commit returns once made (the session's
/// connection commits deferred): its durability is waited on by its answer ([`Session::fence`]).
/// Any `IO` is the engine's own and is driven here.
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
            Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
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
        assert!(block_on(session.read_into(id, &[Value::Integer(key)], &mut writer)).unwrap());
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
        block_on(std::future::poll_fn(|cx| session.poll_durable(fence, cx))).unwrap();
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
            block_on(session.read(Op::Prepared(select, &[Value::Integer(2)]))).unwrap();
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
            block_on(session.read(Op::Prepared(select, &[Value::Integer(1)]))),
            Err(Refusal::Invalid { .. })
        ));
        assert!(matches!(
            session.close(select),
            Err(Refusal::Invalid { .. })
        ));
    }
}
