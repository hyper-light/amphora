use std::collections::HashMap;
use std::future::poll_fn;
use std::num::NonZeroUsize;
use std::sync::Arc;
use std::task::{Context, Poll};
use std::time::{Duration, Instant};

use amphora_api::{Refusal, Statement as WireStatement, Value};
use amphora_engine::storage::versioned::switch::{DurableFence, ReadBurstGuard, Storage};
use amphora_engine::{
    Connection, LimboError, Statement, StatementStatusCounter, StepResult, ValueRef,
};

use super::SqliteVersionedDb;
use super::db::Durable;
use super::frames::{
    FrameWriter, OpenBatchPoint, OpenPoint, PointWriteErr, TableFrame, encode_columns,
};
use crate::memory::{Budget, Use};
use crate::serve::{SQL_VERSION_SERIALIZATION, Table};

/// Cached column metadata for a compiled statement, invalidated whenever the database schema
/// cookie, the statement's reprepare count, or its compiled `PreparedProgram` identity changes.
struct ColumnMeta {
    schema_cookie: u32,
    reprepares: u64,
    prepared_ptr: usize,
    names: Vec<String>,
    encoded: Vec<u8>,
    decoded_bytes: usize,
}

impl ColumnMeta {
    fn from_statement(statement: &Statement, schema_cookie: u32) -> Self {
        let count = statement.num_columns();
        let mut names = Vec::with_capacity(count);
        for i in 0..count {
            names.push(statement.get_column_name(i).into_owned());
        }
        let encoded = encode_columns(&names);
        let decoded_bytes = names.iter().fold(0usize, |acc, name| {
            acc.saturating_add(std::mem::size_of::<String>())
                .saturating_add(name.len())
        });
        Self {
            schema_cookie,
            reprepares: statement.stmt_status(StatementStatusCounter::Reprepare),
            prepared_ptr: Arc::as_ptr(statement.get_program().prepared()) as usize,
            names,
            encoded,
            decoded_bytes,
        }
    }

    #[inline]
    fn is_fresh(&self, statement: &Statement, schema_cookie: u32) -> bool {
        self.schema_cookie == schema_cookie
            && self.reprepares == statement.stmt_status(StatementStatusCounter::Reprepare)
            && self.prepared_ptr == Arc::as_ptr(statement.get_program().prepared()) as usize
    }

    fn byte_size(&self) -> usize {
        let names_vec = self
            .names
            .capacity()
            .saturating_mul(std::mem::size_of::<String>());
        let names_buf = self
            .names
            .iter()
            .fold(0usize, |sum, name| sum.saturating_add(name.capacity()));
        names_vec
            .saturating_add(names_buf)
            .saturating_add(self.encoded.capacity())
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
    key_capacity: usize,
    columns: ColumnMeta,
    charge: SessionCharge,
}

/// A statement prepared by id (`SqlRequest::Prepare`), held until closed or connection teardown.
struct Prepared {
    statement: Statement,
    reads: bool,
    bound_params: usize,
    needs_reset: bool,
    columns: ColumnMeta,
    charge: SessionCharge,
}

/// Exact heap footprint of a [`Prepared`] entry: its `Box<Prepared>` shell outside `Statement`,
/// `Statement::memory_footprint_bytes()` (which includes `size_of::<Statement>()`, compiled plan,
/// SQL text capacity, registers, cursors, and point-lookup buffers), and cached column metadata.
fn prepared_bytes(statement: &Statement, columns: &ColumnMeta) -> usize {
    std::mem::size_of::<Prepared>()
        .saturating_sub(std::mem::size_of::<Statement>())
        .saturating_add(statement.memory_footprint_bytes())
        .saturating_add(columns.byte_size())
}

/// Exact heap footprint of a [`Cached`] entry in `Statements::cache`, adding the map's owned SQL
/// key `String` capacity beside `Statement::memory_footprint_bytes()` and cached column metadata.
fn cached_bytes(key_capacity: usize, statement: &Statement, columns: &ColumnMeta) -> usize {
    std::mem::size_of::<String>()
        .saturating_add(key_capacity)
        .saturating_add(
            std::mem::size_of::<Cached>().saturating_sub(std::mem::size_of::<Statement>()),
        )
        .saturating_add(statement.memory_footprint_bytes())
        .saturating_add(columns.byte_size())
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
    fn ensure_room(&mut self, budget: &Arc<Budget>) -> Result<(), Refusal> {
        if !self.free.is_empty() || self.slots.len() < self.slots.capacity() {
            return Ok(());
        }
        let _ = u32::try_from(self.slots.len())
            .map_err(|_| amphora_api::invalid("prepared statements", "more than u32 ids"))?;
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
        Ok(())
    }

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
        self.ensure_room(budget)?;
        let id = u32::try_from(self.slots.len())
            .map_err(|_| amphora_api::invalid("prepared statements", "more than u32 ids"))?;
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

/// Outcome of a write request: either zero-alloc `Affected` for single non-`RETURNING` writes or
/// full `Tables` for `RETURNING` and multi-statement writes.
pub(crate) enum WriteReply {
    Affected {
        affected: u64,
        last_insert_rowid: i64,
    },
    Tables(Vec<Table>),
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

/// Outcome of streaming a consecutive homogeneous single-`i64` `ExecRead` wave via
/// `Statement::try_stream_point_batch_fast_in_burst`.
pub(crate) enum PointBatchOutcome {
    /// All keys in the wave were encoded as individual `SqlAnswer::Tables` frames.
    Completed,
    /// `FrameWriter` reached its budget doubling limit or could not grow while earlier replies
    /// occupied the buffer; `0..emitted` are complete frames in `writer`, `emitted..` remain.
    WriterFull { emitted: usize },
    /// Key `emitted` exceeded `RESULT_MAX`; `0..emitted` are complete frames and key `emitted` is
    /// bound on the statement for single-frame fallback.
    TooLargeFrame { emitted: usize },
    /// Key `emitted` hit a typed refusal (e.g. `Use::Sessions` budget on an empty writer, row
    /// decoded size past `RESULT_MAX`, or statement timeout); `0..emitted` are complete frames.
    Refused { emitted: usize, refusal: Refusal },
    /// Statement or snapshot was not eligible (e.g. schema changed, active escrow, non-`Param(1)`),
    /// or a mid-wave engine error occurred after `emitted` complete frames were encoded;
    /// `0..emitted` are complete frames in `writer`, `emitted..` must fall back individually.
    Fallback { emitted: usize },
}

/// Per-batch outcome counters and exact coalesced durability fence for `ExecReadBatch` /
/// `ExecWriteBatch`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct BatchStats {
    pub(crate) ok: usize,
    pub(crate) err: usize,
    pub(crate) committed: bool,
    pub(crate) fence: Option<DurableFence>,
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
    cache_schema_gen: u64,
    prepared: Slots,
    clock: u64,
}

impl Statements {
    fn new(budget: Arc<Budget>, schema_gen: u64) -> Self {
        Self {
            budget,
            cache: HashMap::new(),
            cache_schema_gen: schema_gen,
            prepared: Slots::default(),
            clock: 0,
        }
    }

    /// Drops ad-hoc SQL cache entries compiled before a schema mutation so stale-schema bytecode
    /// (including one-shot DDL such as `CREATE TABLE`) releases its `Use::Sessions` charge
    /// immediately rather than pinning dead statements until LRU eviction.
    #[inline]
    fn drop_stale_cache(&mut self, conn: &Connection) {
        let schema_gen = conn.schema_generation();
        if schema_gen != self.cache_schema_gen {
            self.cache = HashMap::new();
            self.cache_schema_gen = schema_gen;
        }
    }

    fn cover_or_evict(&mut self, held: &mut SessionCharge, bytes: usize) -> Result<(), Ran> {
        loop {
            match held.cover(bytes) {
                Ok(()) => return Ok(()),
                Err(refusal @ Refusal::TooLarge { .. }) => {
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
                Err(refusal) => return Err(Ran::Refused(refusal)),
            }
        }
    }

    fn charge(&mut self, bytes: usize) -> Result<SessionCharge, Ran> {
        let mut held = SessionCharge::new(Arc::clone(&self.budget), 0);
        self.cover_or_evict(&mut held, bytes)?;
        Ok(held)
    }

    fn insert_prepared(&mut self, prepared: Prepared) -> Result<u32, Refusal> {
        loop {
            match self.prepared.ensure_room(&self.budget) {
                Ok(()) => return self.prepared.insert(&self.budget, prepared),
                Err(refusal @ Refusal::TooLarge { .. }) => {
                    let Some(oldest) = self
                        .cache
                        .iter()
                        .min_by_key(|(_, cached)| cached.used)
                        .map(|(key, _)| key.clone())
                    else {
                        return Err(refusal);
                    };
                    self.cache.remove(&oldest);
                }
                Err(refusal) => return Err(refusal),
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
        let total = prepared_bytes(&prepared.statement, &next);
        prepared.charge.cover(total)?;
        prepared.columns = next;
        Ok(())
    }

    fn refresh_cached_columns(cached: &mut Cached, schema_cookie: u32) -> Result<(), Refusal> {
        if cached.columns.is_fresh(&cached.statement, schema_cookie) {
            return Ok(());
        }
        let next = ColumnMeta::from_statement(&cached.statement, schema_cookie);
        let total = cached_bytes(cached.key_capacity, &cached.statement, &next);
        cached.charge.cover(total)?;
        cached.columns = next;
        Ok(())
    }

    fn compile(&mut self, conn: &Arc<Connection>, storage: &Storage, sql: &str) -> Result<(), Ran> {
        self.drop_stale_cache(conn);
        if self.cache.contains_key(sql) {
            return Ok(());
        }
        crate::sql::validate_autocommit(sql).map_err(Ran::Sql)?;
        let reads = crate::sql::selects(sql).map_err(Ran::Sql)?;
        let pre_bytes = sql.len().saturating_add(std::mem::size_of::<Cached>());
        let mut charge = self.charge(pre_bytes)?;
        let statement = conn.prepare(sql).map_err(Ran::Engine)?;
        let schema_cookie = storage.schema_cookie();
        let columns = ColumnMeta::from_statement(&statement, schema_cookie);
        let key = sql.to_owned();
        let key_capacity = key.capacity();
        let total_bytes = cached_bytes(key_capacity, &statement, &columns);
        if let Err(ran) = self.cover_or_evict(&mut charge, total_bytes) {
            drop(key);
            drop(columns);
            drop(statement);
            drop(charge);
            return Err(ran);
        }
        self.cache.insert(
            key,
            Cached {
                statement,
                used: self.clock,
                reads,
                bound_params: 0,
                needs_reset: false,
                key_capacity,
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
    /// Updates the remaining burst deadline before starting the next wave or fallback step so
    /// every fast-path lookup honors the shared `batch.until` budget.
    #[inline]
    pub(crate) fn set_timeout(&mut self, timeout: Duration) {
        self.timeout = timeout;
    }

    /// Returns whether prepared statement `id` is read-only and strictly carries a single `?1`
    /// (`Param(1)`) point-select direct plan eligible for AMAC batching.
    pub(crate) fn is_prepared_point_batch_eligible(&mut self, id: u32) -> Result<bool, Refusal> {
        let prepared = self
            .statements
            .prepared_mut(id)
            .map_err(|ran| ran.refusal(0))?;
        Ok(prepared.reads && prepared.statement.is_point_select_batch_eligible())
    }

    /// Streams consecutive homogeneous single-`i64` `ExecRead` lookups for prepared statement `id`
    /// through `Statement::try_stream_point_batch_fast_in_burst` on the burst's lock-free pinned
    /// snapshot (zero `storage.newest()` lock, zero flush stalls when a concurrent undurable
    /// writer is active). Strictly enforces `Param(1)` eligibility, per-frame `RESULT_MAX` /
    /// `Use::Sessions` bounds, and exact mid-batch truncation on refusal without dropping earlier
    /// replies.
    pub(crate) fn try_stream_prepared_point_batch(
        &mut self,
        id: u32,
        keys: &[i64],
        writer: &mut FrameWriter,
    ) -> Result<PointBatchOutcome, LimboError> {
        let prepared = match self.statements.prepared_mut(id) {
            Ok(p) => p,
            Err(ran) => {
                return Ok(PointBatchOutcome::Refused {
                    emitted: 0,
                    refusal: ran.refusal(0),
                });
            }
        };
        if !prepared.reads {
            return Ok(PointBatchOutcome::Refused {
                emitted: 0,
                refusal: amphora_api::invalid("SQL read", "a read runs no statement that writes"),
            });
        }
        if !prepared.statement.is_point_select_batch_eligible() {
            return Ok(PointBatchOutcome::Fallback { emitted: 0 });
        }
        let cookie = self.guard.schema_cookie_at_pin();
        if let Err(refusal) = Statements::refresh_prepared_columns(prepared, cookie) {
            return Ok(PointBatchOutcome::Refused {
                emitted: 0,
                refusal,
            });
        }
        if prepared.needs_reset {
            if let Err(err) = prepared.statement.reset() {
                return Ok(PointBatchOutcome::Refused {
                    emitted: 0,
                    refusal: Ran::Engine(err).refusal(0),
                });
            }
            prepared.needs_reset = false;
        }
        prepared
            .statement
            .set_query_timeout_override(Some(Some(self.timeout)));

        enum Stop {
            WriterFull,
            TooLargeFrame,
            Refused(Refusal),
        }

        let classify = |err: PointWriteErr, open_at: usize, writer: &mut FrameWriter| -> Stop {
            match err {
                PointWriteErr::Budget(Refusal::TooLarge { .. }) if open_at > 0 => {
                    writer.mark_full();
                    Stop::WriterFull
                }
                other => Stop::Refused(other.into_refusal()),
            }
        };

        let encoded_columns = prepared.columns.encoded.as_slice();
        let col_count = prepared.columns.names.len();
        let mut emitted = 0usize;
        let mut committed_pos = writer.len();
        let mut open: Option<OpenPoint> = None;
        let mut stop: Option<Stop> = None;

        let outcome = prepared.statement.try_stream_point_batch_fast_in_burst(
            &self.guard,
            keys,
            |key_idx, col_idx, value: ValueRef<'_>| {
                if let Some(prev) = open.as_ref()
                    && prev.key_idx != key_idx
                    && let Some(prev) = open.take()
                {
                    let prev_at = prev.at;
                    match writer.finish_open_point_frame(prev, true) {
                        Ok(true) => {
                            emitted = emitted.saturating_add(1);
                            committed_pos = writer.len();
                            if writer.full() && emitted < keys.len() {
                                stop = Some(Stop::WriterFull);
                                return Err(LimboError::Interrupt);
                            }
                        }
                        Ok(false) => {
                            stop = Some(Stop::TooLargeFrame);
                            return Err(LimboError::Interrupt);
                        }
                        Err(err) => {
                            writer.truncate(committed_pos);
                            stop = Some(classify(err, prev_at, writer));
                            return Err(LimboError::Interrupt);
                        }
                    }
                }
                while emitted < key_idx {
                    let frame_at = writer.len();
                    match writer.push_miss_point_table_frame(encoded_columns) {
                        Ok(true) => {
                            emitted = emitted.saturating_add(1);
                            committed_pos = writer.len();
                            if writer.full() && emitted < keys.len() {
                                stop = Some(Stop::WriterFull);
                                return Err(LimboError::Interrupt);
                            }
                        }
                        Ok(false) => {
                            stop = Some(Stop::TooLargeFrame);
                            return Err(LimboError::Interrupt);
                        }
                        Err(err) => {
                            writer.truncate(committed_pos);
                            stop = Some(classify(err, frame_at, writer));
                            return Err(LimboError::Interrupt);
                        }
                    }
                }
                if open.is_none() {
                    let frame_at = writer.len();
                    match writer.open_point_table_frame(key_idx, encoded_columns, col_count) {
                        Ok(cursor) => open = Some(cursor),
                        Err(err) => {
                            writer.truncate(committed_pos);
                            stop = Some(classify(err, frame_at, writer));
                            return Err(LimboError::Interrupt);
                        }
                    }
                }
                if let Some(cursor) = open.as_mut() {
                    let frame_at = cursor.at;
                    if let Err(err) = writer.push_open_point_column(cursor, col_idx, value) {
                        open = None;
                        writer.truncate(committed_pos);
                        stop = Some(classify(err, frame_at, writer));
                        return Err(LimboError::Interrupt);
                    }
                }
                if col_idx.saturating_add(1) == col_count
                    && let Some(done) = open.take()
                {
                    let done_at = done.at;
                    match writer.finish_open_point_frame(done, true) {
                        Ok(true) => {
                            emitted = emitted.saturating_add(1);
                            committed_pos = writer.len();
                            if writer.full() && emitted < keys.len() {
                                stop = Some(Stop::WriterFull);
                                return Err(LimboError::Interrupt);
                            }
                        }
                        Ok(false) => {
                            stop = Some(Stop::TooLargeFrame);
                            return Err(LimboError::Interrupt);
                        }
                        Err(err) => {
                            writer.truncate(committed_pos);
                            stop = Some(classify(err, done_at, writer));
                            return Err(LimboError::Interrupt);
                        }
                    }
                }
                Ok(())
            },
        );

        match outcome {
            Ok(Some(_found)) => {
                if let Some(prev) = open.take() {
                    let prev_at = prev.at;
                    match writer.finish_open_point_frame(prev, true) {
                        Ok(true) => {
                            emitted = emitted.saturating_add(1);
                            committed_pos = writer.len();
                            if writer.full() && emitted < keys.len() {
                                return Ok(PointBatchOutcome::WriterFull { emitted });
                            }
                        }
                        Ok(false) => {
                            if let Some(&key) = keys.get(emitted) {
                                let _ = bind_single_i64(
                                    &mut prepared.statement,
                                    &mut prepared.bound_params,
                                    key,
                                );
                            }
                            return Ok(PointBatchOutcome::TooLargeFrame { emitted });
                        }
                        Err(err) => {
                            writer.truncate(committed_pos);
                            return match classify(err, prev_at, writer) {
                                Stop::WriterFull => Ok(PointBatchOutcome::WriterFull { emitted }),
                                Stop::TooLargeFrame => {
                                    Ok(PointBatchOutcome::TooLargeFrame { emitted })
                                }
                                Stop::Refused(refusal) => {
                                    Ok(PointBatchOutcome::Refused { emitted, refusal })
                                }
                            };
                        }
                    }
                }
                while emitted < keys.len() {
                    let frame_at = writer.len();
                    match writer.push_miss_point_table_frame(encoded_columns) {
                        Ok(true) => {
                            emitted = emitted.saturating_add(1);
                            committed_pos = writer.len();
                            if writer.full() && emitted < keys.len() {
                                return Ok(PointBatchOutcome::WriterFull { emitted });
                            }
                        }
                        Ok(false) => {
                            if let Some(&key) = keys.get(emitted) {
                                let _ = bind_single_i64(
                                    &mut prepared.statement,
                                    &mut prepared.bound_params,
                                    key,
                                );
                            }
                            return Ok(PointBatchOutcome::TooLargeFrame { emitted });
                        }
                        Err(err) => {
                            writer.truncate(committed_pos);
                            return match classify(err, frame_at, writer) {
                                Stop::WriterFull => Ok(PointBatchOutcome::WriterFull { emitted }),
                                Stop::TooLargeFrame => {
                                    Ok(PointBatchOutcome::TooLargeFrame { emitted })
                                }
                                Stop::Refused(refusal) => {
                                    Ok(PointBatchOutcome::Refused { emitted, refusal })
                                }
                            };
                        }
                    }
                }
                Ok(PointBatchOutcome::Completed)
            }
            Ok(None) => {
                prepared.statement.set_query_timeout_override(None);
                writer.truncate(committed_pos);
                Ok(PointBatchOutcome::Fallback { emitted: 0 })
            }
            Err(err) => {
                writer.truncate(committed_pos);
                finish(&mut prepared.statement);
                prepared.needs_reset = true;
                match stop {
                    Some(Stop::WriterFull) => Ok(PointBatchOutcome::WriterFull { emitted }),
                    Some(Stop::TooLargeFrame) => {
                        if let Some(&key) = keys.get(emitted) {
                            let _ = bind_single_i64(
                                &mut prepared.statement,
                                &mut prepared.bound_params,
                                key,
                            );
                        }
                        Ok(PointBatchOutcome::TooLargeFrame { emitted })
                    }
                    Some(Stop::Refused(refusal)) => {
                        Ok(PointBatchOutcome::Refused { emitted, refusal })
                    }
                    None if matches!(err, LimboError::SerializationFailure) => Err(err),
                    None if matches!(err, LimboError::Interrupt) => {
                        if emitted >= keys.len() {
                            Ok(PointBatchOutcome::Completed)
                        } else {
                            Ok(PointBatchOutcome::Refused {
                                emitted,
                                refusal: Refusal::Timeout,
                            })
                        }
                    }
                    None => Ok(PointBatchOutcome::Fallback { emitted }),
                }
            }
        }
    }

    /// Streams prepared point lookup `id` directly into `writer` on the burst's pinned snapshot,
    /// draining `params` straight into `Statement::bind_at` so callers reuse `params`' backing
    /// buffer with zero heap allocation on warm bursts.
    pub(crate) fn try_stream_prepared(
        &mut self,
        id: u32,
        params: &mut Vec<Value>,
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
    /// snapshot, draining `params` into `Statement::bind_at` with zero `value.clone()`.
    pub(crate) fn try_stream_sql(
        &mut self,
        sql: &str,
        mut params: Vec<Value>,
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
            &mut params,
            &self.guard,
            self.timeout,
            writer,
        )
    }

    /// Validates SSI and returns the exact commit timestamp the burst's answers depend on, or
    /// `None` when the engine selected an already-durable snapshot.
    pub(crate) fn finish(self) -> Result<Option<DurableFence>, LimboError> {
        self.guard.finish_fence()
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
        let schema_gen = conn.schema_generation();
        Ok(Self {
            conn,
            storage,
            controls,
            statements: Statements::new(budget, schema_gen),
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

    /// The newest commit fence this session has made: taken before a request so [`Self::fence`]
    /// detects commits made by that request.
    #[inline]
    pub(crate) fn mark(&self) -> DurableFence {
        self.conn.last_versioned_commit_fence()
    }

    /// Whether this session committed on the active generation after `mark` was captured
    /// (`after.ts > 0` guards against snapshot generation swaps resetting `ts` to `0`).
    #[inline]
    pub(crate) fn committed_since(&self, mark: DurableFence) -> bool {
        let after = self.mark();
        after.ts > 0 && after > mark
    }

    /// Exact lock-free generation-bound durability fence for a request whose `mark` was captured
    /// before it ran: delegates snapshot selection and dependency tracking to the engine, never
    /// touching `storage.newest()`.
    #[inline]
    pub(crate) fn fence(&self, mark: DurableFence) -> Option<DurableFence> {
        let committed = self.conn.last_versioned_commit_fence();
        let dep = self.conn.last_dependency_fence();
        let snap = self.conn.last_read_snapshot_fence();
        let needed = committed.max(dep).max(snap);
        let committed_in_req = committed.ts > 0 && committed > mark;
        if committed_in_req || (needed.ts > 0 && needed > self.storage.durable_fence()) {
            Some(needed)
        } else {
            None
        }
    }

    /// The newest generation-bound commit durable on disk.
    #[inline]
    pub(crate) fn durable(&self) -> DurableFence {
        self.storage.durable_fence()
    }

    /// Event-driven future resolving once `fence` is durable via
    /// [`Storage::register_durable_waker_fence`], or [`Refusal::UnknownOutcome`] on flush failure.
    pub(crate) fn durable_through(&self, fence: DurableFence) -> Durable<'_> {
        Durable::new(&self.storage, fence)
    }

    /// Wakes the storage's built-in group-commit flusher immediately when an answer is fenced.
    #[inline]
    pub(crate) fn kick_flusher(&self) {
        self.storage.kick_durable_flusher();
    }

    /// Compiles and validates `sql` into a prepared statement id, charging `Use::Sessions` for the
    /// exact `Statement::memory_footprint_bytes()`, shell, column metadata, and slot table.
    pub(crate) fn prepare(&mut self, sql: &str) -> Result<(u32, Vec<String>), Refusal> {
        self.statements.drop_stale_cache(&self.conn);
        crate::sql::validate_autocommit(sql).map_err(|e| Ran::Sql(e).refusal(0))?;
        let reads = crate::sql::selects(sql).map_err(|e| Ran::Sql(e).refusal(0))?;
        let pre_bytes = sql.len().saturating_add(std::mem::size_of::<Prepared>());
        let mut charge = self
            .statements
            .charge(pre_bytes)
            .map_err(|ran| ran.refusal(0))?;
        let statement = self
            .conn
            .prepare(sql)
            .map_err(|e| Ran::Engine(e).refusal(0))?;
        let schema_cookie = self.storage.schema_cookie();
        let columns = ColumnMeta::from_statement(&statement, schema_cookie);
        crate::serve::columns_fit(&columns.names)?;
        let out_columns = columns.names.clone();
        let total_bytes = prepared_bytes(&statement, &columns);
        if let Err(ran) = self.statements.cover_or_evict(&mut charge, total_bytes) {
            drop(columns);
            drop(statement);
            drop(charge);
            return Err(ran.refusal(0));
        }
        let id = self.statements.insert_prepared(Prepared {
            statement,
            reads,
            bound_params: 0,
            needs_reset: false,
            columns,
            charge,
        })?;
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
                let mut owned_params: Vec<Value> = params.to_vec();
                match burst.try_stream_prepared(id, &mut owned_params, writer) {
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
        let cookie = self.storage.schema_cookie();
        let prepared = self
            .statements
            .prepared_mut(id)
            .map_err(|ran| ran.refusal(0))?;
        Statements::refresh_prepared_columns(prepared, cookie)?;
        table.end_encoded(&prepared.columns.encoded, 0, 0)
    }

    /// Runs prepared statement `id` draining `params` (zero `value.clone()`), encoding straight
    /// into `writer` via cached column names.
    pub(crate) async fn read_into_owned(
        &mut self,
        id: u32,
        params: &mut Vec<Value>,
        writer: &mut FrameWriter,
        until: Instant,
    ) -> Result<bool, Refusal> {
        self.roll_back().await?;
        let mut table = writer.begin_table()?;
        let ran = self
            .step_prepared_drain(id, params, Access::Read, until, &mut table)
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))?;
        let cookie = self.storage.schema_cookie();
        let prepared = self
            .statements
            .prepared_mut(id)
            .map_err(|ran| ran.refusal(0))?;
        Statements::refresh_prepared_columns(prepared, cookie)?;
        table.end_encoded(&prepared.columns.encoded, 0, 0)
    }

    /// Runs ad-hoc SQL `sql` with owned `params` straight into `writer` via cached column
    /// names (zero `Vec<Vec<Value>>` materialization when the frame fits `RESULT_MAX`).
    pub(crate) async fn read_sql_into_owned(
        &mut self,
        sql: &str,
        mut params: Vec<Value>,
        writer: &mut FrameWriter,
        until: Instant,
    ) -> Result<bool, Refusal> {
        self.roll_back().await?;
        let mut table = writer.begin_table()?;
        let ran = self
            .step_sql_drain(sql, &mut params, Access::Read, until, &mut table)
            .await;
        self.end_open_transaction("SQL read").await?;
        ran.map_err(|ran| ran.refusal(0))?;
        let cookie = self.storage.schema_cookie();
        let cached = self
            .statements
            .touch_cached_mut(sql)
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
        let cookie = self.storage.schema_cookie();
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
        let cookie = self.storage.schema_cookie();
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
        let cookie = self.storage.schema_cookie();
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
        let cookie = self.storage.schema_cookie();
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
        let result = loop {
            let ran = self.transact(ops, until).await;
            if let Err(refusal) = self.end_open_transaction("SQL write").await {
                break Err(refusal);
            }
            let why = match ran {
                Ok(tables) => break Ok(tables),
                Err(Failed::Refused(Refusal::Timeout)) if conflicted.is_some() => {
                    conflicted.take().unwrap_or_default()
                }
                Err(Failed::Refused(refusal)) => break Err(refusal),
                Err(Failed::Conflict(error)) if Instant::now() < until => {
                    conflicted = Some(error.to_string());
                    yield_now().await;
                    continue;
                }
                Err(Failed::Conflict(error)) => error.to_string(),
            };
            break Err(Refusal::Serialization {
                what: "SQL write".into(),
                why,
            });
        };
        self.statements.drop_stale_cache(&self.conn);
        result
    }

    /// Runs a single prepared write draining `params` directly into `Statement::bind_at` once
    /// (preserving them across `reset`/`reprepare` on conflict retries) and returning
    /// [`WriteReply::Affected`] with zero `Vec<Table>` allocation when the statement has no
    /// result columns.
    pub(crate) async fn write_exec_owned(
        &mut self,
        id: u32,
        params: &mut Vec<Value>,
        until: Instant,
    ) -> Result<WriteReply, Refusal> {
        self.begin_write_wave(id, until).await?;
        let res = self.exec_write_wave_item(id, params, until).await;
        self.finish_write_wave();
        res
    }

    /// Validates prepared statement `id`, clears any stray open transaction, and checks the
    /// deadline before starting a homogeneous `ExecWrite` / `ExecWriteBatch` wave.
    pub(crate) async fn begin_write_wave(
        &mut self,
        id: u32,
        until: Instant,
    ) -> Result<(), Refusal> {
        self.roll_back().await?;
        let _ = self
            .statements
            .prepared_mut(id)
            .map_err(|ran| ran.refusal(0))?;
        let _ = left(until).map_err(|ran| ran.refusal(0))?;
        Ok(())
    }

    /// Executes one autocommit write for prepared statement `id` inside an active homogeneous
    /// wave, recomputing remaining deadline per item, keeping `prepared.statement` hot, retrying
    /// transient conflicts until `until`, and isolating SQL errors without disturbing prior or
    /// subsequent writes.
    pub(crate) async fn exec_write_wave_item(
        &mut self,
        id: u32,
        params: &mut Vec<Value>,
        until: Instant,
    ) -> Result<WriteReply, Refusal> {
        let item_left = left(until).map_err(|ran| ran.refusal(0))?;
        if !self.conn.get_auto_commit() {
            self.roll_back().await?;
        }
        let returns_rows = {
            let prepared = self
                .statements
                .prepared_mut(id)
                .map_err(|ran| ran.refusal(0))?;
            bind_drain(&mut prepared.statement, &mut prepared.bound_params, params)
                .map_err(|ran| ran.refusal(0))?;
            prepared.statement.num_columns() > 0
        };
        if returns_rows {
            return self
                .retry_single_bound_write_no_cache_drop(BoundTarget::Prepared(id), true, until)
                .await;
        }
        let mut rows = Rows::default();
        let ran = {
            let conn = &self.conn;
            let prepared = self
                .statements
                .prepared_mut(id)
                .map_err(|ran| ran.refusal(0))?;
            step_statement(
                conn,
                &mut prepared.statement,
                &mut prepared.needs_reset,
                item_left,
                &mut rows,
            )
            .await
        };
        match ran {
            Ok(()) => {
                if !self.conn.get_auto_commit() {
                    self.end_open_transaction("SQL write").await?;
                }
                Ok(WriteReply::Affected {
                    affected: u64::try_from(self.conn.changes()).unwrap_or(0),
                    last_insert_rowid: self.conn.last_insert_rowid(),
                })
            }
            Err(ran) => {
                self.end_open_transaction("SQL write").await?;
                match Failed::of(ran, 0) {
                    Failed::Conflict(error) if Instant::now() < until => {
                        let first_why = error.to_string();
                        yield_now().await;
                        self.retry_single_bound_write_with_prior(
                            BoundTarget::Prepared(id),
                            false,
                            until,
                            Some(first_why),
                        )
                        .await
                    }
                    Failed::Conflict(error) => Err(Refusal::Serialization {
                        what: "SQL write".into(),
                        why: error.to_string(),
                    }),
                    Failed::Refused(refusal) => Err(refusal),
                }
            }
        }
    }

    /// Drops stale ad-hoc SQL cache entries once at the end of a homogeneous write wave.
    #[inline]
    pub(crate) fn finish_write_wave(&mut self) {
        self.statements.drop_stale_cache(&self.conn);
    }

    /// Executes an `ExecReadBatch` of single-`i64` keys via ONE lock-free `ReadBurstGuard` +
    /// `Statement::try_stream_point_batch_fast_in_burst`, streaming directly into one
    /// `SqlAnswer::Batch` frame with zero `Vec<Table>` allocation. Returns `Ok(None)` when the
    /// statement/snapshot requires VDBE fallback (e.g. schema change, active escrow, non-`Param(1)`,
    /// or SSI conflict), leaving `writer` untouched.
    pub(crate) async fn exec_read_batch_points_into(
        &mut self,
        id: u32,
        keys: &[i64],
        writer: &mut FrameWriter,
        until: Instant,
    ) -> Result<Option<(usize, Option<DurableFence>)>, (Refusal, Option<DurableFence>)> {
        {
            let prepared = self
                .statements
                .prepared_mut(id)
                .map_err(|ran| (ran.refusal(0), None))?;
            if !prepared.reads {
                return Err((
                    amphora_api::invalid("SQL read", "a read runs no statement that writes"),
                    None,
                ));
            }
            if !prepared.statement.is_point_select_batch_eligible() {
                return Ok(None);
            }
        }
        self.roll_back().await.map_err(|r| (r, None))?;
        let wave_left = left(until).map_err(|ran| (ran.refusal(0), None))?;
        let start = writer.len();
        let Some(burst) = self
            .try_begin_read_burst(wave_left)
            .map_err(|r| (r, None))?
        else {
            return Ok(None);
        };
        let streamed = {
            let prepared = match burst.statements.prepared_mut(id) {
                Ok(p) => p,
                Err(ran) => {
                    let fence = burst.finish().ok().flatten();
                    return Err((ran.refusal(0), fence));
                }
            };
            let cookie = burst.guard.schema_cookie_at_pin();
            if let Err(r) = Statements::refresh_prepared_columns(prepared, cookie) {
                let fence = burst.finish().ok().flatten();
                return Err((r, fence));
            }
            if prepared.needs_reset {
                if let Err(e) = prepared.statement.reset() {
                    let fence = burst.finish().ok().flatten();
                    return Err((Ran::Engine(e).refusal(0), fence));
                }
                prepared.needs_reset = false;
            }
            prepared
                .statement
                .set_query_timeout_override(Some(Some(burst.timeout)));
            let encoded_columns = prepared.columns.encoded.as_slice();
            let col_count = prepared.columns.names.len();
            let col_decoded_bytes = prepared.columns.decoded_bytes;
            let mut batch_frame = match writer.begin_batch(keys.len()) {
                Ok(f) => f,
                Err(r) => {
                    let fence = burst.finish().ok().flatten();
                    return Err((r, fence));
                }
            };
            let mut emitted = 0usize;
            let mut open: Option<OpenBatchPoint> = None;
            let mut write_refusal: Option<Refusal> = None;
            let res = prepared.statement.try_stream_point_batch_fast_in_burst(
                &burst.guard,
                keys,
                |key_idx, col_idx, value: ValueRef<'_>| {
                    if let Some(prev) = open.as_ref()
                        && prev.key_idx != key_idx
                        && let Some(prev) = open.take()
                    {
                        if let Err(refusal) = batch_frame.finish_point_item(prev) {
                            write_refusal = Some(refusal);
                            return Err(LimboError::Interrupt);
                        }
                        emitted = emitted.saturating_add(1);
                    }
                    while emitted < key_idx {
                        if let Err(refusal) =
                            batch_frame.push_miss_point_item(encoded_columns, col_decoded_bytes)
                        {
                            write_refusal = Some(refusal);
                            return Err(LimboError::Interrupt);
                        }
                        emitted = emitted.saturating_add(1);
                    }
                    if open.is_none() {
                        match batch_frame.open_point_item(
                            key_idx,
                            encoded_columns,
                            col_count,
                            col_decoded_bytes,
                        ) {
                            Ok(cursor) => open = Some(cursor),
                            Err(refusal) => {
                                write_refusal = Some(refusal);
                                return Err(LimboError::Interrupt);
                            }
                        }
                    }
                    if let Some(cursor) = open.as_mut()
                        && let Err(refusal) =
                            batch_frame.push_point_item_column(cursor, col_idx, value)
                    {
                        write_refusal = Some(refusal);
                        return Err(LimboError::Interrupt);
                    }
                    if col_idx.saturating_add(1) == col_count
                        && let Some(done) = open.take()
                    {
                        if let Err(refusal) = batch_frame.finish_point_item(done) {
                            write_refusal = Some(refusal);
                            return Err(LimboError::Interrupt);
                        }
                        emitted = emitted.saturating_add(1);
                    }
                    Ok(())
                },
            );
            match res {
                Ok(Some(_found)) => {
                    let mut trailing_err = None;
                    if let Some(prev) = open.take() {
                        if let Err(refusal) = batch_frame.finish_point_item(prev) {
                            trailing_err = Some(refusal);
                        } else {
                            emitted = emitted.saturating_add(1);
                        }
                    }
                    while trailing_err.is_none() && emitted < keys.len() {
                        if let Err(refusal) =
                            batch_frame.push_miss_point_item(encoded_columns, col_decoded_bytes)
                        {
                            trailing_err = Some(refusal);
                        } else {
                            emitted = emitted.saturating_add(1);
                        }
                    }
                    if let Some(refusal) = trailing_err {
                        drop(batch_frame);
                        Err(refusal)
                    } else {
                        match batch_frame.finish() {
                            Ok(()) => Ok(true),
                            Err(refusal) => Err(refusal),
                        }
                    }
                }
                Ok(None) => {
                    drop(batch_frame);
                    Ok(false)
                }
                Err(err) => {
                    drop(batch_frame);
                    finish(&mut prepared.statement);
                    prepared.needs_reset = true;
                    if let Some(refusal) = write_refusal {
                        Err(refusal)
                    } else if matches!(err, LimboError::SerializationFailure) {
                        Ok(false)
                    } else {
                        Err(Ran::Engine(err).refusal(0))
                    }
                }
            }
        };
        match streamed {
            Ok(true) => match burst.finish() {
                Ok(fence) => Ok(Some((keys.len(), fence))),
                Err(LimboError::SerializationFailure) => {
                    writer.truncate(start);
                    Ok(None)
                }
                Err(err) => {
                    writer.truncate(start);
                    Err((Ran::Engine(err).refusal(0), None))
                }
            },
            Ok(false) => {
                let _ = burst.finish();
                writer.truncate(start);
                Ok(None)
            }
            Err(refusal) => {
                let fence = burst.finish().ok().flatten();
                writer.truncate(start);
                Err((refusal, fence))
            }
        }
    }

    /// Fallback runner for a single-`i64` `ExecReadBatch` when AMAC declined (e.g. schema change
    /// or non-`Param(1)` query): reuses one 1-element `Vec<Value>` across all `keys`.
    pub(crate) async fn exec_read_batch_keys_fallback_into(
        &mut self,
        id: u32,
        keys: &[i64],
        writer: &mut FrameWriter,
        until: Instant,
        version: u32,
    ) -> Result<BatchStats, (Refusal, BatchStats)> {
        {
            let prepared = self
                .statements
                .prepared_mut(id)
                .map_err(|ran| (ran.refusal(0), BatchStats::default()))?;
            if !prepared.reads {
                return Err((
                    amphora_api::invalid("SQL read", "a read runs no statement that writes"),
                    BatchStats::default(),
                ));
            }
        }
        self.roll_back()
            .await
            .map_err(|r| (r, BatchStats::default()))?;
        let mut frame = writer
            .begin_batch(keys.len())
            .map_err(|r| (r, BatchStats::default()))?;
        let mut stats = BatchStats::default();
        let mut scratch = Vec::with_capacity(1);
        for &key in keys {
            let item_mark = self.mark();
            scratch.clear();
            scratch.push(Value::Integer(key));
            let item_res = self.read_one_prepared_drain(id, &mut scratch, until).await;
            stats.fence = max_fence(stats.fence, self.fence(item_mark));
            match item_res {
                Ok(table) => {
                    if let Err(refusal) = frame.push_table(&table) {
                        drop(frame);
                        return Err((refusal, stats));
                    }
                    stats.ok = stats.ok.saturating_add(1);
                }
                Err(refusal) => {
                    let adapted = if version >= SQL_VERSION_SERIALIZATION {
                        refusal
                    } else {
                        refusal.without_serialization()
                    };
                    if let Err(refusal) = frame.push_refusal(&adapted) {
                        drop(frame);
                        return Err((refusal, stats));
                    }
                    stats.err = stats.err.saturating_add(1);
                }
            }
        }
        if let Err(refusal) = frame.finish() {
            return Err((refusal, stats));
        }
        Ok(stats)
    }

    /// Executes a general `ExecReadBatch` (arbitrary parameter lists, empty batches, multi-param,
    /// or sparse `?2`) with per-item error isolation, streaming straight into `SqlAnswer::Batch`.
    pub(crate) async fn exec_read_batch_general_into(
        &mut self,
        id: u32,
        batch: &mut [Vec<Value>],
        writer: &mut FrameWriter,
        until: Instant,
        version: u32,
    ) -> Result<BatchStats, (Refusal, BatchStats)> {
        {
            let prepared = self
                .statements
                .prepared_mut(id)
                .map_err(|ran| (ran.refusal(0), BatchStats::default()))?;
            if !prepared.reads {
                return Err((
                    amphora_api::invalid("SQL read", "a read runs no statement that writes"),
                    BatchStats::default(),
                ));
            }
        }
        self.roll_back()
            .await
            .map_err(|r| (r, BatchStats::default()))?;
        let mut frame = writer
            .begin_batch(batch.len())
            .map_err(|r| (r, BatchStats::default()))?;
        let mut stats = BatchStats::default();
        for params in batch.iter_mut() {
            let item_mark = self.mark();
            let item_res = self.read_one_prepared_drain(id, params, until).await;
            stats.fence = max_fence(stats.fence, self.fence(item_mark));
            match item_res {
                Ok(table) => {
                    if let Err(refusal) = frame.push_table(&table) {
                        drop(frame);
                        return Err((refusal, stats));
                    }
                    stats.ok = stats.ok.saturating_add(1);
                }
                Err(refusal) => {
                    let adapted = if version >= SQL_VERSION_SERIALIZATION {
                        refusal
                    } else {
                        refusal.without_serialization()
                    };
                    if let Err(refusal) = frame.push_refusal(&adapted) {
                        drop(frame);
                        return Err((refusal, stats));
                    }
                    stats.err = stats.err.saturating_add(1);
                }
            }
        }
        if let Err(refusal) = frame.finish() {
            return Err((refusal, stats));
        }
        Ok(stats)
    }

    /// Executes an `ExecWriteBatch` as one homogeneous write wave with per-item autocommit error
    /// isolation and conflict retries, encoding straight into one `SqlAnswer::Batch` frame.
    pub(crate) async fn exec_write_batch_into(
        &mut self,
        id: u32,
        batch: &mut [Vec<Value>],
        writer: &mut FrameWriter,
        until: Instant,
        version: u32,
    ) -> Result<BatchStats, (Refusal, BatchStats)> {
        self.begin_write_wave(id, until)
            .await
            .map_err(|r| (r, BatchStats::default()))?;
        let mut frame = writer
            .begin_batch(batch.len())
            .map_err(|r| (r, BatchStats::default()))?;
        let mut stats = BatchStats::default();
        for params in batch.iter_mut() {
            let item_mark = self.mark();
            let item_res = self.exec_write_wave_item(id, params, until).await;
            if self.committed_since(item_mark)
                || matches!(item_res, Err(Refusal::Timeout | Refusal::UnknownOutcome))
            {
                stats.committed = true;
            }
            stats.fence = max_fence(stats.fence, self.fence(item_mark));
            let encoded = match item_res {
                Ok(WriteReply::Affected {
                    affected,
                    last_insert_rowid,
                }) => {
                    let pushed = frame.push_empty_table(affected, last_insert_rowid);
                    if pushed.is_ok() {
                        stats.ok = stats.ok.saturating_add(1);
                    }
                    pushed
                }
                Ok(WriteReply::Tables(mut tables)) => {
                    let pushed = match tables.pop() {
                        Some(table) => frame.push_table(&table),
                        None => frame.push_empty_table(0, 0),
                    };
                    if pushed.is_ok() {
                        stats.ok = stats.ok.saturating_add(1);
                    }
                    pushed
                }
                Err(refusal) => {
                    let adapted = if version >= SQL_VERSION_SERIALIZATION {
                        refusal
                    } else {
                        refusal.without_serialization()
                    };
                    let pushed = frame.push_refusal(&adapted);
                    if pushed.is_ok() {
                        stats.err = stats.err.saturating_add(1);
                    }
                    pushed
                }
            };
            if let Err(err) = encoded {
                drop(frame);
                self.finish_write_wave();
                return Err((err, stats));
            }
        }
        self.finish_write_wave();
        if let Err(err) = frame.finish() {
            return Err((err, stats));
        }
        Ok(stats)
    }

    async fn read_one_prepared_drain(
        &mut self,
        id: u32,
        params: &mut Vec<Value>,
        until: Instant,
    ) -> Result<Table, Refusal> {
        if !self.conn.get_auto_commit() {
            self.roll_back().await?;
        }
        let mut rows = Rows::default();
        let ran = self
            .step_prepared_drain(id, params, Access::Read, until, &mut rows)
            .await;
        if !self.conn.get_auto_commit() {
            self.end_open_transaction("SQL read").await?;
        }
        ran.map_err(|ran| ran.refusal(0))?;
        let cookie = self.storage.schema_cookie();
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

    async fn retry_single_bound_write_no_cache_drop(
        &mut self,
        target: BoundTarget<'_>,
        returns_rows: bool,
        until: Instant,
    ) -> Result<WriteReply, Refusal> {
        self.retry_single_bound_write_with_prior(target, returns_rows, until, None)
            .await
    }

    async fn retry_single_bound_write_with_prior(
        &mut self,
        target: BoundTarget<'_>,
        returns_rows: bool,
        until: Instant,
        mut conflicted: Option<String>,
    ) -> Result<WriteReply, Refusal> {
        loop {
            let ran = self
                .transact_single_bound(target, returns_rows, until)
                .await;
            self.end_open_transaction("SQL write").await?;
            let why = match ran {
                Ok(reply) => return Ok(reply),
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

    /// Runs an owned `SqlRequest::Write` moving parameters without cloning when single-statement.
    pub(crate) async fn write_sql_owned(
        &mut self,
        mut statements: Vec<WireStatement>,
        until: Instant,
    ) -> Result<WriteReply, Refusal> {
        if statements.len() != 1 {
            return self.write(&statements, until).await.map(WriteReply::Tables);
        }
        let Some(mut only) = statements.pop() else {
            return self.write(&statements, until).await.map(WriteReply::Tables);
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
            bind_drain(
                &mut cached.statement,
                &mut cached.bound_params,
                &mut only.params,
            )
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
    ) -> Result<WriteReply, Refusal> {
        if ops.len() == 1
            && let Some((id, mut params)) = ops.pop()
        {
            return self.write_exec_owned(id, &mut params, until).await;
        }
        self.write(&ops, until).await.map(WriteReply::Tables)
    }

    async fn retry_single_bound_write(
        &mut self,
        target: BoundTarget<'_>,
        returns_rows: bool,
        until: Instant,
    ) -> Result<WriteReply, Refusal> {
        let mut conflicted: Option<String> = None;
        let result = loop {
            let ran = self
                .transact_single_bound(target, returns_rows, until)
                .await;
            if let Err(refusal) = self.end_open_transaction("SQL write").await {
                break Err(refusal);
            }
            let why = match ran {
                Ok(reply) => break Ok(reply),
                Err(Failed::Refused(Refusal::Timeout)) if conflicted.is_some() => {
                    conflicted.take().unwrap_or_default()
                }
                Err(Failed::Refused(refusal)) => break Err(refusal),
                Err(Failed::Conflict(error)) if Instant::now() < until => {
                    conflicted = Some(error.to_string());
                    yield_now().await;
                    continue;
                }
                Err(Failed::Conflict(error)) => error.to_string(),
            };
            break Err(Refusal::Serialization {
                what: "SQL write".into(),
                why,
            });
        };
        self.statements.drop_stale_cache(&self.conn);
        result
    }

    async fn transact_single_bound(
        &mut self,
        target: BoundTarget<'_>,
        returns_rows: bool,
        until: Instant,
    ) -> Result<WriteReply, Failed> {
        let mut rows = Rows::default();
        if !returns_rows {
            let ran = match target {
                BoundTarget::Prepared(id) => {
                    self.step_already_bound_prepared(id, Access::Write, until, &mut rows)
                        .await
                }
                BoundTarget::Sql(sql) => {
                    self.step_already_bound_sql(sql, Access::Write, until, &mut rows)
                        .await
                }
            };
            ran.map_err(|ran| Failed::of(ran, 0))?;
            return Ok(WriteReply::Affected {
                affected: u64::try_from(self.conn.changes()).unwrap_or(0),
                last_insert_rowid: self.conn.last_insert_rowid(),
            });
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
                .map(|()| WriteReply::Tables(vec![table]))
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
        let before = conn.last_versioned_commit_fence();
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
                let cookie = self.storage.schema_cookie();
                let cached = self.statements.touch_cached_mut(&request.sql)?;
                Statements::refresh_cached_columns(cached, cookie).map_err(Ran::Refused)?;
                cached.columns.names.clone()
            }
            Op::Prepared(id, params) => {
                self.step_prepared_ref(id, params, access, until, rows)
                    .await?;
                let cookie = self.storage.schema_cookie();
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
                let cookie = self.storage.schema_cookie();
                let prepared = self.statements.prepared_mut(id)?;
                Statements::refresh_prepared_columns(prepared, cookie).map_err(Ran::Refused)?;
                prepared.columns.names.clone()
            }
            BoundTarget::Sql(sql) => {
                self.step_already_bound_sql(sql, access, until, rows)
                    .await?;
                let cookie = self.storage.schema_cookie();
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

    async fn step_prepared_drain(
        &mut self,
        id: u32,
        params: &mut Vec<Value>,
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
        bind_drain(&mut prepared.statement, &mut prepared.bound_params, params)?;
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

    async fn step_sql_drain(
        &mut self,
        sql: &str,
        params: &mut Vec<Value>,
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
        bind_drain(&mut cached.statement, &mut cached.bound_params, params)?;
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
    params: &mut Vec<Value>,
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
    bind_drain(statement, bound_params, params).map_err(|ran| ran.refusal(0))?;
    statement.set_query_timeout_override(Some(Some(timeout)));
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

#[inline]
fn max_fence(a: Option<DurableFence>, b: Option<DurableFence>) -> Option<DurableFence> {
    match (a, b) {
        (Some(x), Some(y)) => Some(x.max(y)),
        (Some(x), None) | (None, Some(x)) => Some(x),
        (None, None) => None,
    }
}

fn bind_single_i64(
    statement: &mut Statement,
    bound_params: &mut usize,
    key: i64,
) -> Result<(), Ran> {
    if *bound_params > 1 {
        statement.clear_bindings();
    }
    let Some(first) = NonZeroUsize::new(1) else {
        return Err(Ran::Refused(amphora_api::invalid("parameters", "too many")));
    };
    statement
        .bind_at(first, amphora_engine::Value::from_i64(key))
        .map_err(Ran::Engine)?;
    *bound_params = 1;
    Ok(())
}

fn bind_drain(
    statement: &mut Statement,
    bound_params: &mut usize,
    params: &mut Vec<Value>,
) -> Result<(), Ran> {
    let count = params.len();
    if *bound_params > count {
        statement.clear_bindings();
        *bound_params = 0;
    }
    for (at, value) in params.drain(..).enumerate() {
        let index = at
            .checked_add(1)
            .and_then(NonZeroUsize::new)
            .ok_or_else(|| Ran::Refused(amphora_api::invalid("parameters", "too many")))?;
        statement
            .bind_at(index, native_owned(value))
            .map_err(Ran::Engine)?;
        *bound_params = (*bound_params).max(at.saturating_add(1));
    }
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
        *bound_params = 0;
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
        *bound_params = (*bound_params).max(at.saturating_add(1));
    }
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
    let before = conn.last_versioned_commit_fence();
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

fn settled(conn: &Connection, before: DurableFence, ran: Result<(), Ran>) -> Result<(), Ran> {
    match ran {
        Err(Ran::Engine(error)) => {
            let after = conn.last_versioned_commit_fence();
            if after.ts > 0 && after > before {
                tracing::error!(target: "amphora.sqlite_wire", event = "commit_not_durable", %error);
                Err(Ran::Refused(Refusal::UnknownOutcome))
            } else {
                Err(Ran::Engine(error))
            }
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
        let deferred_fence = writer_conn.last_versioned_commit_fence();
        assert!(deferred_fence > reader.durable());

        let mut point_writer = FrameWriter::new(Arc::clone(&budget));
        let at = point_writer.len();
        let mut burst = reader
            .try_begin_read_burst(Duration::from_secs(30))
            .unwrap()
            .expect("burst pins durable snapshot");
        assert!(matches!(
            burst.try_stream_prepared(sel, &mut vec![Value::Integer(1)], &mut point_writer),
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
            block_on(vdbe_reader.read_into_owned(cnt_id, &mut vec![], &mut vdbe_writer, far()))
                .unwrap()
        );
        let vdbe_fence = vdbe_reader
            .fence(mark)
            .expect("observing undurable commit must fence");
        assert!(vdbe_fence >= deferred_fence);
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
        let off_fence_committed = off_conn.last_versioned_commit_fence();
        assert!(off_fence_committed > reader.durable());
        let mut off_writer = FrameWriter::new(Arc::clone(&budget));
        let at = off_writer.len();
        let mut burst = reader
            .try_begin_read_burst(Duration::from_secs(30))
            .unwrap()
            .expect("burst pins latest on OFF floor");
        assert!(matches!(
            burst.try_stream_prepared(sel, &mut vec![Value::Integer(1)], &mut off_writer),
            Ok(BurstStep::Encoded)
        ));
        let off_fence = burst
            .finish()
            .unwrap()
            .expect("OFF floor must produce durability fence");
        assert!(off_fence >= off_fence_committed);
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

    /// W2C (`AC-MB.1.2`, `CLAUDE.md §2`): `Session::prepare` and ad-hoc SQL caching charge exact
    /// `Statement::memory_footprint_bytes()` (+ SQL key capacity & column metadata), evict LRU
    /// ad-hoc cache entries under tight budget, refuse `Refusal::TooLarge` without leaking charge,
    /// and refund `Use::Sessions` to exact 0 on close/drop.
    #[test]
    fn session_caches_charge_statement_footprint_evict_and_refund_zero() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        block_on(session.write(
            &[
                sql("CREATE TABLE p (id INTEGER PRIMARY KEY, a TEXT, b INTEGER)"),
                sql("INSERT INTO p VALUES (1, 'x', 7)"),
            ],
            far(),
        ))
        .unwrap();
        // Reset session so setup ad-hoc cache entries are cleared before measurement.
        drop(session);
        assert_eq!(budget.held(Use::Sessions), 0);

        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        let raw = db.connect().unwrap();
        let sql_cached = "SELECT a, b FROM p WHERE id = 1";
        let sql_prep = "SELECT id, a, b FROM p WHERE id = ?1";
        let oracle_cached = raw.prepare(sql_cached).unwrap().memory_footprint_bytes();
        let oracle_prep = raw.prepare(sql_prep).unwrap().memory_footprint_bytes();
        drop(raw);

        // 1. Ad-hoc SQL cache charges >= Statement::memory_footprint_bytes() + key capacity.
        let got = block_on(session.read(Op::Sql(&sql(sql_cached)), far())).unwrap();
        assert_eq!(got.rows, [[Value::Text("x".into()), Value::Integer(7)]]);
        let held_cached = budget.held(Use::Sessions);
        assert!(
            held_cached >= u64::try_from(oracle_cached + sql_cached.len()).unwrap(),
            "cached charge {held_cached} must cover footprint {oracle_cached} + key"
        );

        // 2. Tight budget that fits `sql_prep` ONLY by evicting `sql_cached`: prepare succeeds
        //    after evicting the LRU ad-hoc cache entry.
        let non_sessions = budget.held(Use::Caches) + budget.held(Use::Queues);
        let room_for_prep_only =
            non_sessions + u64::try_from(oracle_prep + oracle_cached / 2 + 1024).unwrap();
        fed.set(Some(room_for_prep_only), Some(0));
        let (id, cols) = session.prepare(sql_prep).unwrap();
        assert_eq!(cols, ["id", "a", "b"]);
        assert!(
            session.statements.cache.is_empty(),
            "tight budget must evict ad-hoc SQL cache to make room for prepare"
        );
        let held_after_prep = budget.held(Use::Sessions);
        assert!(
            held_after_prep >= u64::try_from(oracle_prep).unwrap(),
            "prepared charge {held_after_prep} must cover footprint {oracle_prep}"
        );

        // 3. Even tighter budget (< oracle_prep / 2 headroom): second prepare refuses TooLarge
        //    with zero leaked charge.
        let too_tight = non_sessions + held_after_prep + u64::try_from(oracle_prep / 2).unwrap();
        fed.set(Some(too_tight), Some(0));
        let refused = session.prepare("SELECT id, a, b FROM p WHERE id = ?1 AND b > 0");
        assert!(
            matches!(refused, Err(Refusal::TooLarge { .. })),
            "tight prepare must refuse TooLarge, got {refused:?}"
        );
        assert_eq!(
            budget.held(Use::Sessions),
            held_after_prep,
            "refused prepare must leak 0 bytes"
        );

        fed.set(Some(4 << 30), Some(0));
        session.close(id).unwrap();
        assert_eq!(
            budget.held(Use::Sessions),
            0,
            "closing prepared statement must refund Use::Sessions to exact 0"
        );
    }

    /// W2C (`AC-MB.1.1`, `T-T1.3.1`): a warm 64-frame `ReadBurst::try_stream_prepared` +
    /// `PointFrame::finish` performs 0 `Readings::read()` calls and 0 `FrameWriter`/`Vec<Value>`
    /// reallocations.
    #[test]
    fn warm_read_burst_point_lookup_does_zero_budget_reads_and_reuses_buffers() {
        use std::sync::atomic::{AtomicU64, Ordering};

        let reads = Arc::new(AtomicU64::new(0));
        struct SharedCounted(Arc<AtomicU64>);
        impl crate::memory::Readings for SharedCounted {
            fn read(&self) -> crate::memory::Reading {
                self.0.fetch_add(1, Ordering::SeqCst);
                crate::memory::Reading {
                    limit: Some(4 << 30),
                    resident: Some(0),
                }
            }
        }
        let budget = Budget::new(Box::new(SharedCounted(Arc::clone(&reads))));
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let mut setup = Session::new(&db, Arc::clone(&budget)).unwrap();
        let mark = setup.mark();
        let mut stmts = vec![sql(
            "CREATE TABLE t (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)",
        )];
        for id in 1..=64i64 {
            stmts.push(WireStatement {
                sql: "INSERT INTO t (id, v) VALUES (?1, ?2)".into(),
                params: vec![Value::Integer(id), Value::Integer(id * 5)],
            });
        }
        block_on(setup.write(&stmts, far())).unwrap();
        let seed_ts = setup.fence(mark).unwrap();
        block_on(setup.durable_through(seed_ts)).unwrap();
        drop(setup);

        let mut reader = Session::new(&db, Arc::clone(&budget)).unwrap();
        let (sel, _) = reader.prepare("SELECT v FROM t WHERE id = ?1").unwrap();
        assert_eq!(
            read_encoded(&mut reader, &budget, sel, 1).rows,
            [[Value::Integer(5)]]
        );
        let mut writer = FrameWriter::new(Arc::clone(&budget));
        let mut params = Vec::with_capacity(1);

        // Two warmup bursts settle FrameWriter Peaks and fast_rowid_cache / fast_point_row.
        for _ in 0..2 {
            let at = writer.len();
            let mut burst = reader
                .try_begin_read_burst(Duration::from_secs(30))
                .unwrap()
                .unwrap();
            for id in 1..=64i64 {
                params.clear();
                params.push(Value::Integer(id));
                assert!(matches!(
                    burst.try_stream_prepared(sel, &mut params, &mut writer),
                    Ok(BurstStep::Encoded)
                ));
            }
            assert_eq!(burst.finish().unwrap(), None);
            writer.answered_batch(at, None, 64);
            let ready = writer.ready(DurableFence::MAX);
            writer.sent(ready);
        }

        let params_ptr = params.as_ptr();
        let params_cap = params.capacity();
        reads.store(0, Ordering::SeqCst);

        let at = writer.len();
        let mut burst = reader
            .try_begin_read_burst(Duration::from_secs(30))
            .unwrap()
            .unwrap();
        for id in 1..=64i64 {
            params.clear();
            params.push(Value::Integer(id));
            assert!(matches!(
                burst.try_stream_prepared(sel, &mut params, &mut writer),
                Ok(BurstStep::Encoded)
            ));
        }
        assert_eq!(burst.finish().unwrap(), None);
        writer.answered_batch(at, None, 64);
        assert_eq!(
            reads.load(Ordering::SeqCst),
            0,
            "warm 64-frame ReadBurst::try_stream_prepared + PointFrame::finish must perform 0 Readings::read()"
        );
        assert_eq!(
            params.as_ptr(),
            params_ptr,
            "params buffer reused with 0 reallocs"
        );
        assert_eq!(params.capacity(), params_cap);

        let mut rest = writer.bytes();
        for id in 1..=64i64 {
            let len = u32::from_le_bytes(rest[..4].try_into().unwrap()) as usize;
            let SqlAnswer::Tables(mut tables) = postcard::from_bytes(&rest[4..4 + len]).unwrap()
            else {
                panic!("expected table");
            };
            assert_eq!(tables.pop().unwrap().rows, [[Value::Integer(id * 5)]]);
            rest = &rest[4 + len..];
        }
        assert!(rest.is_empty());
        let ready = writer.ready(DurableFence::MAX);
        writer.sent(ready);
        assert_eq!(reads.load(Ordering::SeqCst), 0);
    }

    /// W2C (`AC-MB.1.2`, `CLAUDE.md §2`): DDL that mutates the connection schema immediately drops
    /// stale ad-hoc SQL cache entries and refunds their `Use::Sessions` charge to 0 while keeping
    /// explicitly prepared statements alive across schema changes.
    #[test]
    fn ddl_invalidates_stale_ad_hoc_sql_cache_and_refunds_sessions_budget() {
        let fed = crate::memory::tests::Fed::new(Some(4 << 30), Some(0));
        let (budget, _guard) = crate::memory::tests::budget(&fed);
        let dir = tempfile::tempdir().unwrap();
        let db =
            SqliteVersionedDb::open(&dir.path().join("state.db"), Arc::clone(&budget)).unwrap();
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        assert_eq!(budget.held(Use::Sessions), 0);

        // Single-statement DDL via `write_sql_owned` bumps schema_generation and must not leave
        // the compiled CREATE TABLE pinned in `Statements::cache`.
        block_on(session.write_sql_owned(
            vec![sql(
                "CREATE TABLE wide (id INTEGER PRIMARY KEY, a TEXT, b INTEGER)",
            )],
            far(),
        ))
        .unwrap();
        assert!(
            session.statements.cache.is_empty(),
            "DDL must drop stale ad-hoc cache entries immediately"
        );
        assert_eq!(
            budget.held(Use::Sessions),
            0,
            "stale DDL cache charge must refund to 0 immediately"
        );

        // Ad-hoc DML/SELECT is cached normally while schema is unchanged.
        block_on(session.write_sql_owned(vec![sql("INSERT INTO wide VALUES (1, 'v', 7)")], far()))
            .unwrap();
        assert_eq!(session.statements.cache.len(), 1);
        assert!(budget.held(Use::Sessions) > 0);

        // Explicitly prepared statement survives subsequent DDL while stale ad-hoc cache clears.
        let (sel_id, cols) = session.prepare("SELECT * FROM wide WHERE id = ?1").unwrap();
        assert_eq!(cols, ["id", "a", "b"]);
        block_on(session.write_sql_owned(
            vec![sql("ALTER TABLE wide ADD COLUMN extra INTEGER DEFAULT 9")],
            far(),
        ))
        .unwrap();
        assert!(session.statements.cache.is_empty());
        let got = read_encoded(&mut session, &budget, sel_id, 1);
        assert_eq!(got.columns, ["id", "a", "b", "extra"]);
        assert_eq!(
            got.rows,
            [[
                Value::Integer(1),
                Value::Text("v".into()),
                Value::Integer(7),
                Value::Integer(9),
            ]]
        );
        session.close(sel_id).unwrap();
        assert_eq!(budget.held(Use::Sessions), 0);
    }

    /// V2-#9 + V2-#11 regression: `settled()` compares generation-bound `DurableFence` (not raw
    /// `ts`), and `Session` + `FrameWriter` release held fenced replies cleanly across
    /// `Storage::install_snapshot()` with equal `schema_cookie` and a strictly lower replacement
    /// clock (`ts_new < ts_old`).
    #[test]
    fn settled_and_frame_writer_handle_lower_clock_snapshot_swap() {
        let dir = tempfile::tempdir().unwrap();
        let budget = crate::memory::process();

        let make_snap = |name: &str, val: &str| -> (Vec<u8>, u32) {
            let db = SqliteVersionedDb::open(&dir.path().join(name), Arc::clone(&budget)).unwrap();
            let c = db.connect().unwrap();
            c.execute("CREATE TABLE kv (k INTEGER PRIMARY KEY, v TEXT)")
                .unwrap();
            c.execute(format!("INSERT INTO kv VALUES (1, '{val}')"))
                .unwrap();
            let st = c.versioned_storage().unwrap();
            let cookie = st.schema_cookie();
            let mut out = Vec::new();
            st.write_snapshot(&mut out).unwrap();
            (out, cookie)
        };
        let (snap1, c1) = make_snap("s1.db", "gen1");
        let (snap2, c2) = make_snap("s2.db", "gen2");
        assert_eq!(c1, c2);

        let db = SqliteVersionedDb::open(&dir.path().join("live.db"), Arc::clone(&budget)).unwrap();
        let writer_conn = db.connect().unwrap();
        let storage = writer_conn.versioned_storage().unwrap();
        storage.install_snapshot(&snap1[..], None, None).unwrap();

        // Push 60 deferred commits on gen-1 so gen-1 clock >> gen-2 clock and flusher lags.
        writer_conn.set_versioned_deferred_sync(true);
        for i in 2..=60 {
            writer_conn
                .execute(format!("INSERT INTO kv VALUES ({i}, 'r-{i}')"))
                .unwrap();
        }
        let high_fence = writer_conn.last_versioned_commit_fence();
        assert_eq!(high_fence.gen_id, 1);
        assert!(high_fence.ts >= 50);
        assert!(storage.durable_fence() < high_fence);

        // 1. Session + FrameWriter hold a pending fenced reply on gen-1, then release on gen-2 swap.
        let mut session = Session::new(&db, Arc::clone(&budget)).unwrap();
        let mut fw = FrameWriter::new(Arc::clone(&budget));
        let (cnt_id, _) = session.prepare("SELECT count(*) FROM kv").unwrap();
        let at = fw.len();
        let mark = session.mark();
        assert!(block_on(session.read_into_owned(cnt_id, &mut vec![], &mut fw, far())).unwrap());
        let held_fence = session
            .fence(mark)
            .expect("reading undurable gen-1 commits must fence");
        assert_eq!(held_fence.gen_id, 1);
        assert!(held_fence >= high_fence);
        fw.answered(at, Some(held_fence));
        assert_eq!(
            fw.ready(session.durable()),
            0,
            "held reply must emit 0 bytes while gen-1 flush is pending"
        );
        assert_eq!(fw.waiting_on(), Some(held_fence));

        let (gen2, _) = storage.install_snapshot(&snap2[..], None, None).unwrap();
        assert_eq!(gen2, 2);
        let gen2_durable = storage.durable_fence();
        assert_eq!(gen2_durable.gen_id, 2);
        assert!(gen2_durable.ts < high_fence.ts);

        block_on(session.durable_through(held_fence)).unwrap();
        assert_eq!(
            fw.ready(session.durable()),
            fw.len(),
            "held reply must release once gen-2 supersedes gen-1"
        );
        assert_eq!(fw.waiting_on(), None);

        // Next read on same Session seamlessly refreshes across equal schema_cookie and sees gen-2.
        let (sel_id, _) = session.prepare("SELECT v FROM kv WHERE k = ?1").unwrap();
        let got = read_encoded(&mut session, &budget, sel_id, 1);
        assert_eq!(got.rows, [[Value::Text("gen2".into())]]);
        // Across a generation swap with zero gen-2 commits, `mark() == (2, 0) > high_fence` yet
        // `committed_since(high_fence)` must be `false` (`after.ts > 0` guard).
        let swapped_mark = session.mark();
        assert_eq!(swapped_mark.gen_id, 2);
        assert_eq!(swapped_mark.ts, 0);
        assert!(swapped_mark > high_fence);
        assert!(
            !session.committed_since(high_fence),
            "generation swap with ts == 0 must not report committed_since == true"
        );
        // Once `session` actually commits on gen-2 (`ts > 0`), `committed_since` turns `true`.
        let (ins_id, _) = session.prepare("INSERT INTO kv VALUES (?1, ?2)").unwrap();
        let mut ins_params = vec![Value::Integer(99), Value::Text("gen2-write".into())];
        let _ = block_on(session.write_exec_owned(ins_id, &mut ins_params, far())).unwrap();
        assert!(
            session.committed_since(high_fence),
            "actual gen-2 commit with ts > 0 must report committed_since == true"
        );

        // 2. `settled()` across lower-clock generation swap:
        //    (a) Pre-commit engine error on gen-2 (no commit on gen-2 -> after.ts == 0) preserves
        //        the original `Ran::Engine` instead of false `UnknownOutcome`.
        let pre_err = writer_conn.execute("INSERT INTO nonexistent_tbl VALUES (1)");
        assert!(pre_err.is_err());
        let res_no_commit = settled(
            &writer_conn,
            high_fence,
            Err(Ran::Engine(LimboError::Corrupt("syntax".into()))),
        );
        assert!(
            matches!(res_no_commit, Err(Ran::Engine(_))),
            "pre-commit error on lower-clock gen-2 must not produce false UnknownOutcome"
        );

        //    (b) Post-commit durability error on gen-2 (`ts_new < high_fence.ts`, `gen_id == 2`)
        //        MUST convert to `Refusal::UnknownOutcome` despite `after.ts < before.ts`!
        writer_conn
            .execute("INSERT INTO kv VALUES (2, 'post-swap')")
            .unwrap();
        let after_gen2 = writer_conn.last_versioned_commit_fence();
        assert_eq!(after_gen2.gen_id, 2);
        assert!(
            after_gen2.ts > 0 && after_gen2.ts < high_fence.ts,
            "non-vacuity: gen-2 commit ts {} must be strictly lower than gen-1 ts {}",
            after_gen2.ts,
            high_fence.ts
        );
        let res_committed = settled(
            &writer_conn,
            high_fence,
            Err(Ran::Engine(LimboError::Corrupt("flush failed".into()))),
        );
        assert!(
            matches!(res_committed, Err(Ran::Refused(Refusal::UnknownOutcome))),
            "post-commit error on lower-clock gen-2 must return UnknownOutcome"
        );
    }
}
