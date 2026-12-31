use std::{
    borrow::Cow,
    num::NonZero,
    ops::Deref,
    sync::{atomic::Ordering, Arc},
    task::Waker,
    time::Duration,
};

use amphora_engine_parser::ast::{fmt::ToTokens, Cmd};
use tracing::{instrument, Level};

use crate::plan_cache::{CustomRun, PlanCacheMode, PlanChoice, PlanKind, PlanValues};
use crate::{alloc::TursoIteratorExt, connection::PrepareOptions};
use crate::{
    busy::{BusyHandler, BusyHandlerState, BusyWake, LockRelease, OwnReleases, ReleaseWait},
    parameters,
    schema::Trigger,
    stats::{refresh_analyze_stats_nonblock, RefreshAnalyzeStatsState},
    translate::{self, display::PlanContext, emitter::TransactionMode, plan::BitSet},
    turso_assert,
    vdbe::{
        self,
        explain::{
            EXPLAIN_COLUMNS_TYPE, EXPLAIN_QUERY_PLAN_COLUMNS_TYPE,
            EXPLAIN_QUERY_PLAN_JSON_COLUMNS_TYPE,
        },
        ProgramStep,
    },
    Connection, EqpFormat, LimboError, MvStore, Pager, QueryMode, Result, TransactionState, Value,
    ValueRef, EXPLAIN_COLUMNS, EXPLAIN_QUERY_PLAN_COLUMNS, EXPLAIN_QUERY_PLAN_JSON_COLUMNS,
};

type ProgramExecutionState = vdbe::ProgramExecutionState;
type Row = vdbe::Row;
type StepResult = vdbe::StepResult;

/// Classifies how a [`Statement`] participates in connection-level lifecycle
/// and active-statement accounting.
///
/// Use [`StatementOrigin::Root`] for ordinary top-level statements prepared on
/// behalf of the user. Root statements are the only statements that count
/// toward `Connection::n_active_root_statements` once execution begins, which
/// is the SQLite-compatible notion of "another SQL statement in progress" used
/// by operations like `VACUUM`.
///
/// Use [`StatementOrigin::InternalHelper`] when the engine prepares and runs a
/// separate helper statement on the same connection, for example helper SQL in
/// schema parsing or CDC setup. This is separately prepared SQL with its own
/// `prepare`/`step`/`reset`/`drop` lifecycle, but it is owned by a parent root
/// statement, so it stays nested and does not count as another root statement.
///
/// Use [`StatementOrigin::Subprogram`] only for bytecode subprograms that are
/// already compiled into a parent statement and entered through `OP_Program`,
/// such as trigger or foreign-key actions. This is not separately prepared SQL;
/// it is embedded child bytecode execution inside the parent statement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum StatementOrigin {
    Root,
    InternalHelper,
    Subprogram,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StatementStatusCounter {
    FullscanStep,
    Sort,
    VmStep,
    Reprepare,
    RowsRead,
    RowsWritten,
}

impl StatementOrigin {
    pub(crate) const fn needs_nested_guard(self) -> bool {
        matches!(self, Self::InternalHelper)
    }
}

/// Structured type information for a result column.
///
/// Returned by [`Statement::get_column_type_info`]. Surfaces the array depth
/// and custom-type resolution that the SQLite-compat `get_column_decltype`
/// API does not expose, and also carries the inferred-affinity result for
/// computed expressions (`SELECT 1+1`, function calls in subqueries, etc.)
/// — the consumer asks one question, the API decides which path applies.
///
/// For a direct table-column reference, `declared_name` is the literal
/// string the user wrote in CREATE TABLE (`"INTEGER"`, `"cents"`,
/// `"VARCHAR"`), `array_dimensions` is the bracket depth, and `base_type` /
/// `kind` carry any CREATE TYPE / CREATE DOMAIN resolution.
///
/// For a literal (`SELECT 42`, `SELECT 'x'`, `SELECT 3.14`), `declared_name`
/// is the primitive that matches the literal's parsed value type
/// (`"INTEGER"`, `"TEXT"`, `"REAL"`). For a typed expression — CAST, rowid,
/// or anything else SQLite's affinity rules can pin down — it's the
/// inferred primitive. In both cases `array_dimensions` is `0`, `base_type`
/// is `None`, and `kind` is [`ColumnTypeKind::Builtin`]. When neither path
/// produces a usable primitive (binary arithmetic that SQLite refuses to
/// propagate through, BLOB literals, NULL literals, function calls without
/// declared return affinity), `get_column_type_info` returns `Ok(None)`
/// rather than fabricating a name — callers can fall through to their own
/// default.
///
/// New fields may be added over time; the struct is marked
/// `#[non_exhaustive]` so consumers must use struct-update or accessor
/// patterns rather than exhaustive matches.
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct ColumnTypeInfo {
    /// The declared type name as written in CREATE TABLE — e.g. `"INTEGER"`,
    /// `"VARCHAR"`, or the name of a `CREATE TYPE` / `CREATE DOMAIN` such as
    /// `"cents"`. This is the same string `get_column_decltype` returns.
    pub declared_name: String,
    /// Array dimensionality: `0` for scalar columns, `1` for `INTEGER[]`,
    /// `2` for `TEXT[][]`, etc.
    pub array_dimensions: u32,
    /// For columns whose declared type resolves to a `CREATE TYPE` or
    /// `CREATE DOMAIN` definition, this is the underlying primitive type name
    /// (`"INTEGER"`, `"TEXT"`, `"REAL"`, `"BLOB"`, or `"NUMERIC"`). `None`
    /// when the declared name is a built-in primitive directly.
    ///
    /// Use this to distinguish "the user wrote `INTEGER`" (base_type: `None`)
    /// from "the user wrote `cents`, which happens to be INTEGER underneath"
    /// (base_type: `Some("INTEGER")`).
    pub base_type: Option<String>,
    /// Classification of the declared type. Distinguishes `BUILTIN` (the
    /// declared name is a primitive) from the four `CREATE TYPE`/`CREATE
    /// DOMAIN` flavours.
    ///
    /// This matters for callers like wire-protocol layers that need to map
    /// a column to its native type code: a column declared as a `STRUCT`
    /// type stores a BLOB on disk (`base_type` is `Some("BLOB")`), but the
    /// caller usually wants to expose it as a composite/JSON type rather
    /// than raw bytes. The `kind` field carries that distinction directly
    /// without forcing the caller to re-query the schema.
    pub kind: ColumnTypeKind,
}

/// Classification of a result column's declared type.
///
/// Returned as part of [`ColumnTypeInfo`]. `#[non_exhaustive]` so that new
/// kinds (e.g. for future enum or table-row types) can be added without a
/// breaking change.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum ColumnTypeKind {
    /// A SQLite-style primitive type: `INTEGER`, `TEXT`, `REAL`, `BLOB`,
    /// `NUMERIC`, `ANY`. The declared name is itself the primitive.
    Builtin,
    /// A user- or built-in custom type defined with
    /// `CREATE TYPE name BASE primitive ENCODE ... DECODE ...`. Has an
    /// underlying primitive (see `base_type`) and an encode/decode pipeline.
    /// Built-in types like `uuid`, `boolean`, `numeric` register through
    /// this path too.
    Custom,
    /// A domain defined with `CREATE DOMAIN name AS base [CHECK ...]`.
    /// Shares an underlying primitive with its base type but adds CHECK
    /// constraints; values are otherwise identical to the base.
    Domain,
    /// A composite type defined with `CREATE TYPE name AS STRUCT(...)`.
    /// Values are stored as BLOBs containing the packed record; the
    /// declared name carries the field schema.
    Struct,
    /// A tagged union defined with `CREATE TYPE name AS UNION(...)`.
    /// Values are stored as BLOBs containing a tag and a payload; the
    /// declared name carries the variant schema.
    Union,
}

/// Recursively infer the result primitive of a non-table-column expression
/// and return its uppercase name (`"INTEGER"`, `"REAL"`, `"TEXT"`,
/// `"NUMERIC"`, `"BLOB"`) or `None` when no determination can be made.
///
/// Used by [`Statement::get_column_type_info`] to give wire-protocol layers
/// a usable type for `SELECT 1+1`-style result columns. Goes beyond SQLite's
/// `get_expr_affinity` (which deliberately stops at binary operators because
/// SQLite's affinity model is about *column* coercion, not expression
/// inference) by walking through arithmetic, bitwise, comparison, logical,
/// and concat operators — letting `SELECT 42 + 1` report INT4 to a
/// PostgreSQL client the way PG itself does.
fn infer_expression_primitive(
    expr: &amphora_engine_parser::ast::Expr,
    referenced_tables: Option<&translate::plan::TableReferences>,
) -> Option<&'static str> {
    use amphora_engine_parser::ast::{Expr, Operator, UnaryOperator};

    match expr {
        // Bare literal: read the parsed concrete value type.
        Expr::Literal(lit) => match translate::alter::literal_default_value(lit)
            .ok()?
            .value_type()
        {
            crate::types::ValueType::Integer => Some("INTEGER"),
            crate::types::ValueType::Float => Some("REAL"),
            crate::types::ValueType::Text => Some("TEXT"),
            _ => None,
        },
        Expr::Parenthesized(exprs) if exprs.len() == 1 => {
            infer_expression_primitive(exprs.first().unwrap(), referenced_tables)
        }
        Expr::Collate(inner, _) => infer_expression_primitive(inner, referenced_tables),
        Expr::Unary(op, inner) => match op {
            UnaryOperator::Not | UnaryOperator::BitwiseNot => Some("INTEGER"),
            UnaryOperator::Negative => Some(combine_arithmetic_primitive(
                Some("INTEGER"),
                infer_expression_primitive(inner, referenced_tables),
            )),
            UnaryOperator::Positive => infer_expression_primitive(inner, referenced_tables),
        },
        Expr::Binary(left, op, right) => match op {
            // Arithmetic: widen INTEGER × INTEGER to INTEGER, anything mixed
            // with REAL becomes REAL, fall through to NUMERIC otherwise.
            Operator::Add
            | Operator::Subtract
            | Operator::Multiply
            | Operator::Divide
            | Operator::Modulus => {
                let l = infer_expression_primitive(left, referenced_tables);
                let r = infer_expression_primitive(right, referenced_tables);
                Some(combine_arithmetic_primitive(l, r))
            }
            // Bitwise: result is always INTEGER in both SQLite and PG.
            Operator::BitwiseAnd
            | Operator::BitwiseOr
            | Operator::BitwiseNot
            | Operator::LeftShift
            | Operator::RightShift => Some("INTEGER"),
            // Comparison and logical: SQLite returns 0/1 INTEGER; tursopg
            // maps INTEGER to BOOL at the wire layer for boolean columns,
            // but the type the wire layer reports is still INTEGER here.
            Operator::Equals
            | Operator::NotEquals
            | Operator::Less
            | Operator::LessEquals
            | Operator::Greater
            | Operator::GreaterEquals
            | Operator::Is
            | Operator::IsNot
            | Operator::And
            | Operator::Or
            | Operator::ArrayContains
            | Operator::ArrayOverlap => Some("INTEGER"),
            // Concat is always TEXT.
            Operator::Concat => Some("TEXT"),
            // JSON ops fall through to the affinity machinery — `->` returns
            // JSON / blob, `->>` returns TEXT; the existing affinity rules
            // give the correct answer.
            Operator::ArrowRight | Operator::ArrowRightShift => affinity_to_primitive(
                translate::expr::get_expr_affinity(expr, referenced_tables, None),
            ),
        },
        Expr::RowId { .. } => Some("INTEGER"),
        // CAST, column references, and anything else: defer to the affinity
        // machinery, which handles these shapes correctly.
        _ => affinity_to_primitive(translate::expr::get_expr_affinity(
            expr,
            referenced_tables,
            None,
        )),
    }
}

/// Map [`crate::vdbe::affinity::Affinity`] to the uppercase primitive name
/// `infer_expression_primitive` returns. `Blob` collapses to `None` because
/// SQLite's "no determined affinity" sentinel isn't a usable wire type.
fn affinity_to_primitive(affinity: crate::vdbe::affinity::Affinity) -> Option<&'static str> {
    match affinity {
        crate::vdbe::affinity::Affinity::Integer => Some("INTEGER"),
        crate::vdbe::affinity::Affinity::Real => Some("REAL"),
        crate::vdbe::affinity::Affinity::Text => Some("TEXT"),
        crate::vdbe::affinity::Affinity::Numeric => Some("NUMERIC"),
        crate::vdbe::affinity::Affinity::Blob | crate::vdbe::affinity::Affinity::None => None,
    }
}

/// Pick the widening primitive for an arithmetic binary op given each
/// operand's inferred primitive. `INTEGER + INTEGER -> INTEGER`,
/// `INTEGER + REAL -> REAL`, everything else collapses to `NUMERIC` (the
/// safe wire default for a mixed-affinity numeric result).
fn combine_arithmetic_primitive(
    left: Option<&'static str>,
    right: Option<&'static str>,
) -> &'static str {
    match (left, right) {
        (Some("INTEGER"), Some("INTEGER")) => "INTEGER",
        (Some("INTEGER"), Some("REAL"))
        | (Some("REAL"), Some("INTEGER"))
        | (Some("REAL"), Some("REAL")) => "REAL",
        _ => "NUMERIC",
    }
}

/// A statement's SQL or bridged PostgreSQL AST planned on `conn` with `prepare_options`, on the
/// connection's schema as it is now: a plan made again (`Statement::plan_again`).
pub(crate) fn plan_sql(
    conn: &Arc<Connection>,
    pager: Arc<Pager>,
    source: crate::translate::pg_bridge::PlanSource<'_>,
    mode: QueryMode,
    origin: StatementOrigin,
    prepare_options: &PrepareOptions,
) -> Result<vdbe::Program> {
    let schema = conn.schema.read().clone();
    plan_sql_on(conn, pager, source, mode, origin, prepare_options, schema)
}

/// A statement's SQL or bridged PostgreSQL AST planned on `conn` with `prepare_options`, on
/// `schema` (its statistics with it, `Schema::analyze_stats`): the exact search that follows a
/// fast plan plans on the schema the fast plan was made on, taken as the request was handed off
/// and never changed after (`background_search::SearchRequest::run`, lanes pl8-17 and pl8-18).
pub(crate) fn plan_sql_on(
    conn: &Arc<Connection>,
    pager: Arc<Pager>,
    source: crate::translate::pg_bridge::PlanSource<'_>,
    mode: QueryMode,
    origin: StatementOrigin,
    prepare_options: &PrepareOptions,
    schema: Arc<crate::schema::Schema>,
) -> Result<vdbe::Program> {
    let cmd = match source {
        crate::translate::pg_bridge::PlanSource::Sql(sql) => {
            let (cmd, _) = conn.parse_sql(sql)?;
            let Some(cmd) = cmd else {
                return Err(LimboError::InternalError(
                    "a prepared statement's SQL no longer parses to a statement".to_string(),
                ));
            };
            cmd
        }
        crate::translate::pg_bridge::PlanSource::Bridged(bridged) => {
            if !bridged.matches_schema(&schema, conn.non_main_ddl_fingerprint()) {
                return Err(LimboError::SchemaUpdated);
            }
            Cmd::Stmt((*bridged.stmt).clone())
        }
    };
    let syms = conn.syms.read();
    #[cfg(debug_assertions)]
    crate::turso_assert_eq!(QueryMode::new(&cmd), mode);
    let (Cmd::Stmt(stmt) | Cmd::Explain(stmt) | Cmd::ExplainQueryPlan { stmt, .. }) = cmd;
    translate::translate(
        &schema,
        stmt,
        pager,
        conn.clone(),
        &syms,
        mode,
        source,
        origin,
        prepare_options,
    )
}

pub struct Statement {
    pub(crate) program: vdbe::Program,
    state: vdbe::ProgramState,
    pager: Arc<Pager>,
    /// indicates if the statement is a NORMAL/EXPLAIN/EXPLAIN QUERY PLAN
    query_mode: QueryMode,
    /// Flag to show if the statement was busy
    busy: bool,
    /// Busy handler state for tracking invocations and timeouts
    busy_handler_state: Option<BusyHandlerState>,
    /// Amphora (lane constants-22): the release of the log's locks a busy step waits on (None: no
    /// log, or one shared across processes), and the releases counted before the last step tried
    /// its locks.
    lock_release: Option<std::sync::Arc<LockRelease>>,
    release_seen: u64,
    release_wait: Option<ReleaseWait>,
    /// Per-execution timeout override for this statement.
    /// - `None`: use connection default
    /// - `Some(Some(duration))`: override with a query-specific timeout
    /// - `Some(None)`: disable timeout for this execution
    query_timeout_override: Option<Option<Duration>>,
    /// True once [Self::step] has returned a [Row].
    has_returned_row: bool,
    /// Byte offset in the original SQL string where this statement ends.
    /// Used by sqlite3_prepare_v2 to set the *pzTail output parameter.
    tail_offset: usize,
    origin: StatementOrigin,
    /// True once this root statement has started executing and incremented
    /// `Connection::n_active_root_statements`.
    counted_as_active_root: bool,
    /// Post-ANALYZE stats refresh still in flight. `_step` drives it, handing
    /// its waits to the caller, and reports `Done` only once it has finished.
    analyze_refresh: Option<RefreshAnalyzeStatsState>,
    /// True for the parked statement backing an incremental blob handle.
    /// Counted separately in `Connection::n_active_blob_statements` so
    /// explicit checkpoints can subtract it — an open blob handle must not
    /// block checkpointing for its whole lifetime.
    is_blob_handle: bool,
    /// True if this statement called `Connection::start_nested()` during
    /// construction and therefore must call `end_nested()` on drop.
    nested_guard_active: bool,
    /// Amphora (PL.12): the generic plan, kept here while a custom plan is `program`; `None` while
    /// `program` is the generic plan. A statement keeps these two plans at most.
    generic: Option<vdbe::Program>,
    /// Amphora (PL.12): the custom runs' measurements, which choose each run's plan.
    plan_choice: PlanChoice,
    /// Amphora (PL.8): the runs started since the statement was last planned: a plan made again
    /// is expected to serve as many (`search_budget`, `JoinSearchBudget::RunShareByExecutions`).
    runs_since_planned: u64,
    /// Amphora (PL.12): the custom run under way, measured until it ends.
    custom_run: Option<OpenCustomRun>,
    /// Amphora (PL.7): the run under way, when the database's fit chose to time it.
    cost_sample: Option<CostSample>,
    /// Amphora (PL.13): the run under way was handed to a second prepare once already; it is not
    /// handed off again (`vdbe::ProgramState::handoff_open`).
    handed_off: bool,
    /// Amphora (PL.8, lane pl8-17): where the exact search that follows this statement's fast plan
    /// hands its plan back, taken as a run starts (`background_search.rs`).
    exact_search: Option<Arc<crate::background_search::SearchSlot>>,
    /// Explicit execution phase for direct single-table `SeekRowid` point-lookup fast path
    /// (`no-implicit-states`).
    fast_rowid_state: FastRowidState,
    /// True while output registers hold warmed `Value::Text`/`Value::Blob` buffers from a prior
    /// fast point lookup and must be cleared before falling back to standard VDBE.
    fast_rowid_registers_dirty: bool,
    /// Cached `(catalog_epoch, VTree, Descender, scratch)` for the direct `SeekRowid` fast path.
    fast_rowid_cache: Option<Box<crate::storage::versioned::switch::FastRowidCache>>,
    /// Adaptive single-descent rowid-offset cache for verified `UniqueIntIndex` point lookups.
    unique_int_affine: Option<UniqueIntAffineCache>,
    /// The record [`Statement::try_stream_point_fast`] last read, kept for the next read's bytes:
    /// at most one leaf cell's value (a row spilling past its leaf is the VDBE's).
    fast_point_row: Vec<u8>,
    /// Explicit post-commit group-commit `F_FULLFSYNC` wait state for `step_with_waker`
    /// (`no-implicit-states`): `Statement` returns `StepResult::IO` while waiting and only
    /// acknowledges `StepResult::Done` once `durable_published >= commit_ts`.
    durable_wait: DurableWaitState,
}

#[derive(Default)]
enum DurableWaitState {
    #[default]
    None,
    Pending {
        switch: Arc<crate::storage::versioned::switch::Switch>,
        commit_fence: crate::storage::versioned::switch::DurableFence,
        /// The flusher's flush epoch and the waker registered in it: a poll from another waker,
        /// or after a flush woke the last one, registers again so the newest poller is woken.
        registered: Option<(u64, Waker)>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum FastRowidState {
    #[default]
    Inactive,
    /// Already reset after a fast-path execution with warmed output registers retained;
    /// subsequent idempotent `reset()` calls stay O(1) without tearing down register buffers.
    Reset,
    YieldedRow,
    Done,
    Interrupted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum FastPointTxMode {
    Autocommit,
    ExplicitTxn { needs_begin_read: bool },
}

/// Learned single-descent rowid-offset cache for `PointLookupRoute::UniqueIntIndex`:
/// resolves the indexed column position strictly from live schema metadata at `schema_cookie`,
/// activates after two agreeing 2-hop observations of `rowid - key`, and verifies every
/// speculative single-descent table lookup against the visible row's physical column value
/// (`col[key_col_idx] == Integer(key)`) under the exact MVCC snapshot before accepting it.
#[derive(Debug, Clone, Copy)]
struct UniqueIntAffineCache {
    schema_cookie: u32,
    index_root: i64,
    table_root: i64,
    key_col_idx: Option<usize>,
    delta: Option<i64>,
    active: bool,
}

impl UniqueIntAffineCache {
    fn resolve(conn: &Connection, schema_cookie: u32, index_root: i64, table_root: i64) -> Self {
        let key_col_idx = {
            let schema = conn.schema.read();
            schema
                .tables
                .values()
                .filter_map(|t| t.btree())
                .find(|bt| bt.root_page == table_root)
                .and_then(|bt| {
                    if !bt.has_rowid {
                        return None;
                    }
                    let idx = schema
                        .get_indices(&bt.name)
                        .find(|idx| idx.root_page == index_root)?;
                    if !idx.unique
                        || idx.where_clause.is_some()
                        || idx.columns.len() != 1
                        || !bt.index_is_unique_int_be8(idx)
                    {
                        return None;
                    }
                    let col = idx.columns.first()?;
                    if col.expr.is_some() {
                        return None;
                    }
                    let pos = col.pos_in_table;
                    bt.columns()
                        .get(pos)
                        .is_some_and(|table_col| !table_col.is_rowid_alias())
                        .then_some(pos)
                })
        };
        Self {
            schema_cookie,
            index_root,
            table_root,
            key_col_idx,
            delta: None,
            active: false,
        }
    }

    #[inline]
    fn matches(&self, schema_cookie: u32, index_root: i64, table_root: i64) -> bool {
        self.schema_cookie == schema_cookie
            && self.index_root == index_root
            && self.table_root == table_root
    }

    #[inline]
    fn candidate(&self, key: i64) -> Option<(usize, i64)> {
        if !self.active {
            return None;
        }
        let col_idx = self.key_col_idx?;
        let cand_rowid = key.checked_add(self.delta?)?;
        Some((col_idx, cand_rowid))
    }

    #[inline]
    fn note_miss(&mut self) {
        self.active = false;
    }

    #[inline]
    fn observe(&mut self, key: i64, rowid: i64) {
        if self.key_col_idx.is_none() {
            return;
        }
        let observed = rowid.checked_sub(key);
        if observed.is_some() && self.delta == observed {
            self.active = true;
        } else {
            self.delta = observed;
            self.active = false;
        }
    }
}

#[inline]
fn record_col_equals_i64(
    record_bytes: &[u8],
    col_idx: usize,
    overrides: &[(u16, i64)],
    expected: i64,
) -> bool {
    if overrides.iter().any(|&(c, _)| usize::from(c) == col_idx) {
        return false;
    }
    if let Some(val_opt) = crate::translate::direct::read_record_col_int_fast(record_bytes, col_idx)
    {
        return val_opt == Some(expected);
    }
    let Ok(mut iter) = crate::types::ValueIterator::new(record_bytes) else {
        return false;
    };
    matches!(
        iter.nth(col_idx),
        Some(Ok(ValueRef::Numeric(crate::numeric::Numeric::Integer(v)))) if v == expected
    )
}

/// Amphora (PL.7): a run timed for the fitted cost model (`optimizer::cost_fit`): its counters
/// when it began, and the nanoseconds it has run. A run's time is its steps' time and its waits on
/// IO between them; the caller's time between a row and the next step, and a busy handler's sleep,
/// are not the statement's work.
#[derive(Debug, Clone)]
struct CostSample {
    metrics: vdbe::metrics::StatementMetrics,
    page_reads: u64,
    nanos: f64,
    /// The steps timed: each made two clock reads.
    steps: u64,
    /// When a step that handed the caller IO to wait on ended.
    io_since: Option<std::time::Instant>,
}

/// Amphora (PL.12): a custom run under way: its plan's estimated cost, the time its planning took,
/// and when its planning ended, from which its running is timed.
#[derive(Debug, Clone, Copy)]
struct OpenCustomRun {
    cost: f64,
    planning: Duration,
    planned_at: crate::io::clock::MonotonicInstant,
}

crate::assert::assert_send_sync!(Statement);

impl std::fmt::Debug for Statement {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Statement").finish()
    }
}

impl Statement {
    pub(crate) fn prepare_index_methods(&mut self) -> crate::types::IOResultOr<()> {
        crate::vdbe::execute::index_method_stage_statement_all(&mut self.state)
    }

    pub(crate) fn abort_index_methods(&mut self) {
        crate::vdbe::execute::index_method_abort_statement_all(&mut self.state);
    }

    pub(crate) fn commit_index_methods(&mut self) {
        crate::vdbe::execute::index_method_on_transaction_committed_all(
            &mut self.state,
            &self.program.connection,
        );
    }

    pub(crate) fn register_index_methods(&mut self, connection: &Connection) -> Result<()> {
        crate::vdbe::execute::index_method_register_transaction_all(&mut self.state, connection)
    }

    pub fn new(
        program: vdbe::Program,
        pager: Arc<Pager>,
        query_mode: QueryMode,
        tail_offset: usize,
    ) -> Self {
        Self::new_with_origin(
            program,
            pager,
            query_mode,
            tail_offset,
            StatementOrigin::Root,
            false,
        )
    }

    #[amphora_engine_macros::trace_stack]
    pub(crate) fn new_with_origin(
        program: vdbe::Program,
        pager: Arc<Pager>,
        query_mode: QueryMode,
        tail_offset: usize,
        origin: StatementOrigin,
        nested_guard_active: bool,
    ) -> Self {
        let (max_registers, cursor_count) = match query_mode {
            QueryMode::Normal => (program.max_registers, program.cursor_ref.len()),
            QueryMode::Explain => (EXPLAIN_COLUMNS.len(), 0),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Text,
            } => (EXPLAIN_QUERY_PLAN_COLUMNS.len(), 0),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Json,
            } => (EXPLAIN_QUERY_PLAN_JSON_COLUMNS.len(), 0),
        };
        let state = vdbe::ProgramState::new(max_registers, cursor_count);
        Self {
            program,
            state,
            pager,
            query_mode,
            busy: false,
            busy_handler_state: None,
            lock_release: None,
            release_seen: 0,
            release_wait: None,
            query_timeout_override: None,
            has_returned_row: false,
            tail_offset,
            origin,
            counted_as_active_root: false,
            is_blob_handle: false,
            nested_guard_active,
            analyze_refresh: None,
            generic: None,
            plan_choice: PlanChoice::default(),
            runs_since_planned: 0,
            custom_run: None,
            cost_sample: None,
            handed_off: false,
            exact_search: None,
            fast_rowid_state: FastRowidState::Inactive,
            fast_rowid_registers_dirty: false,
            fast_rowid_cache: None,
            unique_int_affine: None,
            fast_point_row: Vec::new(),
            durable_wait: DurableWaitState::None,
        }
    }

    /// Amphora (PL.8, T-PL.8.10, lane pl8-17): a fast plan the greedy search ordered hands its
    /// exact search to the placement the connection's switch names (`background_search.rs`); a
    /// request from an earlier plan is dropped with its slot.
    pub(crate) fn hand_off_exact_search(&mut self) {
        self.exact_search = None;
        let conn = self.program.connection.clone();
        let placement = conn.background_search();
        if placement == crate::BackgroundSearch::Off || !self.program.fast_planned {
            return;
        }
        let slot = Arc::new(crate::background_search::SearchSlot::default());
        // Amphora (PL.8, T-PL.8.11, lane pl8-18): what the search plans on is taken now, on the
        // statement's own thread, as the fast plan was made: the schema and its statistics, never
        // changed after, and the generation of the connection's settings, which the plan must
        // still match when the statement takes it (`take_exact_plan`).
        let request = crate::background_search::SearchRequest {
            conn: Arc::downgrade(&conn),
            schema: conn.schema.read().clone(),
            generation: conn.prepare_context_generation(),
            pager: self.pager.clone(),
            sql: self.program.sql.clone(),
            bridged_ast: self.program.bridged_ast.clone(),
            mode: self.query_mode,
            origin: self.origin,
            expected_runs: Some(self.runs_since_planned.max(1)),
            fast_orders: self.program.join_orders.clone(),
            fast_cost: self.program.plan_cost,
            slot: Arc::downgrade(&slot),
        };
        self.exact_search = Some(slot);
        match placement {
            crate::BackgroundSearch::Worker => {
                let connections = conn.db.n_connections.load(Ordering::SeqCst);
                conn.db.planner.enqueue(request, connections);
            }
            crate::BackgroundSearch::Idle => conn
                .idle_searches
                .enqueue(request, conn.db.planner.counters()),
            crate::BackgroundSearch::Off => {}
        }
    }

    /// Amphora (PL.8, T-PL.8.10, lane pl8-17): as a run starts, the exact plan its search handed
    /// back, if it has, takes the fast plan's place (as the generic plan while a custom one runs).
    fn take_exact_plan(&mut self) -> Result<()> {
        let found = match &self.exact_search {
            Some(slot) => slot.take(),
            None => return Ok(()),
        };
        let Some(found) = found else {
            return Ok(());
        };
        self.exact_search = None;
        if let crate::background_search::Found::Better {
            program,
            generation,
        } = found
        {
            // Amphora (PL.8, T-PL.8.11, lane pl8-18): the search read the connection's settings
            // while the connection ran, and every setting that shapes a plan moves the generation
            // as it changes. A plan whose generation is still the one taken at hand-off read the
            // settings the fast plan was made with; past it, the fast plan stays, and the check
            // below plans the statement again on the settings as they now are.
            let conn = &self.program.connection;
            if generation != conn.prepare_context_generation() {
                conn.db.planner.counters().note_stale();
                return Ok(());
            }
            if self.generic.is_some() {
                self.generic = Some(program);
            } else {
                self.install_program(program)?;
            }
        }
        Ok(())
    }

    /// Amphora (PL.8, lane pl8-17): whether this statement's exact search is still to come back.
    pub fn exact_search_pending(&self) -> bool {
        self.exact_search
            .as_ref()
            .is_some_and(|slot| !slot.is_filled())
    }

    /// Mark this statement as the parked backing statement of an incremental
    /// blob handle. Must be called before the first `step()` so the blob
    /// accounting stays in lockstep with the root-statement count.
    pub(crate) fn mark_as_blob_handle(&mut self) {
        turso_assert!(
            !self.counted_as_active_root,
            "blob handle marked after its statement started executing"
        );
        self.is_blob_handle = true;
    }

    pub fn tail_offset(&self) -> usize {
        self.tail_offset
    }

    pub(crate) fn cached_subprograms(&self) -> impl Iterator<Item = &Statement> {
        self.state.subprogram_stmt_cache.values().map(Box::as_ref)
    }

    fn footprint_with_state_bytes(&self, state_bytes: usize) -> usize {
        [
            size_of::<Self>(),
            self.program.prepared.heap_bytes(),
            self.program.direct_plan_heap_bytes(),
            self.generic
                .as_ref()
                .map_or(0, |generic| generic.prepared.heap_bytes()),
            state_bytes,
            self.fast_point_row.capacity(),
            self.fast_rowid_cache
                .as_ref()
                .map_or(0, |cache| cache.heap_bytes()),
        ]
        .into_iter()
        .fold(0, usize::saturating_add)
    }

    /// Bytes held directly by this statement without descending into `state.subprogram_stmt_cache`
    /// (used by [`ProgramState::heap_bytes`] to sum nested subprograms iteratively).
    pub(crate) fn own_footprint_bytes(&self) -> usize {
        self.footprint_with_state_bytes(self.state.own_heap_bytes())
    }

    /// The bytes this statement holds, for a statement cache to charge its memory budget: itself,
    /// its compiled plan and the generic plan kept beside a custom one
    /// ([`vdbe::PreparedProgram::heap_bytes`]), its run's registers, bound parameters, retained
    /// cursors and cached subprograms, and the buffers its point-lookup fast path keeps, each at
    /// its allocated capacity. A compiled plan shared with another statement is counted in full by
    /// each.
    pub fn memory_footprint_bytes(&self) -> usize {
        self.footprint_with_state_bytes(self.state.heap_bytes())
    }

    pub fn get_trigger(&self) -> Option<Arc<Trigger>> {
        self.program.trigger.clone()
    }

    pub fn get_query_mode(&self) -> QueryMode {
        self.query_mode
    }

    pub fn get_program(&self) -> &vdbe::Program {
        &self.program
    }

    pub fn get_pager(&self) -> &Arc<Pager> {
        &self.pager
    }

    pub fn n_change(&self) -> i64 {
        self.state
            .n_change
            .load(crate::sync::atomic::Ordering::SeqCst)
    }

    pub fn set_n_change(&self, n: i64) {
        self.state
            .n_change
            .store(n, crate::sync::atomic::Ordering::SeqCst);
    }

    pub fn n_total_change(&self) -> i64 {
        self.state
            .n_total_change
            .load(crate::sync::atomic::Ordering::SeqCst)
    }

    pub fn set_mv_tx(&mut self, mv_tx: Option<(u64, TransactionMode)>) {
        self.program.connection.set_mv_tx(mv_tx);
    }

    pub fn interrupt(&mut self) {
        self.state.interrupt();
    }

    /// Sets a per-execution timeout override for this statement.
    ///
    /// - `None`: use connection default
    /// - `Some(Some(duration))`: use query-specific timeout
    /// - `Some(None)`: disable timeout for this execution
    pub fn set_query_timeout_override(&mut self, timeout: Option<Option<Duration>>) {
        self.query_timeout_override = timeout;
    }

    pub fn execution_state(&self) -> ProgramExecutionState {
        self.state.execution_state
    }

    /// Statement metrics accumulated across executions of this prepared
    /// statement. Includes subprogram work.
    pub fn metrics(&self) -> vdbe::metrics::StatementMetrics {
        self.state.metrics()
    }

    pub fn reset_metrics(&mut self) {
        self.state.reset_metrics();
    }

    /// Amphora: the rows each counter of this run counted, beside the planner's estimate where
    /// it counts (`vdbe/row_counts.rs`); empty unless the connection asked for row counts when
    /// it prepared the statement. A counter its run never reached counted nothing.
    pub fn row_counts(&self) -> Vec<vdbe::row_counts::RowCount> {
        self.program
            .row_count_sites
            .iter()
            .enumerate()
            .map(|(slot, site)| vdbe::row_counts::RowCount {
                site: site.clone(),
                rows: self.state.row_counts.get(slot).copied().unwrap_or(0),
            })
            .collect()
    }

    pub fn stmt_status(&self, counter: StatementStatusCounter) -> u64 {
        let metrics = self.metrics();
        match counter {
            StatementStatusCounter::FullscanStep => metrics.fullscan_steps,
            StatementStatusCounter::Sort => metrics.sort_operations,
            StatementStatusCounter::VmStep => metrics.insn_executed,
            StatementStatusCounter::Reprepare => metrics.reprepares,
            StatementStatusCounter::RowsRead => metrics.rows_read,
            StatementStatusCounter::RowsWritten => metrics.rows_written,
        }
    }

    pub fn reset_stmt_status(&mut self, counter: StatementStatusCounter) {
        self.state.reset_stmt_status(counter);
    }

    pub fn mv_store(&self) -> impl Deref<Target = Option<Arc<MvStore>>> {
        self.program.connection.mv_store()
    }

    /// Take the pending IO completions from this statement.
    /// Returns None if no IO is pending.
    /// This is used by async state machines that need to yield the completions.
    pub fn take_io_completions(&mut self) -> Option<crate::types::IOCompletions> {
        self.state.io_completions.take()
    }

    /// How long a run may take: the statement's override, else the connection's (`0`: no limit).
    fn query_timeout(&self) -> Option<Duration> {
        match self.query_timeout_override {
            Some(timeout_override) => timeout_override,
            None => match self.program.connection.get_query_timeout_ms() {
                0 => None,
                millis => Some(Duration::from_millis(millis)),
            },
        }
    }

    fn arm_query_timeout_if_needed(&mut self) {
        if !matches!(self.state.execution_state, ProgramExecutionState::Init)
            || self.state.query_deadline.is_some()
        {
            return;
        }
        let Some(timeout) = self.query_timeout() else {
            return;
        };
        self.state.query_deadline = Some(self.pager.io.current_time_monotonic() + timeout);
    }

    #[inline]
    fn release_active_root_if_counted(&mut self) {
        if self.counted_as_active_root {
            // Blob count drops before the root count so a concurrent
            // checkpoint-guard read never sees fewer non-blob statements
            // than are really active (a stale-high read only causes a
            // spurious StatementsInProgress, never a missed one).
            if self.is_blob_handle {
                self.program
                    .connection
                    .n_active_blob_statements
                    .fetch_sub(1, Ordering::SeqCst);
            }
            let previous = self
                .program
                .connection
                .n_active_root_statements
                .fetch_sub(1, Ordering::SeqCst);
            if previous == 1 {
                self.program.connection.clear_interrupt_if_idle();
                // Amphora (PL.8, lane pl8-17): the connection went idle between statements.
                self.program.connection.went_idle();
            }
            self.counted_as_active_root = false;
        }
    }

    /// Every step of a statement passes through here, so the work that only
    /// matters on the first call, the last call, a busy wait or an error is
    /// gated behind cheap flag tests and kept out of line. A row in the middle
    /// of a scan runs only the interpreter call and the result-row bookkeeping.
    fn _step(&mut self, waker: Option<&Waker>) -> Result<StepResult> {
        if self.cost_sample.is_none()
            && self.release_wait.is_none()
            && matches!(self.durable_wait, DurableWaitState::None)
            && self.custom_run.is_none()
            && !self.handed_off
        {
            match self.fast_rowid_state {
                FastRowidState::YieldedRow
                    if !self.state.is_interrupted()
                        && !self.program.connection.is_interrupted() =>
                {
                    self.fast_rowid_state = FastRowidState::Done;
                    self.state.result_row = None;
                    self.state.execution_state = ProgramExecutionState::Done;
                    self.busy = false;
                    self.program
                        .connection
                        .metrics
                        .record_fast_rowid_point(true);
                    self.release_active_root_if_counted();
                    return Ok(StepResult::Done);
                }
                FastRowidState::Inactive | FastRowidState::Reset
                    if self.analyze_refresh.is_none()
                        && matches!(self.state.execution_state, ProgramExecutionState::Init)
                        && matches!(
                            self.program.direct_plan(),
                            Some(crate::translate::direct::DirectPlan::PointSelect(_))
                        )
                        && !self.program.connection.db.cost_fit.is_on() =>
                {
                    if let Some(res) = self.try_step_rowid_point_fast()? {
                        return Ok(res);
                    }
                }
                _ => {}
            }
        }
        let timed = self.cost_sample_begin();
        let result = self.step_inner(waker);
        if let Some(began) = timed {
            self.cost_sample_end(began, &result);
        }
        // Amphora (PL.12): a custom run's running ends with its last step, or its error.
        if self.custom_run.is_some() && matches!(result, Ok(StepResult::Done) | Err(_)) {
            self.close_custom_run();
        }
        // Amphora (PL.13): the run ends, and with it its one hand-off.
        if self.handed_off
            && matches!(
                result,
                Ok(StepResult::Done | StepResult::Interrupt) | Err(_)
            )
        {
            self.handed_off = false;
        }
        result
    }

    /// Amphora (PL.7): at a run's first step, asks the database's fit whether to time it (never,
    /// with its switch off: one atomic load); within a timed run, the step's start, adding the IO
    /// wait the last step handed the caller. Only a read-only statement run as itself (not under
    /// EXPLAIN) is timed: the planner's terms price reads, and a write's own work (records encoded,
    /// pages balanced and written) has no term, so its time would be charged to the read terms.
    #[inline]
    fn cost_sample_begin(&mut self) -> Option<std::time::Instant> {
        if self.cost_sample.is_none()
            && (!matches!(self.state.execution_state, ProgramExecutionState::Init)
                || self.analyze_refresh.is_some()
                || !matches!(self.query_mode, QueryMode::Normal)
                || !self.program.is_readonly()
                || !self.program.connection.db.cost_fit.take())
        {
            return None;
        }
        self.cost_sample_begin_cold()
    }

    #[cold]
    #[inline(never)]
    fn cost_sample_begin_cold(&mut self) -> Option<std::time::Instant> {
        if self.cost_sample.is_none() {
            self.cost_sample = Some(CostSample {
                metrics: self.state.metrics(),
                page_reads: self.pager.page_file_reads(),
                nanos: 0.0,
                steps: 0,
                io_since: None,
            });
        }
        let now = std::time::Instant::now();
        if let Some(sample) = self.cost_sample.as_mut() {
            if let Some(since) = sample.io_since.take() {
                sample.nanos += now.saturating_duration_since(since).as_nanos() as f64;
            }
        }
        Some(now)
    }

    /// Amphora (PL.7): ends a timed step; at the run's end, gives the fit its counted work and
    /// time. A run that fails or is interrupted is dropped: its work is not all counted.
    #[cold]
    #[inline(never)]
    fn cost_sample_end(&mut self, began: std::time::Instant, result: &Result<StepResult>) {
        use crate::translate::optimizer::cost_fit::{Counts, Term};
        let ended = std::time::Instant::now();
        let Some(sample) = self.cost_sample.as_mut() else {
            return;
        };
        sample.nanos += ended.saturating_duration_since(began).as_nanos() as f64;
        sample.steps = sample.steps.saturating_add(1);
        match result {
            Ok(StepResult::IO | StepResult::Yield) => sample.io_since = Some(ended),
            Ok(StepResult::Row | StepResult::Busy | StepResult::Sleep { .. }) => {}
            Ok(StepResult::Done) => {
                let Some(sample) = self.cost_sample.take() else {
                    return;
                };
                let now = self.state.metrics();
                let was = &sample.metrics;
                let mut counts = Counts::default();
                counts.add(
                    Term::Row,
                    now.btree_next
                        .saturating_add(now.btree_prev)
                        .saturating_sub(was.btree_next.saturating_add(was.btree_prev))
                        as f64,
                );
                counts.add(
                    Term::Seek,
                    now.btree_seeks.saturating_sub(was.btree_seeks) as f64,
                );
                counts.add(
                    Term::HashBuild,
                    now.hash_join
                        .build_rows
                        .saturating_sub(was.hash_join.build_rows) as f64,
                );
                counts.add(
                    Term::HashProbe,
                    now.hash_join
                        .probe_calls
                        .saturating_sub(was.hash_join.probe_calls) as f64,
                );
                counts.add(Term::Sort, (now.sort_units - was.sort_units).max(0.0));
                counts.add(
                    Term::PageRead,
                    self.pager
                        .page_file_reads()
                        .saturating_sub(sample.page_reads) as f64,
                );
                let reads = sample.steps.saturating_mul(2) as f64;
                self.program
                    .connection
                    .db
                    .cost_fit
                    .record(&counts, sample.nanos, reads);
            }
            Ok(StepResult::Interrupt) | Err(_) => self.cost_sample = None,
        }
    }

    #[inline]
    fn clear_fast_rowid_registers(&mut self) {
        if !self.fast_rowid_registers_dirty {
            return;
        }
        self.fast_rowid_registers_dirty = false;
        let fast_range = match self.program.direct_plan() {
            Some(crate::translate::direct::DirectPlan::PointSelect(p)) => {
                Some((p.start_reg, p.count))
            }
            Some(crate::translate::direct::DirectPlan::SecondaryPointSelect(p)) => {
                Some((p.start_reg, p.count))
            }
            _ => None,
        };
        if let Some((start_reg, count)) = fast_range {
            if let Some(end) = start_reg.checked_add(count) {
                if let Some(slice) = self.state.registers_mut().get_mut(start_reg..end) {
                    for reg in slice {
                        reg.set_null();
                    }
                    return;
                }
            }
        }
        for reg in self.state.registers_mut().iter_mut() {
            reg.set_null();
        }
    }

    /// Transaction mode under which a fast point lookup may execute without the VDBE, for a
    /// statement whose caller found it has a [`crate::translate::direct::PointSelectPlan`].
    #[inline(always)]
    fn fast_point_tx_mode(&mut self) -> Option<FastPointTxMode> {
        if !matches!(self.query_mode, QueryMode::Normal)
            || self.origin != StatementOrigin::Root
            || self.is_blob_handle
            || self.busy_handler_state.is_some()
            || self.lock_release.is_some()
            || self.exact_search.is_some()
            || self.generic.is_some()
            || self.custom_run.is_some()
            || self.cost_sample.is_some()
            || self.program.reads_parameter_values
        {
            return None;
        }
        let conn = &self.program.connection;
        conn.main_versioned()?;
        if conn.is_closed()
            || conn.is_interrupted()
            || conn.has_progress_handler()
            || self.pager.read_ended()
            || self.pager.holds_write_lock()
            || !self.program.prepare_context.matches_connection(conn)
            || self.statistics_moved()
            || self.state.db_mv_store(conn).is_some()
        {
            return None;
        }
        let tx_mode = match (conn.get_auto_commit(), conn.get_tx_state()) {
            (true, TransactionState::None) => FastPointTxMode::Autocommit,
            (false, TransactionState::None) => {
                if conn.n_active_writes.load(Ordering::Acquire) > 0 {
                    return None;
                }
                FastPointTxMode::ExplicitTxn {
                    needs_begin_read: true,
                }
            }
            (
                false,
                TransactionState::Read
                | TransactionState::Write {
                    schema_did_change: false,
                },
            ) => {
                if conn.n_active_writes.load(Ordering::Acquire) > 0 {
                    return None;
                }
                FastPointTxMode::ExplicitTxn {
                    needs_begin_read: false,
                }
            }
            _ => return None,
        };
        // The VDBE checks its deadline at its run's first instruction, right as it arms it, then
        // once per `MAX_CHECK_INTERVAL` instructions (no progress handler here); a single-key
        // lookup runs each of its instructions at most once, so one no longer than that is checked
        // only as it starts (a zero timeout leaves the run to the VDBE to interrupt). Multi-wave
        // batches (`try_stream_point_batch_fast`) additionally arm and enforce `query_deadline` at
        // every wave boundary alongside `is_interrupted()`.
        if let Some(timeout) = self.query_timeout() {
            let checked_only_at_start = u64::try_from(self.program.insns.len())
                .is_ok_and(|insns| insns <= crate::vdbe::MAX_CHECK_INTERVAL);
            if timeout.is_zero() || !checked_only_at_start {
                return None;
            }
        }
        Some(tx_mode)
    }

    /// The transaction mode and integer key this statement's run looks up without the VDBE
    /// ([`crate::translate::direct::PointSelectPlan`]), or `None` when any condition under which
    /// the fast path answers exactly as the VDBE does fails.
    #[inline]
    fn fast_point_eligibility(&mut self) -> Option<(FastPointTxMode, i64)> {
        use crate::translate::direct::{DirectPlan, IntOperand};

        let key = self
            .program
            .direct_plan()
            .and_then(DirectPlan::as_point_select)?
            .key;
        let tx_mode = self.fast_point_tx_mode()?;
        let key = match key {
            IntOperand::Const(v) => v,
            IntOperand::Param(index) => match self.state.get_parameter_ref(index) {
                Some(Value::Numeric(crate::numeric::Numeric::Integer(v))) => *v,
                _ => return None,
            },
        };
        Some((tx_mode, key))
    }

    /// Counts `runs` fast point lookups (`found` hits) as the VDBE counts them.
    #[inline(always)]
    fn count_fast_point_batch(
        &mut self,
        route: crate::translate::direct::PointLookupRoute,
        runs: usize,
        found: usize,
    ) {
        use crate::translate::direct::PointLookupRoute;
        let runs_u64 = u64::try_from(runs).unwrap_or(u64::MAX);
        let found_u64 = u64::try_from(found).unwrap_or(u64::MAX);
        self.runs_since_planned = self.runs_since_planned.saturating_add(runs_u64);
        self.state.metrics.rows_read = self.state.metrics.rows_read.wrapping_add(found_u64);
        match route {
            PointLookupRoute::Rowid { .. } => {
                self.state.metrics.btree_seeks =
                    self.state.metrics.btree_seeks.wrapping_add(runs_u64);
                self.state.metrics.btree_table_seeks =
                    self.state.metrics.btree_table_seeks.wrapping_add(runs_u64);
            }
            PointLookupRoute::UniqueIntIndex { .. } => {
                self.state.metrics.btree_index_seeks =
                    self.state.metrics.btree_index_seeks.wrapping_add(runs_u64);
                self.state.metrics.btree_table_seeks =
                    self.state.metrics.btree_table_seeks.wrapping_add(found_u64);
                self.state.metrics.btree_seeks = self
                    .state
                    .metrics
                    .btree_seeks
                    .wrapping_add(runs_u64.wrapping_add(found_u64));
            }
        }
    }

    /// Counts a fast point lookup's run as the VDBE's run of the plan counts it: one seek for a
    /// direct rowid lookup (or one index seek plus one deferred table seek on a 2-hop hit), and
    /// one row read when it found one.
    #[inline(always)]
    fn count_fast_point(&mut self, route: crate::translate::direct::PointLookupRoute, found: bool) {
        self.count_fast_point_batch(route, 1, usize::from(found));
    }

    /// Runs this statement's point lookup without the VDBE when the fast path serves it (a
    /// single-table rowid or `UniqueIntBe8` lookup on versioned storage, in autocommit or inside
    /// an explicit/pipelined transaction), handing `visit` each column of the row it finds, in
    /// result order, borrowed from the row: once warm, nothing is allocated.
    ///
    /// - `Ok(None)`: not served here; the statement is untouched, so run it with
    ///   [`Statement::step`].
    /// - `Ok(Some(found))`: the run is complete (`visit` saw the row when `found`), and the
    ///   statement is ready for its next run, its bindings kept.
    /// - `Err`: the read failed (a serialization failure under SERIALIZABLE, for one), the
    ///   connection was interrupted while the read ran ([`LimboError::Interrupt`], whether the
    ///   read found its row or left it to the VDBE), or `visit` refused; the statement is reset
    ///   before its next run, as after a failed step.
    ///
    /// A run the stream serves ends its timeout override ([`Statement::set_query_timeout_override`])
    /// with it, as a reset ends a stepped run's; one it declines keeps it for the step.
    pub fn try_stream_point_fast(
        &mut self,
        visit: impl FnMut(usize, ValueRef<'_>) -> Result<()>,
    ) -> Result<Option<bool>> {
        self.stream_point_fast(None, None, visit)
    }

    /// Runs a single-parameter (`?1`/`$1`) point lookup for `key` without mutating or reading the
    /// statement's parameter array, handing `visit` each result column with zero VDBE execution.
    pub fn try_stream_point_key_fast(
        &mut self,
        key: i64,
        visit: impl FnMut(usize, ValueRef<'_>) -> Result<()>,
    ) -> Result<Option<bool>> {
        self.stream_point_fast(None, Some(key), visit)
    }

    /// [`Statement::try_stream_point_fast`] on `burst`'s pinned snapshot
    /// ([`crate::Connection::begin_read_burst`]), with no pin of its own: `Ok(None)` too when
    /// `burst` is another connection's or the statement was compiled for another schema than the
    /// one `burst` pinned. The answers it streams are the burst's to send only once
    /// [`crate::storage::versioned::switch::ReadBurstGuard::finish`] succeeds and the commit it
    /// returns, if any, is durable.
    pub fn try_stream_point_fast_in_burst(
        &mut self,
        burst: &crate::storage::versioned::switch::ReadBurstGuard<'_>,
        visit: impl FnMut(usize, ValueRef<'_>) -> Result<()>,
    ) -> Result<Option<bool>> {
        self.stream_point_fast(Some(burst), None, visit)
    }

    /// Runs a batch of point lookups for `keys` against a single pinned MVCC snapshot (or the
    /// connection's open explicit transaction snapshot) without the VDBE, invoking
    /// `visit_row(key_idx, col_idx, val)` in strict key and column order for every matching row.
    ///
    /// - `Ok(None)`: not served here; the statement is untouched (fall back per key to
    ///   [`Statement::try_stream_point_fast`] / [`Statement::step`]).
    /// - `Ok(Some(found_count))`: all `keys.len()` lookups completed (`found_count` rows found),
    ///   and the statement is ready for its next run with its bindings kept.
    /// - `Err`: a read failed (e.g., [`LimboError::SerializationFailure`], [`LimboError::Interrupt`])
    ///   or `visit_row` refused; the statement enters `Failed` and must be reset before reuse.
    pub fn try_stream_point_batch_fast<F>(
        &mut self,
        keys: &[i64],
        visit_row: F,
    ) -> Result<Option<usize>>
    where
        F: FnMut(usize, usize, ValueRef<'_>) -> Result<()>,
    {
        self.stream_point_batch_fast(None, keys, visit_row)
    }

    /// Returns whether this compiled statement carries a [`crate::translate::direct::DirectPlan::PointSelect`]
    /// keyed by a single `?1`/`$1` parameter, eligible for [`Self::try_stream_point_batch_fast`] /
    /// [`Self::try_stream_point_batch_fast_in_burst`].
    #[must_use]
    pub fn is_point_select_batch_eligible(&self) -> bool {
        use crate::translate::direct::{DirectPlan, IntOperand};
        matches!(
            self.program.direct_plan(),
            Some(DirectPlan::PointSelect(plan))
                if matches!(plan.key, IntOperand::Param(idx) if idx.get() == 1)
        ) && self.parameters_count() == 1
    }

    /// [`Statement::try_stream_point_batch_fast`] on `burst`'s pinned lock-free snapshot
    /// ([`crate::Connection::begin_read_burst`]), with no snapshot pin, publish lock, or redo
    /// flush of its own: returns `Ok(None)` when `burst` is another connection's, the statement
    /// was compiled for another schema, the connection is not in autocommit, the statement does
    /// not bind a single `?1`/`$1` key parameter, or the target table has active/quiesced escrow
    /// entries. The streamed answers are the burst's to send only once
    /// [`crate::storage::versioned::switch::ReadBurstGuard::finish`] succeeds and the commit it
    /// returns, if any, is durable.
    pub fn try_stream_point_batch_fast_in_burst<F>(
        &mut self,
        burst: &crate::storage::versioned::switch::ReadBurstGuard<'_>,
        keys: &[i64],
        visit_row: F,
    ) -> Result<Option<usize>>
    where
        F: FnMut(usize, usize, ValueRef<'_>) -> Result<()>,
    {
        self.stream_point_batch_fast(Some(burst), keys, visit_row)
    }

    fn stream_point_batch_fast<F>(
        &mut self,
        burst: Option<&crate::storage::versioned::switch::ReadBurstGuard<'_>>,
        keys: &[i64],
        mut visit_row: F,
    ) -> Result<Option<usize>>
    where
        F: FnMut(usize, usize, ValueRef<'_>) -> Result<()>,
    {
        use crate::storage::versioned::switch::{BatchPointOutcome, FastBatchSpec, FastRowidCache};
        use crate::translate::direct::{DirectPlan, IntOperand};

        if !matches!(self.state.execution_state, ProgramExecutionState::Init)
            || !matches!(
                self.fast_rowid_state,
                FastRowidState::Inactive | FastRowidState::Reset
            )
            || !matches!(self.durable_wait, DurableWaitState::None)
            || self.analyze_refresh.is_some()
            || self.counted_as_active_root
        {
            return Ok(None);
        }
        if !matches!(self.program.direct_plan(), Some(DirectPlan::PointSelect(_))) {
            return Ok(None);
        }
        let Some(tx_mode) = self.fast_point_tx_mode() else {
            return Ok(None);
        };
        if burst.is_some() && tx_mode != FastPointTxMode::Autocommit {
            return Ok(None);
        }
        let Some(plan) = self
            .program
            .direct_plan()
            .and_then(DirectPlan::as_point_select)
        else {
            return Ok(None);
        };
        if !matches!(plan.key, IntOperand::Param(idx) if idx.get() == 1)
            || self.parameters_count() != 1
        {
            return Ok(None);
        }
        if burst.is_none() && keys.is_empty() {
            return Ok(Some(0));
        }
        let query_deadline = self
            .query_timeout()
            .and_then(|timeout| self.pager.io.current_time_monotonic().checked_add(timeout));
        let conn = &self.program.connection;
        let Some(switch) = conn.main_versioned() else {
            return Ok(None);
        };
        let route = plan.route;
        let schema_cookie = plan.schema_cookie;
        let (in_txn, needs_begin_read) = match tx_mode {
            FastPointTxMode::Autocommit => (false, false),
            FastPointTxMode::ExplicitTxn { needs_begin_read } => {
                if needs_begin_read && !switch.can_fast_read_in_txn(schema_cookie) {
                    return Ok(None);
                }
                (true, needs_begin_read)
            }
        };
        conn.start_root_statement()?;
        self.counted_as_active_root = true;

        let mut began_pager_read = false;
        if needs_begin_read && !self.pager.holds_read_lock() {
            switch.pager_read_begins();
            if conn.has_non_main_pagers.load(Ordering::Acquire) {
                if let Err(err) = self.pager.begin_read_tx() {
                    self.state.execution_state = ProgramExecutionState::Failed;
                    self.release_active_root_if_counted();
                    return Err(err);
                }
                began_pager_read = true;
            }
        }
        let mut txn_state_committed = false;
        let cache = self
            .fast_rowid_cache
            .get_or_insert_with(FastRowidCache::new_boxed);
        let row_buf = &mut self.fast_point_row;
        let io = &self.pager.io;
        let is_interrupted = || {
            conn.is_interrupted()
                || query_deadline.is_some_and(|deadline| io.current_time_monotonic() >= deadline)
        };
        let spec = FastBatchSpec {
            in_txn,
            is_postgres: plan.is_postgres,
            route,
            schema_cookie,
            keys,
        };
        let read = match burst {
            Some(burst) => switch.read_rowid_point_batch_in_burst(
                burst,
                spec,
                cache,
                row_buf,
                &is_interrupted,
                |key_idx, key, rowid, record_bytes, overrides| {
                    if overrides.is_empty() {
                        plan.visit_row(key, rowid, record_bytes, |col_idx, val| {
                            visit_row(key_idx, col_idx, val)
                        })
                    } else {
                        plan.visit_row_with_escrow(
                            key,
                            rowid,
                            record_bytes,
                            overrides,
                            |col_idx, val| visit_row(key_idx, col_idx, val),
                        )
                    }
                },
            ),
            None => switch.read_rowid_point_batch_fast(
                spec,
                cache,
                row_buf,
                &is_interrupted,
                |_opened_txn| {
                    if needs_begin_read {
                        conn.set_tx_state(TransactionState::Read);
                        txn_state_committed = true;
                    }
                },
                |key_idx, key, rowid, record_bytes, overrides| {
                    if overrides.is_empty() {
                        plan.visit_row(key, rowid, record_bytes, |col_idx, val| {
                            visit_row(key_idx, col_idx, val)
                        })
                    } else {
                        plan.visit_row_with_escrow(
                            key,
                            rowid,
                            record_bytes,
                            overrides,
                            |col_idx, val| visit_row(key_idx, col_idx, val),
                        )
                    }
                },
            ),
        };
        if self.program.connection.is_interrupted() {
            if began_pager_read && !txn_state_committed {
                self.pager.end_read_tx();
            }
            self.state.execution_state = ProgramExecutionState::Failed;
            self.release_active_root_if_counted();
            return Err(LimboError::Interrupt);
        }
        let result = match read {
            Ok(BatchPointOutcome::Served { found }) => {
                self.count_fast_point_batch(route, keys.len(), found);
                self.query_timeout_override = None;
                let runs_u64 = u64::try_from(keys.len()).unwrap_or(u64::MAX);
                let found_u64 = u64::try_from(found).unwrap_or(u64::MAX);
                self.program
                    .connection
                    .metrics
                    .record_fast_rowid_points(runs_u64, found_u64);
                Ok(Some(found))
            }
            Ok(BatchPointOutcome::Fallback) => {
                if began_pager_read && !txn_state_committed {
                    self.pager.end_read_tx();
                }
                Ok(None)
            }
            Err(err) => {
                if began_pager_read && !txn_state_committed {
                    self.pager.end_read_tx();
                }
                self.state.execution_state = ProgramExecutionState::Failed;
                Err(err)
            }
        };
        self.release_active_root_if_counted();
        result
    }

    fn stream_point_fast(
        &mut self,
        burst: Option<&crate::storage::versioned::switch::ReadBurstGuard<'_>>,
        direct_key: Option<i64>,
        mut visit: impl FnMut(usize, ValueRef<'_>) -> Result<()>,
    ) -> Result<Option<bool>> {
        use crate::storage::versioned::switch::{FastPointSpec, FastRowidCache, FastRowidOutcome};

        if !matches!(self.state.execution_state, ProgramExecutionState::Init)
            || !matches!(
                self.fast_rowid_state,
                FastRowidState::Inactive | FastRowidState::Reset
            )
            || !matches!(self.durable_wait, DurableWaitState::None)
            || self.analyze_refresh.is_some()
            || self.counted_as_active_root
        {
            return Ok(None);
        }
        let Some((tx_mode, key)) = (match direct_key {
            Some(key) => {
                use crate::translate::direct::{DirectPlan, IntOperand};
                let ok_param = matches!(
                    self.program.direct_plan(),
                    Some(DirectPlan::PointSelect(plan))
                        if matches!(plan.key, IntOperand::Param(idx) if idx.get() == 1)
                ) && self.parameters_count() == 1;
                if ok_param {
                    self.fast_point_tx_mode().map(|tx_mode| (tx_mode, key))
                } else {
                    None
                }
            }
            None => self.fast_point_eligibility(),
        }) else {
            return Ok(None);
        };
        if burst.is_some() && tx_mode != FastPointTxMode::Autocommit {
            return Ok(None);
        }
        let Some(plan) = self
            .program
            .direct_plan()
            .and_then(crate::translate::direct::DirectPlan::as_point_select)
        else {
            return Ok(None);
        };
        let conn = &self.program.connection;
        let Some(switch) = conn.main_versioned() else {
            return Ok(None);
        };
        let is_postgres = plan.is_postgres;
        let route = plan.route;
        let schema_cookie = plan.schema_cookie;
        let max_col_prefix = plan.max_col_prefix;
        let needs_begin_read = match tx_mode {
            FastPointTxMode::Autocommit => false,
            FastPointTxMode::ExplicitTxn { needs_begin_read } => {
                if needs_begin_read && !switch.can_fast_read_in_txn(schema_cookie) {
                    return Ok(None);
                }
                needs_begin_read
            }
        };
        conn.start_root_statement()?;
        self.counted_as_active_root = true;

        let mut began_pager_read = false;
        if needs_begin_read && !self.pager.holds_read_lock() {
            switch.pager_read_begins();
            if conn.has_non_main_pagers.load(Ordering::Acquire) {
                if let Err(err) = self.pager.begin_read_tx() {
                    self.state.execution_state = ProgramExecutionState::Failed;
                    self.release_active_root_if_counted();
                    return Err(err);
                }
                began_pager_read = true;
            }
        }
        let cache = self
            .fast_rowid_cache
            .get_or_insert_with(FastRowidCache::new_boxed);
        let affine_candidate = if tx_mode == FastPointTxMode::Autocommit {
            if let crate::translate::direct::PointLookupRoute::UniqueIntIndex {
                index_root,
                table_root,
            } = route
            {
                let entry = match self.unique_int_affine {
                    Some(existing) if existing.matches(schema_cookie, index_root, table_root) => {
                        existing
                    }
                    _ => UniqueIntAffineCache::resolve(conn, schema_cookie, index_root, table_root),
                };
                self.unique_int_affine = Some(entry);
                entry
                    .candidate(key)
                    .map(|(col_idx, cand_rowid)| (table_root, col_idx, cand_rowid))
            } else {
                None
            }
        } else {
            None
        };
        // A read retried over a concurrent change hands its bytes again: `visit` sees only the
        // last, once the read is done. Single-column integer/NULL results decode directly into
        // `extracted_scalar` inside the callback without copying the entire row into
        // `self.fast_point_row`.
        let row = &mut self.fast_point_row;
        let mut found_rowid = key;
        let mut extracted_scalar: Option<Option<i64>> = None;
        let mut found_overrides: smallvec::SmallVec<[(u16, i64); 2]> = smallvec::SmallVec::new();
        let mut speculative_hit: Option<Result<FastRowidOutcome>> = None;
        if let Some((table_root, key_col_idx, cand_rowid)) = affine_candidate {
            let direct_route = crate::translate::direct::PointLookupRoute::Rowid { table_root };
            let mut key_matched = false;
            let probe = {
                let mut keep = |rowid: i64, record_bytes: &[u8], overrides: &[(u16, i64)]| {
                    found_rowid = rowid;
                    key_matched = record_col_equals_i64(record_bytes, key_col_idx, overrides, key);
                    if key_matched {
                        if let Some(val_opt) =
                            plan.try_extract_single_int(key, rowid, record_bytes, overrides)
                        {
                            extracted_scalar = Some(val_opt);
                        } else {
                            extracted_scalar = None;
                            row.clear();
                            row.extend_from_slice(record_bytes);
                            found_overrides.clear();
                            found_overrides.extend_from_slice(overrides);
                        }
                    } else {
                        extracted_scalar = None;
                    }
                    Ok(())
                };
                let spec = FastPointSpec {
                    route: direct_route,
                    schema_cookie,
                    key: cand_rowid,
                    is_postgres,
                    max_col_prefix: max_col_prefix
                        .and_then(|m| u32::try_from(key_col_idx).ok().map(|k| m.max(k))),
                };
                match burst {
                    Some(burst) => switch.read_rowid_point_in_burst(burst, spec, cache, &mut keep),
                    None => switch.read_rowid_point_fast(spec, cache, &mut keep),
                }
            };
            match probe {
                Ok(FastRowidOutcome::Found) if key_matched => {
                    speculative_hit = Some(Ok(FastRowidOutcome::Found));
                }
                Err(err) => {
                    speculative_hit = Some(Err(err));
                }
                Ok(_) => {
                    extracted_scalar = None;
                    if let Some(entry) = self.unique_int_affine.as_mut() {
                        entry.note_miss();
                    }
                }
            }
        }
        let (read, opened_txn) = match speculative_hit {
            Some(res) => (res, false),
            None => {
                let mut keep = |rowid: i64, record_bytes: &[u8], overrides: &[(u16, i64)]| {
                    found_rowid = rowid;
                    if let Some(val_opt) =
                        plan.try_extract_single_int(key, rowid, record_bytes, overrides)
                    {
                        extracted_scalar = Some(val_opt);
                    } else {
                        extracted_scalar = None;
                        row.clear();
                        row.extend_from_slice(record_bytes);
                        found_overrides.clear();
                        found_overrides.extend_from_slice(overrides);
                    }
                    Ok(())
                };
                let spec = FastPointSpec {
                    route,
                    schema_cookie,
                    key,
                    is_postgres,
                    max_col_prefix,
                };
                let (res, opened) = match (burst, tx_mode) {
                    (Some(burst), FastPointTxMode::Autocommit) => (
                        switch.read_rowid_point_in_burst(burst, spec, cache, &mut keep),
                        false,
                    ),
                    (None, FastPointTxMode::Autocommit) => {
                        (switch.read_rowid_point_fast(spec, cache, &mut keep), false)
                    }
                    (None, FastPointTxMode::ExplicitTxn { .. }) => {
                        match switch.read_rowid_point_in_txn(spec, cache, &mut keep) {
                            Ok((outcome, opened)) => (Ok(outcome), opened),
                            Err(err) => (Err(err), false),
                        }
                    }
                    (Some(_), FastPointTxMode::ExplicitTxn { .. }) => {
                        (Ok(FastRowidOutcome::Fallback), false)
                    }
                };
                if matches!(res, Ok(FastRowidOutcome::Found))
                    && tx_mode == FastPointTxMode::Autocommit
                {
                    if let Some(entry) = self.unique_int_affine.as_mut() {
                        entry.observe(key, found_rowid);
                    }
                }
                (res, opened)
            }
        };
        // An interrupt taken while this statement was the connection's running root ends the
        // run: going idle below would clear it, and a fallback's step would never see it.
        if self.program.connection.is_interrupted() {
            switch.rollback_opened_after_error(opened_txn, "stream_point_fast_interrupt");
            if began_pager_read {
                self.pager.end_read_tx();
            }
            self.state.execution_state = ProgramExecutionState::Failed;
            self.release_active_root_if_counted();
            return Err(LimboError::Interrupt);
        }
        let visited = match read {
            Ok(FastRowidOutcome::Found) => {
                if needs_begin_read {
                    conn.set_tx_state(TransactionState::Read);
                }
                if let Some(val_opt) = extracted_scalar {
                    let value = val_opt.map_or(ValueRef::Null, |v| {
                        ValueRef::Numeric(crate::numeric::Numeric::Integer(v))
                    });
                    visit(0, value).map(|()| Some(true))
                } else {
                    plan.visit_row_with_escrow(
                        key,
                        found_rowid,
                        &self.fast_point_row,
                        &found_overrides,
                        &mut visit,
                    )
                    .map(|()| Some(true))
                }
            }
            Ok(FastRowidOutcome::NotFound) => {
                if needs_begin_read {
                    conn.set_tx_state(TransactionState::Read);
                }
                Ok(Some(false))
            }
            Ok(FastRowidOutcome::Fallback) => {
                if began_pager_read {
                    self.pager.end_read_tx();
                }
                Ok(None)
            }
            Err(err) => {
                if began_pager_read {
                    self.pager.end_read_tx();
                }
                Err(err)
            }
        };
        match visited {
            Ok(Some(found)) => {
                self.count_fast_point(route, found);
                self.query_timeout_override = None;
                self.program
                    .connection
                    .metrics
                    .record_fast_rowid_point(found);
            }
            Ok(None) => {}
            Err(_) => self.state.execution_state = ProgramExecutionState::Failed,
        }
        self.release_active_root_if_counted();
        visited
    }

    /// Whether this prepared statement has a 0-VDBE single-table direct point-select plan
    /// (`PointSelect` or `SecondaryPointSelect`).
    #[inline]
    pub fn is_direct_point_select(&self) -> bool {
        matches!(
            self.program.direct_plan(),
            Some(
                crate::translate::direct::DirectPlan::PointSelect(_)
                    | crate::translate::direct::DirectPlan::SecondaryPointSelect(_)
            )
        )
    }

    /// Whether this statement is already cleanly reset at `Init` with zero bound parameters,
    /// allowing statement caches to return it directly without calling [`Self::reset`] or
    /// [`Self::clear_bindings`] (`U05`).
    #[inline]
    pub fn is_clean_for_cache_return(&self) -> bool {
        matches!(self.fast_rowid_state, FastRowidState::Reset)
            && matches!(self.state.execution_state, ProgramExecutionState::Init)
            && self.state.pc == 0
            && self.state.result_row.is_none()
            && self.state.parameters.is_empty()
            && !self.busy
            && !self.has_returned_row
            && !self.counted_as_active_root
            && self.query_timeout_override.is_none()
            && matches!(self.query_mode, QueryMode::Normal)
            && matches!(self.durable_wait, DurableWaitState::None)
            && self.custom_run.is_none()
            && self.cost_sample.is_none()
            && self.release_wait.is_none()
            && !self.handed_off
            && self.analyze_refresh.is_none()
            && self.busy_handler_state.is_none()
            && self.state.n_change.load(Ordering::Relaxed) == 0
            && self.state.n_total_change.load(Ordering::Relaxed) == 0
    }

    /// Runs a 0-VDBE single-table direct point select (`PointSelect` or `SecondaryPointSelect`)
    /// with at most one borrowed parameter directly to completion in a single call — bypassing
    /// parameter vector mutation (`bind_at` / `clear_bindings`), the second `step()` `Done`
    /// round-trip, and waker TLS setup, and leaving the statement cleanly in
    /// [`Self::is_clean_for_cache_return`] state. Returns `Ok(None)` without mutating state when
    /// standard VDBE stepping is required.
    #[inline]
    pub fn try_query_direct_point_once<E>(
        &mut self,
        param: Option<&Value>,
        mut each: impl FnMut(&Row) -> std::result::Result<bool, E>,
    ) -> Result<Option<std::result::Result<(), E>>> {
        use crate::translate::direct::{DirectPlan, IntOperand};

        if !(self.cost_sample.is_none()
            && self.release_wait.is_none()
            && matches!(self.durable_wait, DurableWaitState::None)
            && self.custom_run.is_none()
            && !self.handed_off
            && self.analyze_refresh.is_none()
            && self.busy_handler_state.is_none()
            && matches!(self.query_mode, QueryMode::Normal)
            && matches!(
                self.fast_rowid_state,
                FastRowidState::Inactive | FastRowidState::Reset
            )
            && matches!(self.state.execution_state, ProgramExecutionState::Init)
            && self.state.pc == 0
            && self.state.parameters.is_empty()
            && !self.state.is_interrupted()
            && !self.program.connection.is_interrupted()
            && !self.program.connection.db.cost_fit.is_on())
        {
            return Ok(None);
        }
        if param.is_some() && self.parameters_count() == 0 {
            return Ok(None);
        }
        let step_res = match self.program.direct_plan() {
            Some(DirectPlan::PointSelect(plan)) => {
                let key = match plan.key {
                    IntOperand::Const(v) => v,
                    IntOperand::Param(idx) if idx.get() == 1 => match param {
                        Some(Value::Numeric(crate::numeric::Numeric::Integer(v))) => *v,
                        _ => return Ok(None),
                    },
                    IntOperand::Param(_) => return Ok(None),
                };
                self.try_step_rowid_point_inner(Some(key))?
            }
            Some(DirectPlan::SecondaryPointSelect(_)) => {
                self.try_step_secondary_point_inner(Some(param))?
            }
            _ => return Ok(None),
        };
        let Some(res) = step_res else {
            self.release_active_root_if_counted();
            return Ok(None);
        };
        match res {
            StepResult::Row => {
                let cb_res = match self.state.result_row.as_ref() {
                    Some(row) => each(row),
                    None => {
                        self.state.result_row = None;
                        self.fast_rowid_state = FastRowidState::Reset;
                        self.state.execution_state = ProgramExecutionState::Init;
                        self.busy = false;
                        self.has_returned_row = false;
                        self.query_timeout_override = None;
                        self.release_active_root_if_counted();
                        return Ok(Some(Ok(())));
                    }
                };
                let interrupted = matches!(cb_res, Ok(true))
                    && (self.state.is_interrupted() || self.program.connection.is_interrupted());
                self.state.result_row = None;
                self.busy = false;
                self.has_returned_row = false;
                self.query_timeout_override = None;
                if interrupted {
                    self.fast_rowid_state = FastRowidState::Inactive;
                    self.state.execution_state = ProgramExecutionState::Failed;
                    self.release_active_root_if_counted();
                    return Err(LimboError::Interrupt);
                }
                self.fast_rowid_state = FastRowidState::Reset;
                self.state.execution_state = ProgramExecutionState::Init;
                self.program
                    .connection
                    .metrics
                    .record_fast_rowid_point(true);
                self.release_active_root_if_counted();
                Ok(Some(cb_res.map(|_| ())))
            }
            StepResult::Done => {
                self.state.result_row = None;
                self.fast_rowid_state = FastRowidState::Reset;
                self.state.execution_state = ProgramExecutionState::Init;
                self.busy = false;
                self.has_returned_row = false;
                self.query_timeout_override = None;
                self.release_active_root_if_counted();
                Ok(Some(Ok(())))
            }
            StepResult::Interrupt => Err(LimboError::Interrupt),
            StepResult::IO | StepResult::Yield | StepResult::Busy | StepResult::Sleep { .. } => {
                self.release_active_root_if_counted();
                Ok(None)
            }
        }
    }

    #[inline(always)]
    fn try_step_rowid_point_fast(&mut self) -> Result<Option<StepResult>> {
        self.try_step_rowid_point_inner(None)
    }

    #[inline(never)]
    fn try_step_rowid_point_inner(
        &mut self,
        direct_key: Option<i64>,
    ) -> Result<Option<StepResult>> {
        use crate::storage::versioned::switch::{FastPointSpec, FastRowidCache, FastRowidOutcome};

        let Some(tx_mode) = self.fast_point_tx_mode() else {
            return Ok(None);
        };
        let Some(plan) = self
            .program
            .direct_plan()
            .and_then(crate::translate::direct::DirectPlan::as_point_select)
        else {
            return Ok(None);
        };
        let key = match direct_key {
            Some(key) => key,
            None => match plan.key {
                crate::translate::direct::IntOperand::Const(v) => v,
                crate::translate::direct::IntOperand::Param(index) => {
                    match self.state.get_parameter_ref(index) {
                        Some(Value::Numeric(crate::numeric::Numeric::Integer(v))) => *v,
                        _ => return Ok(None),
                    }
                }
            },
        };
        let conn = &self.program.connection;
        let Some(switch) = conn.main_versioned() else {
            return Ok(None);
        };
        let is_postgres = plan.is_postgres;
        let route = plan.route;
        let schema_cookie = plan.schema_cookie;
        let start_reg = plan.start_reg;
        let count = plan.count;
        let max_col_prefix = plan.max_col_prefix;
        let needs_begin_read = match tx_mode {
            FastPointTxMode::Autocommit => false,
            FastPointTxMode::ExplicitTxn { needs_begin_read } => {
                if needs_begin_read && !switch.can_fast_read_in_txn(schema_cookie) {
                    return Ok(None);
                }
                needs_begin_read
            }
        };
        if !self.counted_as_active_root {
            conn.start_root_statement()?;
            self.counted_as_active_root = true;
        }
        #[cold]
        #[inline(never)]
        fn begin_pager_read_cold(
            switch: &crate::storage::versioned::switch::Switch,
            pager: &crate::storage::pager::Pager,
        ) -> Result<()> {
            switch.pager_read_begins();
            pager.begin_read_tx()
        }

        let mut began_pager_read = false;
        if needs_begin_read && !self.pager.holds_read_lock() {
            if conn.has_non_main_pagers.load(Ordering::Acquire) {
                if let Err(err) = begin_pager_read_cold(switch, &self.pager) {
                    self.fast_rowid_state = FastRowidState::Inactive;
                    self.state.execution_state = ProgramExecutionState::Failed;
                    self.busy = false;
                    self.release_active_root_if_counted();
                    return Err(err);
                }
                began_pager_read = true;
            } else {
                switch.pager_read_begins();
            }
        }
        let cache = self
            .fast_rowid_cache
            .get_or_insert_with(FastRowidCache::new_boxed);
        let affine_candidate = if tx_mode == FastPointTxMode::Autocommit {
            if let crate::translate::direct::PointLookupRoute::UniqueIntIndex {
                index_root,
                table_root,
            } = route
            {
                let entry = match self.unique_int_affine {
                    Some(existing) if existing.matches(schema_cookie, index_root, table_root) => {
                        existing
                    }
                    _ => UniqueIntAffineCache::resolve(conn, schema_cookie, index_root, table_root),
                };
                self.unique_int_affine = Some(entry);
                entry
                    .candidate(key)
                    .map(|(col_idx, cand_rowid)| (table_root, col_idx, cand_rowid))
            } else {
                None
            }
        } else {
            None
        };
        // A read retried over a concurrent change, or decoded before it fails, may leave a row
        // partly written in the result registers: marked here, a failed or fallen-back read
        // clears them before the VDBE runs. A miss keeps them, never shown (every result
        // register is written before a row is), so a hit after it reuses their buffers.
        self.fast_rowid_registers_dirty = true;
        let registers = self.state.registers_mut();
        let mut speculative_hit: Option<Result<FastRowidOutcome>> = None;
        if let Some((table_root, key_col_idx, cand_rowid)) = affine_candidate {
            let mut matched = false;
            let direct_route = crate::translate::direct::PointLookupRoute::Rowid { table_root };
            let probe = switch.read_rowid_point_fast(
                FastPointSpec {
                    route: direct_route,
                    schema_cookie,
                    key: cand_rowid,
                    is_postgres,
                    max_col_prefix: max_col_prefix
                        .and_then(|m| u32::try_from(key_col_idx).ok().map(|k| m.max(k))),
                },
                cache,
                |rowid, record_bytes: &[u8], overrides: &[(u16, i64)]| {
                    matched = record_col_equals_i64(record_bytes, key_col_idx, overrides, key);
                    if matched {
                        plan.decode_row_with_escrow(key, rowid, record_bytes, registers, overrides)
                    } else {
                        Ok(())
                    }
                },
            );
            match probe {
                Ok(FastRowidOutcome::Found) if matched => {
                    speculative_hit = Some(Ok(FastRowidOutcome::Found));
                }
                Err(err) => {
                    speculative_hit = Some(Err(err));
                }
                Ok(_) => {
                    if let Some(entry) = self.unique_int_affine.as_mut() {
                        entry.note_miss();
                    }
                }
            }
        }
        let (read, opened_txn) = match speculative_hit {
            Some(res) => (res, false),
            None => {
                let mut found_rowid = key;
                let decode = |rowid, record_bytes: &[u8], overrides: &[(u16, i64)]| {
                    found_rowid = rowid;
                    plan.decode_row_with_escrow(key, rowid, record_bytes, registers, overrides)
                };
                let spec = FastPointSpec {
                    route,
                    schema_cookie,
                    key,
                    is_postgres,
                    max_col_prefix,
                };
                let (res, opened) = match tx_mode {
                    FastPointTxMode::Autocommit => {
                        (switch.read_rowid_point_fast(spec, cache, decode), false)
                    }
                    FastPointTxMode::ExplicitTxn { .. } => {
                        match switch.read_rowid_point_in_txn(spec, cache, decode) {
                            Ok((outcome, opened)) => (Ok(outcome), opened),
                            Err(err) => (Err(err), false),
                        }
                    }
                };
                if matches!(res, Ok(FastRowidOutcome::Found))
                    && tx_mode == FastPointTxMode::Autocommit
                {
                    if let Some(entry) = self.unique_int_affine.as_mut() {
                        entry.observe(key, found_rowid);
                    }
                }
                (res, opened)
            }
        };
        // An interrupt taken during the read ends the run, as it ends the VDBE's: answering the
        // row, or going idle on a miss (which clears it), would drop it.
        if self.program.connection.is_interrupted() {
            switch.rollback_opened_after_error(opened_txn, "try_step_rowid_point_fast_interrupt");
            if began_pager_read {
                self.pager.end_read_tx();
            }
            return Ok(Some(self.interrupt_fast_rowid_run()));
        }
        let outcome = match read {
            Ok(outcome) => outcome,
            Err(err) => {
                if began_pager_read {
                    self.pager.end_read_tx();
                }
                self.fast_rowid_state = FastRowidState::Inactive;
                self.clear_fast_rowid_registers();
                self.state.execution_state = ProgramExecutionState::Failed;
                self.busy = false;
                self.release_active_root_if_counted();
                return Err(err);
            }
        };
        match outcome {
            FastRowidOutcome::Found => {
                if !self.state.set_result_row(start_reg, count) {
                    let rb_res = if opened_txn {
                        switch.finish(true)
                    } else {
                        Ok(())
                    };
                    if began_pager_read {
                        self.pager.end_read_tx();
                    }
                    self.fast_rowid_state = FastRowidState::Inactive;
                    self.clear_fast_rowid_registers();
                    if let Err(err) = rb_res {
                        self.state.execution_state = ProgramExecutionState::Failed;
                        self.busy = false;
                        self.release_active_root_if_counted();
                        return Err(err);
                    }
                    return Ok(None);
                }
                if needs_begin_read {
                    conn.set_tx_state(TransactionState::Read);
                }
                self.count_fast_point(route, true);
                self.fast_rowid_state = FastRowidState::YieldedRow;
                self.busy = true;
                self.has_returned_row = true;
                self.state.execution_state = ProgramExecutionState::Running;
                Ok(Some(StepResult::Row))
            }
            FastRowidOutcome::NotFound => {
                if needs_begin_read {
                    conn.set_tx_state(TransactionState::Read);
                }
                self.count_fast_point(route, false);
                self.fast_rowid_state = FastRowidState::Done;
                self.busy = false;
                self.state.execution_state = ProgramExecutionState::Done;
                let conn = &self.program.connection;
                conn.metrics.record_fast_rowid_point(false);
                self.release_active_root_if_counted();
                Ok(Some(StepResult::Done))
            }
            FastRowidOutcome::Fallback => {
                if began_pager_read {
                    self.pager.end_read_tx();
                }
                self.fast_rowid_state = FastRowidState::Inactive;
                self.clear_fast_rowid_registers();
                Ok(None)
            }
        }
    }

    /// Executes [`crate::translate::direct::DirectPlan::SecondaryPointSelect`] with zero VDBE
    /// instructions on autocommit versioned storage for 0-row misses and unique 1-row hits,
    /// falling back cleanly to VDBE on duplicates, explicit txns, versioned chains, or type
    /// coercions.
    #[inline(never)]
    fn try_step_secondary_point_fast(&mut self) -> Result<Option<StepResult>> {
        self.try_step_secondary_point_inner(None)
    }

    #[inline(never)]
    fn try_step_secondary_point_inner(
        &mut self,
        direct_param: Option<Option<&Value>>,
    ) -> Result<Option<StepResult>> {
        use crate::storage::versioned::switch::{
            FastRowidCache, FastRowidOutcome, FastSecondarySpec, SecondaryKeyRef,
        };
        use crate::translate::direct::{SecondaryKeyKind, SecondaryKeyOperand};

        let Some(tx_mode) = self.fast_point_tx_mode() else {
            return Ok(None);
        };
        if tx_mode != FastPointTxMode::Autocommit {
            return Ok(None);
        }
        let Some(plan) = self
            .program
            .direct_plan()
            .and_then(crate::translate::direct::DirectPlan::as_secondary_point_select)
        else {
            return Ok(None);
        };
        let conn = &self.program.connection;
        let Some(switch) = conn.main_versioned() else {
            return Ok(None);
        };
        let index_root = plan.index_root;
        let table_root = plan.table_root;
        let schema_cookie = plan.schema_cookie;
        let start_reg = plan.start_reg;
        let count = plan.count;
        let max_col_prefix = plan.max_col_prefix;

        enum ResolvedSecKey<'a> {
            Null,
            Key(SecondaryKeyRef<'a>),
        }
        let state = &mut self.state;
        let params = &state.parameters;
        let registers = &mut state.registers;
        let resolved = match (&plan.key, plan.key_kind) {
            (SecondaryKeyOperand::ConstText(s), SecondaryKeyKind::Text) => {
                ResolvedSecKey::Key(SecondaryKeyRef::Text(s.as_ref()))
            }
            (SecondaryKeyOperand::ConstInt(v), SecondaryKeyKind::Int) => {
                ResolvedSecKey::Key(SecondaryKeyRef::Int(*v))
            }
            (SecondaryKeyOperand::Param(idx), kind) => {
                let p = match direct_param {
                    Some(opt) => {
                        if idx.get() == 1 {
                            opt
                        } else {
                            return Ok(None);
                        }
                    }
                    None => idx.get().checked_sub(1).and_then(|i| params.get(i)),
                };
                match p {
                    None | Some(Value::Null) => ResolvedSecKey::Null,
                    Some(Value::Text(t)) if kind == SecondaryKeyKind::Text => {
                        ResolvedSecKey::Key(SecondaryKeyRef::Text(t.as_str()))
                    }
                    Some(Value::Numeric(crate::numeric::Numeric::Integer(v)))
                        if kind == SecondaryKeyKind::Int =>
                    {
                        ResolvedSecKey::Key(SecondaryKeyRef::Int(*v))
                    }
                    _ => return Ok(None),
                }
            }
            _ => return Ok(None),
        };
        if matches!(resolved, ResolvedSecKey::Null) {
            self.runs_since_planned = self.runs_since_planned.saturating_add(1);
            self.fast_rowid_state = FastRowidState::Done;
            self.busy = false;
            self.state.execution_state = ProgramExecutionState::Done;
            conn.metrics.record_fast_rowid_point(false);
            self.release_active_root_if_counted();
            return Ok(Some(StepResult::Done));
        }
        let ResolvedSecKey::Key(key_ref) = resolved else {
            return Ok(None);
        };
        if !self.counted_as_active_root {
            conn.start_root_statement()?;
            self.counted_as_active_root = true;
        }
        let cache = self
            .fast_rowid_cache
            .get_or_insert_with(FastRowidCache::new_boxed);
        let read = switch.read_secondary_point_fast(
            FastSecondarySpec {
                index_root,
                table_root,
                schema_cookie,
                max_col_prefix,
            },
            key_ref,
            cache,
            |rowid, record_bytes| plan.decode_row(rowid, record_bytes, registers),
        );
        if self.program.connection.is_interrupted() {
            return Ok(Some(self.interrupt_fast_rowid_run()));
        }
        let outcome = match read {
            Ok(outcome) => outcome,
            Err(err) => {
                self.fast_rowid_state = FastRowidState::Inactive;
                self.clear_fast_rowid_registers();
                self.state.execution_state = ProgramExecutionState::Failed;
                self.busy = false;
                self.release_active_root_if_counted();
                return Err(err);
            }
        };
        match outcome {
            FastRowidOutcome::Found => {
                self.fast_rowid_registers_dirty = true;
                if !self.state.set_result_row(start_reg, count) {
                    self.fast_rowid_state = FastRowidState::Inactive;
                    self.clear_fast_rowid_registers();
                    return Ok(None);
                }
                self.count_fast_point(
                    crate::translate::direct::PointLookupRoute::UniqueIntIndex {
                        index_root,
                        table_root,
                    },
                    true,
                );
                self.fast_rowid_state = FastRowidState::YieldedRow;
                self.busy = true;
                self.has_returned_row = true;
                self.state.execution_state = ProgramExecutionState::Running;
                Ok(Some(StepResult::Row))
            }
            FastRowidOutcome::NotFound => {
                self.count_fast_point(
                    crate::translate::direct::PointLookupRoute::UniqueIntIndex {
                        index_root,
                        table_root,
                    },
                    false,
                );
                self.fast_rowid_state = FastRowidState::Done;
                self.busy = false;
                self.state.execution_state = ProgramExecutionState::Done;
                let conn = &self.program.connection;
                conn.metrics.record_fast_rowid_point(false);
                self.release_active_root_if_counted();
                Ok(Some(StepResult::Done))
            }
            FastRowidOutcome::Fallback => {
                self.fast_rowid_state = FastRowidState::Inactive;
                self.clear_fast_rowid_registers();
                Ok(None)
            }
        }
    }

    /// Executes a planner-IR [`crate::translate::direct::DirectPlan`] DML write
    /// (`CommutativeDeltaUpdate`, `PointUpdate`, `PointDelete`, `PointInsert`) directly on the
    /// versioned storage with zero VDBE instructions, returning `Ok(None)` to fall back cleanly to
    /// VDBE whenever any precondition does not hold (`docs/design/engine.md §16.8`).
    #[inline(never)]
    fn try_step_direct_write_fast(&mut self, waker: Option<&Waker>) -> Result<Option<StepResult>> {
        use crate::storage::versioned::switch::{
            DirectSkipGuard, DirectWriteOpts, DirectWriteOutcome, FastRowidCache,
        };
        use crate::translate::direct::{
            resolve_int_operand, DeltaClassification, DirectPlan, PointLookupRoute,
        };

        let Some(plan) = self.program.direct_plan() else {
            return Ok(None);
        };
        let route_table_root = |route| match route {
            PointLookupRoute::Rowid { table_root }
            | PointLookupRoute::UniqueIntIndex { table_root, .. } => table_root,
        };
        let (schema_cookie, table_root) = match plan {
            DirectPlan::PointSelect(_) | DirectPlan::SecondaryPointSelect(_) => return Ok(None),
            DirectPlan::CommutativeDeltaUpdate(p) => (p.schema_cookie, route_table_root(p.route)),
            DirectPlan::PointUpdate(p) => (p.schema_cookie, route_table_root(p.route)),
            DirectPlan::PointDelete(p) => (p.schema_cookie, route_table_root(p.route)),
            DirectPlan::PointInsert(p) => (p.schema_cookie, p.table_root),
        };
        if !matches!(self.query_mode, QueryMode::Normal)
            || self.origin != StatementOrigin::Root
            || self.is_blob_handle
            || self.busy_handler_state.is_some()
            || self.lock_release.is_some()
            || self.exact_search.is_some()
            || self.generic.is_some()
            || self.custom_run.is_some()
            || self.cost_sample.is_some()
            || self.program.reads_parameter_values
            || self.program.writes_pager_header
            || self.program.reads_pager_directly
        {
            return Ok(None);
        }
        let conn = &self.program.connection;
        let Some(switch) = conn.main_versioned() else {
            return Ok(None);
        };
        let skip_state = conn.db.skipping.state();
        if (skip_state.has_active() && conn.db.skipping.column_of(table_root).is_some())
            || conn.is_closed()
            || conn.is_interrupted()
            || conn.is_readonly(crate::MAIN_DB_ID)
            || conn.has_progress_handler()
            || conn.get_count_changes()
            || conn.row_counters()
            || conn.n_active_writes.load(Ordering::Acquire) > 0
            || self.pager.read_ended()
            || self.pager.holds_write_lock()
            || !self.program.prepare_context.matches_connection(conn)
            || self.statistics_moved()
            || self.state.db_mv_store(conn).is_some()
        {
            return Ok(None);
        }
        let (in_txn, needs_begin_read) = match (conn.get_auto_commit(), conn.get_tx_state()) {
            (true, TransactionState::None) => (false, false),
            (false, TransactionState::None) => {
                if !switch.can_fast_read_in_txn(schema_cookie) {
                    return Ok(None);
                }
                (true, true)
            }
            (
                false,
                TransactionState::Read
                | TransactionState::Write {
                    schema_did_change: false,
                },
            ) => (true, false),
            _ => return Ok(None),
        };
        if let Some(timeout) = self.query_timeout() {
            let checked_only_at_start = u64::try_from(self.program.insns.len())
                .is_ok_and(|insns| insns <= crate::vdbe::MAX_CHECK_INTERVAL);
            if timeout.is_zero() || !checked_only_at_start {
                return Ok(None);
            }
        }

        // Pre-validate key / delta operands before opening a root statement or pager read tx.
        enum PreparedDirectOp {
            Delta {
                key: i64,
                delta: crate::storage::versioned::escrow_bamboo::EscrowDelta,
            },
            Update {
                key: i64,
            },
            Delete {
                key: i64,
            },
            Insert,
        }
        let prepared_op = match plan {
            DirectPlan::PointSelect(_) | DirectPlan::SecondaryPointSelect(_) => return Ok(None),
            DirectPlan::CommutativeDeltaUpdate(delta_plan) => {
                match delta_plan.classify(|idx| self.state.get_parameter_ref(idx)) {
                    DeltaClassification::Classified { key, delta } => {
                        PreparedDirectOp::Delta { key, delta }
                    }
                    DeltaClassification::Fallback => return Ok(None),
                    DeltaClassification::Error(err) => {
                        *self.state.n_change.get_mut() = 0;
                        *self.state.n_total_change.get_mut() = 0;
                        if matches!(
                            err,
                            LimboError::Constraint(_)
                                | LimboError::ForeignKeyConstraint(_)
                                | LimboError::Raise(..)
                        ) || (matches!(err, LimboError::Postgres { .. })
                            && self.program.change_cnt_on)
                        {
                            conn.set_changes(0);
                        }
                        self.state.execution_state = ProgramExecutionState::Failed;
                        self.busy = false;
                        return Err(err);
                    }
                }
            }
            DirectPlan::PointUpdate(upd_plan) => {
                let Some(key) =
                    resolve_int_operand(upd_plan.key, &|idx| self.state.get_parameter_ref(idx))
                else {
                    return Ok(None);
                };
                PreparedDirectOp::Update { key }
            }
            DirectPlan::PointDelete(del_plan) => {
                let Some(key) =
                    resolve_int_operand(del_plan.key, &|idx| self.state.get_parameter_ref(idx))
                else {
                    return Ok(None);
                };
                PreparedDirectOp::Delete { key }
            }
            DirectPlan::PointInsert(_) => PreparedDirectOp::Insert,
        };

        if !self.counted_as_active_root {
            conn.start_root_statement()?;
            self.counted_as_active_root = true;
        }
        #[cold]
        #[inline(never)]
        fn begin_direct_write_pager_read_cold(
            switch: &crate::storage::versioned::switch::Switch,
            pager: &crate::storage::pager::Pager,
        ) -> Result<()> {
            switch.pager_read_begins();
            pager.begin_read_tx()
        }

        let mut began_pager_read = false;
        if needs_begin_read && !self.pager.holds_read_lock() {
            if conn.has_non_main_pagers.load(Ordering::Acquire) {
                if let Err(err) = begin_direct_write_pager_read_cold(switch, &self.pager) {
                    self.fast_rowid_state = FastRowidState::Inactive;
                    self.state.execution_state = ProgramExecutionState::Failed;
                    self.busy = false;
                    self.release_active_root_if_counted();
                    return Err(err);
                }
                began_pager_read = true;
            } else {
                switch.pager_read_begins();
            }
        }

        let async_durable = waker.is_some();
        let fp_digits = conn.fp_digits();
        let skip_guard = DirectSkipGuard::new(&conn.db.skipping, skip_state.installs(), table_root);
        let opts = DirectWriteOpts {
            in_txn,
            async_durable,
            fp_digits,
            skip_guard,
        };
        let state_ref = &self.state;
        let exec_res = match (plan, prepared_op) {
            (
                DirectPlan::CommutativeDeltaUpdate(delta_plan),
                PreparedDirectOp::Delta { key, delta },
            ) => switch.execute_direct_delta_update(
                delta_plan.as_ref(),
                key,
                delta,
                opts,
                self.fast_rowid_cache
                    .get_or_insert_with(FastRowidCache::new_boxed),
            ),
            (DirectPlan::PointUpdate(upd_plan), PreparedDirectOp::Update { key }) => switch
                .execute_direct_point_update(
                    upd_plan,
                    key,
                    |idx| state_ref.get_parameter_ref(idx),
                    opts,
                    self.fast_rowid_cache
                        .get_or_insert_with(FastRowidCache::new_boxed),
                ),
            (DirectPlan::PointDelete(del_plan), PreparedDirectOp::Delete { key }) => switch
                .execute_direct_point_delete(
                    del_plan,
                    key,
                    opts,
                    self.fast_rowid_cache
                        .get_or_insert_with(FastRowidCache::new_boxed),
                ),
            (DirectPlan::PointInsert(ins_plan), PreparedDirectOp::Insert) => switch
                .execute_direct_point_insert(
                    ins_plan,
                    |idx| state_ref.get_parameter_ref(idx),
                    opts,
                    &self.pager,
                    self.fast_rowid_cache
                        .get_or_insert_with(FastRowidCache::new_boxed),
                ),
            _ => Ok(DirectWriteOutcome::Fallback),
        };

        match exec_res {
            Ok(DirectWriteOutcome::Done {
                changes,
                last_insert_rowid,
                pending_durable_fence,
            }) => {
                if in_txn {
                    conn.set_tx_state(TransactionState::Write {
                        schema_did_change: false,
                    });
                }
                self.runs_since_planned = self.runs_since_planned.saturating_add(1);
                *self.state.n_change.get_mut() = changes;
                *self.state.n_total_change.get_mut() = changes;
                if let Some(rowid) = last_insert_rowid {
                    conn.update_last_rowid(rowid);
                }
                if self.program.change_cnt_on {
                    conn.set_changes(changes);
                    conn.add_total_changes(changes);
                }
                self.query_timeout_override = None;
                if let Some(commit_fence) = pending_durable_fence {
                    return self.finish_direct_write_durable_wait_cold(commit_fence, waker);
                }
                if let Some(target) = self.program.write_target.as_ref() {
                    target.fold(changes);
                }
                conn.metrics.record_statement(&self.state.metrics);
                self.fast_rowid_state = FastRowidState::Done;
                self.busy = false;
                self.state.execution_state = ProgramExecutionState::Done;
                self.release_active_root_if_counted();
                Ok(Some(StepResult::Done))
            }
            Ok(DirectWriteOutcome::Fallback) => {
                self.finish_direct_write_fallback_cold(began_pager_read)
            }
            Err(err) => {
                skip_guard.mark_stale_if_installed();
                self.finish_direct_write_error_cold(err, in_txn, began_pager_read, needs_begin_read)
            }
        }
    }

    #[cold]
    #[inline(never)]
    fn finish_direct_write_durable_wait_cold(
        &mut self,
        commit_fence: crate::storage::versioned::switch::DurableFence,
        waker: Option<&Waker>,
    ) -> Result<Option<StepResult>> {
        // The fence came from the connection's main versioned switch, which a running statement
        // keeps attached; its absence is refused rather than acknowledging an undurable commit.
        let Some(switch) = self.program.connection.versioned.as_ref().cloned() else {
            self.fast_rowid_state = FastRowidState::Inactive;
            self.state.execution_state = ProgramExecutionState::Failed;
            self.busy = false;
            self.release_active_root_if_counted();
            return Err(LimboError::InternalError(
                "versioned storage: a direct write's durable fence outlived its connection's switch"
                    .into(),
            ));
        };
        self.state.execution_state = ProgramExecutionState::Done;
        self.durable_wait = DurableWaitState::Pending {
            switch,
            commit_fence,
            registered: None,
        };
        self.poll_durable_wait(waker).map(Some)
    }

    #[cold]
    #[inline(never)]
    fn finish_direct_write_fallback_cold(
        &mut self,
        began_pager_read: bool,
    ) -> Result<Option<StepResult>> {
        *self.state.n_change.get_mut() = 0;
        *self.state.n_total_change.get_mut() = 0;
        if began_pager_read {
            self.pager.end_read_tx();
        }
        if self.program.connection.is_interrupted() {
            return Ok(Some(self.interrupt_fast_rowid_run()));
        }
        Ok(None)
    }

    #[cold]
    #[inline(never)]
    fn finish_direct_write_error_cold(
        &mut self,
        err: LimboError,
        in_txn: bool,
        began_pager_read: bool,
        needs_begin_read: bool,
    ) -> Result<Option<StepResult>> {
        let conn = &self.program.connection;
        *self.state.n_change.get_mut() = 0;
        *self.state.n_total_change.get_mut() = 0;
        match err {
            LimboError::WriteWriteConflict
            | LimboError::SchemaConflict
            | LimboError::SerializationFailure => {
                conn.rollback_current_txn_state(&self.pager, true);
                conn.set_changes(0);
            }
            LimboError::RowTaken(_) => {
                if !in_txn {
                    conn.rollback_current_txn_state(&self.pager, true);
                } else if began_pager_read || needs_begin_read {
                    conn.set_tx_state(TransactionState::Read);
                }
                conn.set_changes(0);
            }
            LimboError::Constraint(_)
            | LimboError::ForeignKeyConstraint(_)
            | LimboError::Raise(..) => {
                if !in_txn {
                    if began_pager_read {
                        self.pager.end_read_tx();
                    }
                } else if began_pager_read || needs_begin_read {
                    conn.set_tx_state(TransactionState::Read);
                }
                conn.set_changes(0);
            }
            LimboError::Postgres { .. } => {
                if !in_txn {
                    if began_pager_read {
                        self.pager.end_read_tx();
                    }
                } else if began_pager_read || needs_begin_read {
                    conn.set_tx_state(TransactionState::Read);
                }
                if self.program.change_cnt_on {
                    conn.set_changes(0);
                }
            }
            _ => {
                if !in_txn {
                    if began_pager_read {
                        self.pager.end_read_tx();
                    }
                } else if began_pager_read || needs_begin_read {
                    conn.set_tx_state(TransactionState::Read);
                }
            }
        }
        self.fast_rowid_state = FastRowidState::Inactive;
        self.state.execution_state = ProgramExecutionState::Failed;
        self.busy = false;
        self.release_active_root_if_counted();
        Err(err)
    }

    /// Ends a fast point lookup's run on an interrupt as the VDBE ends its run on one: no row
    /// shown, the statement interrupted until its reset, and the interrupt ended with the run.
    #[cold]
    fn interrupt_fast_rowid_run(&mut self) -> StepResult {
        self.fast_rowid_state = FastRowidState::Interrupted;
        self.state.result_row = None;
        self.clear_fast_rowid_registers();
        self.state.execution_state = ProgramExecutionState::Interrupted;
        self.busy = false;
        self.release_active_root_if_counted();
        StepResult::Interrupt
    }

    #[inline(never)]
    fn step_inner(&mut self, waker: Option<&Waker>) -> Result<StepResult> {
        self.release_wait = None;
        if !matches!(self.durable_wait, DurableWaitState::None) {
            return self.poll_durable_wait(waker);
        }
        match self.fast_rowid_state {
            FastRowidState::YieldedRow
                if self.state.is_interrupted() || self.program.connection.is_interrupted() =>
            {
                return Ok(self.interrupt_fast_rowid_run());
            }
            FastRowidState::YieldedRow => {
                self.fast_rowid_state = FastRowidState::Done;
                self.state.result_row = None;
                self.state.execution_state = ProgramExecutionState::Done;
                self.busy = false;
                let conn = &self.program.connection;
                conn.metrics.record_fast_rowid_point(true);
                self.release_active_root_if_counted();
                return Ok(StepResult::Done);
            }
            FastRowidState::Done => {
                return Ok(StepResult::Done);
            }
            FastRowidState::Interrupted => {
                return Ok(StepResult::Interrupt);
            }
            FastRowidState::Inactive | FastRowidState::Reset => {}
        }
        // ANALYZE already ran to Done; only its stats refresh is outstanding.
        // Checked first: the root-statement count was released at Done, so
        // `prepare_step` must not re-register this statement as a root.
        if self.analyze_refresh.is_some() {
            return self.drive_analyze_refresh(waker);
        }
        if matches!(self.state.execution_state, ProgramExecutionState::Init) {
            match self.program.direct_plan() {
                Some(crate::translate::direct::DirectPlan::PointSelect(_)) => {
                    if let Some(res) = self.try_step_rowid_point_fast()? {
                        return Ok(res);
                    }
                }
                Some(crate::translate::direct::DirectPlan::SecondaryPointSelect(_)) => {
                    if let Some(res) = self.try_step_secondary_point_fast()? {
                        return Ok(res);
                    }
                }
                Some(crate::translate::direct::DirectPlan::CommutativeDeltaUpdate(_)) => {
                    if self.origin == StatementOrigin::Root
                        && matches!(self.query_mode, QueryMode::Normal)
                        && !self.program.connection.is_closed()
                        && !self
                            .program
                            .prepare_context
                            .matches_connection(&self.program.connection)
                        && self
                            .program
                            .connection
                            .main_versioned()
                            .is_some_and(|s| s.has_active_escrow())
                    {
                        self.reprepare()?;
                    }
                    if let Some(res) = self.try_step_direct_write_fast(waker)? {
                        return Ok(res);
                    }
                }
                Some(
                    crate::translate::direct::DirectPlan::PointUpdate(_)
                    | crate::translate::direct::DirectPlan::PointDelete(_)
                    | crate::translate::direct::DirectPlan::PointInsert(_),
                ) => {
                    if let Some(res) = self.try_step_direct_write_fast(waker)? {
                        return Ok(res);
                    }
                }
                None => {}
            }
            if self.fast_rowid_registers_dirty {
                self.clear_fast_rowid_registers();
            }
        }
        self.fast_rowid_state = FastRowidState::Inactive;
        // Amphora (lane constants-22): the releases so far, read before the step tries its locks,
        // so a release after a failed try is seen when it waits ([`LockRelease::wait`]); this
        // step's own releases counted apart (lane perf-A5).
        let own = self.lock_release.as_ref().map(|release| {
            let own = release.own_releases();
            self.release_seen = release.generation();
            own
        });
        // Amphora (PL.13): a run handed to a second prepare starts again here, once.
        let res = loop {
            if matches!(self.state.execution_state, ProgramExecutionState::Init)
                || !self.counted_as_active_root
                || self.busy_handler_state.is_some()
            {
                if let Some(result) = self.prepare_step(waker)? {
                    return Ok(result);
                }
            }
            match self.query_mode {
                QueryMode::Normal => {
                    match self
                        .program
                        .normal_step(&mut self.state, &self.pager, waker)
                    {
                        ProgramStep::Row => {
                            self.busy = true;
                            self.has_returned_row = true;
                            self.state.handoff_open = false;
                            return Ok(StepResult::Row);
                        }
                        ProgramStep::Done if self.state.handoff_asked => self.hand_off()?,
                        step => break step.into(),
                    }
                }
                _ => {
                    break self
                        .program
                        .step(&mut self.state, &self.pager, self.query_mode, waker)
                }
            }
        };
        self.finish_step(res, waker, own)
    }

    /// Amphora (PL.13, the in-run hand-off; `docs/design/planner.md`, "Decision (lane pl13)"): an
    /// adaptive join's build counted its inner table past the estimate's band and corrected the
    /// table's count, and the run, read-only with no row returned, stopped for it. The run starts
    /// again on a plan made now on the counted rows, as a schema change mid-run restarts one
    /// (`finish_step`): its implicit transaction ended, the statement prepared again. Nothing was
    /// written and nothing returned, so the new run's rows are the run's only rows.
    #[inline(never)]
    fn hand_off(&mut self) -> Result<()> {
        self.handed_off = true;
        self.program.connection.count_adaptive_handoff();
        tracing::debug!(
            "adaptive join's build past its estimate: the run starts again on a new plan"
        );
        if let Err(err) = self
            .rollback_autocommit_txn()
            .and_then(|()| self.reprepare())
        {
            self.release_active_root_if_counted();
            return Err(err);
        }
        Ok(())
    }

    /// Advance the post-ANALYZE stats refresh. Returns `IO`/`Yield` while the
    /// `sqlite_stat1` scan waits and `Done` once it finished or gave up; the
    /// refresh is best-effort, so its errors are logged, not surfaced.
    fn drive_analyze_refresh(&mut self, waker: Option<&Waker>) -> Result<StepResult> {
        let Some(refresh) = self.analyze_refresh.as_mut() else {
            return Ok(StepResult::Done);
        };
        match refresh_analyze_stats_nonblock(&self.program.connection, refresh) {
            Ok(crate::IOResult::IO(io)) => {
                self.busy = true;
                io.set_waker(waker);
                if io.is_explicit_yield() {
                    return Ok(StepResult::Yield);
                }
                // Park the completion where `take_io_completions` finds it,
                // like an instruction waiting on I/O would.
                self.state.io_completions = Some(io);
                return Ok(StepResult::IO);
            }
            Ok(crate::IOResult::Done(())) => {}
            Err(err) => {
                tracing::warn!("Failed to refresh analyze stats after ANALYZE: {err}");
            }
        }
        // Amphora (docs/design/planner.md, decision 20; AC-PL.2.3): the connection's statements
        // plan again at their next run, on the statistics ANALYZE kept, as SQLite's ANALYZE ends
        // with OP_Expire.
        // Amphora (PL.9): the tables ANALYZE counted again start their changes from zero.
        {
            let conn = &self.program.connection;
            let schema = conn.schema.read();
            conn.db
                .row_changes
                .analyzed(schema.analyze_stats.tables.keys());
        }
        self.program.connection.bump_prepare_context_generation();
        self.analyze_refresh = None;
        self.busy = false;
        Ok(StepResult::Done)
    }

    /// First-call and busy-wait work of [`Self::_step`]. Returns the result to
    /// hand back to the caller when the statement must not run yet.
    #[inline(never)]
    fn prepare_step(&mut self, waker: Option<&Waker>) -> Result<Option<StepResult>> {
        if !self.counted_as_active_root && matches!(self.origin, StatementOrigin::Root) {
            self.program.connection.start_root_statement()?;
            self.counted_as_active_root = true;
            // After the root count, so the checkpoint guard's subtraction
            // can only read stale-high (see release_active_root_if_counted).
            if self.is_blob_handle {
                self.program
                    .connection
                    .n_active_blob_statements
                    .fetch_add(1, Ordering::SeqCst);
            }
        }
        if matches!(self.state.execution_state, ProgramExecutionState::Init)
            && self.origin != StatementOrigin::InternalHelper
        {
            if self.state.db_mv_store(&self.program.connection).is_some() {
                // MVCC checkpoints can publish internal schema roots without changing
                // SQLite's schema cookie, so refresh before deciding whether to reprepare.
                self.program.connection.maybe_update_schema();
            }
            // Amphora (PL.8, lane pl8-17): the exact plan first, so a stale one is planned again.
            if self.origin == StatementOrigin::Root {
                if let Err(err) = self.take_exact_plan() {
                    self.release_active_root_if_counted();
                    return Err(err);
                }
            }
            let escrow_invalidates_leaf_batch = self.program.leaf_batch_plan.is_some()
                && self
                    .program
                    .connection
                    .main_versioned()
                    .is_some_and(|s| self.program.touches_escrowed_tree(s));
            if !self
                .program
                .prepare_context
                .matches_connection(&self.program.connection)
                || self.statistics_moved()
                || escrow_invalidates_leaf_batch
            {
                if let Err(err) = self.reprepare() {
                    self.release_active_root_if_counted();
                    return Err(err);
                }
            }
            self.runs_since_planned = self.runs_since_planned.saturating_add(1);
            if self.origin == StatementOrigin::Root {
                if let Err(err) = self.choose_plan() {
                    self.release_active_root_if_counted();
                    return Err(err);
                }
            }
            // Amphora (PL.13): a read-only root run, not handed off yet, may be started again
            // until it returns a row.
            self.state.handoff_open = self.origin == StatementOrigin::Root
                && matches!(self.query_mode, QueryMode::Normal)
                && !self.handed_off
                && self.program.is_readonly()
                && self.program.connection.adaptive_handoff();
        }

        self.arm_query_timeout_if_needed();

        // If we're waiting for a busy handler timeout, check if we can proceed
        if let Some(busy_state) = self.busy_handler_state.as_ref() {
            let now = self.pager.io.current_time_monotonic();
            if now < busy_state.timeout() {
                // The timeout has not been reached yet: ask the caller to wait
                // out the remaining delay before stepping again.
                if let Some(waker) = waker {
                    waker.wake_by_ref();
                }
                return Ok(Some(StepResult::Sleep {
                    duration: busy_state.get_delay(now),
                }));
            }
        }
        Ok(None)
    }

    /// Finalizes bookkeeping once a statement has reached `StepResult::Done` (and any pending
    /// versioned `F_FULLFSYNC` durability wait has succeeded).
    fn complete_statement_done(&mut self, waker: Option<&Waker>) -> Result<StepResult> {
        let connection = &self.program.connection;
        self.state
            .with_metrics(|metrics| connection.metrics.record_statement(metrics));
        self.busy = false;
        self.busy_handler_state = None;
        self.state.query_deadline = None;
        // Amphora (PL.9): an INSERT or DELETE adds its rows to its table's count, one add.
        if let Some(target) = self.program.write_target.as_ref() {
            target.fold(*self.state.n_change.get_mut());
        }
        // After ANALYZE completes, refresh in-memory stats so planners can use them.
        if self.program.refreshes_analyze_stats {
            // The stats refresh runs a SELECT on this same connection. At
            // this point ANALYZE is already Done, so it must not count as a
            // sibling root statement for that internal SELECT.
            self.release_active_root_if_counted();
            self.analyze_refresh = Some(RefreshAnalyzeStatsState::Start);
            return self.drive_analyze_refresh(waker);
        }
        self.release_active_root_if_counted();
        Ok(StepResult::Done)
    }

    /// Drives an already-committed versioned transaction through its built-in group-commit
    /// `F_FULLFSYNC` barrier before returning `StepResult::Done`. Async callers (`Some(waker)`)
    /// register once per flush epoch and receive `StepResult::IO`; synchronous callers park cleanly
    /// on `Database::wait_durable`. Any flush failure is surfaced as `Err` instead of `Done`.
    fn poll_durable_wait(&mut self, waker: Option<&Waker>) -> Result<StepResult> {
        let DurableWaitState::Pending {
            switch,
            commit_fence,
            registered,
        } = &mut self.durable_wait
        else {
            return Ok(StepResult::Done);
        };
        let target_fence = *commit_fence;
        if let Some(waker) = waker {
            if switch.storage().durable_fence() < target_fence {
                if let Err(err) = switch.storage().durable_wait_error_for(target_fence) {
                    return self.fail_durable_wait(err);
                }
                let cur_epoch = switch.storage().durable_flush_epoch();
                let current = registered
                    .as_ref()
                    .is_some_and(|(epoch, w)| *epoch == cur_epoch && w.will_wake(waker));
                if current {
                    self.busy = true;
                    return Ok(StepResult::IO);
                }
                match switch
                    .storage()
                    .register_durable_waker_fence(target_fence, waker)
                {
                    Ok(true) => {}
                    Ok(false) => {
                        *registered = Some((cur_epoch, waker.clone()));
                        self.busy = true;
                        return Ok(StepResult::IO);
                    }
                    Err(err) => return self.fail_durable_wait(err),
                }
            }
        }
        // Durable now, or a synchronous caller parks until it is.
        let settled = switch.settle_durable_fence(target_fence);
        self.durable_wait = DurableWaitState::None;
        match settled {
            Ok(()) => self.complete_statement_done(waker),
            Err(err) => self.fail_durable_wait(err),
        }
    }

    /// Ends a durable wait whose flush failed: the statement fails with the flush's error.
    fn fail_durable_wait(&mut self, err: LimboError) -> Result<StepResult> {
        self.durable_wait = DurableWaitState::None;
        self.state.execution_state = ProgramExecutionState::Failed;
        self.busy = false;
        self.busy_handler_state = None;
        self.state.query_deadline = None;
        self.release_active_root_if_counted();
        Err(err)
    }

    /// Everything [`Self::_step`] does after the interpreter returned something
    /// other than a row: schema retries, completion, busy handling and errors.
    #[inline(never)]
    fn finish_step(
        &mut self,
        mut res: std::result::Result<StepResult, Box<LimboError>>,
        waker: Option<&Waker>,
        own: Option<OwnReleases>,
    ) -> Result<StepResult> {
        const MAX_SCHEMA_RETRY: usize = 50;
        for attempt in 0..MAX_SCHEMA_RETRY {
            // Only reprepare if we still need to update schema
            if !matches!(&res, Err(err) if matches!(**err, LimboError::SchemaUpdated)) {
                break;
            }
            // In a write transaction, reprepare may not help (e.g. cross-process
            // schema change where the in-memory schema hasn't been refreshed from
            // disk). Allow a few retries for the in-process case where reprepare
            // *can* resolve the issue, but bail early to avoid burning 50 attempts.
            if attempt >= 2
                && !self.program.connection.get_auto_commit()
                && matches!(
                    self.program.connection.get_tx_state(),
                    TransactionState::Write { .. } | TransactionState::PendingUpgrade { .. }
                )
            {
                break;
            }
            tracing::debug!("reprepare: attempt={}", attempt);
            if let Err(err) = self
                .rollback_autocommit_txn()
                .and_then(|()| self.reprepare())
            {
                self.release_active_root_if_counted();
                return Err(err);
            }
            res = self
                .program
                .step(&mut self.state, &self.pager, self.query_mode, waker);
        }

        // Amphora (T-T1.3.1): a step that committed and then failed has no `Done` to wait behind,
        // so its commit is made durable before the error returns.
        if res.is_err() {
            if let Some((switch, commit_fence)) = self.state.pending_durable.take() {
                if let Err(durable_err) = switch.settle_durable_fence(commit_fence) {
                    if let Err(step_err) = &res {
                        tracing::error!(
                            target: "amphora.versioned",
                            event = "failed_step_commit_not_durable",
                            %step_err,
                            "a step that committed before failing could not make its commit durable"
                        );
                    }
                    res = Err(Box::new(durable_err));
                }
            }
        }

        // Aggregate metrics when statement completes
        if matches!(res, Ok(StepResult::Done)) {
            if let Some((switch, commit_fence)) = self.state.pending_durable.take() {
                self.state.auto_txn_cleanup = vdbe::TxnCleanup::None;
                self.durable_wait = DurableWaitState::Pending {
                    switch,
                    commit_fence,
                    registered: None,
                };
                return self.poll_durable_wait(waker);
            }
            return self.complete_statement_done(waker);
        } else {
            self.busy = true;
        }

        // Handle busy result by invoking the busy handler
        if matches!(res, Ok(StepResult::Busy)) {
            let now = self.pager.io.current_time_monotonic();
            let handler = self.program.connection.get_busy_handler();

            // Initialize or get existing busy handler state
            let busy_state = self
                .busy_handler_state
                .get_or_insert_with(|| BusyHandlerState::new(now));

            // Amphora (lane constants-22): under a busy timeout, with a waker to wake and a log
            // whose every holder is in this process, the step waits for a lock's release, the
            // timeout its deadline only: the waker is woken by the release, not now.
            let release = match (&*handler, waker) {
                (BusyHandler::Timeout(max), Some(waker))
                    if self.program.connection.busy_wake() == BusyWake::Release =>
                {
                    if self.lock_release.is_none() {
                        self.lock_release =
                            self.pager.wal.as_ref().and_then(|wal| wal.lock_release());
                    }
                    self.lock_release
                        .as_ref()
                        .map(|release| (*max, release, waker))
                }
                _ => None,
            };
            if let Some((max, release, waker)) = release {
                if let Some(left) = busy_state.until_released(max, now) {
                    // Registered: sleep until the release (or the deadline). A release came
                    // since the step read the count: step again now.
                    let own = own.unwrap_or_else(|| release.own_releases());
                    self.release_wait = release.subscribe(self.release_seen, &own, waker);
                    let duration = if self.release_wait.is_some() {
                        left
                    } else {
                        Duration::ZERO
                    };
                    res = Ok(StepResult::Sleep { duration });
                }
                // else: past the deadline, res stays as Busy
            } else if busy_state.invoke(&handler, now) {
                // Handler says retry: ask the caller to wait out the backoff
                // delay before stepping again.
                if let Some(waker) = waker {
                    waker.wake_by_ref();
                }
                res = Ok(StepResult::Sleep {
                    duration: busy_state.get_delay(now),
                });
                #[cfg(shuttle)]
                crate::thread::spin_loop();
            }
            // else: Handler says stop, res stays as Busy
        }

        if matches!(res, Ok(StepResult::Row)) {
            self.has_returned_row = true;
        }

        if self.counted_as_active_root
            && (matches!(res, Ok(StepResult::Done | StepResult::Interrupt)) || res.is_err())
        {
            self.release_active_root_if_counted();
        }

        // If the bytecode aborted between SequenceBeginInnerTx and
        // SequenceCommitInnerTx, the connection's mv_tx is still pointing
        // at the orphan inner; subsequent statements (e.g. reparse_schema
        // SELECTs from _step's own reprepare path) would inherit it and
        // deadlock in commit_txn's WaitForDependencies. Roll back and
        // restore the outer eagerly here — reset_internal alone is not
        // enough because callers do not always reset on error before
        // running another statement.
        if res.is_err() {
            self.cleanup_orphaned_seq_inner_tx();
        }

        // The interpreter chain carries a boxed error to keep per-row returns
        // register-sized; unbox once at the public boundary.
        res.map_err(|err| {
            let err = *err;
            if let Some(switch) = self.program.connection.main_versioned() {
                switch.map_dropped_tree_error(err)
            } else {
                err
            }
        })
    }

    #[inline]
    pub fn step(&mut self) -> Result<StepResult> {
        self._step(None)
    }

    #[inline]
    pub fn step_with_waker(&mut self, waker: &Waker) -> Result<StepResult> {
        self._step(Some(waker))
    }

    /// Amphora (lane constants-22): how this statement waits when it finds the database busy
    /// ([`Connection::set_busy_wake`]).
    pub fn busy_wake(&self) -> BusyWake {
        self.program.connection.busy_wake()
    }

    /// Fast step for trigger/FK subprograms: skips reprepare checks, timeout
    /// arming, busy handler, metrics recording, and schema retry.
    /// The parent statement handles all of those concerns.
    #[inline]
    pub fn step_subprogram(&mut self) -> Result<StepResult> {
        self.fast_rowid_state = FastRowidState::Inactive;
        self.program
            .step(&mut self.state, &self.pager, self.query_mode, None)
            .map_err(|err| *err)
    }

    pub(crate) fn fk_immediate_violations(&self) -> isize {
        self.state.get_fk_immediate_violations_during_stmt()
    }

    /// A subprogram's state, for the statement that runs it.
    pub(crate) const fn subprogram_state(&mut self) -> &mut crate::vdbe::ProgramState {
        &mut self.state
    }

    pub(crate) const fn set_program_depth(&mut self, depth: usize) {
        self.state.program_depth = depth;
    }

    pub(crate) fn set_fk_immediate_violations(&self, violations: isize) {
        self.state
            .set_fk_immediate_violations_during_stmt(violations);
    }

    /// What the constraint this subprogram failed on does to the statement that runs it.
    pub(crate) const fn constraint_action(&self) -> amphora_engine_parser::ast::ResolveType {
        self.state.constraint_action
    }

    pub(crate) fn abort_subprogram(&mut self, err: Option<&LimboError>) -> Result<()> {
        let result = self.program.abort(&self.pager, err, &mut self.state, false);
        self.state.execution_state = vdbe::ProgramExecutionState::Failed;
        result
    }

    pub fn run_ignore_rows(&mut self) -> Result<()> {
        loop {
            match self.step()? {
                vdbe::StepResult::Done => return Ok(()),
                vdbe::StepResult::IO | vdbe::StepResult::Yield | vdbe::StepResult::Sleep { .. } => {
                    self.pager.io.step()?
                }
                vdbe::StepResult::Row => continue,
                vdbe::StepResult::Interrupt => return Err(LimboError::Interrupt),
                vdbe::StepResult::Busy => return Err(LimboError::Busy),
            }
        }
    }

    pub fn run_collect_rows(&mut self) -> Result<Vec<Vec<Value>>> {
        let mut values = Vec::new();
        loop {
            match self.step()? {
                vdbe::StepResult::Done => return Ok(values),
                vdbe::StepResult::IO | vdbe::StepResult::Yield | vdbe::StepResult::Sleep { .. } => {
                    self.pager.io.step()?
                }
                vdbe::StepResult::Row => {
                    values.push(self.row().unwrap().get_values().cloned().collect());
                    continue;
                }
                vdbe::StepResult::Interrupt => return Err(LimboError::Interrupt),
                vdbe::StepResult::Busy => return Err(LimboError::Busy),
            }
        }
    }

    /// Blocks execution, advances IO, and runs to completion of the statement
    pub fn run_with_row_callback(
        &mut self,
        mut func: impl FnMut(&Row) -> Result<()>,
    ) -> Result<()> {
        loop {
            match self.step()? {
                vdbe::StepResult::Done => break,
                vdbe::StepResult::IO | vdbe::StepResult::Yield | vdbe::StepResult::Sleep { .. } => {
                    self.pager.io.step()?
                }
                vdbe::StepResult::Row => {
                    func(self.row().expect("row should be present"))?;
                }
                vdbe::StepResult::Interrupt => return Err(LimboError::Interrupt),
                vdbe::StepResult::Busy => return Err(LimboError::Busy),
            }
        }
        Ok(())
    }

    /// Non-blocking counterpart of [`Self::run_ignore_rows`]: drives the
    /// statement to completion, ignoring rows, but instead of pumping IO
    /// synchronously it yields the pending completion to the caller. Re-invoke
    /// after the yielded completion finishes; the program resumes at the same
    /// pc. Rows are discarded.
    ///
    /// Used by engine-internal callers that must stay non-blocking (MVCC
    /// bootstrap/recovery) so they don't call `io.step()` on backends that have
    /// no synchronous IO pump (e.g. WASM).
    pub fn run_ignore_rows_nonblock(&mut self) -> crate::types::IOResultOr<()> {
        loop {
            match self.step()? {
                vdbe::StepResult::Done => return Ok(crate::IOResult::Done(())),
                vdbe::StepResult::Row => continue,
                vdbe::StepResult::IO | vdbe::StepResult::Yield | vdbe::StepResult::Sleep { .. } => {
                    let io = self.take_io_completions().unwrap_or_else(|| {
                        crate::types::IOCompletions(crate::io::Completion::new_yield())
                    });
                    return Ok(crate::IOResult::IO(io));
                }
                vdbe::StepResult::Interrupt => return Err(LimboError::Interrupt.into()),
                vdbe::StepResult::Busy => return Err(LimboError::Busy.into()),
            }
        }
    }

    /// Non-blocking counterpart of [`Self::run_with_row_callback`]: drives the
    /// statement to completion, invoking `func` once per emitted row, but
    /// yields the pending completion to the caller instead of pumping IO
    /// synchronously.
    ///
    /// Re-entrancy: on an IO yield the program is paused mid-opcode (never
    /// between emitting a row and this loop observing it), so on re-invocation
    /// stepping resumes without replaying the last row — every row's `func`
    /// runs exactly once. Because the runner restarts from the top on each
    /// re-entry, `func` must append to caller-owned state that persists across
    /// yields (e.g. a field in the driving state machine), not to a local.
    pub fn run_with_row_callback_nonblock(
        &mut self,
        mut func: impl FnMut(&Row) -> Result<()>,
    ) -> crate::types::IOResultOr<()> {
        loop {
            match self.step()? {
                vdbe::StepResult::Done => return Ok(crate::IOResult::Done(())),
                vdbe::StepResult::Row => {
                    func(self.row().expect("row should be present"))?;
                }
                vdbe::StepResult::IO | vdbe::StepResult::Yield | vdbe::StepResult::Sleep { .. } => {
                    let io = self.take_io_completions().unwrap_or_else(|| {
                        crate::types::IOCompletions(crate::io::Completion::new_yield())
                    });
                    return Ok(crate::IOResult::IO(io));
                }
                vdbe::StepResult::Interrupt => return Err(LimboError::Interrupt.into()),
                vdbe::StepResult::Busy => return Err(LimboError::Busy.into()),
            }
        }
    }

    /// Blocks execution, advances IO, and stops at any StepResult except IO
    /// You can optionally pass a handler to run after IO is advanced
    pub fn run_one_step_blocking(
        &mut self,
        mut pre_io_func: impl FnMut() -> Result<()>,
        mut post_io_func: impl FnMut() -> Result<()>,
    ) -> Result<Option<&Row>> {
        let result = loop {
            match self.step()? {
                vdbe::StepResult::Done => break None,
                vdbe::StepResult::IO | vdbe::StepResult::Yield | vdbe::StepResult::Sleep { .. } => {
                    pre_io_func()?;
                    self.pager.io.step()?;
                    post_io_func()?;
                }
                vdbe::StepResult::Row => break Some(self.row().expect("row should be present")),
                vdbe::StepResult::Interrupt => return Err(LimboError::Interrupt),
                vdbe::StepResult::Busy => return Err(LimboError::Busy),
            }
        };
        Ok(result)
    }

    fn rollback_autocommit_txn(&mut self) -> Result<()> {
        let conn = self.program.connection.clone();
        let main_pager = conn.pager.load().clone();

        // SchemaUpdated bypasses the normal abort rollback path, so in
        // autocommit mode we must unwind any implicit transaction state here
        // before reparsing. This must clear both pager locks and MVCC tx ids;
        // otherwise the retried statement can stack a fresh snapshot on top of
        // leaked transaction state from the failed attempt.
        let attached_leaked = conn.with_all_attached_pagers_with_index(|pagers| {
            pagers
                .iter()
                .any(|(_, pager)| pager.holds_write_lock() || pager.holds_read_lock())
        });
        let has_implicit_txn_state = conn.get_tx_state() != TransactionState::None
            || conn.get_mv_tx().is_some()
            || conn.next_attached_mv_tx().is_some()
            || attached_leaked
            || self.state.auto_txn_cleanup != vdbe::TxnCleanup::None;
        if conn.get_auto_commit() && has_implicit_txn_state {
            if conn
                .main_versioned()
                .is_some_and(|switch| switch.is_speculative())
            {
                conn.end_autocommit_txn_state_preserving_speculative(&main_pager);
            } else {
                conn.rollback_current_txn_state(&main_pager, true);
            }
            self.state.auto_txn_cleanup = vdbe::TxnCleanup::None;
        }

        // End transactions on attached database pagers so they get a fresh view
        // of the database. Without this, the pager would still see the old page 1
        // with the stale schema cookie, causing an infinite SchemaUpdated loop.
        // SchemaUpdated can occur at different points in the Transaction opcode,
        // so the attached pager may or may not hold locks at this point.
        let attached_db_ids: BitSet = self
            .program
            .prepared
            .write_databases
            .iter()
            .chain(self.program.prepared.read_databases.iter())
            .filter(|&id| id != crate::MAIN_DB_ID)
            .try_collect()?;
        for db_id in &attached_db_ids {
            // Reprepare must not roll back an explicit transaction. SQLite allows
            // reprepare inside a transaction, and uncommitted writes in temp or
            // attached databases remain visible after the statement is retried.
            if db_id == crate::TEMP_DB_ID || !conn.get_auto_commit() {
                continue;
            }
            // Discard any connection-local schema changes for this attached DB
            // so the re-translate reads the committed schema.
            conn.database_schemas().write().remove(&db_id);
            let pager = conn.get_pager_from_database_index(&db_id)?;
            if pager.holds_read_lock() {
                pager.rollback_attached();
            }
        }
        Ok(())
    }

    /// Amphora (PL.9, decision (lane pl9)): a table the plan counted has gained or lost more rows than
    /// its statistics' own error since, so a plan made now could differ. Atomic loads only.
    #[inline(always)]
    fn statistics_moved(&self) -> bool {
        self.program
            .planned_tables
            .iter()
            .any(|table| table.moved())
            || self
                .program
                .planned_filters
                .iter()
                .any(|filter| filter.moved())
            || self
                .program
                .planned_subqueries
                .iter()
                .any(|subquery| subquery.moved())
    }

    #[instrument(skip_all, level = Level::DEBUG)]
    fn reprepare(&mut self) -> Result<()> {
        tracing::trace!("repreparing statement");
        let conn = self.program.connection.clone();
        if conn.get_auto_commit() && !conn.schema_reparse_in_progress() {
            conn.maybe_reparse_schema()?;
        }
        // Amphora (lane g7s2-18, `AC-NS.2.1`): a header the statement's read saw may be a schema
        // change's whose commit has yet to publish its schema to the database's; it does before
        // it lets go of the header, so the shared schema is the header's once that is waited out.
        if let Some(switch) = conn.main_versioned() {
            if !switch.is_speculative() {
                drop(switch.storage().hold_schema());
            }
        }

        // Refresh from shared schema only when shared is newer; this preserves a
        // connection-local schema that is ahead of shared. An MVCC checkpoint can
        // publish new btree roots without bumping the schema cookie, so
        // same-version reprepare still refreshes it.
        conn.refresh_schema_from_shared_for_reprepare();
        // Amphora (PL.8): a statement that ran r times since it was planned is expected to run r
        // times more: Gott's Copernican estimate, the median of what remains of a run of unknown
        // length seen at a random point in it (Nature 363, 1993).
        // Amphora (PL.8, lane pl8-16): and it weighs the join orders its last generic plan chose
        // (`generic` while a custom plan runs), so a plan made again on the same facts keeps them.
        let carried_join_orders = match conn.carried_join_orders() {
            crate::CarriedJoinOrders::WithinMargin => self
                .generic
                .as_ref()
                .unwrap_or(&self.program)
                .join_orders
                .clone(),
            crate::CarriedJoinOrders::Off => None,
        };
        let fast_search = self.origin == StatementOrigin::Root
            && conn.background_search() != crate::BackgroundSearch::Off;
        let expected_runs = Some(self.runs_since_planned.max(1));
        let new_program = self.plan_again(&PrepareOptions {
            expected_runs,
            carried_join_orders,
            fast_search,
            ..PrepareOptions::default()
        })?;
        self.install_program(new_program)?;
        // Amphora (PL.8, lane pl8-17): the exact search of a fast plan made again is sized by the
        // runs this one served, as the plan made in full would be.
        self.hand_off_exact_search();
        self.runs_since_planned = 0;
        self.state.metrics.reprepares = self.state.metrics.reprepares.saturating_add(1);
        // Amphora (PL.12): the plan made now is the generic one, on the schema and statistics as
        // they now are; the custom runs measured before are of the old ones, and start again.
        self.generic = None;
        self.plan_choice = PlanChoice::default();
        self.custom_run = None;
        Ok(())
    }

    /// The statement's SQL parsed and planned again with `prepare_options`: the generic plan
    /// without values, a custom one with a run's (PL.12).
    fn plan_again(&self, prepare_options: &PrepareOptions) -> Result<vdbe::Program> {
        let source = match self.program.bridged_ast.as_ref() {
            Some(bridged) => crate::translate::pg_bridge::PlanSource::Bridged(bridged),
            None => crate::translate::pg_bridge::PlanSource::Sql(&self.program.sql),
        };
        plan_sql(
            &self.program.connection,
            self.pager.clone(),
            source,
            self.query_mode,
            self.origin,
            prepare_options,
        )
    }

    /// Makes `program` the one the statement runs, its state sized for it, its bound parameters
    /// and its per-run timeout kept.
    fn install_program(&mut self, program: vdbe::Program) -> Result<()> {
        // Save parameters before they are reset
        let parameters = std::mem::take(&mut self.state.parameters);
        let query_timeout_override = self.query_timeout_override;
        let (max_registers, cursor_count) = match self.query_mode {
            QueryMode::Normal => (program.max_registers, program.cursor_ref.len()),
            QueryMode::Explain => (EXPLAIN_COLUMNS.len(), 0),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Text,
            } => (EXPLAIN_QUERY_PLAN_COLUMNS.len(), 0),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Json,
            } => (EXPLAIN_QUERY_PLAN_JSON_COLUMNS.len(), 0),
        };
        // Repreparing a root statement must not make it disappear from
        // `n_active_root_statements` while it is still logically in progress.
        self.reset_internal(
            Some(max_registers),
            Some(cursor_count),
            self.counted_as_active_root,
        )?;
        self.program = program;
        self.fast_rowid_state = FastRowidState::Inactive;
        self.fast_rowid_registers_dirty = false;
        self.fast_rowid_cache = None;
        // Load the parameters back into the state
        self.state.parameters = parameters;
        self.query_timeout_override = query_timeout_override;
        Ok(())
    }

    /// Amphora (PL.12, `plan_cache.rs`): as a run starts, the plan it takes. A statement whose
    /// generic plan no estimate read a parameter's value for keeps it: a plan made with values
    /// would be the same plan. So does a run with no value bound. Otherwise the connection's
    /// [crate::PlanCacheMode] decides, and under `Auto` the custom runs' measured costs
    /// ([PlanChoice::next]); an EXPLAIN takes the plan its values give, as it runs nothing to
    /// measure. A custom plan is made with the run's values and runs in place of the generic one,
    /// which is kept beside it.
    fn choose_plan(&mut self) -> Result<()> {
        // A run re-entered before it left its start (a busy wait) keeps the plan it was given.
        if self.custom_run.is_some() {
            return Ok(());
        }
        let generic = self.generic.as_ref().unwrap_or(&self.program);
        let generic_cost = match generic.plan_cost {
            Some(cost) if generic.reads_parameter_values => cost,
            _ => return Ok(()),
        };
        let bound = self
            .state
            .parameters
            .iter()
            .any(|value| !matches!(value, Value::Null));
        let measured = self.query_mode == QueryMode::Normal;
        let kind = match (bound, self.program.connection.plan_cache_mode()) {
            (false, _) | (true, PlanCacheMode::ForceGeneric) => PlanKind::Generic,
            (true, PlanCacheMode::ForceCustom) => PlanKind::Custom,
            (true, PlanCacheMode::Auto) if measured => self.plan_choice.next(generic_cost),
            (true, PlanCacheMode::Auto) => PlanKind::Custom,
        };
        if kind == PlanKind::Generic {
            if let Some(generic) = self.generic.take() {
                self.install_program(generic)?;
            }
            return Ok(());
        }
        let started = self.pager.io.current_time_monotonic();
        let values = crate::sync::Arc::new(PlanValues::bound(self.state.parameters.clone()));
        let custom = self.plan_again(&PrepareOptions {
            plan_values: Some(values),
            ..PrepareOptions::default()
        })?;
        let planned_at = self.pager.io.current_time_monotonic();
        let cost = custom.plan_cost;
        if self.generic.is_none() {
            self.generic = Some(self.program.clone());
        }
        self.install_program(custom)?;
        self.state.metrics.custom_plans = self.state.metrics.custom_plans.saturating_add(1);
        self.custom_run = match cost {
            Some(cost) if measured => Some(OpenCustomRun {
                cost,
                planning: planned_at.duration_since(started),
                planned_at,
            }),
            _ => None,
        };
        Ok(())
    }

    /// Amphora (PL.12): the custom run under way has ended (its last row, an error, or a reset
    /// part way): its running is measured to now and recorded.
    #[cold]
    #[inline(never)]
    fn close_custom_run(&mut self) {
        let Some(run) = self.custom_run.take() else {
            return;
        };
        let now = self.pager.io.current_time_monotonic();
        self.plan_choice.record(CustomRun {
            cost: run.cost,
            planning: run.planning,
            running: now.duration_since(run.planned_at),
        });
    }

    pub fn num_columns(&self) -> usize {
        match self.query_mode {
            QueryMode::Normal => self.program.result_columns.len(),
            QueryMode::Explain => EXPLAIN_COLUMNS.len(),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Text,
            } => EXPLAIN_QUERY_PLAN_COLUMNS.len(),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Json,
            } => EXPLAIN_QUERY_PLAN_JSON_COLUMNS.len(),
        }
    }

    pub fn get_column_name(&self, idx: usize) -> Cow<'_, str> {
        if self.query_mode == QueryMode::Explain {
            return Cow::Owned(EXPLAIN_COLUMNS.get(idx).expect("No column").to_string());
        }
        if let QueryMode::ExplainQueryPlan { format } = self.query_mode {
            let columns: &[&str] = match format {
                EqpFormat::Text => &EXPLAIN_QUERY_PLAN_COLUMNS,
                EqpFormat::Json => &EXPLAIN_QUERY_PLAN_JSON_COLUMNS,
            };
            return Cow::Owned(columns.get(idx).expect("No column").to_string());
        }
        match self.query_mode {
            QueryMode::Normal => {
                let column = &self.program.result_columns.get(idx).expect("No column");

                // 1. Explicit alias (AS clause) or SELECT * expansion always wins.
                if let Some(alias) = &column.alias {
                    return Cow::Borrowed(alias);
                }

                let full = self.program.connection.get_full_column_names();
                let short = self.program.connection.get_short_column_names();

                // 2. For column references, apply full/short column name logic.
                match &column.expr {
                    amphora_engine_parser::ast::Expr::Column {
                        table,
                        column: col_idx,
                        ..
                    } => {
                        if full {
                            // full_column_names=ON: use REAL_TABLE_NAME.COLUMN
                            if let Some((_, table_ref)) = self
                                .program
                                .table_references
                                .find_table_by_internal_id(*table)
                            {
                                let col_name = table_ref
                                    .get_column_at(*col_idx)
                                    .and_then(|c| c.name.as_deref())
                                    .unwrap_or("?");
                                return Cow::Owned(format!(
                                    "{}.{}",
                                    table_ref.get_name(),
                                    col_name
                                ));
                            }
                        }
                        if short || full {
                            // short_column_names=ON: use just COLUMN
                            if let Some(name) = column.name(&self.program.table_references) {
                                return Cow::Borrowed(name);
                            }
                        }
                        // Both OFF: use original expression text
                        if let Some(name) = &column.implicit_column_name {
                            Cow::Borrowed(name.as_str())
                        } else {
                            let tables = [&self.program.table_references];
                            let ctx = PlanContext(&tables);
                            Cow::Owned(column.expr.displayer(&ctx).to_string())
                        }
                    }
                    _ => {
                        // Non-column-ref: use implicit_column_name or displayer
                        match column.name(&self.program.table_references) {
                            Some(name) => Cow::Borrowed(name),
                            None => {
                                let tables = [&self.program.table_references];
                                let ctx = PlanContext(&tables);
                                Cow::Owned(column.expr.displayer(&ctx).to_string())
                            }
                        }
                    }
                }
            }
            QueryMode::Explain => Cow::Borrowed(EXPLAIN_COLUMNS.get(idx).copied().unwrap_or("")),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Text,
            } => Cow::Borrowed(EXPLAIN_QUERY_PLAN_COLUMNS.get(idx).copied().unwrap_or("")),
            QueryMode::ExplainQueryPlan {
                format: EqpFormat::Json,
            } => Cow::Borrowed(
                EXPLAIN_QUERY_PLAN_JSON_COLUMNS
                    .get(idx)
                    .copied()
                    .unwrap_or(""),
            ),
        }
    }

    pub fn get_column_table_name(&self, idx: usize) -> Option<Cow<'_, str>> {
        if matches!(
            self.query_mode,
            QueryMode::Explain | QueryMode::ExplainQueryPlan { .. }
        ) {
            return None;
        }
        let column = &self.program.result_columns.get(idx).expect("No column");
        match &column.expr {
            amphora_engine_parser::ast::Expr::Column { table, .. } => self
                .program
                .table_references
                .find_table_by_internal_id(*table)
                .map(|(_, table_ref)| Cow::Borrowed(table_ref.get_name())),
            _ => None,
        }
    }

    /// Returns the declared type of a result column.
    ///
    /// This behaves similarly to SQLite's `sqlite3_column_decltype()`:
    /// If the Nth column of the returned result set of a SELECT is a table column
    /// (not an expression or subquery) then the declared type of the table column
    /// is returned. If the Nth column of the result set is an expression or subquery,
    /// then None is returned. The returned string is always UTF-8 encoded.
    ///
    /// See: <https://sqlite.org/c3ref/column_decltype.html>
    pub fn get_column_decltype(&self, idx: usize) -> Option<String> {
        if self.query_mode == QueryMode::Explain {
            return Some(
                EXPLAIN_COLUMNS_TYPE
                    .get(idx)
                    .expect("No column")
                    .to_string(),
            );
        }
        if let QueryMode::ExplainQueryPlan { format } = self.query_mode {
            let column_types: &[&str] = match format {
                EqpFormat::Text => &EXPLAIN_QUERY_PLAN_COLUMNS_TYPE,
                EqpFormat::Json => &EXPLAIN_QUERY_PLAN_JSON_COLUMNS_TYPE,
            };
            return Some(column_types.get(idx).expect("No column").to_string());
        }
        let column = &self.program.result_columns.get(idx).expect("No column");
        match &column.expr {
            amphora_engine_parser::ast::Expr::Column {
                table,
                column: column_idx,
                ..
            } => {
                let (_, table_ref) = self
                    .program
                    .table_references
                    .find_table_by_internal_id(*table)?;
                let table_column = table_ref.get_column_at(*column_idx)?;
                let ty_str = &table_column.ty_str;
                if ty_str.is_empty() {
                    None
                } else {
                    Some(ty_str.clone())
                }
            }
            _ => None,
        }
    }

    /// Returns rich type information for a result column.
    ///
    /// This is Turso's single entry point for "what is the type of this
    /// column?" — covering both **direct table-column references** (where the
    /// schema carries declared name, array depth, custom-type kind, and the
    /// resolved primitive) and **computed expressions** (where the SQLite-
    /// style affinity machinery infers a primitive type from the expression
    /// shape). One call, one shape, regardless of which path applies.
    ///
    /// ### Return value
    ///
    /// - `Err(_)` when this connection does not have the experimental
    ///   custom-types feature enabled. This API is the public surface of the
    ///   custom-types system; callers must opt in by enabling
    ///   `--experimental-custom-types` (or `DatabaseOpts::with_custom_types`)
    ///   before they can rely on it.
    /// - `Ok(None)` when the statement is in EXPLAIN mode, when `idx` is out
    ///   of bounds, when the result column has no schema column behind it
    ///   AND the affinity machinery returns `BLOB` (i.e. "no determined
    ///   affinity"), or when a join/CTE reference can't be resolved.
    /// - `Ok(Some(info))` otherwise. For a table-column reference, `info`
    ///   carries the declared name verbatim; for an expression, `declared_name`
    ///   is the inferred-affinity primitive (`"INTEGER"`, `"TEXT"`, `"REAL"`,
    ///   or `"NUMERIC"`) and `kind` is `Builtin`.
    ///
    /// This is a Turso-specific API; it has no `sqlite3_*` counterpart. The
    /// returned struct is `#[non_exhaustive]` so additional metadata can be
    /// added over time without breaking callers.
    pub fn get_column_type_info(&self, idx: usize) -> Result<Option<ColumnTypeInfo>> {
        if !self.program.connection.experimental_custom_types_enabled() {
            return Err(LimboError::ParseError(
                "get_column_type_info requires --experimental-custom-types".to_string(),
            ));
        }
        if self.query_mode != QueryMode::Normal {
            return Ok(None);
        }
        let Some(column) = self.program.result_columns.get(idx) else {
            return Ok(None);
        };
        // Direct table-column reference: pull declared name, array depth, and
        // any registered CREATE TYPE / CREATE DOMAIN resolution out of the
        // schema. Anything else falls through to the expression-affinity
        // inference path below.
        if let amphora_engine_parser::ast::Expr::Column {
            table,
            column: column_idx,
            ..
        } = &column.expr
        {
            let Some((_, table_ref)) = self
                .program
                .table_references
                .find_table_by_internal_id(*table)
            else {
                return Ok(None);
            };
            let Some(table_column) = table_ref.get_column_at(*column_idx) else {
                return Ok(None);
            };
            let declared_name = table_column.ty_str.clone();
            let array_dimensions = table_column.array_dimensions();
            let schema = self.program.connection.schema.read();
            let resolved = schema
                .resolve_type(&declared_name, table_ref.is_strict())
                .ok()
                .flatten();
            // `kind` is computed from the leaf TypeDef in the resolution chain:
            // STRUCT and UNION are tagged on `TypeDefKind`, DOMAIN is tagged
            // separately on `TypeDef.is_domain`, and anything else registered
            // through CREATE TYPE is a Custom. A column whose declared name
            // does not appear in the type registry is a Builtin.
            let (base_type, kind) = match resolved {
                Some(resolved) => {
                    let leaf = resolved.leaf();
                    let kind = if leaf.is_struct() {
                        ColumnTypeKind::Struct
                    } else if leaf.is_union() {
                        ColumnTypeKind::Union
                    } else if leaf.is_domain {
                        ColumnTypeKind::Domain
                    } else {
                        ColumnTypeKind::Custom
                    };
                    (Some(resolved.primitive.to_uppercase()), kind)
                }
                None => (None, ColumnTypeKind::Builtin),
            };
            drop(schema);
            return Ok(Some(ColumnTypeInfo {
                declared_name,
                array_dimensions,
                base_type,
                kind,
            }));
        }
        // Not a table column: infer the result primitive from the
        // expression's shape (literal value type, operand types of a binary
        // op, the CAST target, etc.).
        let Some(name) =
            infer_expression_primitive(&column.expr, Some(&self.program.table_references))
        else {
            return Ok(None);
        };
        Ok(Some(ColumnTypeInfo {
            declared_name: name.to_string(),
            array_dimensions: 0,
            base_type: None,
            kind: ColumnTypeKind::Builtin,
        }))
    }

    /// Returns the type affinity name of a result column (e.g., "INTEGER", "TEXT", "REAL", "BLOB", "NUMERIC").
    ///
    /// Unlike `get_column_decltype` which returns the original declared type string,
    /// this method returns the normalized SQLite type affinity name.
    pub fn get_column_type_name(&self, idx: usize) -> Option<String> {
        if self.query_mode == QueryMode::Explain {
            return Some(
                EXPLAIN_COLUMNS_TYPE
                    .get(idx)
                    .expect("No column")
                    .to_string(),
            );
        }
        if let QueryMode::ExplainQueryPlan { format } = self.query_mode {
            let column_types: &[&str] = match format {
                EqpFormat::Text => &EXPLAIN_QUERY_PLAN_COLUMNS_TYPE,
                EqpFormat::Json => &EXPLAIN_QUERY_PLAN_JSON_COLUMNS_TYPE,
            };
            return Some(column_types.get(idx).expect("No column").to_string());
        }
        let column = &self.program.result_columns.get(idx).expect("No column");
        match &column.expr {
            amphora_engine_parser::ast::Expr::Column {
                table,
                column: column_idx,
                ..
            } => {
                let (_, table_ref) = self
                    .program
                    .table_references
                    .find_table_by_internal_id(*table)?;
                let table_column = table_ref.get_column_at(*column_idx)?;
                match &table_column.ty() {
                    crate::schema::Type::Integer => Some("INTEGER".to_string()),
                    crate::schema::Type::Real => Some("REAL".to_string()),
                    crate::schema::Type::Text => Some("TEXT".to_string()),
                    crate::schema::Type::Blob => Some("BLOB".to_string()),
                    crate::schema::Type::Numeric => Some("NUMERIC".to_string()),
                    crate::schema::Type::Null => None,
                }
            }
            _ => None,
        }
    }

    /// Returns the inferred type affinity name for a result column by examining
    /// the column expression. Unlike `get_column_decltype` which only works for
    /// table columns, this works for arbitrary expressions (CAST, function calls,
    /// literals, etc.) by inferring the type from the expression structure.
    pub fn get_column_inferred_type(&self, idx: usize) -> Option<String> {
        if self.query_mode != QueryMode::Normal {
            return None;
        }
        let column = &self.program.result_columns.get(idx)?;
        let affinity = translate::expr::get_expr_affinity(
            &column.expr,
            Some(&self.program.table_references),
            None,
        );
        affinity_to_primitive(affinity).map(str::to_string)
    }

    pub fn parameters(&self) -> &parameters::Parameters {
        &self.program.parameters
    }

    pub fn parameters_count(&self) -> usize {
        self.program.parameters.count()
    }

    pub fn parameter_index(&self, name: &str) -> Option<NonZero<usize>> {
        self.program.parameters.index(name)
    }

    #[inline]
    pub fn bind_at(&mut self, index: NonZero<usize>, value: Value) -> Result<()> {
        self.state.bind_at(index, value)?;
        Ok(())
    }

    /// Returns the SQL text with every parameter marker replaced by the
    /// literal of its currently bound value (NULL when unbound), following
    /// SQLite's sqlite3_expanded_sql rendering. The text is re-tokenized
    /// with the lexer — whose token stream partitions the input, emitting
    /// whitespace and comments as TK_NONE tokens carrying their bytes — so
    /// string literals, quoted identifiers and comments are never mistaken
    /// for markers. Each TK_VARIABLE token resolves to its bind index from
    /// its own text: `?N` carries the number, named markers are looked up
    /// in the parameter table (the same marker can occur several times),
    /// and a bare `?` takes one more than the largest number assigned so
    /// far, which is SQLite's numbering rule.
    pub fn expanded_sql(&self) -> String {
        let sql = self.get_sql();
        let params = &self.program.parameters;
        let mut out = String::with_capacity(sql.len());
        let mut max_index = 0usize;
        for token in amphora_engine_parser::lexer::Lexer::new(sql.as_bytes()) {
            let Ok(token) = token else {
                // The statement already parsed once, so re-lexing its text
                // cannot fail; return the unexpanded SQL if it somehow does.
                return sql.to_string();
            };
            if token.token_type == amphora_engine_parser::token::TokenType::TK_VARIABLE {
                let text = String::from_utf8_lossy(token.value);
                let index = if let Some(digits) = text.strip_prefix('?') {
                    if digits.is_empty() {
                        max_index.saturating_add(1)
                    } else {
                        digits.parse().unwrap_or(0)
                    }
                } else {
                    params.index(text.as_ref()).map_or(0, |i| i.get())
                };
                max_index = max_index.max(index);
                let value = NonZero::new(index)
                    .map(|i| self.state.get_parameter(i))
                    .unwrap_or(Value::Null);
                append_expanded_literal(&mut out, &value);
            } else {
                out.push_str(&String::from_utf8_lossy(token.value));
            }
        }
        out
    }

    pub fn clear_bindings(&mut self) {
        self.state.clear_bindings();
    }

    pub fn reset(&mut self) -> Result<()> {
        if matches!(
            self.fast_rowid_state,
            FastRowidState::YieldedRow | FastRowidState::Done | FastRowidState::Reset
        ) && self.state.pc == 0
            && matches!(self.query_mode, QueryMode::Normal)
            && matches!(self.durable_wait, DurableWaitState::None)
            && self.custom_run.is_none()
            && self.cost_sample.is_none()
            && self.release_wait.is_none()
            && !self.handed_off
            && self.analyze_refresh.is_none()
            && self.busy_handler_state.is_none()
        {
            self.fast_rowid_state = FastRowidState::Reset;
            self.state.result_row = None;
            self.state.execution_state = ProgramExecutionState::Init;
            *self.state.n_change.get_mut() = 0;
            *self.state.n_total_change.get_mut() = 0;
            self.busy = false;
            self.query_timeout_override = None;
            self.has_returned_row = false;
            self.release_active_root_if_counted();
            return Ok(());
        }
        self.fast_rowid_state = FastRowidState::Inactive;
        self.fast_rowid_registers_dirty = false;
        self.close_custom_run();
        self.handed_off = false;
        self.reset_internal(None, None, false)
    }

    /// If `Insn::SequenceBeginInnerTx` swapped the connection's mv_tx to
    /// an inner tx and the statement aborted before `SequenceCommitInnerTx`
    /// could clean it up, roll back the inner and restore the outer
    /// mv_tx. Otherwise the inner is leaked: it stays in `mv_store.txs`
    /// (so subsequent `commit_dep_counter` walks may wait on it forever)
    /// and the connection's mv_tx points to a dead tx, breaking the
    /// next statement that runs on the connection.
    fn cleanup_orphaned_seq_inner_tx(&mut self) {
        let Some(pending) = self.state.sequence_inner_tx_pending.take() else {
            return;
        };
        let conn = self.program.connection.clone();
        let Some(mv_store) = conn.mv_store_for_db(pending.db) else {
            return;
        };
        if mv_store.is_tx_rollbackable(pending.inner_tx_id) {
            mv_store.rollback_tx(pending.inner_tx_id, self.pager.clone(), &conn, pending.db);
        }
        conn.set_mv_tx_for_db(pending.db, pending.saved_outer);
        // When the inner tx aborted via the vdbe's catch-all error path
        // (e.g. SequenceExhausted), rollback_current_txn_state
        // rolled back what mv_tx pointed at — the inner — and set
        // auto_commit=true under the assumption it was the only live tx.
        // Restoring mv_tx to the outer without also restoring auto_commit=false
        // leaves the connection in an inconsistent state where auto_commit=true
        // but mv_tx points to a live outer tx, which causes subsequent BEGINs
        // to silently no-op and pins the caller to the outer's stale snapshot.
        if pending.saved_outer.is_some() {
            conn.auto_commit.store(false, Ordering::SeqCst);
        }
        // The commit-state-machine, if any was in flight, is now dead:
        // the inner tx it was committing is gone.
        self.state.sequence_inner_commit = None;
    }

    pub fn reset_best_effort(&mut self) {
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(|| self.reset())) {
            Ok(Ok(())) => {}
            Ok(Err(err)) => {
                tracing::error!("Statement reset failed during best-effort cleanup: {err}");
            }
            Err(_) => {
                tracing::error!("Statement reset panicked during best-effort cleanup");
            }
        }
    }

    /// Lightweight reset for reusing a cached subprogram statement.
    /// Skips transaction handling and abort(): the caller (op_program) has
    /// already handled trigger execution tracking. Only resets ProgramState
    /// fields so the subprogram can run again from the beginning.
    pub fn reset_for_subprogram_reuse(&mut self) {
        self.cleanup_orphaned_seq_inner_tx();
        self.state.reset(None, None);
        self.state
            .n_change
            .store(0, std::sync::atomic::Ordering::Release);
        self.busy = false;
        self.has_returned_row = false;
    }

    fn reset_internal(
        &mut self,
        max_registers: Option<usize>,
        max_cursors: Option<usize>,
        preserve_active_root_count: bool,
    ) -> Result<()> {
        fn capture_reset_error(
            reset_error: &mut Option<LimboError>,
            err: LimboError,
            context: &str,
        ) {
            tracing::error!("{context}: {err}");
            if reset_error.is_none() {
                *reset_error = Some(err);
            }
        }

        let durable_wait = std::mem::replace(&mut self.durable_wait, DurableWaitState::None);
        let had_durable_wait = !matches!(durable_wait, DurableWaitState::None);
        if had_durable_wait {
            // Amphora (PL.9): the statement committed before it waited for durability, so its
            // rows count once here, where no later step reaches `complete_statement_done`.
            if let Some(target) = self.program.write_target.as_ref() {
                target.fold(*self.state.n_change.get_mut());
            }
        }
        self.release_wait = None;
        let mut reset_error: Option<LimboError> = None;
        if let DurableWaitState::Pending {
            switch,
            commit_fence,
            ..
        } = durable_wait
        {
            // Amphora (T-T1.3.1): a returned row reported the commit, so it is durable before the
            // reset returns, as it is when the statement is reset at that row.
            if self.has_returned_row {
                if let Err(err) = switch.settle_durable_fence(commit_fence) {
                    capture_reset_error(
                        &mut reset_error,
                        err,
                        "A RETURNING statement's commit was not made durable during reset",
                    );
                }
            }
        }
        // Amphora (PL.7): a run reset before its end is not timed.
        self.cost_sample = None;

        // Abandon an in-flight post-ANALYZE stats refresh. Its nested statement
        // is a read-only SELECT, so dropping it never has to block.
        self.analyze_refresh = None;

        let in_flight = self
            .state
            .io_completions
            .take()
            .filter(|io| !io.0.is_wait());
        if let Some(io) = in_flight {
            if let Err(err) = io.wait(self.pager.io.as_ref()) {
                capture_reset_error(
                    &mut reset_error,
                    err,
                    "Error while draining pending IO during statement reset",
                );
            }
        }

        if had_durable_wait {
            // The statement's transaction already committed and released its MVCC txn before
            // entering `DurableWaitState::Pending`, so never call `abort()` (which could touch a
            // pipelined sibling statement's active transaction on the same connection).
        } else if self.state.execution_state.is_running() {
            if self.query_mode == QueryMode::Normal
                && self.program.change_cnt_on
                && self.has_returned_row
            {
                // Write statement with RETURNING, user got at least one Row.
                // With ephemeral-buffered RETURNING, ALL DML completed before any
                // rows were yielded. The remaining work is just the scan-back
                // (in-memory) + Halt. Commit the transaction via halt().
                // Amphora (T-T1.3.1): no later step waits on a durability barrier handed off
                // to the statement, so this commit is made durable before reset returns.
                self.state.async_commit_durability = false;
                let mut halt_completed = false;
                loop {
                    match vdbe::execute::halt(
                        &self.program,
                        &mut self.state,
                        &self.pager,
                        0,
                        "",
                        None,
                    ) {
                        Ok(vdbe::execute::InsnFunctionStepResult::Done) => {
                            halt_completed = true;
                            break;
                        }
                        Ok(vdbe::execute::InsnFunctionStepResult::IO) => {
                            // halt() is re-entered until it finishes; the
                            // IO loop runs once per attempt, as before the
                            // completion was parked in the state.
                            drop(self.state.take_suspended_io());
                            if let Err(e) = self.pager.io.step() {
                                capture_reset_error(
                                    &mut reset_error,
                                    e,
                                    "Error committing during statement reset",
                                );
                                break;
                            }
                        }
                        Err(e) => {
                            capture_reset_error(
                                &mut reset_error,
                                *e,
                                "Error halting statement during reset",
                            );
                            break;
                        }
                        Ok(vdbe::execute::InsnFunctionStepResult::Row)
                        | Ok(vdbe::execute::InsnFunctionStepResult::Step) => {
                            capture_reset_error(
                                &mut reset_error,
                                LimboError::InternalError(
                                    "Unexpected halt result during reset".to_string(),
                                ),
                                "Statement reset encountered unexpected halt result",
                            );
                            break;
                        }
                    }
                }

                if !halt_completed {
                    if let Err(abort_err) = self.program.abort(
                        &self.pager,
                        reset_error.as_ref(),
                        &mut self.state,
                        self.counted_as_active_root,
                    ) {
                        capture_reset_error(
                            &mut reset_error,
                            abort_err,
                            "Abort failed during statement reset",
                        );
                    }
                }
            } else {
                // Either a read-only statement, a write statement that never
                // yielded a Row (DML still in progress or hit Busy/error), or a
                // write statement without RETURNING. Rollback to avoid committing
                // partial DML or silently retrying after transient errors (Busy).
                if let Err(abort_err) = self.program.abort(
                    &self.pager,
                    None,
                    &mut self.state,
                    self.counted_as_active_root,
                ) {
                    capture_reset_error(
                        &mut reset_error,
                        abort_err,
                        "Abort failed during statement reset",
                    );
                }
            }
        } else if matches!(
            self.state.execution_state,
            ProgramExecutionState::Done | ProgramExecutionState::Init
        ) && !self.counted_as_active_root
            && self.state.is_clean_for_fast_reset()
            && self
                .program
                .connection
                .is_clean_idle_for_fast_reset(&self.pager)
        {
            // Statement already completed cleanly via `halt()` (or never ran) and the connection
            // has no open transaction, WAL lock, versioned state, attached pager, or vtab txn.
        } else {
            // Statement not running (Done/Failed/Init) — cleanup only.
            if let Err(abort_err) = self.program.abort(
                &self.pager,
                None,
                &mut self.state,
                self.counted_as_active_root,
            ) {
                capture_reset_error(
                    &mut reset_error,
                    abort_err,
                    "Abort failed during statement reset",
                );
            }
        }
        // Safety net: if end_statement wasn't reached (e.g. statement dropped
        // mid-execution), ensure n_active_writes is decremented before reset
        // clears the flag.
        if self.state.is_active_write {
            let previous = self
                .program
                .connection
                .n_active_writes
                .fetch_sub(1, Ordering::SeqCst);
            turso_assert!(
                previous == 1,
                "resetting a writer with {previous} active writer(s)"
            );
            self.state.is_active_write = false;
        }
        if self.counted_as_active_root && !preserve_active_root_count {
            self.release_active_root_if_counted();
        }
        self.cleanup_orphaned_seq_inner_tx();
        self.state.reset(max_registers, max_cursors);
        self.busy = false;
        self.busy_handler_state = None;
        self.query_timeout_override = None;
        self.has_returned_row = false;

        if let Some(err) = reset_error {
            return Err(err);
        }
        Ok(())
    }

    pub fn row(&self) -> Option<&Row> {
        self.state.result_row.as_ref()
    }

    pub fn get_sql(&self) -> &str {
        &self.program.sql
    }

    pub fn is_busy(&self) -> bool {
        self.busy
    }

    /// Internal method to get IO from a statement.
    /// Used by select internal crate
    ///
    /// Avoid using this method for advancing IO while iteration over `step`.
    /// Prefer to use helper methods instead such as [Self::run_with_row_callback]
    pub fn _io(&self) -> &dyn crate::IO {
        self.pager.io.as_ref()
    }
}

/// Appends `value` to `out` as a SQL literal, the way SQLite renders bound
/// parameters into expanded SQL: NULL, decimal integers, floats, single-quoted
/// text with embedded quotes doubled, and x'..' hex blobs.
///
/// This deliberately does not reuse Value::exec_quote: SQLite's quote() and
/// its expanded-SQL rendering differ (quote() emits X'..' uppercase blobs and
/// truncates text at an embedded NUL; expanded SQL emits x'..' lowercase).
fn append_expanded_literal(out: &mut String, value: &Value) {
    use std::fmt::Write;
    match value {
        Value::Null => out.push_str("NULL"),
        Value::Text(t) => {
            out.push('\'');
            for ch in t.as_str().chars() {
                if ch == '\'' {
                    out.push('\'');
                }
                out.push(ch);
            }
            out.push('\'');
        }
        Value::Blob(b) => {
            out.push_str("x'");
            for byte in b.iter() {
                let _ = write!(out, "{byte:02x}");
            }
            out.push('\'');
        }
        other => {
            let _ = write!(out, "{other}");
        }
    }
}

impl Drop for Statement {
    fn drop(&mut self) {
        // Keep helper statements nested while drop-time reset/abort cleanup runs.
        // That cleanup consults `is_nested_stmt()` to decide whether top-level
        // transaction/savepoint finalization belongs to this statement or to its
        // parent, so we release the nested guard only after reset completes.
        self.reset_best_effort();
        if self.nested_guard_active {
            self.program.connection.end_nested();
            self.nested_guard_active = false;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::SqliteDialect;
    use crate::{ConnectOpts, Database, DatabaseOpts, MemoryIO, OpenFlags, IO};

    fn open_test_connection() -> crate::Result<Arc<crate::Connection>> {
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file_with_flags(
            io,
            ":memory:",
            OpenFlags::Create,
            DatabaseOpts::new(),
            None,
            Arc::new(SqliteDialect),
        )?;
        db.connect(ConnectOpts::new())
    }

    /// Amphora (T-PL.8.10, lane pl8-17): a star of a fact table and `STAR_DIMENSIONS` dimensions,
    /// the third filtered. Its connected subsets (2^10 + 10 = 1,034) pass the fast budget (the
    /// tables' count squared, 121) and fit the control's 10,000, so its fast plan is greedy and its
    /// exact search is the dynamic program.
    const STAR_DIMENSIONS: usize = 10;

    fn star_sql() -> String {
        use std::fmt::Write;
        let mut sql = String::from("SELECT count(*) FROM f");
        for d in 1..=STAR_DIMENSIONS {
            write!(sql, ", d{d}").unwrap();
        }
        sql.push_str(" WHERE d3.v < 5");
        for d in 1..=STAR_DIMENSIONS {
            write!(sql, " AND f.a{d} = d{d}.id").unwrap();
        }
        sql
    }

    fn star_connection() -> Arc<crate::Connection> {
        let conn = open_test_connection().unwrap();
        let columns: Vec<String> = (1..=STAR_DIMENSIONS).map(|d| format!("a{d} INT")).collect();
        conn.execute(format!(
            "CREATE TABLE f(id INTEGER PRIMARY KEY, {})",
            columns.join(", ")
        ))
        .unwrap();
        let values: Vec<String> = (1..=STAR_DIMENSIONS)
            .map(|d| format!("x % {} + 1", 20 * d))
            .collect();
        conn.execute(format!(
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 2000) \
             INSERT INTO f SELECT x, {} FROM n",
            values.join(", ")
        ))
        .unwrap();
        for d in 1..=STAR_DIMENSIONS {
            conn.execute(format!("CREATE TABLE d{d}(id INTEGER PRIMARY KEY, v INT)"))
                .unwrap();
            conn.execute(format!(
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < {}) \
                 INSERT INTO d{d} SELECT x, x % 50 FROM n",
                20 * d
            ))
            .unwrap();
        }
        conn.execute("ANALYZE").unwrap();
        conn
    }

    fn count_of(stmt: &mut Statement) -> Vec<Vec<Value>> {
        let rows = stmt.run_collect_rows().unwrap();
        stmt.reset().unwrap();
        rows
    }

    /// Do: under placement `Idle`, keep one statement in progress on the connection while the star
    /// join runs three times to its end. Expect: its fast plan answers, its exact search waits and
    /// never runs while the connection is busy (one request, no outcome); once the held statement
    /// is reset the connection goes idle, the search runs, and the next run answers the same
    /// (T-PL.8.10, lane pl8-17: placement `Idle`'s failure mode, a connection that never goes
    /// idle).
    #[test]
    fn t_pl_8_10_a_connection_that_never_goes_idle_never_runs_its_search() {
        let conn = star_connection();
        let mut control = conn.prepare(star_sql()).unwrap();
        let expected = count_of(&mut control);
        drop(control);
        conn.set_background_search(crate::BackgroundSearch::Idle);
        let mut held = conn.prepare("SELECT id FROM f").unwrap();
        assert!(held
            .run_one_step_blocking(|| Ok(()), || Ok(()))
            .unwrap()
            .is_some());
        let mut stmt = conn.prepare(star_sql()).unwrap();
        assert!(stmt.program.fast_planned, "the star's fast plan is greedy");
        for _ in 0..3 {
            assert_eq!(count_of(&mut stmt), expected);
        }
        let busy = conn.background_search_stats();
        assert_eq!(conn.idle_searches_pending(), 1);
        assert!(stmt.exact_search_pending());
        assert_eq!(busy.requested, 1);
        assert_eq!(busy.kept + busy.replaced + busy.failed + busy.dropped, 0);
        held.reset().unwrap();
        let idle = conn.background_search_stats();
        assert_eq!(conn.idle_searches_pending(), 0);
        assert!(!stmt.exact_search_pending());
        assert_eq!(idle.kept + idle.replaced, 1, "{idle:?}");
        assert_eq!(count_of(&mut stmt), expected);
        assert!(
            stmt.exact_search.is_none(),
            "the run took what the search came to"
        );
    }

    /// Do: under placement `Worker`, prepare the star join and run it at once, then wait for its
    /// exact search (woken by the slot's fill). Expect: the fast plan answers, one request ends in
    /// one outcome, and the run after it answers the same on whichever plan won (T-PL.8.10).
    #[test]
    fn t_pl_8_10_the_worker_hands_back_the_exact_plan() {
        let conn = star_connection();
        let mut control = conn.prepare(star_sql()).unwrap();
        let expected = count_of(&mut control);
        drop(control);
        conn.set_background_search(crate::BackgroundSearch::Worker);
        let mut stmt = conn.prepare(star_sql()).unwrap();
        assert!(stmt.program.fast_planned);
        let slot = stmt
            .exact_search
            .clone()
            .expect("the fast plan handed its search off");
        assert_eq!(count_of(&mut stmt), expected);
        slot.wait_filled();
        let stats = conn.background_search_stats();
        assert_eq!(stats.requested, 1);
        assert_eq!(stats.kept + stats.replaced, 1, "{stats:?}");
        assert_eq!(count_of(&mut stmt), expected);
        assert!(stmt.exact_search.is_none());
    }

    /// Do: under placement `Worker`, 64 connections each prepare the star join 4 times, dropping
    /// each statement before its search comes back. Expect: every request ends in exactly one
    /// outcome, the worker's queue never holds more than the connections open, and none hangs
    /// (T-PL.8.10: placement `Worker` under many connections).
    #[test]
    fn t_pl_8_10_every_worker_request_ends_once_under_many_connections() {
        let conn = star_connection();
        conn.set_background_search(crate::BackgroundSearch::Worker);
        let connections: Vec<_> = (0..64)
            .map(|_| {
                let other = conn.db.connect(ConnectOpts::new()).unwrap();
                other.set_background_search(crate::BackgroundSearch::Worker);
                other
            })
            .collect();
        let mut last = Vec::new();
        for _ in 0..4 {
            last.clear();
            for other in &connections {
                let stmt = other.prepare(star_sql()).unwrap();
                last.push(stmt);
            }
        }
        for stmt in &last {
            if let Some(slot) = stmt.exact_search.as_ref() {
                slot.wait_filled();
            }
        }
        let stats = conn.background_search_stats();
        assert_eq!(stats.requested, 4 * 64);
        assert!(stats.longest_queue <= 65, "{stats:?}");
        // The last round's searches are all done; earlier ones may still be leaving the queue.
        let ended = stats.dropped + stats.abandoned + stats.kept + stats.replaced + stats.failed;
        assert!((64..=stats.requested).contains(&ended), "{stats:?}");
    }

    /// Do: under placement `Idle`, with the connection kept busy, take the star's slot and fill it
    /// with the plan made in full, once at the generation of hand-off and once after a setting
    /// that shapes plans was set (to the value it had). Expect: the first is taken (the statement
    /// runs the exact plan); the second is counted stale, the fast plan stays and the statement
    /// plans again on the settings as they are; the answers never change (T-PL.8.11, lane pl8-18).
    #[test]
    fn t_pl_8_11_a_plan_read_past_a_moved_setting_is_never_taken() {
        let conn = star_connection();
        let mut control = conn.prepare(star_sql()).unwrap();
        let expected = count_of(&mut control);
        drop(control);
        conn.set_background_search(crate::BackgroundSearch::Idle);
        let mut held = conn.prepare("SELECT id FROM f").unwrap();
        assert!(held
            .run_one_step_blocking(|| Ok(()), || Ok(()))
            .unwrap()
            .is_some());
        for moved in [false, true] {
            let mut stmt = conn.prepare(star_sql()).unwrap();
            assert!(stmt.program.fast_planned);
            let slot = stmt
                .exact_search
                .clone()
                .expect("the fast plan handed its search off");
            let generation = conn.prepare_context_generation();
            let exact = plan_sql(
                &conn,
                stmt.pager.clone(),
                crate::translate::pg_bridge::PlanSource::Sql(&stmt.program.sql),
                stmt.query_mode,
                stmt.origin,
                &PrepareOptions::default(),
            )
            .unwrap();
            assert!(!exact.fast_planned);
            if moved {
                conn.set_join_methods(conn.join_methods());
            }
            let before = conn.background_search_stats().stale;
            slot.fill(crate::background_search::Found::Better {
                program: exact,
                generation,
            });
            assert_eq!(count_of(&mut stmt), expected);
            let stale = conn.background_search_stats().stale - before;
            if moved {
                assert_eq!(stale, 1);
                assert!(stmt.program.fast_planned, "the fast plan, planned again");
            } else {
                assert_eq!(stale, 0);
                assert!(!stmt.program.fast_planned, "the exact plan was taken");
            }
        }
        held.reset().unwrap();
    }

    /// Do: under placement `Worker`, prepare a write whose SELECT is the star join. Expect: it is
    /// planned in full at prepare and hands nothing off: a write's plan reads the connection's
    /// nesting and changes its stack of triggers compiling, which a search off the connection's
    /// thread must not (T-PL.8.11, lane pl8-18).
    #[test]
    fn t_pl_8_11_only_a_select_hands_its_search_off() {
        let conn = star_connection();
        conn.execute("CREATE TABLE side_log(n INT)").unwrap();
        conn.set_background_search(crate::BackgroundSearch::Worker);
        let write = conn
            .prepare(format!("INSERT INTO side_log {}", star_sql()))
            .unwrap();
        assert!(!write.program.fast_planned);
        assert!(write.exact_search.is_none());
        let read = conn.prepare(star_sql()).unwrap();
        assert!(read.program.fast_planned);
        assert!(read.exact_search.is_some());
    }

    /// Do: under placement `Worker`, prepare the star join and, while the worker plans it, run on
    /// the same connection a write transaction that fires a trigger, a schema change, a setting
    /// that shapes plans and the star itself; then wait for the search and run the star again;
    /// 32 rounds. Expect: the star answers the same every time, no trigger firing is lost, no
    /// search fails, and every request ends at most once (T-PL.8.11, lane pl8-18: the worker plans
    /// on the schema and statistics taken at hand-off, while the connection runs).
    #[test]
    fn t_pl_8_11_statements_run_on_the_connection_while_the_worker_plans_for_it() {
        let rounds = 32u64;
        let conn = star_connection();
        let mut control = conn.prepare(star_sql()).unwrap();
        let expected = count_of(&mut control);
        drop(control);
        conn.execute("CREATE TABLE side(id INTEGER PRIMARY KEY, v INT)")
            .unwrap();
        conn.execute("CREATE TABLE side_log(id INT)").unwrap();
        conn.execute(
            "CREATE TRIGGER side_t AFTER INSERT ON side BEGIN \
             INSERT INTO side_log VALUES (new.id); END",
        )
        .unwrap();
        conn.set_background_search(crate::BackgroundSearch::Worker);
        for round in 0..rounds {
            let mut stmt = conn.prepare(star_sql()).unwrap();
            let slot = stmt
                .exact_search
                .clone()
                .expect("the fast plan handed its search off");
            conn.execute("BEGIN").unwrap();
            conn.execute(format!("INSERT INTO side VALUES ({round}, {round})"))
                .unwrap();
            conn.execute("COMMIT").unwrap();
            conn.execute(format!("CREATE TABLE side{round}(x INT)"))
                .unwrap();
            if round % 2 == 0 {
                conn.set_join_methods(conn.join_methods());
            }
            assert_eq!(count_of(&mut stmt), expected);
            slot.wait_filled();
            assert_eq!(count_of(&mut stmt), expected);
        }
        let mut logged = conn.prepare("SELECT count(*) FROM side_log").unwrap();
        assert_eq!(
            count_of(&mut logged),
            vec![vec![Value::from_i64(i64::try_from(rounds).unwrap())]]
        );
        let stats = conn.background_search_stats();
        assert_eq!(stats.failed, 0, "{stats:?}");
        let ended = stats.dropped + stats.abandoned + stats.kept + stats.replaced + stats.failed;
        assert!(ended <= stats.requested, "{stats:?}");
        assert!(stats.stale <= stats.replaced, "{stats:?}");
    }

    /// Do: under placement `Idle`, with the connection kept busy, prepare three star joins and drop
    /// the first, then let the connection go idle twice. Expect: each time it goes idle it runs one
    /// search, the oldest live one first, the dropped statement's request leaving as abandoned on
    /// the way, so the call that ended its last statement is late by one search at most
    /// (T-PL.8.12, lane pl8-18).
    #[test]
    fn t_pl_8_12_each_idle_runs_one_search() {
        let conn = star_connection();
        conn.set_background_search(crate::BackgroundSearch::Idle);
        let mut held = conn.prepare("SELECT id FROM f").unwrap();
        assert!(held
            .run_one_step_blocking(|| Ok(()), || Ok(()))
            .unwrap()
            .is_some());
        let gone = conn.prepare(star_sql()).unwrap();
        let first = conn.prepare(star_sql()).unwrap();
        let second = conn
            .prepare(format!("{} AND d1.v < 40", star_sql()))
            .unwrap();
        drop(gone);
        assert!(first.exact_search_pending() && second.exact_search_pending());
        assert_eq!(conn.idle_searches_pending(), 3);
        let before = conn.background_search_stats();
        held.reset().unwrap();
        let after = conn.background_search_stats();
        assert_eq!(
            after.abandoned - before.abandoned,
            1,
            "the gone statement's, no search"
        );
        assert_eq!(conn.idle_searches_pending(), 1);
        assert!(!first.exact_search_pending(), "the oldest live one first");
        assert!(second.exact_search_pending());
        let mut quick = conn.prepare("SELECT 1").unwrap();
        count_of(&mut quick);
        assert_eq!(conn.idle_searches_pending(), 0);
        assert!(!second.exact_search_pending());
    }

    /// The harness of record (T-PL.8.10, lane pl8-17): `n` connections to one database, each on its
    /// own thread, released together, prepare the star join and run it. Reports, over the
    /// connections, the time to the first row, the time to the exact plan (the search's slot
    /// filled; at prepare under `Off`, whose plan is exact) and the time of the calls that end the
    /// statement (lane pl8-18: under `Idle` they run one waiting search; set against `Off`, the
    /// latency `Idle` adds to them), at p50, p99 and the largest, and the searches' outcomes.
    /// Run: `cargo test -p amphora-engine --lib -- --ignored --nocapture
    /// t_pl_8_10_harness` (AMPHORA_BG_CONNECTIONS=1,32,512 by default).
    fn harness(placement: crate::BackgroundSearch, n: usize) -> String {
        let conn = star_connection();
        let barrier = std::sync::Barrier::new(n);
        let results: Vec<(f64, f64, f64)> = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..n)
                .map(|_| {
                    let other = conn.db.connect(ConnectOpts::new()).unwrap();
                    other.set_background_search(placement);
                    let barrier = &barrier;
                    scope.spawn(move || {
                        barrier.wait();
                        let started = std::time::Instant::now();
                        let mut stmt = other.prepare(star_sql()).unwrap();
                        let prepared = started.elapsed();
                        let slot = stmt.exact_search.clone();
                        assert!(stmt
                            .run_one_step_blocking(|| Ok(()), || Ok(()))
                            .unwrap()
                            .is_some());
                        let first_row = started.elapsed();
                        // Lane pl8-18: the calls that end the statement, which under `Idle` run
                        // one waiting search as the connection goes idle.
                        let ending = std::time::Instant::now();
                        stmt.run_ignore_rows().unwrap();
                        stmt.reset().unwrap();
                        let ended = ending.elapsed();
                        let exact = match slot {
                            Some(slot) => slot.wait_filled().duration_since(started),
                            None => prepared,
                        };
                        (
                            first_row.as_secs_f64() * 1e6,
                            exact.as_secs_f64() * 1e6,
                            ended.as_secs_f64() * 1e6,
                        )
                    })
                })
                .collect();
            handles.into_iter().map(|h| h.join().unwrap()).collect()
        });
        let quantiles = |mut values: Vec<f64>| {
            values.sort_by(f64::total_cmp);
            let at = |q: f64| values[((values.len() - 1) as f64 * q).round() as usize];
            format!("p50 {:.0} p99 {:.0} max {:.0}", at(0.5), at(0.99), at(1.0))
        };
        format!(
            "{placement:?} at {n}: first row (us) {}; exact plan (us) {}; the statement's ending \
             calls (us) {}; {:?}",
            quantiles(results.iter().map(|r| r.0).collect()),
            quantiles(results.iter().map(|r| r.1).collect()),
            quantiles(results.iter().map(|r| r.2).collect()),
            conn.background_search_stats()
        )
    }

    #[test]
    #[ignore = "the harness of record: the coordinator's run, with --ignored --nocapture"]
    fn t_pl_8_10_harness_time_to_first_row_and_to_the_exact_plan() {
        let ladder = std::env::var("AMPHORA_BG_CONNECTIONS").unwrap_or_else(|_| "1,32,512".into());
        for n in ladder
            .split(',')
            .filter_map(|n| n.trim().parse::<usize>().ok())
        {
            for placement in [
                crate::BackgroundSearch::Off,
                crate::BackgroundSearch::Worker,
                crate::BackgroundSearch::Idle,
            ] {
                println!("{}", harness(placement, n));
            }
        }
    }

    /// Do: prepare a three-table join, then plan it again (`Statement::reprepare`) on the same
    /// facts. Expect: the first plan notes the block's order under its tables, and the plan made
    /// again, carrying it in, notes the same order (T-PL.8.9, lane pl8-16: a statement planned
    /// again hands its join orders to the new search).
    #[test]
    fn t_pl_8_9_a_statement_planned_again_carries_its_join_order() {
        let conn = open_test_connection().unwrap();
        conn.set_carried_join_orders(crate::CarriedJoinOrders::WithinMargin);
        for sql in [
            "CREATE TABLE a(id INTEGER PRIMARY KEY, b INT)",
            "CREATE TABLE b(id INTEGER PRIMARY KEY, c INT)",
            "CREATE TABLE c(id INTEGER PRIMARY KEY)",
        ] {
            conn.execute(sql).unwrap();
        }
        let mut stmt = conn
            .prepare("SELECT a.id FROM a, b, c WHERE a.b = b.id AND b.c = c.id")
            .unwrap();
        let key: Vec<String> = ["a", "b", "c"].iter().map(|t| t.to_string()).collect();
        let order = |stmt: &Statement| {
            stmt.program
                .join_orders
                .as_ref()
                .and_then(|orders| orders.get(&key))
        };
        let first = order(&stmt).expect("the first plan noted its join order");
        assert_eq!(first.len(), 3);
        stmt.reprepare().unwrap();
        assert_eq!(order(&stmt), Some(first));
    }

    /// The A/B of the carried join order at the plan (T-PL.8.9, lane pl8-16): a join of two
    /// tables of 1,000 and 1,200 rows on a key neither indexes, whose two hash-join orders differ by
    /// `200 * (probe - build)` rows' visits, planned again 40 times with the hash build's weight
    /// pinned 10% either side of the probe's in turn (the noise the weights carry), the database's
    /// seek weight showing a spread between batches of `ln(110 / 90)`. Returns how often the order
    /// changed from one plan to the next, and the margin the weights' error gave.
    #[cfg(feature = "simulator")]
    fn order_flips(rule: crate::CarriedJoinOrders) -> (usize, f64) {
        use crate::translate::optimizer::learned_costs::Work;
        let conn = open_test_connection().unwrap();
        conn.set_carried_join_orders(rule);
        for sql in [
            "CREATE TABLE a(id INTEGER PRIMARY KEY, k INT)",
            "CREATE TABLE b(id INTEGER PRIMARY KEY, k INT)",
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 1000) \
             INSERT INTO a SELECT x, x % 97 FROM n",
            "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 1200) \
             INSERT INTO b SELECT x, x % 89 FROM n",
            "ANALYZE",
        ] {
            conn.execute(sql).unwrap();
        }
        for i in 0..64 {
            let nanos = if i % 2 == 0 { 90.0 } else { 110.0 };
            for _ in 0..4096 {
                conn.db.learned_costs.observe_sampled(Work::Seek, nanos);
            }
        }
        let mut stmt = conn
            .prepare("SELECT count(*) FROM a, b WHERE a.k = b.k")
            .unwrap();
        let key: Vec<String> = ["a", "b"].iter().map(|t| t.to_string()).collect();
        let order = |stmt: &Statement| {
            stmt.program
                .join_orders
                .as_ref()
                .and_then(|orders| orders.get(&key))
        };
        let mut last = order(&stmt);
        let mut flips = 0;
        for i in 0..40 {
            let build = if i % 2 == 0 { 15.0 * 1.1 } else { 15.0 / 1.1 };
            conn.pin_cost_weights(Some(crate::translate::optimizer::adaptive::weights(
                10.0, build, 15.0,
            )));
            stmt.reprepare().unwrap();
            let now = order(&stmt);
            if now != last {
                flips += 1;
            }
            last = now;
        }
        (flips, conn.db.learned_costs.cost_margin())
    }

    /// Do: the carried order's A/B (`order_flips`) under each rule. Expect: weighing the last
    /// plan's order within the weights' error flips the plan no more often than searching afresh;
    /// the counts are the report (T-PL.8.9, lane pl8-16).
    #[cfg(feature = "simulator")]
    #[test]
    fn t_pl_8_9_ab_carried_orders_flip_no_more_than_fresh_plans() {
        let (fresh, _) = order_flips(crate::CarriedJoinOrders::Off);
        let (carried, margin) = order_flips(crate::CarriedJoinOrders::WithinMargin);
        println!(
            "join order flips over 40 plans made again: afresh {fresh}, carried {carried} \
             (margin {margin})"
        );
        assert!(carried <= fresh, "afresh {fresh}, carried {carried}");
    }

    #[test]
    fn test_expanded_sql() {
        let conn = open_test_connection().unwrap();
        let mut stmt = conn
            .prepare("SELECT ?1, :nm, ':nm' /* ? */, -- ?\n?")
            .unwrap();

        // Unbound parameters render as NULL; markers inside string
        // literals and comments are untouched.
        assert_eq!(
            stmt.expanded_sql(),
            "SELECT NULL, NULL, ':nm' /* ? */, -- ?\nNULL"
        );

        stmt.bind_at(1.try_into().unwrap(), Value::from_i64(42))
            .unwrap();
        let nm = stmt.parameter_index(":nm").unwrap();
        stmt.bind_at(nm, Value::build_text("it's")).unwrap();
        stmt.bind_at(3.try_into().unwrap(), Value::from_slice(&[1, 2]).unwrap())
            .unwrap();
        assert_eq!(
            stmt.expanded_sql(),
            "SELECT 42, 'it''s', ':nm' /* ? */, -- ?\nx'0102'"
        );

        // Bindings survive reset; clear_bindings reverts them to NULL.
        stmt.reset().unwrap();
        assert_eq!(
            stmt.expanded_sql(),
            "SELECT 42, 'it''s', ':nm' /* ? */, -- ?\nx'0102'"
        );
        stmt.clear_bindings();
        assert_eq!(
            stmt.expanded_sql(),
            "SELECT NULL, NULL, ':nm' /* ? */, -- ?\nNULL"
        );

        // A marker can occur several times and renders its value at every
        // occurrence; a bare ? after ?2 takes index 3.
        let mut stmt = conn.prepare("SELECT ?2, :a, ?2, ?").unwrap();
        stmt.bind_at(2.try_into().unwrap(), Value::from_i64(7))
            .unwrap();
        stmt.bind_at(3.try_into().unwrap(), Value::build_text("x"))
            .unwrap();
        stmt.bind_at(4.try_into().unwrap(), Value::from_i64(9))
            .unwrap();
        assert_eq!(stmt.expanded_sql(), "SELECT 7, 'x', 7, 9");
    }

    #[test]
    fn test_tcl_style_parameter_names_bind_and_expand() {
        // The TCL binding passes namespace-qualified variables ($::x,
        // $ns::y) and array elements ($arr(k)) as parameter names. Each
        // spelling is one parameter, found by its full text, and expanded
        // SQL — which re-lexes the statement text — sees the same markers
        // the parse did, so the bound values land in the right places.
        let conn = open_test_connection().unwrap();
        let mut stmt = conn
            .prepare("SELECT $::x, $ns::y, $arr(k), $::x, '$::x'")
            .unwrap();
        let x = stmt.parameter_index("$::x").unwrap();
        let y = stmt.parameter_index("$ns::y").unwrap();
        let k = stmt.parameter_index("$arr(k)").unwrap();
        assert_eq!(stmt.parameters_count(), 3);
        stmt.bind_at(x, Value::from_i64(1)).unwrap();
        stmt.bind_at(y, Value::build_text("two")).unwrap();
        stmt.bind_at(k, Value::from_i64(3)).unwrap();

        assert_eq!(stmt.expanded_sql(), "SELECT 1, 'two', 3, 1, '$::x'");
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(
            rows,
            vec![vec![
                Value::from_i64(1),
                Value::build_text("two"),
                Value::from_i64(3),
                Value::from_i64(1),
                Value::build_text("$::x"),
            ]]
        );
    }

    #[test]
    fn finish_seek_counts_a_deferred_table_seek() {
        let conn = open_test_connection().unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, a INT, b INT)")
            .unwrap();
        conn.execute("CREATE INDEX t_a ON t(a)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 1, 10), (2, 2, 20)")
            .unwrap();

        // The index finds the row, and FinishSeek moves the table cursor to it.
        let mut stmt = conn.prepare("UPDATE t SET b = 5 WHERE a = 1").unwrap();
        stmt.run_ignore_rows().unwrap();
        assert_eq!(stmt.metrics().btree_deferred_seeks, 1);
        assert_eq!(stmt.metrics().btree_table_seeks, 1);
    }

    #[test]
    fn test_metrics_persist_across_reset() {
        let conn = open_test_connection().unwrap();
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.metrics.write().reset();

        let mut stmt = conn.prepare("INSERT INTO t VALUES (1)").unwrap();
        stmt.run_ignore_rows().unwrap();
        assert_eq!(stmt.metrics().rows_written, 1);

        stmt.reset().unwrap();
        assert_eq!(stmt.metrics().rows_written, 1);

        stmt.run_ignore_rows().unwrap();
        assert_eq!(stmt.metrics().rows_written, 2);

        stmt.reset_metrics();
        assert_eq!(stmt.metrics().rows_written, 0);
    }

    #[test]
    fn test_seek_metrics_separate_index_and_table_work() {
        let conn = open_test_connection().unwrap();
        conn.execute("CREATE TABLE t(a, b)").unwrap();
        conn.execute("CREATE INDEX t_a ON t(a)").unwrap();
        conn.execute("INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)")
            .unwrap();

        let mut stmt = conn.prepare("SELECT b FROM t WHERE a = 2").unwrap();
        stmt.run_collect_rows().unwrap();
        let metrics = stmt.metrics();

        assert_eq!(metrics.btree_seeks, 2);
        assert_eq!(metrics.btree_table_seeks, 1);
        assert_eq!(metrics.btree_index_seeks, 1);
        assert_eq!(metrics.btree_deferred_seeks, 1);
    }

    #[test]
    fn test_correlated_subquery_runs_after_selective_join() {
        let conn = open_test_connection().unwrap();
        conn.execute("CREATE TABLE outer_rows(id INTEGER PRIMARY KEY, allowed_id INTEGER)")
            .unwrap();
        conn.execute("CREATE TABLE allowed(id INTEGER PRIMARY KEY, enabled INTEGER)")
            .unwrap();
        conn.execute("CREATE TABLE inner_rows(outer_id INTEGER, value INTEGER)")
            .unwrap();
        conn.execute("CREATE INDEX inner_outer_id ON inner_rows(outer_id)")
            .unwrap();
        conn.execute("INSERT INTO allowed VALUES (1, 0), (2, 1)")
            .unwrap();
        conn.execute("INSERT INTO outer_rows VALUES (1, 1), (2, 1), (3, 2)")
            .unwrap();
        conn.execute(
            "INSERT INTO inner_rows
             SELECT id, CASE WHEN id = 3 THEN 0 ELSE id END FROM outer_rows",
        )
        .unwrap();

        let mut stmt = conn
            .prepare(
                "SELECT o.id
                 FROM outer_rows o CROSS JOIN allowed a
                 WHERE a.id = o.allowed_id
                   AND a.enabled = 1
                   AND EXISTS (
                       SELECT 1 FROM inner_rows i
                       WHERE i.outer_id = o.id AND i.value <> o.id
                   )",
            )
            .unwrap();
        let rows = stmt.run_collect_rows().unwrap();

        assert_eq!(rows, vec![vec![Value::from_i64(3)]]);
        assert_eq!(stmt.metrics().btree_index_seeks, 1);
    }

    #[test]
    fn test_run_with_row_callback_nonblock_collects_all_rows() {
        let conn = open_test_connection().unwrap();
        conn.execute("CREATE TABLE t(x)").unwrap();
        conn.execute("INSERT INTO t VALUES (1), (2), (3), (4), (5)")
            .unwrap();

        let io = conn.db.io.clone();
        let mut stmt = conn.prepare("SELECT x FROM t ORDER BY x").unwrap();

        // Drive the non-blocking runner via the IOResult loop, exactly as a
        // state-machine caller would: collect into an accumulator that persists
        // across yields and wait on each yielded completion.
        let mut collected: Vec<i64> = Vec::new();
        loop {
            let res = stmt
                .run_with_row_callback_nonblock(|row| {
                    collected.push(row.get::<i64>(0)?);
                    Ok(())
                })
                .unwrap();
            match res {
                crate::IOResult::Done(()) => break,
                crate::IOResult::IO(c) => c.wait(io.as_ref()).unwrap(),
            }
        }
        assert_eq!(collected, vec![1, 2, 3, 4, 5]);
    }

    #[test]
    fn test_run_ignore_rows_nonblock_completes() {
        let conn = open_test_connection().unwrap();
        conn.execute("CREATE TABLE t(x)").unwrap();

        let io = conn.db.io.clone();
        let mut stmt = conn.prepare("INSERT INTO t VALUES (1), (2)").unwrap();
        loop {
            match stmt.run_ignore_rows_nonblock().unwrap() {
                crate::IOResult::Done(()) => break,
                crate::IOResult::IO(c) => c.wait(io.as_ref()).unwrap(),
            }
        }
        assert_eq!(stmt.metrics().rows_written, 2);
    }

    #[test]
    fn test_metrics_include_subprogram_writes() {
        let conn = open_test_connection().unwrap();
        conn.execute("CREATE TABLE src(x)").unwrap();
        conn.execute("CREATE TABLE log(x)").unwrap();
        conn.execute(
            "CREATE TRIGGER src_log AFTER INSERT ON src BEGIN INSERT INTO log VALUES (new.x); END",
        )
        .unwrap();

        let mut stmt = conn.prepare("INSERT INTO src VALUES (1), (2)").unwrap();
        stmt.run_ignore_rows().unwrap();

        assert_eq!(
            stmt.metrics().rows_written,
            6,
            "cumulative metrics should include root and trigger writes"
        );
    }

    /// A versioned database holding `t` with row 1 (`'seven'`, `x'0102'`) and row 4 (a text
    /// longer than a page, so its record overflows), and `sql` prepared and run once on it so the
    /// fast path's schema check is warm.
    fn fast_point_fixture(
        dir: &tempfile::TempDir,
        sql: &str,
    ) -> (Arc<Database>, Arc<crate::Connection>, Statement) {
        let io = Arc::new(crate::PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            dir.path().join("point.db").to_str().unwrap(),
            crate::OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true)),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, i INTEGER, r REAL, s TEXT, b BLOB)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1, 7, 2.5, 'seven', x'0102')")
            .unwrap();
        conn.execute(format!(
            "INSERT INTO t VALUES (4, 4, 4.5, '{}', x'04')",
            "x".repeat(6000)
        ))
        .unwrap();
        let mut stmt = conn.prepare(sql).unwrap();
        bind_point(&mut stmt, 1);
        stmt.run_collect_rows().unwrap();
        stmt.reset().unwrap();
        (db, conn, stmt)
    }

    fn bind_point(stmt: &mut Statement, id: i64) {
        stmt.bind_at(std::num::NonZeroUsize::new(1).unwrap(), Value::from_i64(id))
            .unwrap();
    }

    /// `stmt`'s rows, stepped to the end, each value as its `Debug` text.
    fn stepped_rows(stmt: &mut Statement) -> Vec<Vec<String>> {
        stmt.run_collect_rows()
            .unwrap()
            .into_iter()
            .map(|row| row.iter().map(|v| format!("{v:?}")).collect())
            .collect()
    }

    /// Streams `stmt`'s bound lookup while its read is paused before it pins its snapshot, running
    /// `meanwhile` there; the stream's outcome and the values it handed, as `Debug` text.
    fn stream_paused(
        conn: &Arc<crate::Connection>,
        stmt: &mut Statement,
        meanwhile: impl FnOnce() + Send,
    ) -> (Result<Option<bool>>, Vec<String>) {
        let (entered, release) = conn.main_versioned().unwrap().pause_next_fast_read();
        std::thread::scope(|s| {
            s.spawn(move || {
                entered.recv().unwrap();
                meanwhile();
                release.send(()).unwrap();
            });
            let mut handed = Vec::new();
            let streamed = stmt.try_stream_point_fast(|_, value| {
                handed.push(format!("{:?}", value.to_owned()?));
                Ok(())
            });
            (streamed, handed)
        })
    }

    /// Do: interrupt the connection while a streamed lookup's read is under way (the statement is
    /// its running root, so the interrupt is taken), for a row the read finds and for one it
    /// leaves to the VDBE (an overflowing record). Expect: the run ends `Err(Interrupt)`, no
    /// value handed, rather than the interrupt being dropped as the statement goes idle (an
    /// `Ok(None)` the caller would step to a row); after a reset the lookup answers its row
    /// (`AC-NS.2.1`).
    #[test]
    fn rowid_point_lookup_stream_ends_its_run_on_an_interrupt_taken_during_it() {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn, mut stmt) = fast_point_fixture(&dir, "SELECT id, s FROM t WHERE id = ?");
        for id in [1i64, 4] {
            stmt.reset().unwrap();
            bind_point(&mut stmt, id);
            let interrupter = Arc::clone(&conn);
            let (streamed, handed) = stream_paused(&conn, &mut stmt, move || {
                interrupter.interrupt();
                assert!(
                    interrupter.is_interrupted(),
                    "the running lookup takes the interrupt"
                );
            });
            assert!(
                matches!(streamed, Err(LimboError::Interrupt)),
                "id {id}: the interrupt ends the run: {streamed:?}"
            );
            assert!(
                handed.is_empty(),
                "id {id}: an interrupted run hands nothing"
            );
            assert!(
                !conn.is_interrupted(),
                "id {id}: the interrupt ended with the run"
            );
            stmt.reset().unwrap();
            bind_point(&mut stmt, id);
            let rows = stepped_rows(&mut stmt);
            assert_eq!(rows.len(), 1, "id {id}: after a reset the row is read");
            assert_eq!(rows[0][0], format!("{:?}", Value::from_i64(id)));
        }
    }

    /// Steps `stmt`'s bound lookup once while its fast read is paused before it pins its
    /// snapshot, running `meanwhile` there.
    fn step_paused(
        conn: &Arc<crate::Connection>,
        stmt: &mut Statement,
        meanwhile: impl FnOnce() + Send,
    ) -> Result<StepResult> {
        let (entered, release) = conn.main_versioned().unwrap().pause_next_fast_read();
        std::thread::scope(|s| {
            s.spawn(move || {
                entered.recv().unwrap();
                meanwhile();
                release.send(()).unwrap();
            });
            stmt.step()
        })
    }

    /// Do: interrupt the connection while a stepped lookup's fast read is under way (the
    /// statement is its running root, so the interrupt is taken), for a row the read finds, a
    /// rowid it does not hold, and a row it leaves to the VDBE (an overflowing record), then
    /// step again without a reset. Expect: both steps answer `Interrupt`, never the row or
    /// `Done`, with no row shown, and the interrupt ends with the run; after a reset the
    /// lookup answers as before (`AC-NS.2.1`).
    #[test]
    fn rowid_point_lookup_step_ends_its_run_on_an_interrupt_taken_during_its_read() {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn, mut stmt) = fast_point_fixture(&dir, "SELECT id, s FROM t WHERE id = ?");
        for (id, rows_after_reset) in [(1i64, 1usize), (2, 0), (4, 1)] {
            stmt.reset().unwrap();
            bind_point(&mut stmt, id);
            let interrupter = Arc::clone(&conn);
            let stepped = step_paused(&conn, &mut stmt, move || {
                interrupter.interrupt();
                assert!(
                    interrupter.is_interrupted(),
                    "the running lookup takes the interrupt"
                );
            });
            assert!(
                matches!(stepped, Ok(StepResult::Interrupt)),
                "id {id}: the interrupt ends the run: {stepped:?}"
            );
            assert!(
                !conn.is_interrupted(),
                "id {id}: the interrupt ended with the run"
            );
            assert!(stmt.row().is_none(), "id {id}: no row is shown");
            assert_eq!(
                stmt.execution_state(),
                ProgramExecutionState::Interrupted,
                "id {id}"
            );
            let again = stmt.step();
            assert!(
                matches!(again, Ok(StepResult::Interrupt)),
                "id {id}: the run stays interrupted until its reset: {again:?}"
            );
            stmt.reset().unwrap();
            bind_point(&mut stmt, id);
            let rows = stepped_rows(&mut stmt);
            assert_eq!(rows.len(), rows_after_reset, "id {id}: after a reset");
            if let Some(row) = rows.first() {
                assert_eq!(row[0], format!("{:?}", Value::from_i64(id)));
            }
        }
    }

    /// Do: step a lookup to the row the fast path found, then interrupt the statement, or the
    /// connection it is the running root of, before stepping again, twice without a reset.
    /// Expect: both steps answer `Interrupt`, never `Done` or the row again, with no row shown,
    /// and the interrupt ends with the run; after a reset the lookup answers its row
    /// (`AC-NS.2.1`).
    #[test]
    fn rowid_point_lookup_step_ends_its_run_on_an_interrupt_after_its_row() {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn, mut stmt) = fast_point_fixture(&dir, "SELECT id, s FROM t WHERE id = ?");
        for interrupt_connection in [false, true] {
            stmt.reset().unwrap();
            bind_point(&mut stmt, 1);
            assert!(matches!(stmt.step(), Ok(StepResult::Row)));
            assert_eq!(
                stmt.fast_rowid_state,
                FastRowidState::YieldedRow,
                "the row came from the fast path"
            );
            if interrupt_connection {
                conn.interrupt();
                assert!(
                    conn.is_interrupted(),
                    "the running lookup takes the interrupt"
                );
            } else {
                stmt.interrupt();
            }
            let stepped = stmt.step();
            assert!(
                matches!(stepped, Ok(StepResult::Interrupt)),
                "connection {interrupt_connection}: the interrupt ends the run: {stepped:?}"
            );
            assert!(
                !conn.is_interrupted(),
                "connection {interrupt_connection}: the interrupt ended with the run"
            );
            assert!(
                stmt.row().is_none(),
                "connection {interrupt_connection}: no row is shown"
            );
            assert_eq!(
                stmt.execution_state(),
                ProgramExecutionState::Interrupted,
                "connection {interrupt_connection}"
            );
            let again = stmt.step();
            assert!(
                matches!(again, Ok(StepResult::Interrupt)),
                "connection {interrupt_connection}: the run stays interrupted until its reset, \
                 never showing its row twice: {again:?}"
            );
            stmt.reset().unwrap();
            bind_point(&mut stmt, 1);
            let rows = stepped_rows(&mut stmt);
            assert_eq!(rows.len(), 1, "after a reset the row is read");
            assert_eq!(rows[0][0], format!("{:?}", Value::from_i64(1)));
        }
    }

    /// Do: drop a column the lookup does not name, on another connection, while a streamed
    /// lookup's read is paused past its first schema cookie check. Expect: the read sees the new
    /// schema's cookie and leaves the run to the VDBE (`Ok(None)`, nothing handed), which
    /// prepares it again and answers the row's own values, never the old plan's decoding of the
    /// rewritten record (`AC-NS.2.1`).
    #[test]
    fn rowid_point_lookup_stream_leaves_the_run_to_the_vdbe_when_a_column_drops_as_it_pins() {
        let dir = tempfile::tempdir().unwrap();
        let (db, conn, mut stmt) = fast_point_fixture(&dir, "SELECT id, s, b FROM t WHERE id = ?");
        bind_point(&mut stmt, 1);
        let (streamed, handed) = stream_paused(&conn, &mut stmt, move || {
            let other = db
                .connect(ConnectOpts::new().with_versioned_storage())
                .unwrap();
            other.execute("ALTER TABLE t DROP COLUMN i").unwrap();
        });
        assert!(
            matches!(streamed, Ok(None)),
            "the read under the new schema is the VDBE's: {streamed:?} handed {handed:?}"
        );
        assert!(handed.is_empty(), "nothing handed: {handed:?}");
        assert_eq!(
            stepped_rows(&mut stmt),
            vec![vec![
                format!("{:?}", Value::from_i64(1)),
                format!("{:?}", Value::from_text("seven")),
                format!("{:?}", Value::Blob(vec![1, 2])),
            ]],
            "the VDBE answers the row's own values"
        );
    }

    /// Do: give a streamed lookup's run a timeout override (no limit, then an hour) on a
    /// connection with a query timeout, let the stream serve the run, then look at the next run's
    /// timeout; then give a run an override under which the stream declines. Expect: a served
    /// run's override ends with it, as a reset ends a stepped run's, so the next run takes the
    /// connection's timeout; a declined run keeps its override for the step that runs it
    /// (`AC-NS.2.1`).
    #[test]
    fn rowid_point_lookup_stream_ends_a_runs_timeout_override_with_the_run() {
        let dir = tempfile::tempdir().unwrap();
        let (_db, conn, mut stmt) = fast_point_fixture(&dir, "SELECT id, s FROM t WHERE id = ?");
        let connection_timeout = std::time::Duration::from_secs(60);
        conn.set_query_timeout(connection_timeout);
        for one_shot in [None, Some(std::time::Duration::from_secs(3600))] {
            stmt.set_query_timeout_override(Some(one_shot));
            assert_eq!(stmt.query_timeout(), one_shot, "the run takes its override");
            bind_point(&mut stmt, 1);
            assert_eq!(
                stmt.try_stream_point_fast(|_, _| Ok(())).unwrap(),
                Some(true),
                "{one_shot:?}: the stream serves the run"
            );
            assert_eq!(
                stmt.query_timeout(),
                Some(connection_timeout),
                "{one_shot:?}: the next run takes the connection's timeout"
            );
        }
        stmt.set_query_timeout_override(Some(Some(std::time::Duration::ZERO)));
        bind_point(&mut stmt, 1);
        assert_eq!(stmt.try_stream_point_fast(|_, _| Ok(())).unwrap(), None);
        assert_eq!(
            stmt.query_timeout(),
            Some(std::time::Duration::ZERO),
            "a declined run keeps its override"
        );
    }

    /// W3-2-FIX (`P4`): `leaf_batch_plan` is gated strictly per escrowed tree
    /// (`PreparedProgram::touches_escrowed_tree`), NOT database-wide: promoting an escrow column
    /// on `acct` strips `leaf_batch_plan` only for scans touching `acct`, while scans of an
    /// unrelated table `plain` keep their `leaf_batch_plan` intact.
    #[test]
    fn rowid_point_lookup_leaf_batch_gating_is_per_escrowed_tree() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("per_tree_leaf_batch.db");
        let io = Arc::new(crate::PlatformIO::new().unwrap());
        let db = crate::Database::open(
            io,
            path.to_str().unwrap(),
            crate::OpenOptions::new(Arc::new(crate::SqliteDialect))
                .db_opts(crate::DatabaseOpts::new().with_without_rowid(true)),
        )
        .unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.set_vectorized_scans(true);
        conn.execute("CREATE TABLE acct (id INTEGER PRIMARY KEY, bal INTEGER NOT NULL)")
            .unwrap();
        conn.execute("CREATE TABLE plain (id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        conn.execute("INSERT INTO acct VALUES (1, 100)").unwrap();
        conn.execute("INSERT INTO plain VALUES (1, 10), (2, 20)")
            .unwrap();

        let stmt_acct_before = conn.prepare("SELECT SUM(bal) FROM acct").unwrap();
        assert!(
            stmt_acct_before.program.leaf_batch_plan.is_some(),
            "non-escrowed `acct` must build a leaf_batch_plan when vectorized_scans is enabled"
        );
        drop(stmt_acct_before);

        let switch = conn.main_versioned().unwrap();
        let acct_root = conn
            .schema
            .read()
            .get_btree_table("acct")
            .unwrap()
            .root_page;
        let acct_tree = u64::try_from(acct_root).unwrap();
        let storage = conn.versioned_storage().unwrap();
        let db_v = storage.db();
        db_v.v.enable_escrow(8).unwrap();
        let rowid1 = (1i64 as u64 ^ (1u64 << 63)).to_be_bytes();
        db_v.register_escrow_column(
            &mut crate::storage::versioned::blink::Descender::new(),
            acct_tree,
            &rowid1,
            1,
            crate::storage::versioned::escrow_bamboo::IntDomain::Int8,
        )
        .unwrap()
        .unwrap();

        let stmt_acct = conn.prepare("SELECT SUM(bal) FROM acct").unwrap();
        let stmt_plain = conn.prepare("SELECT SUM(v) FROM plain").unwrap();
        assert!(
            stmt_acct.program.touches_escrowed_tree(switch),
            "query touching escrowed `acct` must report touches_escrowed_tree == true"
        );
        assert!(
            stmt_acct.program.leaf_batch_plan.is_none(),
            "escrowed `acct` must have leaf_batch_plan suppressed"
        );
        assert!(
            !stmt_plain.program.touches_escrowed_tree(switch),
            "query touching unrelated `plain` must report touches_escrowed_tree == false"
        );
        assert!(
            stmt_plain.program.leaf_batch_plan.is_some(),
            "unrelated `plain` must keep its leaf_batch_plan intact"
        );
    }
}
