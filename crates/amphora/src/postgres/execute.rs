//! A session's statements on an engine connection of the PostgreSQL dialect (docs/design/postgres.md,
//! section 11's unit 9): a Query's text is parsed, analyzed and lowered into the engine's statement,
//! which runs there, and its answer is written as PostgreSQL 19 writes it, RowDescription, DataRow and
//! CommandComplete, under 19's transaction rules. The extended protocol's messages (unit 10) are
//! [`super::portal`]'s.

use std::borrow::Cow;
use std::cell::{Cell, RefCell, RefMut};
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::fmt::Write as _;
use std::num::NonZero;
use std::sync::atomic::{AtomicU64, Ordering as AtomicOrdering};
use std::sync::{Arc, Condvar, Mutex, PoisonError, Weak};
use std::task::{Context, Poll, Waker};
use std::thread;
use std::time::{Duration, Instant};

use amphora_engine::dialect::postgres::{from_engine, to_engine};
use amphora_engine::storage::versioned::blink::Descender;
use amphora_engine::storage::versioned::cursor::rowid_key;
use amphora_engine::storage::versioned::escrow_bamboo::{
    EscrowEligibility, EscrowSpec, Guard, IntDomain, classify_escrow_spec_bounds,
    patch_record_int_column, read_record_int_column,
};
use amphora_engine::storage::versioned::memory::Source;
use amphora_engine::storage::versioned::overflow;
use amphora_engine::storage::versioned::redo::Op as RedoOp;
use amphora_engine::storage::versioned::switch::{DurableFence, Level, Storage};
use amphora_engine::storage::versioned::txn_policy::TxnPolicy;
use amphora_engine::storage::versioned::version::{
    OverlayLookup, ResolvedCommit, SharedSpeculative, VersionedOverlay,
};
use amphora_engine::types::ImmutableRecord;
use amphora_engine::{
    BulkInsertOpts, CompletionError, ConnectOpts, Connection, FkCheckMode, LimboError, PlatformIO,
    PostgresDialect, Statement, StepResult, Value,
};
use amphora_engine_parser::ast as engine_ast;
use amphora_engine_parser::parser::Parser as EngineParser;
use amphora_pg_analysis::datetime::TimeZone;
use amphora_pg_analysis::stmt::Command;
use amphora_pg_analysis::utility::{Effect, Utility};
use amphora_pg_analysis::{
    Column, Error, Field, Query as Analyzed, Relations, Value as PgValue, analyze, binary, fields,
    input, output, utility,
};
use amphora_pg_catalog::data::{PG_TYPE, type_oid};
use amphora_pg_catalog::{Datum, PG_CATALOG_NAMESPACE, SearchPath, catalog_by_oid, catalog_named};
use amphora_pg_parser::gram::{self, Parsed};
use amphora_pg_parser::lex::{Lexer as PgLexer, Value as PgLexValue};
use amphora_pg_parser::scan_tokens;
use amphora_pg_parser::tree::{
    LockStrength, LockWait, Node, NodeId, TransactionStmtKind, Tree, Val,
};

use super::catalog::{
    ACTIVE_SQL_TRANSACTION, ADMIN_SHUTDOWN, KeyMap, OnlineDdlSpec, POSTGRES_DB_NAME, PgCatalog,
    rewrite_catalog_queries,
};
use super::coalesce::{
    CoalesceOutcome, CoalesceTicket, Coalescer, CoalescerInner, TableStaging, WaveKey, WaveSession,
    build_wave_key, check_table_eligibility, eligible_simple_insert_target, is_guc_sensitive_type,
    is_plain_single_row_insert_ast,
};
use super::copy::{CopyIn, Then};
use super::databases::{DatabaseOpWaiter, DatabaseTarget, LiveRanges, PgDatabase, PgDatabases};
use super::extended::{FormatSpec, Message, Object, Paired, Values, text as pg_text};
use super::gather::{
    GatherPlan, GatherPlanRequest, GatherPortalCursor, GatheredResult, ShardFanoutPlan,
    describe_gather_select, execute_coordinator_join, merge_shard_fanout, needs_gather_rewrite,
    needs_gather_rewrite_sql, plan_gather_select, validate_gather_supported,
};
use super::host::{CATALOG_TABLE_NAME, DatabaseOpDone, OnlineDdlRequest, run_online_ddl};
use super::portal::{
    AnyKeysScratch, Compiled, FusedInsertPlan, Keep, LoweredStmt, PairedKind, Portal, Portals,
    PreparedId, PreparedStore, RowLockStmt, SelectBatchScratch, StmtSource, TxnControl,
    TxnPlanScratch, bind_lowered, collect, setting_field, stored_row_bytes,
};
use super::ranges::{
    KeyValue, RangePlan, RouteDecision, RouteInputs, StatementKeyExtractor,
    route_statement_with_inputs,
};
use super::remote::{
    AsyncResolveJob, FailedMultiGroupAbortArgs, LocalGroupOpenAtArgs, LocalGroupTxn,
    MultiGroupAbortOutcome, RemoteIsolation, RemotePgHub, RemotePgReply, RemotePgRequest,
    RemoteReqKind, RemoteRpcWaiter, RemoteStmt, RemoteTxnId, check_local_read_snapshot_ts,
    check_local_read_snapshot_ts_post, decode_pg_intent_conflict_pg_error,
    decode_wire_select_result, encode_wire_row_description, encode_wire_select_result,
    extract_wire_error, is_stale_schema_pg_error, stale_schema_pg_error,
    unknown_txn_outcome_pg_error, validate_local_shard_schema_fence,
};
use super::session::{Copy, Flow, Statements, TxStatus, WaitLimits};
use super::settings::{Settings, Transactional, level_name, level_named};
use super::wire::{self, PgError, Severity, SqlState};
use crate::database::replicated::ReplicaWaiter;
use crate::memory::{Budget, Charge, Lease, Use};
use crate::replication::readsets::LogicalReadSet;
use crate::replication::{
    AppliedReadPoint, PG_INTENT_CONFLICT_WHAT, PG_INTENT_DECISION_MISMATCH_WHAT, PgAnchorStatus,
    PgIntentConflict, PgIntentOp, PgIntentOutcome, PgIntentPriority, PgIntentTxnId,
    Prepared as ReplicatedPrepared, PublishedReadPoint, RangeFenceOp, ReplicaHandle, RouteFence,
    STALE_RANGE_WHAT, STALE_SCHEMA_WHAT, Written, advance_hlc_ns, decode_pg_intent_conflict,
    is_stale_range_refusal,
};
use crate::reshard::{GroupId, NodeId as ReshardNodeId};
use crate::schema_f1::JobGoal;
use hyper_durable::Point;

/// Shared Raft replica context attached to a replicated PostgreSQL 19 [`Database`] / [`Executor`].
#[derive(Clone)]
pub(crate) struct PgReplica {
    handle: ReplicaHandle,
    catalog_epoch: Arc<AtomicU64>,
    published: Arc<PublishedReadPoint>,
    deadline: Duration,
}

/// Active speculative Raft write capture pinned on a PG [`Executor`] session.
/// `held` is refunded only after `written` and `overlay` drop.
struct ReplicatedSpec {
    /// The snapshot of the first statement that wrote: its commit is checked against every commit
    /// since.
    base: Point,
    orig_schema_cookie: u32,
    initial_pg_next_oid: u32,
    /// The log index and the storage generation of the snapshot the open capture reads.
    read_index: u64,
    read_gen: u64,
    /// What its statements of earlier snapshots wrote (READ COMMITTED), and the overlay that shows
    /// it to the ones after them.
    written: Vec<Written>,
    overlay: Option<Arc<VersionedOverlay>>,
    /// Live overlay handle for the currently open speculative step (enables zero-read-pollution
    /// lookup for blind commutative `Op::EscrowAdd` staging).
    active_overlay: SharedSpeculative,
    /// Whether it changed the catalog: its statements then read one snapshot from there on, and its
    /// commit is checked for all it read since, as [`Executor::change_schema`] has it.
    changed_catalog: bool,
    held: HeldBytes,
}

/// A READ COMMITTED transaction the server began for one Query or one Execute, whose replies are
/// all held: run again if its commit is refused.
enum Again {
    Query(Query),
    Execute(LoneExecute),
}

/// The Execute an extended cycle's only held reply answers.
struct LoneExecute {
    portal: String,
    max_rows: i32,
    /// When it stops being run again ([`Executor::try_again`]): set by its first refusal.
    until: Option<Instant>,
}

/// Owned Extended Query message held across a single non-blocking Raft `ReadIndex` round-trip.
enum OwnedExtendedMessage {
    Parse {
        statement: String,
        sql: String,
        types: Vec<u32>,
    },
    Bind {
        portal: String,
        statement: String,
        raw_values: Vec<u8>,
    },
    Describe(OwnedObject),
    Execute {
        portal: String,
        max_rows: i32,
    },
    Close(OwnedObject),
}

impl OwnedExtendedMessage {
    fn heap_bytes(&self) -> usize {
        match self {
            Self::Parse {
                statement,
                sql,
                types,
            } => statement
                .len()
                .saturating_add(sql.len())
                .saturating_add(std::mem::size_of_val(types.as_slice())),
            Self::Bind {
                portal,
                statement,
                raw_values,
            } => portal
                .len()
                .saturating_add(statement.len())
                .saturating_add(raw_values.len()),
            Self::Describe(OwnedObject::Statement(name) | OwnedObject::Portal(name))
            | Self::Close(OwnedObject::Statement(name) | OwnedObject::Portal(name)) => name.len(),
            Self::Execute { portal, .. } => portal.len(),
        }
    }
}

/// Whether the Query is one COMMIT or ROLLBACK by itself, which reads nothing.
fn ends_block(sql: &str) -> bool {
    let mut words = sql.trim_matches(|c: char| c == ';' || c.is_ascii_whitespace());
    for tail in ["work", "transaction"] {
        if let Some(at) = words.len().checked_sub(tail.len())
            && words
                .get(at..)
                .is_some_and(|end| end.eq_ignore_ascii_case(tail))
        {
            words = words.get(..at).unwrap_or_default().trim_end();
        }
    }
    ["commit", "end", "rollback", "abort"]
        .iter()
        .any(|word| words.eq_ignore_ascii_case(word))
}

fn is_pure_tx_control(sql: &str) -> bool {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.contains(';') {
        return false;
    }
    if ends_block(trimmed) {
        return true;
    }
    [
        "begin",
        "begin work",
        "begin transaction",
        "start transaction",
    ]
    .iter()
    .any(|word| trimmed.eq_ignore_ascii_case(word))
}

/// The bytes a resolved row operation holds.
fn op_bytes(op: &amphora_engine::storage::versioned::redo::Op) -> usize {
    use amphora_engine::storage::versioned::redo::Op;
    let row = match op {
        Op::Put { key, value, .. } => key.len().saturating_add(value.len()),
        Op::Remove { key, .. } | Op::EscrowAdd { key, .. } => key.len(),
        Op::Ordered { order, .. } => order.len(),
        Op::Made { .. } | Op::Dropped { .. } | Op::Header(_) | Op::EpochSeal { .. } => 0,
    };
    std::mem::size_of::<Op>().saturating_add(row)
}

#[derive(Clone, Copy)]
enum PgEscrowRoute {
    Rowid,
    UniqueIntIndex(u64),
}

fn pg_col_escrow_domain(col: &amphora_engine::schema::Column) -> Option<IntDomain> {
    if col.is_generated() || col.array_dimensions() != 0 || !col.ty_params.is_empty() {
        return None;
    }
    let ct = amphora_pg_catalog::column_type(&col.ty_str, &[]).ok()?;
    match ct.oid {
        type_oid::INT4 => Some(IntDomain::Int4),
        type_oid::INT8 => Some(IntDomain::Int8),
        _ => None,
    }
}

fn pg_pk_fits_column_domain(col: &amphora_engine::schema::Column, value: i64) -> bool {
    if col.array_dimensions() != 0 || !col.ty_params.is_empty() {
        return false;
    }
    let Ok(ct) = amphora_pg_catalog::column_type(&col.ty_str, &[]) else {
        return false;
    };
    match ct.oid {
        type_oid::INT2 => i16::try_from(value).is_ok(),
        type_oid::INT4 => i32::try_from(value).is_ok(),
        type_oid::INT8 => true,
        _ => false,
    }
}

fn peel_engine_parens(mut expr: &engine_ast::Expr) -> &engine_ast::Expr {
    while let engine_ast::Expr::Parenthesized(inner) = expr {
        match inner.as_slice() {
            [only] => expr = only.as_ref(),
            _ => break,
        }
    }
    expr
}

fn extract_engine_i64_operand(
    expr: &engine_ast::Expr,
    param: &dyn Fn(std::num::NonZeroU32) -> Option<i64>,
) -> Option<i64> {
    let mut negated = false;
    let mut cur = peel_engine_parens(expr);
    let raw = loop {
        match cur {
            engine_ast::Expr::Unary(engine_ast::UnaryOperator::Negative, inner) => {
                negated = !negated;
                cur = peel_engine_parens(inner);
            }
            engine_ast::Expr::Unary(engine_ast::UnaryOperator::Positive, inner) => {
                cur = peel_engine_parens(inner);
            }
            engine_ast::Expr::Literal(engine_ast::Literal::Numeric(text)) => {
                break text.parse::<i64>().ok()?;
            }
            engine_ast::Expr::Variable(variable) => break param(variable.index)?,
            _ => return None,
        }
    };
    if negated {
        raw.checked_neg()
    } else {
        Some(raw)
    }
}

fn strip_simple_leaf_qualifier(
    expr: &engine_ast::Expr,
    table_name: &str,
    alias: Option<&str>,
) -> Option<engine_ast::Expr> {
    let cur = peel_engine_parens(expr);
    match cur {
        engine_ast::Expr::Id(_)
        | engine_ast::Expr::Name(_)
        | engine_ast::Expr::Literal(_)
        | engine_ast::Expr::Variable(_) => Some(cur.clone()),
        engine_ast::Expr::Qualified(tbl, col) => {
            let matches_tbl = tbl.as_str().eq_ignore_ascii_case(table_name)
                || alias.is_some_and(|a| tbl.as_str().eq_ignore_ascii_case(a));
            matches_tbl.then(|| engine_ast::Expr::Id(col.clone()))
        }
        engine_ast::Expr::Unary(
            op @ (engine_ast::UnaryOperator::Positive | engine_ast::UnaryOperator::Negative),
            inner,
        ) => {
            let inner = peel_engine_parens(inner);
            match inner {
                engine_ast::Expr::Literal(engine_ast::Literal::Numeric(_))
                | engine_ast::Expr::Variable(_) => {
                    Some(engine_ast::Expr::Unary(*op, Box::new(inner.clone())))
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn strip_pg_arith_or_leaf(
    expr: &engine_ast::Expr,
    table_name: &str,
    alias: Option<&str>,
) -> Option<engine_ast::Expr> {
    let cur = peel_engine_parens(expr);
    if let engine_ast::Expr::Binary(
        lhs,
        op @ (engine_ast::Operator::Add | engine_ast::Operator::Subtract),
        rhs,
    ) = cur
    {
        let nl = strip_simple_leaf_qualifier(lhs, table_name, alias)?;
        let nr = strip_simple_leaf_qualifier(rhs, table_name, alias)?;
        return Some(engine_ast::Expr::Binary(Box::new(nl), *op, Box::new(nr)));
    }
    strip_simple_leaf_qualifier(cur, table_name, alias)
}

fn normalize_pg_escrow_set_expr(
    expr: &engine_ast::Expr,
    table_name: &str,
    alias: Option<&str>,
    target_domain: IntDomain,
) -> Option<engine_ast::Expr> {
    const PG_PROC_INT4PL: &str = "pg_proc_177";
    const PG_PROC_INT4MI: &str = "pg_proc_181";
    const PG_PROC_INT8PL: &str = "pg_proc_463";
    const PG_PROC_INT8MI: &str = "pg_proc_464";

    let cur = peel_engine_parens(expr);
    match cur {
        engine_ast::Expr::FunctionCall {
            name,
            distinctness: None,
            args,
            filter_over:
                engine_ast::FunctionTail {
                    filter_clause: None,
                    over_clause: None,
                },
            ..
        } if args.len() == 2 => {
            let fn_name = name.as_str();
            let (op, proc_domain) = if fn_name.eq_ignore_ascii_case(PG_PROC_INT4PL) {
                (engine_ast::Operator::Add, IntDomain::Int4)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT4MI) {
                (engine_ast::Operator::Subtract, IntDomain::Int4)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT8PL) {
                (engine_ast::Operator::Add, IntDomain::Int8)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT8MI) {
                (engine_ast::Operator::Subtract, IntDomain::Int8)
            } else {
                return None;
            };
            if proc_domain != target_domain {
                return None;
            }
            let lhs = strip_simple_leaf_qualifier(args.first()?, table_name, alias)?;
            let rhs = strip_simple_leaf_qualifier(args.get(1)?, table_name, alias)?;
            Some(engine_ast::Expr::Binary(Box::new(lhs), op, Box::new(rhs)))
        }
        engine_ast::Expr::Binary(
            lhs,
            op @ (engine_ast::Operator::Add | engine_ast::Operator::Subtract),
            rhs,
        ) => {
            let nl = strip_simple_leaf_qualifier(lhs, table_name, alias)?;
            let nr = strip_simple_leaf_qualifier(rhs, table_name, alias)?;
            Some(engine_ast::Expr::Binary(Box::new(nl), *op, Box::new(nr)))
        }
        _ => None,
    }
}

fn strip_pg_table_qualifiers(
    where_expr: &engine_ast::Expr,
    table_name: &str,
    alias: Option<&str>,
) -> Option<engine_ast::Expr> {
    let mut work: Vec<&engine_ast::Expr> = vec![where_expr];
    let mut normalized_terms: Vec<engine_ast::Expr> = Vec::new();
    while let Some(node) = work.pop() {
        match peel_engine_parens(node) {
            engine_ast::Expr::Binary(lhs, engine_ast::Operator::And, rhs) => {
                work.push(rhs);
                work.push(lhs);
            }
            engine_ast::Expr::Binary(lhs, op, rhs) => {
                let nl = strip_pg_arith_or_leaf(lhs, table_name, alias)?;
                let nr = strip_pg_arith_or_leaf(rhs, table_name, alias)?;
                normalized_terms.push(engine_ast::Expr::Binary(Box::new(nl), *op, Box::new(nr)));
            }
            _ => return None,
        }
    }
    let mut iter = normalized_terms.into_iter();
    let mut acc = iter.next()?;
    for term in iter {
        acc = engine_ast::Expr::Binary(Box::new(acc), engine_ast::Operator::And, Box::new(term));
    }
    Some(acc)
}

fn extract_pg_escrow_pk<'a>(
    bt: &'a amphora_engine::schema::BTreeTable,
    schema: &amphora_engine::schema::Schema,
    target_logical_idx: usize,
    norm_where: &engine_ast::Expr,
    param: &dyn Fn(std::num::NonZeroU32) -> Option<i64>,
) -> Option<(&'a str, i64, PgEscrowRoute)> {
    let rowid_alias = bt.get_rowid_alias_column();
    let mut work: Vec<&engine_ast::Expr> = vec![norm_where];
    let mut found: Option<(&'a str, i64, PgEscrowRoute)> = None;
    while let Some(node) = work.pop() {
        match peel_engine_parens(node) {
            engine_ast::Expr::Binary(lhs, engine_ast::Operator::And, rhs) => {
                work.push(rhs);
                work.push(lhs);
            }
            engine_ast::Expr::Binary(lhs, engine_ast::Operator::Equals, rhs) => {
                let (col_ident, pk_val) = match (
                    peel_engine_parens(lhs),
                    extract_engine_i64_operand(rhs, param),
                    peel_engine_parens(rhs),
                    extract_engine_i64_operand(lhs, param),
                ) {
                    (engine_ast::Expr::Id(n) | engine_ast::Expr::Name(n), Some(v), _, _) => {
                        (n.as_str(), v)
                    }
                    (_, _, engine_ast::Expr::Id(n) | engine_ast::Expr::Name(n), Some(v)) => {
                        (n.as_str(), v)
                    }
                    _ => return None,
                };
                if found.is_some() {
                    return None;
                }
                if let Some((alias_idx, alias_col)) = rowid_alias
                    && alias_idx != target_logical_idx
                    && let Some(alias_name) = alias_col.name.as_deref()
                    && alias_name.eq_ignore_ascii_case(col_ident)
                    && pg_pk_fits_column_domain(alias_col, pk_val)
                {
                    found = Some((alias_name, pk_val, PgEscrowRoute::Rowid));
                    continue;
                }
                let matched_idx = schema.get_indices(&bt.name).find_map(|idx| {
                    if !idx.is_public() || idx.root_page <= 0 || !bt.index_is_unique_int_be8(idx) {
                        return None;
                    }
                    let pos = idx.columns.first()?.pos_in_table;
                    if pos == target_logical_idx {
                        return None;
                    }
                    let col = bt.columns().get(pos)?;
                    let name = col.name.as_deref()?;
                    if !name.eq_ignore_ascii_case(col_ident)
                        || !pg_pk_fits_column_domain(col, pk_val)
                    {
                        return None;
                    }
                    let idx_tree = u64::try_from(idx.root_page).ok()?;
                    Some((name, pk_val, PgEscrowRoute::UniqueIntIndex(idx_tree)))
                });
                found = Some(matched_idx?);
            }
            _ => {}
        }
    }
    found
}

/// Demotes any earlier speculative step's `Op::EscrowAdd` whose `(tree, key)` was read by a
/// subsequent statement snapshot (`renew_capture` / `finish_replicated_speculative`) back to a
/// full-row `Op::Put` + `read_keys` entry so read-after-write semantics stay exact under OCC.
fn demote_read_escrow_steps(
    written: &mut [Written],
    prior_overlay: Option<&VersionedOverlay>,
    read_set: &amphora_engine::storage::versioned::version::SpeculativeReadSet,
) {
    use amphora_engine::storage::versioned::redo::Op;
    let Some(prior_overlay) = prior_overlay else {
        return;
    };
    let read_touches = |tree: u64, key: &[u8]| -> bool {
        if read_set
            .read_keys
            .iter()
            .any(|(t, k)| *t == tree && k.as_slice() == key)
        {
            return true;
        }
        read_set.read_ranges.iter().any(|r| {
            r.tree == tree
                && r.start.as_deref().is_none_or(|s| key >= s)
                && r.end.as_deref().is_none_or(|e| key <= e)
        })
    };
    for step in written {
        if step.escrow_specs.is_empty() {
            continue;
        }
        let mut demoted_rows: Vec<(u64, Vec<u8>)> = Vec::new();
        for spec in &step.escrow_specs {
            if read_touches(spec.tree, &spec.key)
                && !demoted_rows
                    .iter()
                    .any(|(t, k)| *t == spec.tree && k.as_slice() == spec.key.as_slice())
            {
                demoted_rows.push((spec.tree, spec.key.clone()));
            }
        }
        if demoted_rows.is_empty() {
            continue;
        }
        step.escrow_specs.retain(|spec| {
            !demoted_rows
                .iter()
                .any(|(t, k)| *t == spec.tree && k.as_slice() == spec.key.as_slice())
        });
        let mut replaced: Vec<(u64, Vec<u8>)> = Vec::new();
        let mut next_ops: Vec<Op> = Vec::with_capacity(step.ops.len());
        for op in std::mem::take(&mut step.ops) {
            if let Op::EscrowAdd { tree, key, .. } = &op
                && demoted_rows
                    .iter()
                    .any(|(t, k)| t == tree && k.as_slice() == key.as_slice())
            {
                if !replaced
                    .iter()
                    .any(|(t, k)| t == tree && k.as_slice() == key.as_slice())
                {
                    if let OverlayLookup::Put(bytes) = prior_overlay.lookup(*tree, key) {
                        next_ops.push(Op::Put {
                            tree: *tree,
                            key: key.clone(),
                            value: bytes.to_vec(),
                        });
                        replaced.push((*tree, key.clone()));
                    } else {
                        next_ops.push(op);
                    }
                }
            } else {
                next_ops.push(op);
            }
        }
        step.ops = next_ops;
        for (tree, key) in demoted_rows {
            if !step
                .read_set
                .read_keys
                .iter()
                .any(|(t, k)| *t == tree && k.as_slice() == key.as_slice())
            {
                step.read_set.read_keys.push((tree, key));
            }
        }
    }
}

fn is_reserved_amphora_name(name: &str) -> bool {
    const RESERVED: &str = "__amphora_";
    name.get(..RESERVED.len())
        .is_some_and(|head| head.eq_ignore_ascii_case(RESERVED))
}

fn reserved_name_error(name: &str) -> PgError {
    PgError::error(
        SqlState::new("42939"),
        format!(
            "unacceptable relation name \"{name}\": \"__amphora_*\" names are reserved for product metadata"
        ),
    )
}

/// Parses a PostgreSQL boolean option argument per `defGetBoolean`
/// (`REL_19_0 src/backend/commands/define.c`), returning `22023` on any non-boolean value.
fn parse_pg_bool(opt_name: &str, arg: Option<&Node>, default: bool) -> Result<bool, PgError> {
    match arg {
        None => Ok(default),
        Some(Node::Integer(0)) => Ok(false),
        Some(Node::Integer(1)) => Ok(true),
        Some(Node::String(s)) => {
            if s.eq_ignore_ascii_case("true") || s.eq_ignore_ascii_case("on") || s == "1" {
                Ok(true)
            } else if s.eq_ignore_ascii_case("false") || s.eq_ignore_ascii_case("off") || s == "0" {
                Ok(false)
            } else {
                Err(PgError::error(
                    SqlState::INVALID_PARAMETER_VALUE,
                    format!("{opt_name} requires a Boolean value"),
                ))
            }
        }
        Some(_) => Err(PgError::error(
            SqlState::INVALID_PARAMETER_VALUE,
            format!("{opt_name} requires a Boolean value"),
        )),
    }
}

/// Parses and validates every `CREATE DATABASE ... [WITH] options` clause at the boundary
/// (`REL_19_0 src/backend/commands/dbcommands.c`, `CLAUDE.md §3`, `check-your-boundaries`),
/// returning the effective owner role name or refusing invalid (`22023`/`42601`) and unsupported
/// non-default (`0A000`) options with zero silent drops.
fn parse_createdb_options(
    tree: &Tree,
    options: &[NodeId],
    default_owner: &str,
    catalog: &PgCatalog,
) -> Result<String, PgError> {
    let mut owner = default_owner.to_owned();
    let mut seen = BTreeSet::new();
    for &opt_id in options {
        let Node::DefElem { defname, arg, .. } = tree
            .get(opt_id)
            .map_err(|_| internal("a parse tree node is missing"))?
        else {
            return Err(internal("expected DefElem in CREATE DATABASE options"));
        };
        let key = defname.to_ascii_lowercase();
        if !seen.insert(key.clone()) {
            return Err(PgError::error(
                SqlState::SYNTAX_ERROR,
                format!("conflicting or redundant options: \"{defname}\""),
            ));
        }
        let arg_node = match arg {
            Some(id) => Some(
                tree.get(*id)
                    .map_err(|_| internal("a parse tree node is missing"))?,
            ),
            None => None,
        };
        match key.as_str() {
            "owner" => match arg_node {
                None => owner = default_owner.to_owned(),
                Some(Node::String(s)) if !s.is_empty() => owner.clone_from(s),
                Some(_) => {
                    return Err(PgError::error(
                        SqlState::SYNTAX_ERROR,
                        "OWNER requires a role name or DEFAULT",
                    ));
                }
            },
            "encoding" => match arg_node {
                None => {}
                Some(Node::String(s))
                    if s.eq_ignore_ascii_case("UTF8")
                        || s.eq_ignore_ascii_case("UTF-8")
                        || s.eq_ignore_ascii_case("UNICODE") => {}
                Some(Node::Integer(n)) if *n == super::catalog::PG_UTF8_ENCODING => {}
                Some(Node::String(s)) => {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!("unsupported encoding \"{s}\"; Amphora supports UTF8"),
                    ));
                }
                Some(Node::Integer(n)) => {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!("unsupported encoding code {n}; Amphora supports UTF8 (6)"),
                    ));
                }
                Some(_) => {
                    return Err(PgError::error(
                        SqlState::INVALID_PARAMETER_VALUE,
                        "ENCODING requires a string or integer value or DEFAULT",
                    ));
                }
            },
            "template" => match arg_node {
                None => {}
                Some(Node::String(s))
                    if s.eq_ignore_ascii_case("template0")
                        || s.eq_ignore_ascii_case("template1") => {}
                Some(Node::String(s)) if catalog.databases.contains_key(s.as_str()) => {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!(
                            "creating a database from template \"{s}\" is not supported; use template0 or template1"
                        ),
                    ));
                }
                Some(Node::String(s)) => {
                    return Err(PgError::error(
                        SqlState::INVALID_CATALOG_NAME,
                        format!("template database \"{s}\" does not exist"),
                    ));
                }
                Some(_) => {
                    return Err(PgError::error(
                        SqlState::SYNTAX_ERROR,
                        "TEMPLATE requires a database name or DEFAULT",
                    ));
                }
            },
            "connection_limit" => match arg_node {
                None | Some(Node::Integer(-1)) => {}
                Some(Node::Integer(n)) if *n >= 0 => {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        "non-unlimited CONNECTION LIMIT is not supported; use -1 or DEFAULT",
                    ));
                }
                Some(_) => {
                    return Err(PgError::error(
                        SqlState::INVALID_PARAMETER_VALUE,
                        "CONNECTION LIMIT must be -1 or a non-negative integer",
                    ));
                }
            },
            "tablespace" => match arg_node {
                None => {}
                Some(Node::String(s)) if s.eq_ignore_ascii_case("pg_default") => {}
                Some(Node::String(s)) => {
                    return Err(PgError::error(
                        SqlState::new("42704"),
                        format!("tablespace \"{s}\" does not exist"),
                    ));
                }
                Some(_) => {
                    return Err(PgError::error(
                        SqlState::SYNTAX_ERROR,
                        "TABLESPACE requires a tablespace name or DEFAULT",
                    ));
                }
            },
            "allow_connections" => {
                if !parse_pg_bool("ALLOW_CONNECTIONS", arg_node, true)? {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        "ALLOW_CONNECTIONS = false is not supported",
                    ));
                }
            }
            "is_template" => {
                if parse_pg_bool("IS_TEMPLATE", arg_node, false)? {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        "IS_TEMPLATE = true is not supported",
                    ));
                }
            }
            "lc_collate" | "lc_ctype" | "locale" => match arg_node {
                None => {}
                Some(Node::String(s))
                    if s.eq_ignore_ascii_case("C") || s.eq_ignore_ascii_case("POSIX") => {}
                Some(Node::String(s)) => {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!("unsupported {key} \"{s}\"; Amphora supports \"C\""),
                    ));
                }
                Some(_) => {
                    return Err(PgError::error(
                        SqlState::INVALID_PARAMETER_VALUE,
                        format!("{key} requires a string value or DEFAULT"),
                    ));
                }
            },
            "locale_provider" => match arg_node {
                None => {}
                Some(Node::String(s)) if s.eq_ignore_ascii_case("libc") => {}
                Some(Node::String(s))
                    if s.eq_ignore_ascii_case("icu") || s.eq_ignore_ascii_case("builtin") =>
                {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!(
                            "LOCALE_PROVIDER \"{s}\" is not supported; Amphora supports \"libc\""
                        ),
                    ));
                }
                Some(Node::String(s)) => {
                    return Err(PgError::error(
                        SqlState::INVALID_PARAMETER_VALUE,
                        format!("unrecognized locale provider: \"{s}\""),
                    ));
                }
                Some(_) => {
                    return Err(PgError::error(
                        SqlState::INVALID_PARAMETER_VALUE,
                        "LOCALE_PROVIDER requires a string value or DEFAULT",
                    ));
                }
            },
            "icu_locale" | "icu_rules" | "builtin_locale" => match arg_node {
                None => {}
                Some(Node::String(_)) => {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!("{key} is not supported; Amphora uses libc \"C\" locale"),
                    ));
                }
                Some(_) => {
                    return Err(PgError::error(
                        SqlState::INVALID_PARAMETER_VALUE,
                        format!("{key} requires a string value or DEFAULT"),
                    ));
                }
            },
            "oid" => match arg_node {
                None => {}
                Some(Node::Integer(n)) if *n > 0 => {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        "explicit database OID is not supported; omit OID or use DEFAULT",
                    ));
                }
                Some(Node::Float(s)) if s.parse::<u32>().is_ok_and(|v| v > 0) => {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        "explicit database OID is not supported; omit OID or use DEFAULT",
                    ));
                }
                Some(_) => {
                    return Err(PgError::error(
                        SqlState::INVALID_PARAMETER_VALUE,
                        "OID requires a positive integer or DEFAULT",
                    ));
                }
            },
            "strategy" => match arg_node {
                None => {}
                Some(Node::String(s))
                    if s.eq_ignore_ascii_case("wal_log") || s.eq_ignore_ascii_case("file_copy") => {
                }
                Some(Node::String(s)) => {
                    return Err(PgError::error(
                        SqlState::INVALID_PARAMETER_VALUE,
                        format!("invalid create database strategy \"{s}\""),
                    ));
                }
                Some(_) => {
                    return Err(PgError::error(
                        SqlState::INVALID_PARAMETER_VALUE,
                        "STRATEGY requires a string value or DEFAULT",
                    ));
                }
            },
            _ => {
                return Err(PgError::error(
                    SqlState::SYNTAX_ERROR,
                    format!("option \"{defname}\" not recognized"),
                ));
            }
        }
    }
    Ok(owner)
}

/// Parses `DROP DATABASE ... [WITH] (options)` (`REL_19_0 src/backend/commands/dbcommands.c`),
/// returning whether `FORCE` was specified.
fn parse_dropdb_options(tree: &Tree, options: &[NodeId]) -> Result<bool, PgError> {
    let mut force = false;
    for &opt_id in options {
        let Node::DefElem { defname, arg, .. } = tree
            .get(opt_id)
            .map_err(|_| internal("a parse tree node is missing"))?
        else {
            return Err(internal("expected DefElem in DROP DATABASE options"));
        };
        if defname.eq_ignore_ascii_case("force") {
            if force {
                return Err(PgError::error(
                    SqlState::SYNTAX_ERROR,
                    "conflicting or redundant options: \"force\"",
                ));
            }
            if arg.is_some() {
                return Err(PgError::error(
                    SqlState::SYNTAX_ERROR,
                    "FORCE option does not take a value",
                ));
            }
            force = true;
        } else {
            return Err(PgError::error(
                SqlState::SYNTAX_ERROR,
                format!("option \"{defname}\" not recognized"),
            ));
        }
    }
    Ok(force)
}

/// Rejects any user PostgreSQL DDL/DML/COPY statement referencing reserved `__amphora_*` object
/// names at the PG boundary with SQLSTATE `42939` (`reserved_name`, matching `crates/amphora/src/sql.rs`
/// and PostgreSQL 19 `vendor/postgres/src/backend/utils/errcodes.txt:350`). Iterative traversal
/// (`CLAUDE.md §11`).
pub(super) fn refuse_reserved_amphora_names(tree: &Tree, root: NodeId) -> Result<(), PgError> {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let Ok(node) = tree.get(id) else {
            continue;
        };
        match node {
            Node::RangeVar { relname, alias, .. } => {
                if is_reserved_amphora_name(relname) {
                    return Err(reserved_name_error(relname));
                }
                if let Some(a) = alias {
                    stack.push(*a);
                }
            }
            Node::IndexStmt(n) => {
                if let Some(idx) = &n.idxname
                    && is_reserved_amphora_name(idx)
                {
                    return Err(reserved_name_error(idx));
                }
                if let Some(rel) = n.relation {
                    stack.push(rel);
                }
                stack.extend(&n.index_params);
                stack.extend(&n.index_including_params);
                stack.extend(&n.options);
                if let Some(w) = n.where_clause {
                    stack.push(w);
                }
            }
            Node::DropStmt { objects, .. } => {
                let mut drop_stack: Vec<NodeId> = objects.clone();
                while let Some(obj_id) = drop_stack.pop() {
                    let Ok(obj) = tree.get(obj_id) else {
                        continue;
                    };
                    match obj {
                        Node::String(s) => {
                            if is_reserved_amphora_name(s) {
                                return Err(reserved_name_error(s));
                            }
                        }
                        Node::List(items) => {
                            for item in items.iter().flatten() {
                                drop_stack.push(*item);
                            }
                        }
                        _ => {}
                    }
                }
            }
            Node::CreatedbStmt { dbname, .. } | Node::DropdbStmt { dbname, .. } => {
                if is_reserved_amphora_name(dbname) {
                    return Err(reserved_name_error(dbname));
                }
            }
            Node::RawStmt { stmt, .. } => {
                if let Some(s) = stmt {
                    stack.push(*s);
                }
            }
            Node::CreateStmt(n) => {
                if let Some(rel) = n.relation {
                    stack.push(rel);
                }
                stack.extend(&n.table_elts);
                stack.extend(&n.inh_relations);
                if let Some(b) = n.partbound {
                    stack.push(b);
                }
                if let Some(s) = n.partspec {
                    stack.push(s);
                }
                if let Some(t) = n.of_typename {
                    stack.push(t);
                }
                stack.extend(&n.constraints);
                stack.extend(&n.nnconstraints);
                stack.extend(&n.options);
            }
            Node::ColumnDef(n) => {
                if let Some(t) = n.type_name {
                    stack.push(t);
                }
                if let Some(d) = n.raw_default {
                    stack.push(d);
                }
                if let Some(d) = n.cooked_default {
                    stack.push(d);
                }
                if let Some(s) = n.identity_sequence {
                    stack.push(s);
                }
                if let Some(c) = n.coll_clause {
                    stack.push(c);
                }
                stack.extend(&n.constraints);
                stack.extend(&n.fdwoptions);
            }
            Node::Constraint(n) => {
                if let Some(idx) = &n.indexname
                    && is_reserved_amphora_name(idx)
                {
                    return Err(reserved_name_error(idx));
                }
                if let Some(pk) = n.pktable {
                    stack.push(pk);
                }
                if let Some(e) = n.raw_expr {
                    stack.push(e);
                }
                if let Some(w) = n.where_clause {
                    stack.push(w);
                }
                stack.extend(&n.keys);
                stack.extend(&n.including);
                stack.extend(&n.exclusions);
                stack.extend(&n.options);
                stack.extend(&n.fk_attrs);
                stack.extend(&n.pk_attrs);
                stack.extend(&n.fk_del_set_cols);
                stack.extend(&n.old_conpfeqop);
            }
            Node::AlterTableStmt { relation, cmds, .. } => {
                if let Some(rel) = relation {
                    stack.push(*rel);
                }
                stack.extend(cmds);
            }
            Node::AlterTableCmd {
                name,
                newowner,
                def,
                ..
            } => {
                if let Some(n) = name
                    && is_reserved_amphora_name(n)
                {
                    return Err(reserved_name_error(n));
                }
                if let Some(o) = newowner {
                    stack.push(*o);
                }
                if let Some(d) = def {
                    stack.push(*d);
                }
            }
            Node::TruncateStmt { relations, .. } => stack.extend(relations),
            Node::VacuumStmt { options, rels, .. } => {
                stack.extend(options);
                stack.extend(rels);
            }
            Node::VacuumRelation {
                relation, va_cols, ..
            } => {
                if let Some(rel) = relation {
                    stack.push(*rel);
                }
                stack.extend(va_cols);
            }
            Node::CopyStmt {
                relation,
                query,
                attlist,
                options,
                where_clause,
                ..
            } => {
                if let Some(rel) = relation {
                    stack.push(*rel);
                }
                if let Some(q) = query {
                    stack.push(*q);
                }
                stack.extend(attlist);
                stack.extend(options);
                if let Some(w) = where_clause {
                    stack.push(*w);
                }
            }
            Node::InsertStmt {
                relation,
                cols,
                select_stmt,
                on_conflict_clause,
                returning_clause,
                with_clause,
                ..
            } => {
                if let Some(rel) = relation {
                    stack.push(*rel);
                }
                stack.extend(cols);
                if let Some(s) = select_stmt {
                    stack.push(*s);
                }
                if let Some(c) = on_conflict_clause {
                    stack.push(*c);
                }
                if let Some(r) = returning_clause {
                    stack.push(*r);
                }
                if let Some(w) = with_clause {
                    stack.push(*w);
                }
            }
            Node::UpdateStmt {
                relation,
                target_list,
                where_clause,
                from_clause,
                returning_clause,
                with_clause,
            } => {
                if let Some(rel) = relation {
                    stack.push(*rel);
                }
                stack.extend(target_list);
                if let Some(w) = where_clause {
                    stack.push(*w);
                }
                stack.extend(from_clause);
                if let Some(r) = returning_clause {
                    stack.push(*r);
                }
                if let Some(w) = with_clause {
                    stack.push(*w);
                }
            }
            Node::DeleteStmt {
                relation,
                using_clause,
                where_clause,
                returning_clause,
                with_clause,
            } => {
                if let Some(rel) = relation {
                    stack.push(*rel);
                }
                stack.extend(using_clause);
                if let Some(w) = where_clause {
                    stack.push(*w);
                }
                if let Some(r) = returning_clause {
                    stack.push(*r);
                }
                if let Some(w) = with_clause {
                    stack.push(*w);
                }
            }
            Node::SelectStmt(s) => {
                stack.extend(&s.distinct_clause);
                if let Some(i) = s.into_clause {
                    stack.push(i);
                }
                stack.extend(&s.target_list);
                stack.extend(&s.from_clause);
                if let Some(w) = s.where_clause {
                    stack.push(w);
                }
                stack.extend(&s.group_clause);
                if let Some(h) = s.having_clause {
                    stack.push(h);
                }
                stack.extend(&s.window_clause);
                stack.extend(&s.values_lists);
                stack.extend(&s.sort_clause);
                if let Some(o) = s.limit_offset {
                    stack.push(o);
                }
                if let Some(c) = s.limit_count {
                    stack.push(c);
                }
                stack.extend(&s.locking_clause);
                if let Some(w) = s.with_clause {
                    stack.push(w);
                }
                if let Some(l) = s.larg {
                    stack.push(l);
                }
                if let Some(r) = s.rarg {
                    stack.push(r);
                }
            }
            Node::WithClause { ctes, .. } => stack.extend(ctes),
            Node::CommonTableExpr {
                ctename, ctequery, ..
            } => {
                if is_reserved_amphora_name(ctename) {
                    return Err(reserved_name_error(ctename));
                }
                if let Some(q) = ctequery {
                    stack.push(*q);
                }
            }
            Node::JoinExpr {
                larg, rarg, quals, ..
            } => {
                if let Some(l) = larg {
                    stack.push(*l);
                }
                if let Some(r) = rarg {
                    stack.push(*r);
                }
                if let Some(q) = quals {
                    stack.push(*q);
                }
            }
            Node::RangeSubselect { subquery, .. } => {
                if let Some(q) = subquery {
                    stack.push(*q);
                }
            }
            Node::RangeFunction { functions, .. } => stack.extend(functions),
            Node::SubLink {
                testexpr,
                subselect,
                ..
            } => {
                if let Some(t) = testexpr {
                    stack.push(*t);
                }
                if let Some(s) = subselect {
                    stack.push(*s);
                }
            }
            Node::ResTarget {
                indirection, val, ..
            } => {
                stack.extend(indirection);
                if let Some(v) = val {
                    stack.push(*v);
                }
            }
            Node::AExprOp { lexpr, rexpr, .. } | Node::AExpr { lexpr, rexpr, .. } => {
                if let Some(l) = lexpr {
                    stack.push(*l);
                }
                if let Some(r) = rexpr {
                    stack.push(*r);
                }
            }
            Node::BoolExpr { args, .. }
            | Node::CoalesceExpr { args, .. }
            | Node::MinMaxExpr { args, .. }
            | Node::RowExpr { args, .. } => stack.extend(args),
            Node::AArrayExpr { elements, .. } => stack.extend(elements),
            Node::CaseExpr {
                arg,
                args,
                defresult,
                ..
            } => {
                if let Some(a) = arg {
                    stack.push(*a);
                }
                stack.extend(args);
                if let Some(d) = defresult {
                    stack.push(*d);
                }
            }
            Node::CaseWhen { expr, result, .. } => {
                if let Some(e) = expr {
                    stack.push(*e);
                }
                if let Some(r) = result {
                    stack.push(*r);
                }
            }
            Node::BooleanTest { arg, .. }
            | Node::NullTest { arg, .. }
            | Node::TypeCast { arg, .. } => {
                if let Some(a) = arg {
                    stack.push(*a);
                }
            }
            Node::FuncCall(f) => {
                stack.extend(&f.args);
                stack.extend(&f.agg_order);
                if let Some(fl) = f.agg_filter {
                    stack.push(fl);
                }
                if let Some(o) = f.over {
                    stack.push(o);
                }
            }
            Node::WindowDef {
                partition_clause,
                order_clause,
                start_offset,
                end_offset,
                ..
            } => {
                stack.extend(partition_clause);
                stack.extend(order_clause);
                if let Some(s) = start_offset {
                    stack.push(*s);
                }
                if let Some(e) = end_offset {
                    stack.push(*e);
                }
            }
            Node::SortBy { node, .. } => {
                if let Some(n) = node {
                    stack.push(*n);
                }
            }
            Node::ReturningClause { exprs, .. } => stack.extend(exprs),
            Node::OnConflictClause {
                infer,
                target_list,
                where_clause,
                ..
            } => {
                if let Some(i) = infer {
                    stack.push(*i);
                }
                stack.extend(target_list);
                if let Some(w) = where_clause {
                    stack.push(*w);
                }
            }
            Node::InferClause {
                index_elems,
                where_clause,
                ..
            } => {
                stack.extend(index_elems);
                if let Some(w) = where_clause {
                    stack.push(*w);
                }
            }
            Node::IndexElem { expr, .. } | Node::PartitionElem { expr, .. } => {
                if let Some(e) = expr {
                    stack.push(*e);
                }
            }
            Node::PartitionSpec { part_params, .. } => stack.extend(part_params),
            Node::List(items) => {
                for item in items.iter().flatten() {
                    stack.push(*item);
                }
            }
            Node::DefElem { arg, .. } => {
                if let Some(a) = arg {
                    stack.push(*a);
                }
            }
            Node::LockingClause { locked_rels, .. } => stack.extend(locked_rels),
            Node::String(_)
            | Node::TransactionStmt { .. }
            | Node::ReturningOption { .. }
            | Node::CurrentOfExpr { .. }
            | Node::AStar
            | Node::ColumnRef { .. }
            | Node::AConst { .. }
            | Node::NullConst { .. }
            | Node::ParamRef { .. }
            | Node::SqlValueFunction { .. }
            | Node::Alias { .. }
            | Node::Integer(_)
            | Node::Float(_)
            | Node::TypeName { .. }
            | Node::VariableSetStmt { .. }
            | Node::VariableShowStmt { .. } => {}
        }
    }
    Ok(())
}

fn refusal_to_pg_error(refusal: amphora_api::Refusal) -> PgError {
    use amphora_api::Refusal;
    match refusal {
        Refusal::Serialization { what, why } => {
            let mut err = PgError::error(SqlState::new("40001"), why);
            if what == STALE_RANGE_WHAT
                || what == STALE_SCHEMA_WHAT
                || what == PG_INTENT_CONFLICT_WHAT
            {
                err = err.with_detail(what);
            }
            err
        }
        Refusal::Conflict { .. } => PgError::error(SqlState::new("40001"), "replicated conflict"),
        Refusal::Timeout => {
            PgError::error(SqlState::new("57014"), "replicated operation timed out")
        }
        Refusal::TooLarge { what, .. } => PgError::error(
            SqlState::new("54000"),
            format!("{what} exceeds replicated entry size limit"),
        ),
        Refusal::Full { limit, .. } => PgError::error(
            SqlState::new("53000"),
            format!("replicated queue full for {limit}"),
        ),
        Refusal::Invalid { what, why } => {
            PgError::error(SqlState::new("0A000"), format!("{what}: {why}"))
        }
        Refusal::NotLeader { .. } => {
            PgError::error(SqlState::new("25006"), "replica is not leader")
        }
        Refusal::Unavailable(why) => PgError::error(SqlState::new("57P03"), why),
        Refusal::Fenced(why) => PgError::error(SqlState::new("57P01"), why),
        // PostgreSQL 19 `ERRCODE_TRANSACTION_RESOLUTION_UNKNOWN` (`errcodes.txt:110`): never
        // report `40000` (`transaction_rollback`) when a Raft commit's quorum outcome is unknown,
        // because class-40 retry logic would double-apply a committed transaction.
        Refusal::UnknownOutcome => PgError::error(
            SqlState::new("08007"),
            "replicated transaction outcome unknown across leadership change",
        ),
        Refusal::Compacted { .. } | Refusal::Ahead { .. } => {
            PgError::error(SqlState::new("40001"), "replicated state advanced")
        }
    }
}

/// Microseconds from PostgreSQL's epoch, 2000-01-01 UTC, to Unix's (`src/include/datatype/timestamp.h`,
/// `POSTGRES_EPOCH_JDATE - UNIX_EPOCH_JDATE` days).
const UNIX_EPOCH_MICROS: i64 = -946_684_800_000_000;

#[derive(Clone, Copy)]
struct TablePresenceCache {
    name: &'static str,
    storage_gen: u64,
    schema_cookie: u32,
    present: bool,
}

/// A database of the PostgreSQL dialect on the engine's versioned storage, where a transaction's writes
/// are row versions of its own: one open across its client's round trips holds no writer (section 2).
pub struct Database {
    engine: Arc<amphora_engine::Database>,
    memory: Arc<dyn Source>,
    waiting: Arc<Waiting>,
    replica: Option<PgReplica>,
    table_probe: Mutex<Option<TablePresenceCache>>,
}

/// The sessions that wait for a row, each by the transaction that waits: what a deadlock's report names
/// them by (`DeadLockReport`, REL_19_0 src/backend/storage/lmgr/deadlock.c). Bounded by the sessions.
#[derive(Default)]
struct Waiting(Mutex<BTreeMap<u64, i32>>);

impl Waiting {
    fn change<R>(&self, f: impl FnOnce(&mut BTreeMap<u64, i32>) -> R) -> R {
        f(&mut self.0.lock().unwrap_or_else(PoisonError::into_inner))
    }
}

/// A session's role, and whether it is a superuser.
#[derive(Debug, Clone, Copy)]
pub struct SessionRole<'a> {
    pub name: &'a str,
    pub superuser: bool,
}

/// Send + Sync connection opener shared with [`Coalescer`] so worker threads lazily open/reopen
/// a dedicated engine connection without holding `!Send` session state.
#[derive(Clone)]
pub(super) struct DbOpener {
    engine: Arc<amphora_engine::Database>,
    memory: Arc<dyn Source>,
}

impl DbOpener {
    pub(super) fn connect(&self) -> Result<Arc<Connection>, LimboError> {
        self.engine.connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(Arc::clone(&self.memory)),
        )
    }
}

impl Database {
    /// The database at `path`, made as needed, its storage's memory taken from `memory`.
    pub fn open(path: &str, memory: Arc<dyn Source>) -> Result<Self, LimboError> {
        let engine = amphora_engine::Database::open(
            Arc::new(PlatformIO::new()?),
            path,
            amphora_engine::OpenOptions::new(Arc::new(PostgresDialect::new()))
                .with_versioned_storage()
                .with_memory(Arc::clone(&memory)),
        )?;
        let database = Self {
            engine,
            memory,
            waiting: Arc::default(),
            replica: None,
            table_probe: Mutex::new(None),
        };
        // The connection that makes the storage: one it refuses is refused here, not at a login.
        let conn = database.connect()?;
        database.seed_table_probe(&conn, None, CATALOG_TABLE_NAME);
        Ok(database)
    }

    /// Wraps a Raft-replicated PostgreSQL 19 [`ReplicaHandle`]'s shared `Versioned` engine
    /// database so every PG wire session runs on the unified Raft `Machine` storage and catalog.
    pub(crate) fn from_replicated(
        handle: ReplicaHandle,
        deadline: Duration,
        memory: Arc<dyn Source>,
    ) -> Result<Self, LimboError> {
        let engine = handle.engine_database();
        let before = engine
            .versioned_storage_handle()
            .map(|s| (s.storage_gen(), s.schema_cookie()));
        let replica = PgReplica {
            catalog_epoch: handle.catalog_epoch(),
            published: handle.published_read_point(),
            handle,
            deadline,
        };
        let database = Self {
            engine,
            memory,
            waiting: Arc::default(),
            replica: Some(replica),
            table_probe: Mutex::new(None),
        };
        let conn = database.connect()?;
        database.seed_table_probe(&conn, before, CATALOG_TABLE_NAME);
        Ok(database)
    }

    fn seed_table_probe(
        &self,
        conn: &Arc<Connection>,
        before: Option<(u64, u32)>,
        name: &'static str,
    ) {
        let Some(storage) = conn.versioned_storage() else {
            return;
        };
        let after = (storage.storage_gen(), storage.schema_cookie());
        if let Some(expected) = before
            && expected != after
        {
            return;
        }
        let schema = conn.current_schema();
        if schema.schema_version != after.1 {
            return;
        }
        let present = schema.get_table(name).is_some();
        let mut guard = self
            .table_probe
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        *guard = Some(TablePresenceCache {
            name,
            storage_gen: after.0,
            schema_cookie: after.1,
            present,
        });
    }

    /// Returns whether `name` exists in the committed in-memory [`amphora_engine::Schema`] without
    /// preparing or executing SQL.
    pub(crate) fn has_table(&self, name: &'static str) -> Result<bool, LimboError> {
        let current = self
            .engine
            .versioned_storage_handle()
            .map(|s| (s.storage_gen(), s.schema_cookie()));
        if let Some((storage_gen, schema_cookie)) = current {
            let guard = self
                .table_probe
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(cached) = *guard
                && cached.name == name
                && cached.storage_gen == storage_gen
                && cached.schema_cookie == schema_cookie
            {
                return Ok(cached.present);
            }
        }
        let conn = self.connect()?;
        if let Some(storage) = conn.versioned_storage() {
            if conn.schema_version() != storage.schema_cookie() {
                conn.maybe_reparse_schema()?;
            }
        } else {
            conn.maybe_reparse_schema()?;
        }
        let schema = conn.current_schema();
        let present = schema.get_table(name).is_some();
        if let Some(storage) = conn.versioned_storage() {
            let after = (storage.storage_gen(), storage.schema_cookie());
            if current == Some(after) && schema.schema_version == after.1 {
                let mut guard = self
                    .table_probe
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                *guard = Some(TablePresenceCache {
                    name,
                    storage_gen: after.0,
                    schema_cookie: after.1,
                    present,
                });
            }
        }
        Ok(present)
    }

    pub(super) fn clone_opener(&self) -> DbOpener {
        DbOpener {
            engine: Arc::clone(&self.engine),
            memory: Arc::clone(&self.memory),
        }
    }

    pub(super) fn connect(&self) -> Result<Arc<Connection>, LimboError> {
        let conn = self.engine.connect(
            ConnectOpts::new()
                .with_versioned_storage()
                .with_memory(Arc::clone(&self.memory)),
        )?;
        if self.replica.is_some() {
            // Replicated PG commits are made durable by Raft quorum, never local Versioned redo
            // fsyncs; keep session readers non-blocking against `Machine`'s `Deferred` applies.
            conn.set_versioned_deferred_sync(true);
        }
        Ok(conn)
    }

    /// A session of `role`, `process_id` its backend's: an executor on a connection of its own. A
    /// refusal ends the session, as PostgreSQL's does one it can't open a database for.
    pub fn session(
        &self,
        role: SessionRole<'_>,
        time_zone: &str,
        process_id: i32,
    ) -> Result<Executor, PgError> {
        let fatal = |error: PgError| PgError {
            severity: Severity::Fatal,
            ..error
        };
        let zone = amphora_pg_analysis::tz::time_zone(time_zone)
            .map_err(|error| fatal(refusal(error, "")))?;
        let conn = self.connect().map_err(|error| fatal(engine(error)))?;
        let mut executor = Executor::new(conn, role.name, zone, Box::new(system_clock));
        executor.process_id = process_id;
        executor.waiting = Arc::clone(&self.waiting);
        executor.superuser = role.superuser;
        if let Some(replica) = &self.replica {
            executor.replicated_catalog_epoch = replica.catalog_epoch.load(AtomicOrdering::Acquire);
            executor.catalog.in_recovery = replica.handle.in_recovery();
            executor.replicated_storage_gen = executor
                .storage
                .as_ref()
                .map_or(0, |storage| storage.storage_gen());
            executor.replica = Some(Arc::new(replica.clone()));
        }
        Ok(executor)
    }
}

/// The session's `search_path` (its role's schema, then `public`), its catalogs read from the engine's
/// schema through `pg_class` and `pg_attribute` (section 9).
pub(super) struct Catalog {
    conn: Option<Arc<Connection>>,
    /// What the kept answers are charged to, as caches ([`Use::Caches`]): 19 keeps its relcache in
    /// `CacheMemoryContext`, apart from its sessions' portals and statements
    /// (src/backend/utils/mmgr/README). None bounds them by the schema's size alone.
    budget: Option<Arc<Budget>>,
    answers: RefCell<Answers>,
    /// The catalog queries run, for [`Executor::catalog_reads`].
    reads: Cell<u64>,
    /// Whether the database replays a log another member leads ([`ReplicaHandle::in_recovery`]),
    /// as of the replica's last [`Executor::sync_replicated_catalog`]: never for a standalone one.
    in_recovery: bool,
    /// Optional F1 schema visibility source (checked via a single lock-free `AtomicU64` load;
    /// zero allocations when `schema_version == 0` or standalone; `AC-T1.14.5`).
    schema_source: Option<Arc<PgDatabase>>,
}

/// What the catalog answered of the connection's schema at one of its generations (19's relcache,
/// src/backend/utils/cache/relcache.c, emptied by `RelationCacheInvalidate`): each answer is a
/// function of the schema alone, since `pg_class` and `pg_attribute` are the built-in rows and the
/// schema's tables, and [`Connection::schema_generation`] changes with every mutation, replacement
/// and rollback of the schema and never repeats, so the answers hold exactly while it is unchanged.
///
/// Each answer of something the schema has is kept, so those are bounded by the schema. An answer
/// that a name or oid is not there is kept only while fewer are kept than answers of what is, so
/// lookups of names that are not there never grow what a session keeps past twice what its schema
/// answers.
#[derive(Default)]
struct Answers {
    generation: Option<u64>,
    schema_version: u64,
    namespaces: BTreeMap<String, Option<u32>>,
    relations: BTreeMap<u32, BTreeMap<String, Option<u32>>>,
    names: BTreeMap<u32, Option<(u32, String)>>,
    namespace_names: BTreeMap<u32, Option<String>>,
    columns: BTreeMap<u32, Vec<Column>>,
    found: usize,
    absent: usize,
    held: Kept,
}

/// The bytes of a session's kept answers held of the caches' budget as one charge, grown as an
/// answer is kept ([`Budget::hold`]) and given back whole as the answers go ([`Budget::give`]).
#[derive(Default)]
struct Kept {
    budget: Option<Arc<Budget>>,
    bytes: u64,
}

impl Kept {
    /// `bytes` more held of `budget`'s caches: false, nothing held, when there is no room.
    fn grow(&mut self, budget: &Arc<Budget>, bytes: u64) -> bool {
        let Some(after) = self.bytes.checked_add(bytes) else {
            return false;
        };
        if budget.hold(Use::Caches, bytes).is_err() {
            return false;
        }
        if self.budget.is_none() {
            self.budget = Some(Arc::clone(budget));
        }
        self.bytes = after;
        true
    }
}

impl Drop for Kept {
    fn drop(&mut self) {
        if let Some(budget) = &self.budget {
            budget.give(Use::Caches, self.bytes);
        }
    }
}

/// SQLite 3.54.1's `SQLITE_MAX_SCHEMA_RETRY` (`sqliteInt.h`, matching
/// `crates/engine/statement.rs:finish_step`): bounds catalog re-reads under continuous DDL.
const MAX_SCHEMA_RETRY: usize = 50;

impl Catalog {
    fn invalidate(&self) {
        if let Ok(mut answers) = self.answers.try_borrow_mut() {
            *answers = Answers::default();
        }
    }

    fn rows(&self, sql: &str, binds: &[Value]) -> Option<Vec<Vec<Value>>> {
        let conn = self.conn.as_ref()?;
        let mut waited_fence = None;
        for _ in 0..MAX_SCHEMA_RETRY {
            if conn.is_interrupted() {
                return None;
            }
            self.reads.set(self.reads.get().saturating_add(1));
            let mut statement = conn.prepare(sql).ok()?;
            for (at, value) in binds.iter().enumerate() {
                statement
                    .bind_at(NonZero::new(at.checked_add(1)?)?, value.clone())
                    .ok()?;
            }
            match statement.run_collect_rows() {
                Ok(rows) => return Some(rows),
                Err(LimboError::SchemaUpdated) => {
                    drop(statement);
                    if conn.is_interrupted() {
                        return None;
                    }
                    let storage = conn.versioned_storage()?;
                    let published = storage.latest_published_fence();
                    if waited_fence == Some(published) {
                        return None;
                    }
                    waited_fence = Some(published);
                    // Delegate snapshot and durability settlement to `conn.renew_snapshot()`,
                    // which calls `Switch::settle_read_ts_on` and waits for durability only under
                    // `SyncMode::Full` (never stalling `SyncMode::Off` or deferred async sessions).
                    if conn.renew_snapshot().is_err() {
                        return None;
                    }
                }
                Err(_) => return None,
            }
        }
        None
    }

    /// The answers given of the connection's schema as it is now, emptied first when it has
    /// changed since: none while the connection has gone or another lookup holds them.
    fn answers(&self) -> Option<RefMut<'_, Answers>> {
        let conn = self.conn.as_ref()?;
        conn.maybe_update_schema();
        let generation = Some(conn.schema_generation());
        let schema_version = self
            .schema_source
            .as_ref()
            .map_or(0, |db| db.schema_version());
        let mut answers = self.answers.try_borrow_mut().ok()?;
        if answers.generation != generation || answers.schema_version != schema_version {
            *answers = Answers {
                generation,
                schema_version,
                ..Answers::default()
            };
        }
        Some(answers)
    }

    /// Keeps an answer read at schema generation `of`, `bytes` of the caches', when that is still
    /// the connection's, the budget has room, and, for an answer that something is not there
    /// (`found` false), fewer such are kept than answers of what is: one not kept is read again.
    fn keep(&self, of: Option<u64>, bytes: usize, found: bool, keep: impl FnOnce(&mut Answers)) {
        let Some(mut answers) = self.answers() else {
            return;
        };
        if of.is_none() || answers.generation != of {
            return;
        }
        if !found && answers.absent >= answers.found {
            return;
        }
        if let Some(budget) = &self.budget
            && !answers
                .held
                .grow(budget, u64::try_from(bytes).unwrap_or(u64::MAX))
        {
            return;
        }
        if found {
            answers.found = answers.found.saturating_add(1);
        } else {
            answers.absent = answers.absent.saturating_add(1);
        }
        keep(&mut answers);
    }
}

/// The entries a node of std's `BTreeMap` holds at most, `2 * B - 1` with `B = 6`, and at least
/// once split, `B - 1` (`CAPACITY`, `MIN_LEN_AFTER_SPLIT`, library/alloc/src/collections/btree/
/// node.rs): a kept entry takes at most `CAPACITY / MIN_LEN_AFTER_SPLIT` of its slot's bytes.
const BTREE_CAPACITY: usize = 11;
const BTREE_MIN_LEN: usize = 5;

/// A kept answer's bytes: its entry's share of the map's nodes and the text it holds.
fn kept_bytes<T>(text: usize) -> usize {
    std::mem::size_of::<T>()
        .saturating_mul(BTREE_CAPACITY)
        .div_ceil(BTREE_MIN_LEN)
        .saturating_add(text)
}

fn oid_of(value: Option<&Value>) -> Option<u32> {
    let Some(Value::Numeric(amphora_engine::Numeric::Integer(i))) = value else {
        return None;
    };
    u32::try_from(*i).ok()
}

fn text_of(value: Option<&Value>) -> Option<String> {
    match value {
        Some(Value::Text(text)) => Some(text.as_str().to_owned()),
        _ => None,
    }
}

fn int(value: u32) -> Value {
    Value::Numeric(amphora_engine::Numeric::Integer(i64::from(value)))
}

impl Relations for Catalog {
    fn namespace(&self, name: &str) -> Option<u32> {
        let of = match self.answers() {
            Some(answers) => match answers.namespaces.get(name) {
                Some(found) => return *found,
                None => answers.generation,
            },
            None => None,
        };
        let rows = self.rows(
            "SELECT oid FROM pg_namespace WHERE nspname = ?1",
            &[Value::build_text(name.to_owned())],
        )?;
        let found = rows.first().and_then(|row| oid_of(row.first()));
        let bytes = kept_bytes::<(String, Option<u32>)>(name.len());
        self.keep(of, bytes, found.is_some(), |answers| {
            answers.namespaces.insert(name.to_owned(), found);
        });
        found
    }

    fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
        if namespace == PG_CATALOG_NAMESPACE
            && let Some(catalog) = catalog_named(name)
        {
            return Some(catalog.oid);
        }
        let of = match self.answers() {
            Some(answers) => {
                match answers
                    .relations
                    .get(&namespace)
                    .and_then(|named| named.get(name))
                {
                    Some(found) => return *found,
                    None => answers.generation,
                }
            }
            None => None,
        };
        let rows = self.rows(
            "SELECT oid FROM pg_class WHERE relname = ?1 AND relnamespace = ?2",
            &[Value::build_text(name.to_owned()), int(namespace)],
        )?;
        let found = rows.first().and_then(|row| oid_of(row.first()));
        let bytes = kept_bytes::<(u32, String, Option<u32>)>(name.len());
        self.keep(of, bytes, found.is_some(), |answers| {
            answers
                .relations
                .entry(namespace)
                .or_default()
                .insert(name.to_owned(), found);
        });
        found
    }

    fn name(&self, oid: u32) -> Option<(u32, String)> {
        if let Some(catalog) = catalog_by_oid(oid) {
            return Some((PG_CATALOG_NAMESPACE, catalog.name.to_owned()));
        }
        let of = match self.answers() {
            Some(answers) => match answers.names.get(&oid) {
                Some(found) => return found.clone(),
                None => answers.generation,
            },
            None => None,
        };
        let rows = self.rows(
            "SELECT relnamespace, relname FROM pg_class WHERE oid = ?1",
            &[int(oid)],
        )?;
        let found = rows
            .first()
            .and_then(|row| Some((oid_of(row.first())?, text_of(row.get(1))?)));
        let text = found.as_ref().map_or(0, |(_, name)| name.len());
        self.keep(
            of,
            kept_bytes::<(u32, Option<(u32, String)>)>(text),
            found.is_some(),
            |answers| {
                answers.names.insert(oid, found.clone());
            },
        );
        found
    }

    fn namespace_name(&self, oid: u32) -> Option<String> {
        let of = match self.answers() {
            Some(answers) => match answers.namespace_names.get(&oid) {
                Some(found) => return found.clone(),
                None => answers.generation,
            },
            None => None,
        };
        let rows = self.rows(
            "SELECT nspname FROM pg_namespace WHERE oid = ?1",
            &[int(oid)],
        )?;
        let found = rows.first().and_then(|row| text_of(row.first()));
        let text = found.as_ref().map_or(0, String::len);
        let bytes = kept_bytes::<(u32, Option<String>)>(text);
        self.keep(of, bytes, found.is_some(), |answers| {
            answers.namespace_names.insert(oid, found.clone());
        });
        found
    }

    fn columns(&self, oid: u32) -> Vec<Column> {
        if let Some(catalog) = catalog_by_oid(oid) {
            let column = |c: &amphora_pg_catalog::Column| Column {
                name: c.name.to_owned(),
                type_oid: c.type_oid,
                typmod: -1,
                not_null: false,
            };
            return catalog.columns.iter().map(column).collect();
        }
        let of = match self.answers() {
            Some(answers) => match answers.columns.get(&oid) {
                Some(found) => return found.clone(),
                None => answers.generation,
            },
            None => None,
        };
        let Some(rows) = self.rows(
            "SELECT attname, atttypid, atttypmod, attnotnull FROM pg_attribute WHERE attrelid = ?1 AND attnum > 0 AND attisdropped = 0 ORDER BY attnum",
            &[int(oid)],
        ) else {
            return Vec::new();
        };
        let mut columns = Self::read_columns(rows);
        // Hide non-public (`Absent`/`DeleteOnly`/`WriteOnly`) F1 columns from user analysis while
        // keeping `schema_version == 0` at 1 lock-free atomic load and 0 allocations (`AC-T1.14.5`).
        if let Some(db) = &self.schema_source
            && db.schema_version() != 0
        {
            let live = db.live_schema();
            if live.version != 0 {
                columns.retain(|col| live.state.is_column_readable(oid, &col.name));
            }
        }
        let bytes = columns
            .iter()
            .map(|column| kept_bytes::<Column>(column.name.len()))
            .fold(kept_bytes::<(u32, Vec<Column>)>(0), usize::saturating_add);
        self.keep(of, bytes, !columns.is_empty(), |answers| {
            answers.columns.insert(oid, columns.clone());
        });
        columns
    }

    fn primary_key(&self, relation: u32) -> Vec<usize> {
        self.read_primary_key(relation)
    }

    fn in_recovery(&self) -> bool {
        self.in_recovery
    }

    fn index(&self, relation: u32, name: &str) -> bool {
        self.read_index(relation, name)
    }

    fn index_in_namespace(&self, namespace: u32, name: &str) -> bool {
        self.read_index_in_namespace(namespace, name)
    }
}

impl Catalog {
    fn first(&self, sql: &str, binds: &[Value]) -> Option<Vec<Value>> {
        self.rows(sql, binds)?.into_iter().next()
    }

    /// `pg_attribute`'s rows of a relation as its columns.
    fn read_columns(rows: Vec<Vec<Value>>) -> Vec<Column> {
        let mut columns = Vec::with_capacity(rows.len());
        for row in rows {
            let typmod = match row.get(2) {
                Some(Value::Numeric(amphora_engine::Numeric::Integer(i))) => {
                    i32::try_from(*i).unwrap_or(-1)
                }
                _ => -1,
            };
            if let (Some(name), Some(type_oid)) = (text_of(row.first()), oid_of(row.get(1))) {
                columns.push(Column {
                    name,
                    type_oid,
                    typmod,
                    not_null: oid_of(row.get(3)) == Some(1),
                });
            }
        }
        columns
    }

    fn read_primary_key(&self, relation: u32) -> Vec<usize> {
        if let Some(catalog) = catalog_by_oid(relation) {
            return catalog.key.to_vec();
        }
        let Some((_, table)) = self.name(relation) else {
            return Vec::new();
        };
        let pkey = engine_index_name(&format!("{table}_pkey"));
        let found = self.first(
            "SELECT sql FROM sqlite_schema WHERE type = 'index' AND name = ?1 AND tbl_name = ?2",
            &[Value::build_text(pkey), Value::build_text(table)],
        );
        let Some(sql) = found.as_ref().and_then(|row| text_of(row.first())) else {
            return Vec::new();
        };
        let key_names = parse_index_key_columns(&sql);
        if key_names.is_empty() {
            return Vec::new();
        }
        let columns = self.columns(relation);
        let mut attnums = Vec::with_capacity(key_names.len());
        for key_name in key_names {
            let Some(at) = columns.iter().position(|c| c.name == key_name) else {
                return Vec::new();
            };
            let Some(attnum) = at.checked_add(1) else {
                return Vec::new();
            };
            attnums.push(attnum);
        }
        attnums
    }

    /// Typed primary-key columns `(attnum, type_oid)` in exact primary-key order (`AC-T1.14.2`).
    #[cfg(test)]
    pub(crate) fn primary_key_columns(&self, relation: u32) -> Vec<(u16, u32)> {
        let attnums = self.read_primary_key(relation);
        if attnums.is_empty() {
            return Vec::new();
        }
        let columns = self.columns(relation);
        let mut out = Vec::with_capacity(attnums.len());
        for attnum in attnums {
            let Some(idx) = attnum.checked_sub(1) else {
                return Vec::new();
            };
            let Some(col) = columns.get(idx) else {
                return Vec::new();
            };
            let Ok(att_u16) = u16::try_from(attnum) else {
                return Vec::new();
            };
            out.push((att_u16, col.type_oid));
        }
        out
    }

    fn read_index(&self, relation: u32, name: &str) -> bool {
        let Some((_, table)) = self.name(relation) else {
            return false;
        };
        self.first(
            "SELECT 1 FROM sqlite_schema WHERE type = 'index' AND name = ?1 AND tbl_name = ?2",
            &[
                Value::build_text(engine_index_name(name)),
                Value::build_text(table),
            ],
        )
        .is_some()
    }

    fn read_index_in_namespace(&self, namespace: u32, name: &str) -> bool {
        if self.namespace("public") != Some(namespace) {
            return false;
        }
        self.first(
            "SELECT 1 FROM sqlite_schema WHERE type = 'index' AND name = ?1",
            &[Value::build_text(engine_index_name(name))],
        )
        .is_some()
    }

    /// Returns the owning table name for `index_name` in `public`, if present.
    fn index_owner_table(&self, index_name: &str) -> Option<String> {
        let row = self.first(
            "SELECT tbl_name FROM sqlite_schema WHERE type = 'index' AND name = ?1",
            &[Value::build_text(engine_index_name(index_name))],
        )?;
        text_of(row.first())
    }

    /// Returns whether any index (including primary key) on `table_name` references `column_name`.
    fn column_referenced_by_index(&self, table_name: &str, column_name: &str) -> bool {
        let Some(rows) = self.rows(
            "SELECT sql FROM sqlite_schema WHERE type = 'index' AND tbl_name = ?1",
            &[Value::build_text(table_name.to_owned())],
        ) else {
            return false;
        };
        for row in rows {
            if let Some(sql) = text_of(row.first())
                && parse_index_key_columns(&sql)
                    .iter()
                    .any(|c| c.eq_ignore_ascii_case(column_name))
            {
                return true;
            }
        }
        false
    }
}

/// Byte count charged against the owning [`Executor`]'s [`Lease`] (`Use::Sessions`, `AC-MB.1.2`).
///
/// Linear move-only value (no `Copy`/`Clone`, `Send` with zero locks or refcounts). Must be
/// refunded via [`Self::refund`] after its backing allocation drops; any balance still held when
/// the [`Executor`] drops is reclaimed automatically by [`Lease::drop`].
#[derive(Default, Debug)]
#[must_use = "leased bytes must be refunded to the session Lease after freeing backing memory"]
pub(super) struct HeldBytes(u64);

impl HeldBytes {
    pub(super) const ZERO: Self = Self(0);

    #[must_use]
    pub(super) fn is_empty(&self) -> bool {
        self.0 == 0
    }

    pub(super) fn add(&mut self, other: Self) {
        self.0 = self.0.saturating_add(other.0);
    }

    pub(super) fn take(&mut self) -> Self {
        let bytes = self.0;
        self.0 = 0;
        Self(bytes)
    }

    pub(super) fn refund(self, lease: Option<&Lease>) {
        if self.0 > 0
            && let Some(lease) = lease
        {
            lease.give(self.0);
        }
    }
}

/// RAII stack guard holding bytes charged against a session's [`Lease`] until either refunded on
/// drop (including every `?` error path) or transferred into a session-owned container via
/// [`Self::into_held`].
pub(super) struct ScopedLease<'a> {
    lease: Option<&'a Lease>,
    bytes: u64,
}

impl<'a> ScopedLease<'a> {
    pub(super) fn empty() -> Self {
        Self {
            lease: None,
            bytes: 0,
        }
    }

    pub(super) fn from_held(lease: Option<&'a Lease>, held: HeldBytes) -> Self {
        Self {
            lease,
            bytes: held.0,
        }
    }

    pub(super) fn add(&mut self, mut other: Self) {
        if self.lease.is_none() {
            self.lease = other.lease;
        }
        self.bytes = self.bytes.saturating_add(other.bytes);
        other.bytes = 0;
    }

    pub(super) fn into_held(mut self) -> HeldBytes {
        let bytes = self.bytes;
        self.bytes = 0;
        HeldBytes(bytes)
    }
}

impl Drop for ScopedLease<'_> {
    fn drop(&mut self) {
        if self.bytes > 0
            && let Some(lease) = self.lease
        {
            lease.give(self.bytes);
        }
    }
}

/// Persistent session-budget charge embedded inside reusable scratch buffers (`AC-MB.1.2`).
///
/// Grows strictly by charging only the positive delta before any heap allocation (never dropping
/// existing coverage on growth failure) and reduces coverage only after backing capacity shrinks.
#[derive(Default)]
pub(super) struct ScratchCharge {
    bytes: u64,
}

impl ScratchCharge {
    pub(super) fn charged_bytes(&self) -> usize {
        usize::try_from(self.bytes).unwrap_or(usize::MAX)
    }

    /// Charges only `needed - current` against `lease`, leaving prior coverage intact on refusal.
    pub(super) fn ensure(&mut self, lease: Option<&Lease>, needed: usize) -> Result<(), PgError> {
        let Some(lease) = lease else {
            return Ok(());
        };
        let current = self.charged_bytes();
        if needed <= current {
            return Ok(());
        }
        let delta = needed.saturating_sub(current);
        let asked = u64::try_from(delta).unwrap_or(u64::MAX);
        if lease.hold(asked).is_err() {
            return Err(PgError::error(SqlState::OUT_OF_MEMORY, "out of memory")
                .with_detail(format!("Failed on request of size {delta}.")));
        }
        self.bytes = self.bytes.saturating_add(asked);
        Ok(())
    }

    /// Refunds coverage down to `actual_bytes` after backing buffers have already been shrunk.
    pub(super) fn release_down_to(&mut self, lease: Option<&Lease>, actual_bytes: usize) {
        let target = u64::try_from(actual_bytes).unwrap_or(u64::MAX);
        if target < self.bytes {
            let freed = self.bytes.saturating_sub(target);
            if let Some(lease) = lease {
                lease.give(freed);
            }
            self.bytes = target;
        }
    }

    pub(super) fn take_held(&mut self) -> HeldBytes {
        let bytes = self.bytes;
        self.bytes = 0;
        HeldBytes(bytes)
    }
}

/// Stack-local RAII wrapper around [`ScratchCharge`] for temporary row collection that refunds
/// automatically on early return or converts to [`HeldBytes`] on handoff.
pub(super) struct ScopedScratch<'a> {
    lease: Option<&'a Lease>,
    charge: ScratchCharge,
}

impl<'a> ScopedScratch<'a> {
    pub(super) fn new(lease: Option<&'a Lease>) -> Self {
        Self {
            lease,
            charge: ScratchCharge::default(),
        }
    }

    pub(super) fn charge_mut(&mut self) -> &mut ScratchCharge {
        &mut self.charge
    }

    pub(super) fn into_held(mut self) -> HeldBytes {
        self.charge.take_held()
    }
}

impl Drop for ScopedScratch<'_> {
    fn drop(&mut self) {
        self.charge.take_held().refund(self.lease);
    }
}

/// Engine transaction lifecycle command executed directly on [`Connection`] with zero SQL parsing
/// and zero per-connection cached statement state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TxnOp {
    Begin,
    Commit,
    Rollback,
}

/// Executes a single typed engine transaction control (`BEGIN`/`COMMIT`/`ROLLBACK`) directly on
/// `conn` with zero SQL parsing and zero per-connection cached statement memory.
pub(super) fn run_txn_control_once(conn: &Arc<Connection>, op: TxnOp) -> Result<(), LimboError> {
    match op {
        TxnOp::Begin => conn.begin_deferred_txn(),
        TxnOp::Commit => conn.commit_txn(),
        TxnOp::Rollback => conn.rollback_txn(),
    }
}

/// The transaction block a session is in between two statements, as far as xact.c's `TBlockState` tells
/// them apart (REL_19_0 src/backend/access/transam/xact.c:141-165).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Block {
    /// Each statement is its own transaction.
    None,
    /// The extended protocol's messages since the last Sync are one transaction (`TBLOCK_STARTED`),
    /// before an Execute of theirs has run one.
    Started,
    /// A Query of several statements, or the messages after the first Execute since the last Sync, are
    /// one transaction (`TBLOCK_IMPLICIT_INPROGRESS`): it ends with the Query or at Sync, unless BEGIN
    /// makes it the client's.
    Implicit,
    /// The client's, from BEGIN.
    Explicit,
    /// The client's, refused (`25P02`) but for what ends it.
    Failed,
}

/// Function executed on a worker thread to commit a connection's open transaction.
pub(super) type CommitRunner =
    Arc<dyn Fn(&Arc<Connection>) -> Result<(), LimboError> + Send + Sync>;

enum CommitOutcome {
    /// Worker finished the commit (and rolled back on clean error if still open).
    Completed(Result<(), LimboError>),
    /// Worker unwound while executing this commit; the connection is retired and the commit's
    /// durability outcome is unknown.
    WorkerUnwound,
    /// Queued commit could not run because no commit worker survived and replacement spawn failed.
    NoWorker(String),
}

enum SlotState {
    /// Queued or running on a commit worker; `waker` is woken upon completion.
    Pending { waker: Option<Waker> },
    /// Terminal outcome published by a worker or pool failure handler.
    Ready(CommitOutcome),
    /// Executor dropped before consuming the result; worker drops `conn` without waking, and
    /// the programs the session's prepared statements kept once the commit has ended.
    Abandoned { _held: Vec<Compiled> },
}

struct CommitJob {
    conn: Arc<Connection>,
    slot: Arc<Mutex<SlotState>>,
}

/// Fair FIFO unit of work on the shared commit worker pool: either a non-coalesced session
/// commit or one drained coalescer wave turn (yielding back to queued commits after each wave).
enum PoolJob {
    Commit(CommitJob),
    CoalesceWave(Weak<CoalescerInner>),
}

struct PoolState {
    queue: VecDeque<PoolJob>,
    commit_jobs: usize,
    idle: usize,
    spawned: usize,
    closed: bool,
}

pub(super) struct PoolShared {
    state: Mutex<PoolState>,
    condvar: Condvar,
    handles: Mutex<Vec<thread::JoinHandle<()>>>,
    runner: CommitRunner,
    commits: Commits,
    capacity: usize,
    max_workers: usize,
}

/// What a pool's commit jobs run: the engine's own `COMMIT`, whose durability a versioned
/// connection's group-commit flusher carries without a pool thread, or a stand-in a test injects
/// ([`Committer::with_runner`]), which only the pool runs.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Commits {
    Engine,
    StandIn,
}

struct CommitPoolInner {
    shared: Arc<PoolShared>,
}

impl Drop for CommitPoolInner {
    fn drop(&mut self) {
        {
            let mut guard = self
                .shared
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.closed = true;
        }
        self.shared.condvar.notify_all();
        loop {
            let handles = {
                let mut guard = self
                    .shared
                    .handles
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                std::mem::take(&mut *guard)
            };
            if handles.is_empty() {
                break;
            }
            for handle in handles {
                let _ = handle.join();
            }
        }
    }
}

/// Bounded off-thread commit pool attached by the listener shell so blocking `COMMIT` /
/// `F_FULLFSYNC` calls run off `LocalRuntime` and wake sessions via `Waker`.
/// Queue capacity is bounded by `max_connections`; worker count scales lazily up to
/// `min(available_parallelism(), max_connections.max(1))`.
#[derive(Clone)]
pub struct Committer(Arc<CommitPoolInner>);

impl Committer {
    #[must_use]
    pub fn new(max_connections: usize) -> Self {
        Self::pool(max_connections, Commits::Engine, |conn| {
            run_txn_control_once(conn, TxnOp::Commit)
        })
    }

    #[must_use]
    pub fn with_runner(
        max_connections: usize,
        runner: impl Fn(&Arc<Connection>) -> Result<(), LimboError> + Send + Sync + 'static,
    ) -> Self {
        Self::pool(max_connections, Commits::StandIn, runner)
    }

    fn pool(
        max_connections: usize,
        commits: Commits,
        runner: impl Fn(&Arc<Connection>) -> Result<(), LimboError> + Send + Sync + 'static,
    ) -> Self {
        let capacity = max_connections.max(1);
        let max_workers = thread::available_parallelism()
            .map_or(1, NonZero::get)
            .min(capacity);
        let shared = Arc::new(PoolShared {
            state: Mutex::new(PoolState {
                queue: VecDeque::new(),
                commit_jobs: 0,
                idle: 0,
                spawned: 0,
                closed: false,
            }),
            condvar: Condvar::new(),
            handles: Mutex::new(Vec::new()),
            runner: Arc::new(runner),
            commits,
            capacity,
            max_workers,
        });
        Self(Arc::new(CommitPoolInner { shared }))
    }

    /// Whether its commits are the engine's own `COMMIT` rather than a test's stand-in.
    pub(super) fn runs_engine_commit(&self) -> bool {
        self.0.shared.commits == Commits::Engine
    }

    pub(super) fn pool_shared(&self) -> Arc<PoolShared> {
        Arc::clone(&self.0.shared)
    }

    fn submit(&self, conn: Arc<Connection>) -> Result<PendingCommit, PgError> {
        let slot = Arc::new(Mutex::new(SlotState::Pending { waker: None }));
        {
            let mut guard = self
                .0
                .shared
                .state
                .lock()
                .map_err(|_| internal("commit pool lock was poisoned"))?;
            if guard.closed {
                return Err(PgError::error(
                    SqlState::new("57P01"),
                    "commit pool is shutting down",
                ));
            }
            if guard.commit_jobs >= self.0.shared.capacity {
                return Err(PgError::error(
                    SqlState::TOO_MANY_CONNECTIONS,
                    "commit queue is full",
                ));
            }
            guard.queue.push_back(PoolJob::Commit(CommitJob {
                conn,
                slot: Arc::clone(&slot),
            }));
            guard.commit_jobs = guard.commit_jobs.saturating_add(1);
        }
        self.0
            .shared
            .spawn_worker_if_needed(SpawnCaller::CommitSlot(&slot))?;
        self.0.shared.condvar.notify_one();
        Ok(PendingCommit {
            slot,
            held: Vec::new(),
        })
    }
}

enum SpawnCaller<'a> {
    Background,
    CommitSlot(&'a Arc<Mutex<SlotState>>),
    CoalesceSubmit,
}

fn fail_orphaned_jobs(orphaned: VecDeque<PoolJob>, reason: &str) {
    for job in orphaned {
        match job {
            PoolJob::Commit(commit_job) => {
                drop(commit_job.conn);
                publish_outcome(&commit_job.slot, CommitOutcome::NoWorker(reason.to_owned()));
            }
            PoolJob::CoalesceWave(weak) => {
                if let Some(coalescer) = weak.upgrade() {
                    coalescer.fail_all_no_worker(reason);
                }
            }
        }
    }
}

impl PoolShared {
    /// Enqueues one coalesced wave turn at the back of the FIFO queue so queued non-coalesced
    /// session commits always run fairly ahead of subsequent coalesced waves.
    pub(super) fn submit_coalesce_wave(
        self: &Arc<Self>,
        inner: Weak<CoalescerInner>,
        fail_caller: bool,
    ) -> Result<(), PgError> {
        {
            let mut guard = self
                .state
                .lock()
                .map_err(|_| internal("commit pool lock was poisoned"))?;
            if guard.closed {
                return Err(PgError::error(
                    SqlState::new("57P01"),
                    "commit pool is shutting down",
                ));
            }
            guard.queue.push_back(PoolJob::CoalesceWave(inner));
        }
        let caller = if fail_caller {
            SpawnCaller::CoalesceSubmit
        } else {
            SpawnCaller::Background
        };
        self.spawn_worker_if_needed(caller)?;
        self.condvar.notify_one();
        Ok(())
    }

    /// Reserves a worker slot under `state` if queued work needs another worker and spawns
    /// outside the lock. If spawning fails while zero workers remain alive, removes the caller's
    /// job (returning an error to the caller) and fails all other queued jobs with `NoWorker`.
    fn spawn_worker_if_needed(self: &Arc<Self>, caller: SpawnCaller<'_>) -> Result<(), PgError> {
        let should_spawn = {
            let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
            if !guard.closed && guard.queue.len() > guard.idle && guard.spawned < self.max_workers {
                guard.spawned = guard.spawned.saturating_add(1);
                true
            } else {
                false
            }
        };
        if !should_spawn {
            return Ok(());
        }
        let shared = Arc::clone(self);
        match thread::Builder::new()
            .name("amphora-pg-commit".to_owned())
            .spawn(move || commit_worker_loop(shared))
        {
            Ok(handle) => {
                self.record_handle(handle);
                self.condvar.notify_one();
                Ok(())
            }
            Err(error) => {
                let (remaining, orphaned) = {
                    let mut guard = self.state.lock().unwrap_or_else(PoisonError::into_inner);
                    guard.spawned = guard.spawned.saturating_sub(1);
                    if guard.spawned == 0 {
                        if let SpawnCaller::CommitSlot(slot) = caller
                            && let Some(pos) = guard.queue.iter().position(|job| {
                                matches!(job, PoolJob::Commit(c) if Arc::ptr_eq(&c.slot, slot))
                            })
                        {
                            guard.queue.remove(pos);
                            guard.commit_jobs = guard.commit_jobs.saturating_sub(1);
                        }
                        guard.commit_jobs = 0;
                        (0, std::mem::take(&mut guard.queue))
                    } else {
                        (guard.spawned, VecDeque::new())
                    }
                };
                let reason = format!("could not spawn commit worker: {error}");
                fail_orphaned_jobs(orphaned, &reason);
                if remaining == 0 {
                    if !matches!(caller, SpawnCaller::Background) {
                        return Err(PgError::error(SqlState::OUT_OF_MEMORY, reason));
                    }
                    tracing::error!(
                        target: "amphora.postgres.execute",
                        event = "commit_worker_replacement_failed",
                        %error,
                        "no commit workers remain alive; queued commits failed"
                    );
                } else {
                    tracing::warn!(
                        target: "amphora.postgres.execute",
                        event = "commit_worker_spawn_failed",
                        spawned = remaining,
                        %error,
                        "existing commit workers will drain queued commits"
                    );
                }
                Ok(())
            }
        }
    }

    fn record_handle(&self, handle: thread::JoinHandle<()>) {
        let current = thread::current().id();
        let finished = {
            let mut handles = self.handles.lock().unwrap_or_else(PoisonError::into_inner);
            let mut done = Vec::new();
            let mut live = Vec::with_capacity(handles.len().saturating_add(1));
            for existing in handles.drain(..) {
                if existing.is_finished() && existing.thread().id() != current {
                    done.push(existing);
                } else {
                    live.push(existing);
                }
            }
            live.push(handle);
            *handles = live;
            done
        };
        for existing in finished {
            let _ = existing.join();
        }
    }
}

/// RAII guard for a commit worker thread: decrements `spawned` on normal exit or unwind and
/// spawns a replacement worker (or fails queued commits) so subsequent submissions never hang.
struct WorkerGuard {
    shared: Arc<PoolShared>,
}

impl Drop for WorkerGuard {
    fn drop(&mut self) {
        let orphaned = {
            let mut guard = self
                .shared
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            guard.spawned = guard.spawned.saturating_sub(1);
            if guard.closed && guard.spawned == 0 {
                guard.commit_jobs = 0;
                std::mem::take(&mut guard.queue)
            } else {
                VecDeque::new()
            }
        };
        fail_orphaned_jobs(orphaned, "commit pool is shutting down");
        let _ = self.shared.spawn_worker_if_needed(SpawnCaller::Background);
    }
}

/// RAII guard for an active commit job: on runner unwind, releases the worker's `Arc<Connection>`
/// without touching torn state, publishes `CommitOutcome::WorkerUnwound`, and wakes its waiter.
struct ActiveJob {
    conn: Option<Arc<Connection>>,
    slot: Option<Arc<Mutex<SlotState>>>,
}

impl Drop for ActiveJob {
    fn drop(&mut self) {
        drop(self.conn.take());
        if let Some(slot) = self.slot.take() {
            tracing::error!(
                target: "amphora.postgres.execute",
                event = "commit_worker_unwound",
                "commit worker unwound; retiring connection with unknown commit outcome"
            );
            publish_outcome(&slot, CommitOutcome::WorkerUnwound);
        }
    }
}

fn commit_worker_loop(shared: Arc<PoolShared>) {
    let _worker = WorkerGuard {
        shared: Arc::clone(&shared),
    };
    loop {
        let job = {
            let mut guard = shared.state.lock().unwrap_or_else(PoisonError::into_inner);
            loop {
                if let Some(job) = guard.queue.pop_front() {
                    if matches!(job, PoolJob::Commit(_)) {
                        guard.commit_jobs = guard.commit_jobs.saturating_sub(1);
                    }
                    break job;
                }
                if guard.closed {
                    return;
                }
                guard.idle = guard.idle.saturating_add(1);
                guard = shared
                    .condvar
                    .wait(guard)
                    .unwrap_or_else(PoisonError::into_inner);
                guard.idle = guard.idle.saturating_sub(1);
            }
        };
        match job {
            PoolJob::Commit(commit_job) => run_commit_job(&shared.runner, commit_job),
            PoolJob::CoalesceWave(weak) => {
                if let Some(inner) = weak.upgrade() {
                    inner.run_wave(&shared.runner);
                }
            }
        }
    }
}

fn run_commit_job(runner: &CommitRunner, job: CommitJob) {
    let mut active = ActiveJob {
        conn: Some(job.conn),
        slot: Some(job.slot),
    };
    let abandoned_before_start = active.slot.as_ref().is_none_or(|slot| match slot.lock() {
        Ok(guard) => matches!(*guard, SlotState::Abandoned { .. }),
        Err(_) => true,
    });
    if abandoned_before_start {
        if let Some(conn) = active.conn.take()
            && !conn.get_auto_commit()
            && let Err(error) = run_txn_control_once(&conn, TxnOp::Rollback)
        {
            tracing::warn!(
                target: "amphora.postgres.execute",
                event = "rollback_failed",
                %error
            );
        }
        active.slot = None;
        return;
    }
    let result = match active.conn.as_ref() {
        Some(conn) => runner(conn),
        None => Err(LimboError::InternalError(
            "commit job missing connection".to_owned(),
        )),
    };
    if let Some(conn) = active.conn.take() {
        if result.is_err()
            && !conn.get_auto_commit()
            && let Err(error) = run_txn_control_once(&conn, TxnOp::Rollback)
        {
            tracing::warn!(
                target: "amphora.postgres.execute",
                event = "rollback_failed",
                %error
            );
        }
        // Release the worker's `Arc<Connection>` before publishing completion and waking the session.
        drop(conn);
    }
    if let Some(slot) = active.slot.take() {
        publish_outcome(&slot, CommitOutcome::Completed(result));
    }
}

fn publish_outcome(slot: &Arc<Mutex<SlotState>>, outcome: CommitOutcome) {
    let waker = {
        let mut guard = slot.lock().unwrap_or_else(PoisonError::into_inner);
        match std::mem::replace(&mut *guard, SlotState::Abandoned { _held: Vec::new() }) {
            SlotState::Pending { waker } => {
                *guard = SlotState::Ready(outcome);
                waker
            }
            SlotState::Abandoned { .. } => None,
            SlotState::Ready(prev) => {
                *guard = SlotState::Ready(prev);
                None
            }
        }
    };
    if let Some(waker) = waker {
        waker.wake();
    }
}

struct PendingCommit {
    slot: Arc<Mutex<SlotState>>,
    /// What goes with the commit if it is abandoned, let go once it has ended.
    held: Vec<Compiled>,
}

impl PendingCommit {
    fn poll(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Ok(mut guard) = self.slot.lock() else {
            return Poll::Ready(());
        };
        match &mut *guard {
            SlotState::Ready(_) | SlotState::Abandoned { .. } => Poll::Ready(()),
            SlotState::Pending { waker } => {
                match waker {
                    Some(existing) if existing.will_wake(cx.waker()) => {}
                    slot => *slot = Some(cx.waker().clone()),
                }
                Poll::Pending
            }
        }
    }

    fn try_take(&mut self) -> Poll<Result<CommitOutcome, PgError>> {
        let Ok(mut guard) = self.slot.lock() else {
            return Poll::Ready(Err(internal("commit state lock was poisoned")));
        };
        match &*guard {
            SlotState::Pending { .. } => Poll::Pending,
            SlotState::Ready(_) | SlotState::Abandoned { .. } => {
                match std::mem::replace(&mut *guard, SlotState::Abandoned { _held: Vec::new() }) {
                    SlotState::Ready(outcome) => Poll::Ready(Ok(outcome)),
                    SlotState::Pending { .. } | SlotState::Abandoned { .. } => {
                        Poll::Ready(Err(internal("commit finished without a result")))
                    }
                }
            }
        }
    }
}

impl Drop for PendingCommit {
    /// The kept programs outlive the commit even past a worker that unwound holding the slot's
    /// lock: a poisoned slot still takes them.
    fn drop(&mut self) {
        let mut guard = self.slot.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = SlotState::Abandoned {
            _held: std::mem::take(&mut self.held),
        };
    }
}

enum CommitState {
    /// Queued until all local `Statement` handles on the event loop have been dropped.
    Queued,
    /// Running on a commit worker thread.
    InFlight(PendingCommit),
    /// Queued or running inside the shared autocommit `INSERT` coalescer (zero `Arc` per request).
    Coalesced(CoalesceTicket),
    /// Waiting on an async Raft `ReadIndex` barrier before executing a replicated PG operation.
    RaftReadIndex {
        waiter: ReplicaWaiter<AppliedReadPoint>,
        settled: Option<Result<AppliedReadPoint, amphora_api::Refusal>>,
    },
    /// Waiting on Raft quorum commit of a resolved PG `.v2` delta (from leader OR follower).
    RaftCommit {
        waiter: ReplicaWaiter<AppliedReadPoint>,
        settled: Option<Result<AppliedReadPoint, amphora_api::Refusal>>,
    },
    /// Waiting on Raft quorum commit of an aborted-DDL `spent_pg_next_oid` floor advance.
    RaftOidFloor {
        waiter: ReplicaWaiter<()>,
        settled: Option<Result<(), amphora_api::Refusal>>,
    },
    /// Waiting on an off-shard `CREATE DATABASE` or `DROP DATABASE` lifecycle operation.
    DatabaseOp {
        waiter: DatabaseOpWaiter,
        settled: Option<Result<DatabaseOpDone, PgError>>,
    },
    /// Waiting event-driven on one stateful single-group remote PG RPC (`MUX_PG_REMOTE`, `AC-T1.14.3`).
    RemoteRpc {
        waiter: RemoteRpcWaiter,
        settled: Option<Result<RemotePgReply, PgError>>,
    },
    /// Waiting event-driven on a parallel multi-group read-only scatter-gather fan-out (`AC-T1.14.3`).
    RemoteGather,
}

/// Outcome of staging one participant's speculative capture as a durable invisible PG intent
/// (`AC-T1.14.4`).
pub(crate) enum StageIntentOutcome {
    Staged { applied_index: u64, commit_ts: u64 },
    Conflict(PgIntentConflict),
}

/// One participant inside an explicit cross-group PostgreSQL transaction (`Protocol::Parallel`).
enum MultiGroupParticipant {
    /// This session's own home `Executor` (`self.conn`, `self.replicated_spec`).
    HomeSelf { fences: Vec<RouteFence> },
    /// Locally led group executed directly via `LocalGroupTxn`.
    Local { txn: Box<LocalGroupTxn> },
    /// Remote group led on `peer` over `MUX_PG_REMOTE`.
    Remote {
        peer: ReshardNodeId,
        txn_id: RemoteTxnId,
        next_req_id: u64,
        fences: Vec<RouteFence>,
    },
}

/// Explicit cross-group transaction coordinator state (`Protocol::Parallel`, `AC-T1.14.4`).
///
/// Only allocated when an explicit transaction touches >= 2 distinct range groups; single-group
/// and unsplit transactions never construct this struct.
struct MultiGroupTxn {
    pg_txn: PgIntentTxnId,
    priority: PgIntentPriority,
    /// Deterministic ordered participant set; first key is the Parallel Commits anchor group.
    participants: BTreeMap<GroupId, MultiGroupParticipant>,
}

/// Borrowed coordination context passed to [`Executor::abort_failed_multi_group`].
struct MultiGroupAbortContext<'a> {
    participant_groups: &'a [GroupId],
    staged_groups: &'a BTreeSet<GroupId>,
    anchor_group: GroupId,
    db_name: &'a str,
    hub: Option<&'a Arc<RemotePgHub>>,
    cause: &'a PgError,
}

/// Queued statement in a routed Simple Query batch carrying its iterative schema-retry count
/// (`CLAUDE.md §11`, zero runtime recursion).
struct PendingRoutedStmt {
    sql: String,
    schema_retries: u32,
}

/// Explicit outcome of one routed statement dispatch step so `stale_schema` retries loop
/// iteratively at [`Executor::run_routed_simple_queue`] with zero direct or mutual recursion
/// (`CLAUDE.md §11`, `no-implicit-states`).
enum RoutedStepOutcome {
    Done(Flow),
    RetrySchema {
        sql: String,
        target_ver: u64,
        next_retries: u32,
    },
}

/// Explicit transaction group affinity on a split / multi-range database (`AC-T1.14.3–4`,
/// `no-implicit-states`). Unsplit databases (`range_epoch == 0`) remain `None` with zero allocs.
enum ActiveGroupTxn {
    None,
    /// Explicit transaction pinned to this session's local home group (`self.conn`).
    HomeLocal {
        group: GroupId,
        fences: Vec<RouteFence>,
    },
    /// Explicit transaction pinned to a non-home range group hosted & led locally (0 hops, 0 2PC).
    LocalRange {
        group: GroupId,
        txn: Box<LocalGroupTxn>,
    },
    /// Explicit transaction pinned to a range group led on a remote peer node over `MUX_PG_REMOTE`.
    Remote {
        group: GroupId,
        peer: ReshardNodeId,
        txn_id: RemoteTxnId,
        next_req_id: u64,
        fences: Vec<RouteFence>,
        started_remote: bool,
    },
    /// Explicit cross-group transaction coordinated with 1-round Parallel Commits (`AC-T1.14.4`).
    MultiGroup(Box<MultiGroupTxn>),
}

impl ActiveGroupTxn {
    #[inline]
    fn is_none(&self) -> bool {
        matches!(self, Self::None)
    }

    #[inline]
    fn group(&self) -> Option<GroupId> {
        match self {
            Self::None => None,
            Self::HomeLocal { group, .. }
            | Self::LocalRange { group, .. }
            | Self::Remote { group, .. } => Some(*group),
            Self::MultiGroup(mg) => mg.participants.keys().next().copied(),
        }
    }

    fn merge_fences(&mut self, incoming: &[RouteFence]) {
        match self {
            Self::None => {}
            Self::HomeLocal { fences, .. } | Self::Remote { fences, .. } => {
                merge_route_fences(fences, incoming);
            }
            Self::LocalRange { txn, .. } => {
                txn.merge_fences(incoming);
            }
            Self::MultiGroup(_) => {}
        }
    }
}

fn merge_route_fences(dst: &mut Vec<RouteFence>, incoming: &[RouteFence]) {
    for fence in incoming {
        if let Some(existing) = dst.iter_mut().find(|f| f.table_id == fence.table_id) {
            *existing = fence.clone();
        } else {
            dst.push(fence.clone());
        }
    }
}

/// Original `Parse` SQL + requested parameter OIDs retained for range-routed Extended Query
/// forwarding (`AC-T1.14.3`). Bounded strictly by `Executor::prepared`.
#[derive(Clone)]
struct RemotePreparedSource {
    sql: String,
    requested_types: Vec<u32>,
}

/// Immutable bound Extended Query specification retained on split databases (`AC-T1.14.3–5`).
#[derive(Clone)]
struct RemoteBoundPortalSpec {
    sql: String,
    requested_types: Vec<u32>,
    resolved_types: Vec<u32>,
    raw_bind_bytes: Vec<u8>,
    params: Vec<Option<PgValue>>,
    result_formats: FormatSpec,
}

/// Bound Extended Query portal tracked on split databases (`now_range_epoch != 0`), carrying any
/// suspended distributed [`GatherPortalCursor`] across `Execute(portal, max_rows = k)` resumes
/// (`AC-T1.14.5`).
struct RemoteBoundPortal {
    spec: RemoteBoundPortalSpec,
    cursor: Option<GatherPortalCursor>,
}

enum RemoteRpcOp {
    Autocommit,
    BeginAndExec {
        group: GroupId,
        fences: Vec<RouteFence>,
    },
    Exec,
    Commit,
    Rollback,
}

enum RemoteRpcOrigin {
    Simple,
    ExtendedExecute,
    ExtendedCommit,
    ExtendedRollback,
}

struct RemoteRpcCtx {
    peer: ReshardNodeId,
    candidates: Vec<ReshardNodeId>,
    attempts_left: usize,
    request: RemotePgRequest,
    op: RemoteRpcOp,
    origin: RemoteRpcOrigin,
    retry_sql: Option<String>,
    schema_retries: u32,
}

struct GatherPendingShard {
    group: GroupId,
    peer: ReshardNodeId,
    candidates: Vec<ReshardNodeId>,
    attempts_left: usize,
    request: RemotePgRequest,
    waiter: RemoteRpcWaiter,
    settled: Option<Result<RemotePgReply, PgError>>,
}

enum GatherShardSlot {
    Done(Result<Vec<u8>, PgError>),
    Pending(Box<GatherPendingShard>),
}

struct RemoteGatherCtx {
    plan: Box<ShardFanoutPlan>,
    include_row_description: bool,
    origin: RemoteRpcOrigin,
    portal_name: Option<String>,
    max_rows: i32,
    shards: Vec<GatherShardSlot>,
    retry_sql: Option<String>,
    schema_retries: u32,
}

enum AfterCommit {
    /// Statement-level commit inside a Simple Query (explicit `COMMIT`, autocommit DML/utility).
    QueryStatement {
        query: Query,
        tag: String,
        keyed_index: Option<String>,
    },
    /// Implicit block commit at the end of a Simple Query, carrying any deferred `CommandComplete`
    /// frame (such as final-command `COPY N`) emitted only on commit success.
    QueryEnd {
        query: Query,
        deferred: Vec<u8>,
        held: HeldBytes,
    },
    /// Waiting for the Raft `ReadIndex` a refused READ COMMITTED transaction runs again at, and the
    /// refusal it answers if it can't.
    ReplicatedAgain { again: Again, refused: PgError },
    /// Explicit `COMMIT` (or utility) inside an Extended Query `Execute`.
    Execute {
        tag: String,
        keyed_index: Option<String>,
    },
    /// Extended Query `Sync` implicit block commit.
    Sync,
    /// Coalesced single-statement Simple Query autocommit `INSERT`.
    CoalesceQuery { query: Query },
    /// Coalesced single-statement Extended Query autocommit `INSERT` + `Sync`.
    CoalesceSync {
        batch: Box<FusedBatch>,
        row_portal: Option<(String, HeldBytes)>,
    },
    /// Completed `CREATE DATABASE` / `DROP DATABASE` (Simple Query carries `Some(query)`).
    DatabaseOp { query: Option<Query> },
    /// Completed off-shard online multi-range F1 DDL (`ALTER TABLE` / `CREATE INDEX` / `DROP INDEX`)
    /// initiated from a Simple Query (`AC-T1.14.5`).
    OnlineDdlSimple,
    /// Simple Query waiting for Raft `ReadIndex` before execution.
    ReplicatedSimpleQuery { sql: String, held: HeldBytes },
    /// Extended Query message waiting for Raft `ReadIndex` before execution.
    ReplicatedExtended {
        msg: Box<OwnedExtendedMessage>,
        held: HeldBytes,
    },
    /// Explicit `ROLLBACK` waiting for aborted-DDL `spent_pg_next_oid` Raft quorum durability.
    ReplicatedRollback {
        query: Option<Query>,
        from_execute: bool,
        tag: &'static str,
    },
    /// Error refusal waiting for aborted-DDL `spent_pg_next_oid` Raft quorum durability before
    /// emitting `ErrorResponse`.
    ReplicatedRefused { error: PgError, flow_on_done: Flow },
    /// Pending single-group remote PG RPC (`MUX_PG_REMOTE`, `AC-T1.14.3`).
    RemoteRpc(Box<RemoteRpcCtx>),
    /// Pending multi-group read-only scatter-gather `SELECT` (`AC-T1.14.3`).
    RemoteGather(Box<RemoteGatherCtx>),
    /// Routed home-local statement waiting on home `ReadIndex` before executing locally.
    ReplicatedRoutedHome {
        stmt_sql: String,
        fences: Vec<RouteFence>,
    },
}

struct Committing {
    state: CommitState,
    then: AfterCommit,
}

/// One completed `(Bind + Execute)` pair buffered in a homogeneous fused `INSERT` pipeline.
struct FusedRow {
    values: Vec<Value>,
    /// `None` for the unnamed portal `""`; `Some((name, charge))` for a single-use named portal.
    portal: Option<(String, HeldBytes)>,
}

impl AsRef<[Value]> for FusedRow {
    fn as_ref(&self) -> &[Value] {
        &self.values
    }
}

/// A decoded `Bind` for an eligible fused statement awaiting its matching `Execute(max_rows == 0)`.
/// Neither `BindComplete` nor any `Portal` entry has been emitted yet.
struct PendingBound {
    portal: String,
    values: Vec<Value>,
    bytes: usize,
    portal_charge: HeldBytes,
}

/// Buffered homogeneous `INSERT` pipeline on one [`Executor`].
struct FusedBatch {
    prepared: PreparedId,
    plan: Arc<FusedInsertPlan>,
    /// Live database `range_epoch` observed when this batch started buffering (`AC-T1.14.2`).
    range_epoch: u64,
    rows: Vec<FusedRow>,
    bound: Option<PendingBound>,
    named_portals: BTreeSet<String>,
    bytes: usize,
    charged: usize,
    fallback_charge: Option<Charge>,
    held: HeldBytes,
}

enum OwnedObject {
    Statement(String),
    Portal(String),
}

impl OwnedObject {
    fn as_ref(&self) -> Object<'_> {
        match self {
            Self::Statement(name) => Object::Statement(name),
            Self::Portal(name) => Object::Portal(name),
        }
    }
}

/// Barrier message that triggered flushing a [`FusedBatch`] and must run once the suspended
/// sequential replay completes with `Flow::Done`.
enum DeferredBarrier {
    None,
    Sync,
    SimpleQuery {
        sql: String,
        held: HeldBytes,
    },
    Parse {
        statement: String,
        sql: String,
        types: Vec<u32>,
        held: HeldBytes,
    },
    Bind {
        portal: String,
        statement: String,
        raw_values: Vec<u8>,
        held: HeldBytes,
    },
    Execute {
        portal: String,
        max_rows: i32,
        held: HeldBytes,
    },
    Describe {
        object: OwnedObject,
        held: HeldBytes,
    },
    Close {
        object: OwnedObject,
        held: HeldBytes,
    },
}

/// Remaining rows of a fused batch being replayed sequentially after `bulk_insert_rows` hit an
/// error or `RowTaken` lock wait.
struct FusedReplay {
    plan: Arc<FusedInsertPlan>,
    remaining: VecDeque<FusedRow>,
    front_bind_emitted: bool,
    bound: Option<PendingBound>,
    after: DeferredBarrier,
    fallback_charge: Option<Charge>,
    held: HeldBytes,
}

enum FlushOutcome {
    Done,
    Refused,
    Waiting {
        holder: u64,
        replay: Box<FusedReplay>,
        running: Option<Box<Running>>,
    },
    Fatal,
}

fn fused_row_bytes(plan: &FusedInsertPlan, values: &[Value]) -> usize {
    let stored = stored_row_bytes(values);
    std::mem::size_of::<FusedRow>()
        .saturating_add(stored)
        .saturating_add(plan.bulk_staging_row_bytes(stored))
}

/// Per-session schema-version-keyed cache avoiding repeat SQL catalog queries on Extended `Sync`
/// coalescing; invalidated automatically whenever `conn.current_schema().schema_version` changes.
struct CachedExtendedCoalesce {
    plan: Weak<FusedInsertPlan>,
    key: WaveKey,
    staging: TableStaging,
}

#[derive(Default)]
struct CoalesceSessionCache {
    schema_version: Option<u32>,
    public_ns: Option<u32>,
    extended: Option<CachedExtendedCoalesce>,
}

/// Outcome of finishing a replicated PG speculative capture prior to Raft proposal.
enum SpeculativeFinish {
    ReadOnly,
    Prepared {
        prepared: Box<ReplicatedPrepared>,
        spent_oid: u32,
    },
    Failed {
        error: PgError,
        spent_oid: Option<u32>,
    },
}

/// Budget-charged deferred wire buffer held until Raft quorum commits in implicit replicated
/// cycles.
#[derive(Default)]
struct ReplicatedDeferredOut {
    bytes: Vec<u8>,
    charged: usize,
    held: HeldBytes,
}

impl ReplicatedDeferredOut {
    fn is_empty(&self) -> bool {
        self.bytes.is_empty()
    }

    fn clear(&mut self, lease: Option<&Lease>) {
        self.bytes.clear();
        self.bytes.shrink_to_fit();
        self.held.take().refund(lease);
        self.charged = 0;
    }

    fn take(&mut self, lease: Option<&Lease>) -> Vec<u8> {
        let taken = std::mem::take(&mut self.bytes);
        self.held.take().refund(lease);
        self.charged = 0;
        taken
    }
}

/// A session's statements run on `conn`, in the search path of `role`, under `time_zone`. `clock` gives
/// the statement's start, in microseconds from 2000-01-01 UTC.
pub struct Executor {
    conn: Option<Arc<Connection>>,
    pub(super) catalog: Catalog,
    role: String,
    path: SearchPath,
    pub(super) time_zone: TimeZone,
    default_gucs: bool,
    pub(super) clock: Box<dyn Fn() -> i64 + Send>,
    pub(super) block: Block,
    /// The open transaction's start (`GetCurrentTransactionStartTimestamp`).
    pub(super) began: i64,
    /// The open transaction's isolation level (`XactIsoLevel`); READ COMMITTED out of one, 19's
    /// `default_transaction_isolation`.
    pub(super) level: Level,
    /// Whether the open transaction is READ ONLY (`XactReadOnly`): what it would change is refused
    /// `25006`. READ WRITE out of one.
    read_only: bool,
    /// Whether the open transaction is DEFERRABLE (`XactDeferrable`).
    deferrable: bool,
    /// Whether a statement of the block has taken a snapshot (`FirstSnapshotSet`).
    pub(super) queried: bool,
    /// The Query a wait stopped, and the open transaction its statement waits for.
    stopped: Option<Stopped>,
    /// Why a stopped statement won't go on: its wait is part of a ring of waits, or went on too long.
    wait_refused: Option<PgError>,
    /// The session among those that wait, and by what number.
    waiting: Arc<Waiting>,
    process_id: i32,
    superuser: bool,
    settings: Transactional<Settings>,
    /// Whether the connection's commits are acknowledged before they are durable, as
    /// `synchronous_commit` has it now ([`Self::change_settings`]).
    async_commits: bool,
    /// Whether the commits that wait do so at the storage's group-commit flusher
    /// ([`Self::with_committer`]) rather than in the commit itself.
    flusher_commits: bool,
    /// The prepared statements (named, unnamed, and portal-pinned).
    pub(super) prepared: PreparedStore,
    /// The transaction's portals.
    pub(super) portals: Portals,
    /// Whether an Execute has run since the last Sync (`XACT_FLAGS_PIPELINING`).
    pub(super) pipelining: bool,
    /// Buffered consecutive homogeneous `Bind+Execute` `INSERT`s awaiting bulk flush.
    fused: Option<FusedBatch>,
    /// What the statements and portals are charged to: none bounds them by the client's messages alone.
    budget: Option<Arc<Budget>>,
    /// Per-connection [`Lease`] over `budget` (`Use::Sessions`, `AC-MB.1.2`), serving per-message
    /// charges with zero global atomic traffic in steady state and releasing spare bytes when idle.
    pub(super) lease: Option<Lease>,
    /// Reusable per-Bind engine parameter buffer (zero alloc on warm `WireTemplate` hits;
    /// cleared immediately after each Bind and shrunk when idle).
    pub(super) stored_scratch: RefCell<Vec<Value>>,
    /// Reusable scratch for per-session buffered point-`SELECT` AMAC pipeline batching (cleared on
    /// every exit via RAII guard, persistently charged for exact capacity, and shrunk to zero when
    /// idle or under budget pressure).
    pub(super) select_batch_scratch: RefCell<SelectBatchScratch>,
    /// Reusable scratch for complete-buffered `TxnPlan` step offsets (cleared on every exit via
    /// RAII guard, persistently charged for exact capacity, and shrunk to zero when idle or under
    /// budget pressure).
    pub(super) txn_plan_scratch: RefCell<TxnPlanScratch>,
    /// Reusable scratch for `WHERE pk = ANY($1)` deduplicated integer keys (cleared on every exit
    /// via RAII guard, persistently charged for exact capacity, and shrunk to zero when idle or
    /// under budget pressure).
    pub(super) any_keys_scratch: RefCell<AnyKeysScratch>,
    /// True once any `ScratchCharge`-backed scratch buffer (`select_batch_scratch`,
    /// `txn_plan_scratch`, `any_keys_scratch`) has grown past 0 capacity, letting idle clean reads
    /// skip all three `RefCell` borrows on every `park()`.
    scratch_allocated: Cell<bool>,
    /// Monotonic last-observed durable fence on `self.storage`, letting read-only autocommit steps
    /// avoid reading the shared `storage.durable_fence()` atomic while their dependency is already
    /// known durable in the same storage generation.
    durable_known: Cell<DurableFence>,
    /// Bounded commit pool that offloads blocking commits off the event loop when attached; none
    /// when the connection's commits are deferred to its storage's group-commit flusher.
    committer: Option<Committer>,
    /// The versioned storage the connection's commits are made durable on: what the answers that
    /// wait on a commit ([`Statements::fence`]) wait for.
    storage: Option<Arc<Storage>>,
    /// Shared event-driven autocommit `INSERT` coalescer when attached.
    coalescer: Option<Coalescer>,
    /// Schema-version-invalidated coalescer lookup cache for this session.
    coalesce_cache: CoalesceSessionCache,
    /// In-flight off-thread commit and what resumes once it settles.
    committing: Option<Box<Committing>>,
    /// The COPY under way, and what goes on once it ended.
    pub(super) copying: Option<(Box<CopyIn>, Then)>,
    /// The tables the open transaction made or emptied, by OID (`rd_createSubid` and
    /// `rd_newRelfilelocatorSubid`, src/include/utils/rel.h): what COPY FREEZE asks for.
    fresh: BTreeSet<u32>,
    /// The analyses of extended-protocol statements made, for [`Executor::analyses`].
    pub(super) analyses: Cell<u64>,
    /// The engine programs compiled for prepared statements, for [`Executor::compiles`].
    pub(super) compiles: Cell<u64>,
    /// Bind-time calls to `pg_analysis::lower_without_fields` (0 on warm `WireTemplate` hits).
    pub(super) lowerings: Cell<u64>,
    /// Full `RowDescription` wire encodings performed (0 when copying pre-encoded `WireResultMeta`).
    pub(super) row_desc_encodes: Cell<u64>,
    /// Buffered pipelined point-`SELECT` runs executed via `try_stream_point_batch_fast_in_burst`.
    pub(super) amac_select_batches: Cell<u64>,
    /// Total point-`SELECT` operations served by AMAC pipeline batches.
    pub(super) amac_select_ops: Cell<u64>,
    /// Complete buffered explicit `BEGIN..COMMIT` transactions executed via fused `TxnPlan`.
    pub(super) txn_plan_commits: Cell<u64>,
    /// `WHERE pk = ANY($1)` executions served via `try_stream_point_batch_fast*`.
    pub(super) amac_any_batches: Cell<u64>,
    /// Total deduplicated integer keys looked up via `WHERE pk = ANY($1)` AMAC batches.
    pub(super) amac_any_keys: Cell<u64>,
    /// Replicated PG 19 Raft handle (`None` in standalone mode — zero overhead on standalone hot paths):
    /// the session's own `Arc`, so a statement that takes it counts on no line another session writes.
    replica: Option<Arc<PgReplica>>,
    /// Active speculative Raft write capture (`Some` while writing inside Raft mode).
    replicated_spec: Option<ReplicatedSpec>,
    /// Linearizable `ReadIndex` point for the replicated step currently executing; cleared when it finishes.
    replicated_rp: Option<AppliedReadPoint>,
    /// Last observed `catalog_epoch` for lock-free catalog/prepared/portal invalidation.
    replicated_catalog_epoch: u64,
    /// Last observed F1 `schema_version` for lock-free catalog/prepared invalidation across
    /// `WriteOnly -> Public` transitions (`AC-T1.14.5`).
    replicated_schema_version: u64,
    /// Last observed `Storage::storage_gen()` for snapshot-install invalidation.
    replicated_storage_gen: u64,
    /// The replies of an implicit replicated transaction, in the order they were made, held from
    /// its first write's until its Raft quorum commit settles ([`Executor::in_order`]), charged to
    /// `MemoryBudget`.
    replicated_deferred_out: ReplicatedDeferredOut,
    /// The Execute the open extended cycle can be run again by.
    replicated_lone: Option<LoneExecute>,
    /// RAII binding to this session's target database (`R48 §4.2`), keeping exact live session
    /// counts across disconnects and unwinds and supplying `current_database()`.
    database_target: Option<DatabaseTarget>,
    /// Node-wide database registry for dynamic `pg_catalog.pg_database` snapshots (`R48 §4.6`).
    databases: Option<Arc<PgDatabases>>,
    /// Latest non-trivial live routing decision `(range_epoch, RouteDecision)` evaluated on a
    /// split / local-holder database (`AC-T1.14.2`).
    last_route: RefCell<Option<(u64, RouteDecision)>>,
    /// Count of live range-route evaluations / re-routings triggered on `range_epoch != 0`.
    route_reroutes: Cell<u64>,
    /// Explicit `(table_id, span, epoch)` route fences attached to the next replicated commit
    /// (`AC-T1.14.3`; empty on unsplit DBs for zero allocations).
    route_fences: Vec<RouteFence>,
    /// Expected F1 `schema_version` stamped onto the next replicated write / staged intent
    /// (`None` on unsplit DBs where `schema_version == 0`, encoding `0` extra bytes; `AC-T1.14.5`).
    expected_schema_version: Option<u64>,
    /// Cached extracted `(prepared, spent_oid, snapshot_index)` retained across `IntentConflict`
    /// retries during Parallel Commits staging (`AC-T1.14.4`).
    pending_intent_prepared: Option<(Box<ReplicatedPrepared>, u32, u64)>,
    /// Active transaction group affinity on a split database (`ActiveGroupTxn::None` on
    /// unsplit DBs; zero allocations).
    group_txn: ActiveGroupTxn,
    /// Cross-group snapshot read timestamp (`REPEATABLE READ` / `SERIALIZABLE`) initialized on
    /// the first routed statement/read of an explicit transaction on a split DB (`AC-T1.14.5`).
    /// Always `None` on unsplit DBs (`range_epoch == 0`, zero overhead).
    txn_read_ts: Option<u64>,
    /// Remaining statements in a multi-statement routed Simple Query waiting behind an async step.
    routed_remaining: VecDeque<PendingRoutedStmt>,
    /// Prepared statement sources retained for range-routed Extended Query forwarding.
    remote_prepared: BTreeMap<String, RemotePreparedSource>,
    /// Bound Extended Query portals routed on split databases (`now_range_epoch != 0`).
    remote_portals: BTreeMap<String, RemoteBoundPortal>,
}

/// A Query's statements, the next one to run at `at`.
pub(super) struct Query {
    sql: String,
    tree: Tree,
    statements: Vec<NodeId>,
    pub(super) at: usize,
    /// Where the transaction the server began for its statements began, unless one of them can't
    /// be run again (a COPY's data is gone).
    began: Option<Began>,
    /// When it stops being run again ([`Executor::try_again`]): set by its first refusal.
    until: Option<Instant>,
}

/// The first statement of a transaction, and the bytes answered before it.
#[derive(Clone, Copy)]
struct Began {
    at: usize,
    answered: usize,
}

struct Stopped {
    work: Work,
    holder: u64,
    /// The statement stopped partway, what it changed kept; none for one undone, to run again.
    running: Option<Box<Running>>,
}

/// What a wait stopped.
enum Work {
    Query(Query),
    /// An Execute of the portal of that name.
    Execute(String),
    /// Sequential replay of a fused `INSERT` batch that hit a row lock.
    FusedReplay(Box<FusedReplay>),
}

/// Statement source retained so `RowTaken(None)` retries on a renewed snapshot under READ COMMITTED.
pub(super) enum ChangeSource {
    Lowered(LoweredStmt),
    Template {
        source: StmtSource,
        values: Vec<Value>,
    },
    Fused {
        plan: Arc<FusedInsertPlan>,
        values: Vec<Value>,
    },
}

/// A statement that changes rows, under way.
pub(super) struct Running {
    statement: Box<Statement>,
    command: Command,
    source: ChangeSource,
    /// Whether it has a savepoint of its own in the block's transaction, to be undone to.
    in_block: bool,
    /// The prepared statement its program goes back to once it ran to its end: none for a
    /// program compiled for this run alone.
    pub(super) keep: Option<Keep>,
}

/// A statement that changes rows, ended partway to run again: what it runs, and the prepared
/// statement its program is kept in.
pub(super) struct Undone {
    pub(super) command: Command,
    pub(super) source: ChangeSource,
    pub(super) home: Option<PreparedId>,
    pub(super) catalog_epoch: Option<u64>,
}

/// Why a statement didn't complete: a refusal, a row another session's open transaction changed,
/// a COPY FROM STDIN, or an off-thread durable commit.
pub(super) enum Stop {
    Refused(PgError),
    Wait {
        holder: u64,
        running: Option<Box<Running>>,
        undone: Option<Box<Undone>>,
    },
    /// A COPY FROM STDIN began: its data is to come.
    Copy(Box<CopyIn>),
    /// A statement-level commit is queued to run off the event loop before emitting `tag`.
    Commit {
        tag: String,
        keyed_index: Option<String>,
    },
    /// The implicit block at the end of a Simple Query is queued to commit off the event loop.
    CommitEnd,
    /// Aborted replicated DDL consumed `pg_next_oid`: replicate `spent` to Raft quorum BEFORE
    /// acknowledging `tag` (`ROLLBACK`) to the client.
    ReplicatedOidFloor {
        spent: u32,
        tag: &'static str,
    },
    /// Off-shard `CREATE DATABASE` or `DROP DATABASE` operation in flight.
    DatabaseOp(DatabaseOpWaiter),
}

/// How far a statement's step got: to its end, with how many rows it changed, or to a row of the open
/// transaction named.
pub(super) enum Ran {
    Done(i64),
    Waits(u64),
}

impl From<PgError> for Stop {
    fn from(error: PgError) -> Self {
        Self::Refused(error)
    }
}

/// `now` as [`Executor`]'s clock gives it, from the system's.
#[must_use]
pub fn system_clock() -> i64 {
    let unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_micros());
    i64::try_from(unix)
        .unwrap_or(i64::MAX)
        .saturating_add(UNIX_EPOCH_MICROS)
}

impl Executor {
    /// An executor over `conn`, whose foreign keys it enforces from here on, as 19 enforces every
    /// one (`RI_FKey_check`, src/backend/utils/adt/ri_triggers.c), refused `23503`.
    #[must_use]
    pub fn new(
        conn: Arc<Connection>,
        role: &str,
        time_zone: TimeZone,
        clock: Box<dyn Fn() -> i64 + Send>,
    ) -> Self {
        conn.set_foreign_keys_enabled(true);
        let catalog = Catalog {
            conn: Some(Arc::clone(&conn)),
            budget: None,
            answers: RefCell::default(),
            reads: Cell::new(0),
            in_recovery: false,
            schema_source: None,
        };
        let path = SearchPath::new(&["$user", "public"], role, None, |name| {
            catalog.namespace(name)
        });
        let storage = conn.versioned_storage();
        Self {
            conn: Some(conn),
            catalog,
            role: role.to_owned(),
            path,
            time_zone,
            default_gucs: true,
            clock,
            block: Block::None,
            began: 0,
            level: Level::ReadCommitted,
            read_only: false,
            deferrable: false,
            queried: false,
            stopped: None,
            wait_refused: None,
            waiting: Arc::default(),
            process_id: 0,
            superuser: false,
            settings: Transactional::default(),
            async_commits: false,
            flusher_commits: false,
            prepared: PreparedStore::default(),
            portals: Portals::default(),
            pipelining: false,
            fused: None,
            budget: None,
            lease: None,
            stored_scratch: RefCell::new(Vec::new()),
            select_batch_scratch: RefCell::new(SelectBatchScratch::default()),
            txn_plan_scratch: RefCell::new(TxnPlanScratch::default()),
            any_keys_scratch: RefCell::new(AnyKeysScratch::default()),
            scratch_allocated: Cell::new(false),
            durable_known: Cell::new(DurableFence::ZERO),
            committer: None,
            storage,
            coalescer: None,
            coalesce_cache: CoalesceSessionCache::default(),
            committing: None,
            copying: None,
            fresh: BTreeSet::new(),
            analyses: Cell::new(0),
            compiles: Cell::new(0),
            lowerings: Cell::new(0),
            row_desc_encodes: Cell::new(0),
            amac_select_batches: Cell::new(0),
            amac_select_ops: Cell::new(0),
            txn_plan_commits: Cell::new(0),
            amac_any_batches: Cell::new(0),
            amac_any_keys: Cell::new(0),
            replica: None,
            replicated_spec: None,
            replicated_rp: None,
            replicated_catalog_epoch: 0,
            replicated_schema_version: 0,
            replicated_storage_gen: 0,
            replicated_deferred_out: ReplicatedDeferredOut::default(),
            replicated_lone: None,
            database_target: None,
            databases: None,
            last_route: RefCell::new(None),
            route_reroutes: Cell::new(0),
            route_fences: Vec::new(),
            expected_schema_version: None,
            pending_intent_prepared: None,
            group_txn: ActiveGroupTxn::None,
            txn_read_ts: None,
            routed_remaining: VecDeque::new(),
            remote_prepared: BTreeMap::new(),
            remote_portals: BTreeMap::new(),
        }
        .at_level(Level::ReadCommitted)
    }

    /// Binds this session to `target` and `databases` once at login (`R48 §4.2`): holds the RAII
    /// session counter for the lifetime of the executor and serves `current_database()` and
    /// `pg_catalog.pg_database` dynamically.
    #[must_use]
    pub(crate) fn with_database(
        mut self,
        target: DatabaseTarget,
        databases: Arc<PgDatabases>,
    ) -> Self {
        self.catalog.schema_source = Some(Arc::clone(target.database()));
        self.database_target = Some(target);
        self.databases = Some(databases);
        self
    }

    /// Stamps the expected F1 `schema_version` onto the next replicated write / staged intent
    /// (`None` encodes `0` extra wire bytes; `AC-T1.14.5`).
    pub(crate) fn set_expected_schema_version(&mut self, version: Option<u64>) {
        self.expected_schema_version = version;
    }

    /// Attaches a database schema visibility source to this executor's [`Catalog`] so non-public
    /// F1 columns remain hidden on non-home range shards (`AC-T1.14.5`).
    pub(crate) fn set_schema_source(&mut self, db: Arc<PgDatabase>) {
        self.catalog.schema_source = Some(db);
    }

    /// Lock-free authoritative F1 schema version of this session's bound database (`0` on
    /// standalone or unsplit databases with no active/completed online DDL: 1 `AtomicU64::load`,
    /// 0 locks, 0 allocs; `AC-T1.14.5`).
    #[inline]
    pub(super) fn current_schema_version(&self) -> u64 {
        self.database_target
            .as_ref()
            .map_or(0, DatabaseTarget::schema_version)
    }

    /// Current `(expected_schema_version, lease_expiry_hlc)` fence pair for outgoing shard RPCs
    /// and local shard checks (`(None, None)` when `schema_version == 0` -> 0 extra wire bytes).
    fn current_schema_fence(&self) -> (Option<u64>, Option<u64>) {
        let Some(target) = self.database_target.as_ref() else {
            return (None, None);
        };
        if target.schema_version() == 0 {
            return (None, None);
        }
        let live = target.live_schema();
        if live.version == 0 {
            return (None, None);
        }
        // In quiescent steady state (`active_jobs.is_empty()`), enforce exact `expected_schema_version`
        // without failing on a prior completed DDL's lease horizon; while an F1 DDL job is active,
        // enforce the active lease horizon strictly (`AC-T1.14.5`).
        let expiry = if !live.state.active_jobs.is_empty() && live.state.lease_horizon_hlc > 0 {
            Some(live.state.lease_horizon_hlc)
        } else {
            None
        };
        (Some(live.version), expiry)
    }

    /// Ensures this session's local home replica has caught up to at least `target.schema_version()`
    /// before analyzing a statement after online DDL (`AC-T1.14.5`). No-op when `schema_version == 0`.
    fn sync_live_schema_barrier(&mut self) {
        let target_ver = self.current_schema_version();
        if target_ver == 0 {
            return;
        }
        if let Some(rep) = self.replica.as_ref()
            && rep.published.schema_version() < target_ver
        {
            let until = self.effective_deadline();
            let bound = Instant::now()
                .checked_add(Duration::from_secs(2))
                .map_or(until, |cap| cap.min(until));
            let pause = self
                .databases
                .as_ref()
                .map_or(Duration::from_millis(5), |dbs| {
                    dbs.deadline()
                        .checked_div(4000)
                        .unwrap_or(Duration::from_millis(5))
                        .max(Duration::from_millis(1))
                });
            while rep.published.schema_version() < target_ver && Instant::now() < bound {
                thread::park_timeout(pause);
            }
        }
        self.sync_replicated_catalog();
    }

    /// Waits event-driven for the cluster catalog and local home replica to reach at least
    /// `min_version` before retrying an autocommit statement refused with `stale_schema`.
    fn wait_for_schema_refresh(&mut self, min_version: u64) -> bool {
        let Some(databases) = self.databases.clone() else {
            return false;
        };
        let db_name = self.session_database_name().to_owned();
        let until = self.effective_deadline();
        let bound = Instant::now()
            .checked_add(Duration::from_secs(2))
            .map_or(until, |cap| cap.min(until));
        let ok = databases
            .wait_catalog_until(bound, |cat| {
                cat.databases
                    .get(&db_name)
                    .filter(|r| r.schema_version() >= min_version)
                    .map(|_| Ok(()))
            })
            .is_ok();
        self.sync_live_schema_barrier();
        ok
    }

    /// Validates a local shard's applied F1 schema version and lease expiry against the coordinator's
    /// `(expected_schema_version, lease_expiry_hlc)` fence before executing (`AC-T1.14.5`).
    fn check_local_shard_schema_fence(
        db_opt: Option<&PgDatabase>,
        rt: &super::runtime::PgRuntime,
        group: GroupId,
        expected: Option<u64>,
        lease_expiry: Option<u64>,
    ) -> Result<(), PgError> {
        let db_ver = db_opt.map_or(0, PgDatabase::schema_version);
        validate_local_shard_schema_fence(rt, group, expected, lease_expiry, db_ver)
            .map_err(|boxed| boxed.2)
    }

    /// Canonical name of the database bound to this session (`current_database()`).
    pub(super) fn session_database_name(&self) -> &str {
        self.database_target
            .as_ref()
            .map_or(POSTGRES_DB_NAME, DatabaseTarget::name)
    }

    /// True once this session's bound database was force-dropped or evicted due to an isolated
    /// group failure (`57P01` `admin_shutdown`).
    fn is_database_evicted(&self) -> bool {
        self.database_target
            .as_ref()
            .is_some_and(DatabaseTarget::is_evicted)
    }

    /// Lock-free live routing epoch of this session's bound database (`0` when standalone or when
    /// both `ranges` and `local_holders` are empty: 1 `AtomicU64::load(Acquire)`, 0 locks, 0 allocs;
    /// `AC-T1.14.2`).
    #[inline]
    pub(super) fn current_range_epoch(&self) -> u64 {
        self.database_target
            .as_ref()
            .map_or(0, DatabaseTarget::range_epoch)
    }

    /// Whether this executor is bound to a hosted [`PgDatabase`] whose ranges can split live.
    #[inline]
    pub(super) fn has_database_target(&self) -> bool {
        self.database_target.is_some()
    }

    /// Evaluates `plan` against the bound database's live `(RangeMap, local_holders)`, records the
    /// live decision, and refuses unsupported or non-home split targets before touching local home
    /// storage (`AC-T1.14.2`).
    pub(super) fn enforce_live_route(
        &self,
        plan: &RangePlan,
        param_oids: &[u32],
        params: &[Option<PgValue>],
        _now_range_epoch: u64,
    ) -> Result<(), PgError> {
        let Some(target) = self.database_target.as_ref() else {
            return Ok(());
        };
        let live = target.live_ranges();
        let home = target.home_group();
        let mut key_params = Vec::with_capacity(params.len());
        let mut array_storage: Vec<Option<Vec<Option<KeyValue>>>> =
            Vec::with_capacity(params.len());
        for (idx, param) in params.iter().enumerate() {
            let oid = param_oids.get(idx).copied().unwrap_or(0);
            match param {
                None => {
                    key_params.push(None);
                    array_storage.push(None);
                }
                Some(PgValue::Array(arr)) => {
                    key_params.push(None);
                    let mut elems = Vec::with_capacity(arr.elements.len());
                    for elem in &arr.elements {
                        elems.push(
                            elem.as_ref()
                                .and_then(|v| KeyValue::from_analysis(arr.element, v)),
                        );
                    }
                    array_storage.push(Some(elems));
                }
                Some(val) => {
                    key_params.push(KeyValue::from_analysis(oid, val));
                    array_storage.push(None);
                }
            }
        }
        let array_slices: Vec<Option<&[Option<KeyValue>]>> =
            array_storage.iter().map(|opt| opt.as_deref()).collect();
        let decision = route_statement_with_inputs(
            &live.ranges,
            &live.local_holders,
            home,
            plan,
            &RouteInputs {
                txn_group: self.group_txn.group(),
                params: &key_params,
                array_params: &array_slices,
                tz: &self.time_zone,
            },
        );
        self.record_live_route(live.epoch, &decision);
        check_local_route_allowed(home, &decision)
    }

    /// Evaluates a buffered/materialized `FusedInsert` row against live `(RangeMap, local_holders)`.
    pub(super) fn enforce_fused_insert_route(
        &self,
        range_plan: &RangePlan,
        fused_plan: &FusedInsertPlan,
        values: &[Value],
        _now_range_epoch: u64,
    ) -> Result<(), PgError> {
        let Some(target) = self.database_target.as_ref() else {
            return Ok(());
        };
        let live = target.live_ranges();
        let home = target.home_group();
        let mut key_params = Vec::with_capacity(values.len());
        for (idx, stored) in values.iter().enumerate() {
            let oid = fused_plan.cells.get(idx).map_or(0, |(oid, _)| *oid);
            if matches!(stored, Value::Null) {
                key_params.push(None);
            } else {
                key_params.push(KeyValue::from_engine(oid, stored));
            }
        }
        let decision = route_statement_with_inputs(
            &live.ranges,
            &live.local_holders,
            home,
            range_plan,
            &RouteInputs {
                txn_group: self.group_txn.group(),
                params: &key_params,
                array_params: &[],
                tz: &self.time_zone,
            },
        );
        self.record_live_route(live.epoch, &decision);
        check_local_route_allowed(home, &decision)
    }

    fn record_live_route(&self, epoch: u64, decision: &RouteDecision) {
        self.route_reroutes
            .set(self.route_reroutes.get().saturating_add(1));
        if let Ok(mut slot) = self.last_route.try_borrow_mut() {
            *slot = Some((epoch, decision.clone()));
        }
    }

    /// Sets explicit `(table_id, span, epoch)` route fences carried onto the next replicated commit
    /// proposed by this session (`AC-T1.14.3`).
    pub(crate) fn set_route_fences(&mut self, fences: Vec<RouteFence>) {
        self.route_fences = fences;
    }

    #[cfg(test)]
    pub(crate) fn last_route(&self) -> Option<(u64, RouteDecision)> {
        self.last_route.try_borrow().ok().and_then(|r| r.clone())
    }

    #[cfg(test)]
    pub(crate) fn route_reroutes(&self) -> u64 {
        self.route_reroutes.get()
    }

    #[cfg(test)]
    pub(crate) fn catalog_primary_key_columns(&self, table: &str) -> Vec<(u16, u32)> {
        let Some(public) = self.catalog.namespace("public") else {
            return Vec::new();
        };
        let Some(oid) = self.catalog.relation(public, table) else {
            return Vec::new();
        };
        self.catalog.primary_key_columns(oid)
    }

    /// Live [`PgCatalog`] snapshot for `pg_catalog.pg_database` queries.
    pub(super) fn catalog_snapshot(&self) -> Arc<PgCatalog> {
        self.databases.as_ref().map_or_else(
            || Arc::new(PgCatalog::initial(crate::reshard::NodeId(1))),
            |dbs| dbs.catalog(),
        )
    }

    /// Whether a user table in any schema ahead of `pg_catalog` on `self.path` shadows
    /// unqualified `pg_database`.
    fn shadows_pg_database(&self) -> bool {
        for ns in self.path.namespaces(amphora_pg_catalog::Kind::Relation) {
            if ns == PG_CATALOG_NAMESPACE {
                return false;
            }
            if self.catalog.relation(ns, "pg_database").is_some() {
                return true;
            }
        }
        false
    }

    /// Rewrites `current_database()` and `pg_catalog.pg_database` references in `tree` for
    /// statement `id` against this session's bound database name and live [`PgCatalog`].
    pub(super) fn rewrite_catalog_stmt(
        &self,
        sql: &str,
        tree: &mut Tree,
        id: NodeId,
    ) -> Result<(), PgError> {
        if !super::catalog::may_need_catalog_rewrite(sql) {
            return Ok(());
        }
        let catalog = self.catalog_snapshot();
        self.rewrite_catalog_stmt_with(sql, tree, id, &catalog)
    }

    /// Rewrites `current_database()` and `pg_catalog.pg_database` references in `tree` against
    /// one pinned [`PgCatalog`] snapshot so callers record the exact `catalog.epoch` used.
    pub(super) fn rewrite_catalog_stmt_with(
        &self,
        sql: &str,
        tree: &mut Tree,
        id: NodeId,
        catalog: &PgCatalog,
    ) -> Result<(), PgError> {
        if !super::catalog::may_need_catalog_rewrite(sql) {
            return Ok(());
        }
        rewrite_catalog_queries(sql, tree, id, self.session_database_name(), catalog, || {
            self.shadows_pg_database()
        })
        .map_err(|_| internal("a parse tree node is missing"))
    }

    pub(super) fn conn(&self) -> Result<&Arc<Connection>, PgError> {
        self.conn.as_ref().ok_or_else(retired_connection_error)
    }

    pub(super) fn conn_opt(&self) -> Option<&Arc<Connection>> {
        self.conn.as_ref()
    }

    /// Returns the unquoted table name if `oid` is a user table in the active `public` schema.
    pub(super) fn public_table_name(&self, oid: u32) -> Option<String> {
        let (ns, name) = self.catalog.name(oid)?;
        if self.catalog.namespace("public") == Some(ns) {
            Some(name)
        } else {
            None
        }
    }

    /// Number of sorted-batch bulk-insert fast-path executions completed on this session's engine
    /// connection.
    #[must_use]
    pub fn bulk_insert_fast_path_runs(&self) -> u64 {
        self.conn
            .as_ref()
            .map_or(0, |conn| conn.bulk_insert_fast_path_runs())
    }

    /// Drops the backend engine connection and session state without touching torn connection state
    /// after a commit worker unwind.
    fn retire(&mut self) {
        self.clear_fused();
        self.block = Block::None;
        self.queried = false;
        self.clear_portals();
        self.remote_portals.clear();
        self.txn_read_ts = None;
        self.routed_remaining.clear();
        self.route_fences.clear();
        self.pending_intent_prepared = None;
        self.fresh.clear();
        self.change_settings(Transactional::rollback);
        if let Some(stopped) = self.stopped.take() {
            self.drop_stopped(stopped);
        }
        self.copying = None;
        if let Some(committing) = self.committing.take() {
            self.drop_committing(committing);
        }
        self.coalesce_cache = CoalesceSessionCache::default();
        self.catalog.answers = RefCell::default();
        self.catalog.conn = None;
        drop(self.prepared.take_all_kept());
        if let Ok(mut scratch) = self.stored_scratch.try_borrow_mut() {
            scratch.clear();
            scratch.shrink_to_fit();
        }
        if let Ok(mut scratch) = self.select_batch_scratch.try_borrow_mut() {
            scratch.clear_and_shrink(self.lease.as_ref());
        }
        if let Ok(mut scratch) = self.txn_plan_scratch.try_borrow_mut() {
            scratch.clear_and_shrink(self.lease.as_ref());
        }
        if let Ok(mut scratch) = self.any_keys_scratch.try_borrow_mut() {
            scratch.clear_and_shrink(self.lease.as_ref());
        }
        self.replicated_deferred_out.clear(self.lease.as_ref());
        if let Some(spec) = self.replicated_spec.take() {
            self.drop_replicated_spec(spec);
        }
        self.release_idle_lease();
        self.conn = None;
    }

    /// The executor whose prepared statements and portals are charged to `budget`, as its session is.
    #[must_use]
    pub fn charged_to(mut self, budget: Arc<Budget>) -> Self {
        // What was kept before, uncharged (the search path's schemas, read as it was made), goes.
        self.catalog.answers = RefCell::default();
        self.catalog.budget = Some(Arc::clone(&budget));
        let lease = budget.lease(Use::Sessions);
        self.budget = Some(budget);
        self.lease = Some(lease);
        self
    }

    /// The catalog queries this session's analysis has run: one per relation, column list and
    /// schema it looked up first since the schema last changed.
    #[must_use]
    pub fn catalog_reads(&self) -> u64 {
        self.catalog.reads.get()
    }

    /// The analyses this session's Parse and Bind messages have made of their statements.
    #[must_use]
    pub fn analyses(&self) -> u64 {
        self.analyses.get()
    }

    /// The engine programs this session's Binds and Executes have compiled for their prepared
    /// statements.
    #[must_use]
    pub fn compiles(&self) -> u64 {
        self.compiles.get()
    }

    /// Bind-time calls to `pg_analysis::lower_without_fields` (0 on warm `WireTemplate` hits).
    #[must_use]
    pub fn lowerings(&self) -> u64 {
        self.lowerings.get()
    }

    /// Full `RowDescription` wire encodings performed (0 when copying pre-encoded `WireResultMeta`).
    #[must_use]
    pub fn row_desc_encodes(&self) -> u64 {
        self.row_desc_encodes.get()
    }

    /// Number of per-connection cached transaction-control statement sets compiled (always `0`
    /// because `BEGIN`/`COMMIT`/`ROLLBACK` execute directly on `Connection` with zero cached
    /// statements and zero SQL parses).
    #[must_use]
    pub fn txn_control_compiles(&self) -> u64 {
        0
    }

    /// Number of buffered pipelined point-`SELECT` runs executed via
    /// `Statement::try_stream_point_batch_fast_in_burst`.
    #[must_use]
    pub fn amac_select_batches(&self) -> u64 {
        self.amac_select_batches.get()
    }

    /// Total pipelined point-`SELECT` operations served by AMAC pipeline batches.
    #[must_use]
    pub fn amac_select_ops(&self) -> u64 {
        self.amac_select_ops.get()
    }

    /// Number of complete buffered explicit `BEGIN..COMMIT` transactions executed via fused
    /// `TxnPlan`.
    #[must_use]
    pub fn txn_plan_commits(&self) -> u64 {
        self.txn_plan_commits.get()
    }

    /// Number of `WHERE pk = ANY($1)` executions served via `try_stream_point_batch_fast*`.
    #[must_use]
    pub fn amac_any_batches(&self) -> u64 {
        self.amac_any_batches.get()
    }

    /// Total deduplicated integer keys looked up via `WHERE pk = ANY($1)` AMAC batches.
    #[must_use]
    pub fn amac_any_keys(&self) -> u64 {
        self.amac_any_keys.get()
    }

    /// Number of statements prepared via direct typed `pg_bridge` on this session's connection.
    #[must_use]
    pub fn pg_bridge_hits(&self) -> u64 {
        self.conn.as_ref().map_or(0, |conn| conn.pg_bridge_hits())
    }

    /// Number of PG statements that fell back from `pg_bridge` to SQL-string `lower()`.
    #[must_use]
    pub fn pg_bridge_fallbacks(&self) -> u64 {
        self.conn
            .as_ref()
            .map_or(0, |conn| conn.pg_bridge_fallbacks())
    }

    /// Number of times the engine SQL parser ran on this session's connection.
    #[must_use]
    pub fn sql_parse_calls(&self) -> u64 {
        self.conn.as_ref().map_or(0, |conn| conn.sql_parse_calls())
    }

    /// Attaches a bounded off-thread commit pool so durable commits do not block the event loop.
    /// A pool running the engine's own `COMMIT` is not needed on versioned storage: the connection
    /// commits at deferred sync, without waiting for the disk, and its answers wait for the
    /// storage's group-commit flusher instead ([`Statements::fence`], docs/design/postgres.md
    /// section 12), so no commit leaves the event loop and pipelined commits share one flush.
    #[must_use]
    pub fn with_committer(mut self, committer: Committer) -> Self {
        match (&self.conn, &self.storage) {
            (Some(conn), Some(_)) if committer.runs_engine_commit() => {
                self.flusher_commits = true;
                if !self.async_commits {
                    conn.set_versioned_deferred_sync(true);
                }
            }
            _ => self.committer = Some(committer),
        }
        self
    }

    /// Attaches the shared event-driven autocommit `INSERT` coalescer.
    #[must_use]
    pub fn with_coalescer(mut self, coalescer: Coalescer) -> Self {
        self.coalescer = Some(coalescer);
        self
    }

    /// Starts this session with the settings its startup packet gives ([`Settings::at_startup`]), a
    /// refused one ending the connection as 19's does.
    pub fn with_startup_settings(
        mut self,
        parameters: &[(String, String)],
    ) -> Result<Self, PgError> {
        let settings =
            Settings::at_startup(parameters, self.superuser).map_err(|error| PgError {
                severity: Severity::Fatal,
                ..error
            })?;
        self.change_settings(|held| held.set(settings));
        self.set_level(settings.default_isolation());
        Ok(self)
    }

    /// Changes the session's settings as `change` does, and has the connection's commits wait or
    /// not as `synchronous_commit` has it from then on: a commit waits by the value in force as it
    /// runs, `SET LOCAL`'s among them, whatever its transaction's end goes back to
    /// (`RecordTransactionCommit`, REL_19_0 src/backend/access/transam/xact.c). A replicated
    /// cluster's commits are their quorum's, which no value skips.
    fn change_settings(&mut self, change: impl FnOnce(&mut Transactional<Settings>)) {
        change(&mut self.settings);
        let asynchronous =
            self.replica.is_none() && self.settings.current().commits_asynchronously();
        if asynchronous == self.async_commits {
            return;
        }
        self.async_commits = asynchronous;
        if let Some(conn) = &self.conn {
            if asynchronous {
                conn.set_versioned_async_commit();
            } else {
                conn.set_versioned_deferred_sync(self.flusher_commits);
            }
        }
    }

    /// Marks this session as carrying non-default GUC-sensitive settings so the autocommit
    /// coalescer fails closed to per-session execution.
    #[must_use]
    pub fn with_non_default_gucs(mut self) -> Self {
        self.default_gucs = false;
        self
    }

    /// Enables or disables engine foreign-key enforcement on this session's connection.
    pub fn set_foreign_keys_enabled(&self, enabled: bool) {
        if let Some(conn) = &self.conn {
            conn.set_foreign_keys_enabled(enabled);
        }
    }

    /// `bytes` of the session's charged directly against `Budget` (`copy.rs` and `Send` `Compiled`
    /// programs), refused `53200` when there is no room for them.
    pub(super) fn charge(&self, bytes: usize) -> Result<Option<Charge>, PgError> {
        let Some(budget) = &self.budget else {
            return Ok(None);
        };
        let asked = u64::try_from(bytes).unwrap_or(u64::MAX);
        budget.take(Use::Sessions, asked).map(Some).map_err(|_| {
            PgError::error(SqlState::OUT_OF_MEMORY, "out of memory")
                .with_detail(format!("Failed on request of size {bytes}."))
        })
    }

    /// Shrinks every currently empty, unborrowed `ScratchCharge`-backed scratch buffer down to
    /// zero capacity before releasing its persistent charge. Returns `true` iff any charged
    /// allocation was reclaimed (zero-work no-op on steady-state paths whose scratch capacity is 0).
    pub(super) fn shrink_empty_scratch(&self) -> bool {
        if !self.scratch_allocated.get() {
            return false;
        }
        let mut reclaimed = false;
        let mut any_remaining = false;
        if let Ok(mut scratch) = self.select_batch_scratch.try_borrow_mut() {
            if scratch.is_empty() && scratch.has_allocation() {
                scratch.clear_and_shrink(self.lease.as_ref());
                reclaimed = true;
            } else if scratch.has_allocation() {
                any_remaining = true;
            }
        } else {
            any_remaining = true;
        }
        if let Ok(mut scratch) = self.txn_plan_scratch.try_borrow_mut() {
            if scratch.is_empty() && scratch.has_allocation() {
                scratch.clear_and_shrink(self.lease.as_ref());
                reclaimed = true;
            } else if scratch.has_allocation() {
                any_remaining = true;
            }
        } else {
            any_remaining = true;
        }
        if let Ok(mut scratch) = self.any_keys_scratch.try_borrow_mut() {
            if scratch.is_empty() && scratch.has_allocation() {
                scratch.clear_and_shrink(self.lease.as_ref());
                reclaimed = true;
            } else if scratch.has_allocation() {
                any_remaining = true;
            }
        } else {
            any_remaining = true;
        }
        if !any_remaining {
            self.scratch_allocated.set(false);
        }
        reclaimed
    }

    /// Refunds `held` bytes back into this session's [`Lease`]. Call only after freeing the
    /// corresponding heap allocation (`AC-MB.1.2`).
    pub(super) fn refund(&self, held: HeldBytes) {
        held.refund(self.lease.as_ref());
    }

    /// `bytes` of the session's charged from the per-connection [`Lease`] (`AC-MB.1.2`) as a
    /// stack-scoped RAII guard that auto-refunds on early `?` return unless committed with
    /// [`ScopedLease::into_held`].
    pub(super) fn lease_scoped(&self, bytes: usize) -> Result<ScopedLease<'_>, PgError> {
        let Some(lease) = self.lease.as_ref() else {
            return Ok(ScopedLease::empty());
        };
        let asked = u64::try_from(bytes).unwrap_or(u64::MAX);
        if lease.hold(asked).is_err()
            && (!self.shrink_empty_scratch() || lease.hold(asked).is_err())
        {
            return Err(PgError::error(SqlState::OUT_OF_MEMORY, "out of memory")
                .with_detail(format!("Failed on request of size {bytes}.")));
        }
        Ok(ScopedLease {
            lease: Some(lease),
            bytes: asked,
        })
    }

    /// `bytes` of the session's charged from the per-connection [`Lease`] (`AC-MB.1.2`), taking
    /// spare bytes with zero global atomic traffic in steady state, reclaiming empty scratch
    /// allocations on budget pressure, and refusing `53200` on OOM.
    pub(super) fn lease_charge(&self, bytes: usize) -> Result<HeldBytes, PgError> {
        self.lease_scoped(bytes).map(ScopedLease::into_held)
    }

    pub(super) fn drop_portal(&mut self, portal: Portal) {
        let (unpin, held) = portal.into_release();
        self.refund(held);
        if let Some(id) = unpin {
            self.prepared.unpin(id, self.lease.as_ref());
        }
    }

    pub(super) fn insert_portal(&mut self, name: &str, portal: Portal) {
        if let Some(old) = self.portals.insert(name, portal) {
            self.drop_portal(old);
        }
    }

    pub(super) fn close_portal(&mut self, name: &str) {
        if let Some(old) = self.portals.remove(name) {
            self.drop_portal(old);
        }
    }

    pub(super) fn clear_portals(&mut self) {
        let mut drained = Vec::new();
        self.portals.drain_into(&mut drained);
        for portal in drained {
            self.drop_portal(portal);
        }
    }

    fn fail_portals(&mut self) {
        let mut to_release = Vec::new();
        for portal in self.portals.values_mut() {
            to_release.push(portal.fail());
        }
        for (unpin, held) in to_release {
            self.refund(held);
            if let Some(id) = unpin {
                self.prepared.unpin(id, self.lease.as_ref());
            }
        }
    }

    pub(super) fn unpin_prepared(&mut self, id: PreparedId) {
        self.prepared.unpin(id, self.lease.as_ref());
    }

    fn drop_pending_bound(&self, pending: PendingBound) {
        let PendingBound {
            portal,
            values,
            portal_charge,
            ..
        } = pending;
        drop(values);
        drop(portal);
        self.refund(portal_charge);
    }

    fn drop_fused(&mut self, batch: FusedBatch) {
        let FusedBatch {
            prepared,
            plan,
            rows,
            bound,
            named_portals,
            fallback_charge,
            mut held,
            ..
        } = batch;
        for row in rows {
            let FusedRow { values, portal } = row;
            drop(values);
            if let Some((name, charge)) = portal {
                drop(name);
                held.add(charge);
            }
        }
        if let Some(pending) = bound {
            let PendingBound {
                portal,
                values,
                portal_charge,
                ..
            } = pending;
            drop(values);
            drop(portal);
            held.add(portal_charge);
        }
        drop(named_portals);
        drop(plan);
        drop(fallback_charge);
        self.refund(held);
        self.prepared.unpin(prepared, self.lease.as_ref());
    }

    fn clear_fused(&mut self) {
        if let Some(batch) = self.fused.take() {
            self.drop_fused(batch);
        }
    }

    fn drop_deferred_barrier(&self, barrier: DeferredBarrier) {
        let held = match barrier {
            DeferredBarrier::None | DeferredBarrier::Sync => HeldBytes::ZERO,
            DeferredBarrier::SimpleQuery { sql, held } => {
                drop(sql);
                held
            }
            DeferredBarrier::Parse {
                statement,
                sql,
                types,
                held,
            } => {
                drop(statement);
                drop(sql);
                drop(types);
                held
            }
            DeferredBarrier::Bind {
                portal,
                statement,
                raw_values,
                held,
            } => {
                drop(portal);
                drop(statement);
                drop(raw_values);
                held
            }
            DeferredBarrier::Execute { portal, held, .. } => {
                drop(portal);
                held
            }
            DeferredBarrier::Describe { object, held }
            | DeferredBarrier::Close { object, held } => {
                drop(object);
                held
            }
        };
        self.refund(held);
    }

    fn drop_fused_replay(&self, replay: Box<FusedReplay>) {
        let FusedReplay {
            plan,
            remaining,
            bound,
            after,
            fallback_charge,
            mut held,
            ..
        } = *replay;
        for row in remaining {
            let FusedRow { values, portal } = row;
            drop(values);
            if let Some((name, charge)) = portal {
                drop(name);
                held.add(charge);
            }
        }
        if let Some(pending) = bound {
            self.drop_pending_bound(pending);
        }
        drop(plan);
        drop(fallback_charge);
        self.drop_deferred_barrier(after);
        self.refund(held);
    }

    fn drop_stopped(&mut self, stopped: Stopped) {
        let Stopped { work, running, .. } = stopped;
        let unpin = running
            .as_ref()
            .and_then(|r| r.keep.as_ref().map(|k| k.home));
        drop(running);
        match work {
            Work::Query(query) => drop(query),
            Work::Execute(name) => drop(name),
            Work::FusedReplay(replay) => self.drop_fused_replay(replay),
        }
        if let Some(id) = unpin {
            self.prepared.unpin(id, self.lease.as_ref());
        }
    }

    fn drop_after_commit(&mut self, then: AfterCommit) {
        match then {
            AfterCommit::QueryEnd {
                query,
                deferred,
                held,
            } => {
                drop(query);
                drop(deferred);
                self.refund(held);
            }
            AfterCommit::CoalesceSync { batch, row_portal } => {
                if let Some((name, charge)) = row_portal {
                    drop(name);
                    self.refund(charge);
                }
                self.drop_fused(*batch);
            }
            AfterCommit::ReplicatedSimpleQuery { sql, held } => {
                drop(sql);
                self.refund(held);
            }
            AfterCommit::ReplicatedExtended { msg, held } => {
                drop(msg);
                self.refund(held);
            }
            AfterCommit::QueryStatement { .. }
            | AfterCommit::ReplicatedAgain { .. }
            | AfterCommit::Execute { .. }
            | AfterCommit::Sync
            | AfterCommit::CoalesceQuery { .. }
            | AfterCommit::ReplicatedRollback { .. }
            | AfterCommit::ReplicatedRefused { .. }
            | AfterCommit::DatabaseOp { .. }
            | AfterCommit::OnlineDdlSimple
            | AfterCommit::RemoteRpc(_)
            | AfterCommit::RemoteGather(_)
            | AfterCommit::ReplicatedRoutedHome { .. } => {}
        }
    }

    fn drop_committing(&mut self, committing: Box<Committing>) {
        let Committing { state, then } = *committing;
        drop(state);
        self.drop_after_commit(then);
    }

    fn drop_replicated_spec(&self, spec: ReplicatedSpec) {
        let ReplicatedSpec {
            written,
            overlay,
            active_overlay,
            held,
            ..
        } = spec;
        drop(active_overlay);
        drop(written);
        drop(overlay);
        self.refund(held);
    }

    /// Ensures `charge` covers `needed` bytes against this session's [`Lease`], reclaiming any
    /// other empty scratch buffer before refusing `53200`.
    pub(super) fn ensure_scratch_charge(
        &self,
        charge: &mut ScratchCharge,
        needed: usize,
    ) -> Result<(), PgError> {
        if needed > 0 {
            self.scratch_allocated.set(true);
        }
        if charge.ensure(self.lease.as_ref(), needed).is_ok() {
            return Ok(());
        }
        if self.shrink_empty_scratch() {
            if needed > 0 {
                self.scratch_allocated.set(true);
            }
            charge.ensure(self.lease.as_ref(), needed)
        } else {
            let delta = needed.saturating_sub(charge.charged_bytes());
            Err(PgError::error(SqlState::OUT_OF_MEMORY, "out of memory")
                .with_detail(format!("Failed on request of size {delta}.")))
        }
    }

    /// Returns any idle spare bytes held by this session's [`Lease`] back to `Budget` and shrinks
    /// empty scratch allocations back to zero before releasing their charges.
    pub(super) fn release_idle_lease(&self) {
        let _ = self.shrink_empty_scratch();
        if let Ok(mut scratch) = self.stored_scratch.try_borrow_mut()
            && scratch.is_empty()
            && scratch.capacity() > 0
        {
            scratch.shrink_to_fit();
        }
        if let Some(lease) = &self.lease {
            lease.release();
        }
    }

    #[inline]
    pub(super) fn is_replicated(&self) -> bool {
        self.replica.is_some()
    }

    /// Whether this replica answers a paired statement from its own state with no round trip
    /// (C4, replication.md "Decision (W16A-3)"): an autocommit SELECT a `Sync` ends, with no block
    /// begun and no replicated change pending, while the lease its owner published holds and it
    /// has applied the commit that lease covers, the check `ReplicaHandle::read_index` answers by
    /// at once. DML, transaction control, a statement in a block, and one no `Sync` ends (under
    /// REPEATABLE READ it opens an implicit block the statements after it share) take the
    /// replicated path, so every statement of that block answers on one path.
    fn reads_under_lease(&self, kind: &PairedKind, unit: &Paired<'_>) -> bool {
        matches!(kind, PairedKind::Select(_))
            && unit.sync_len > 0
            && self.block == Block::None
            && self.replicated_spec.is_none()
            && self
                .replica
                .as_ref()
                .is_some_and(|rep| rep.handle.leased_read_ready())
    }

    #[inline]
    pub(super) fn has_fused(&self) -> bool {
        self.fused.is_some()
    }

    #[inline]
    fn has_async_commit(&self) -> bool {
        self.committer.is_some() || self.replica.is_some()
    }

    #[inline]
    fn in_active_txn(&self) -> bool {
        if self.replica.is_some() {
            self.replicated_spec.is_some()
        } else {
            self.conn.as_ref().is_some_and(|c| !c.get_auto_commit())
        }
    }

    fn replicated_deadline(&self) -> Instant {
        let base = self
            .replica
            .as_ref()
            .map_or(Duration::ZERO, |rep| rep.deadline);
        Instant::now()
            .checked_add(base)
            .unwrap_or_else(Instant::now)
    }

    /// Appends `data` to `replicated_deferred_out`, charging its bytes to `Use::Sessions` and
    /// refusing with `53200 out of memory` if the budget cannot hold it (`CLAUDE.md §2`).
    fn append_replicated_deferred(&mut self, data: &[u8]) -> Result<(), PgError> {
        if data.is_empty() {
            return Ok(());
        }
        let mut len = self.replicated_deferred_out.bytes.len();
        let mut charged = self.replicated_deferred_out.charged;
        let mut held = self.replicated_deferred_out.held.take();
        let res = self.reserve_session_bytes(&mut held, &mut len, &mut charged, data.len());
        self.replicated_deferred_out.held = held;
        self.replicated_deferred_out.charged = charged;
        res?;
        self.replicated_deferred_out.bytes.extend_from_slice(data);
        Ok(())
    }

    /// Synchronizes connection schema, `PgCatalog` answers, prepared `WireTemplate`/`BridgedAst`
    /// caches, and idle portals whenever replicated DDL, snapshot `install()`, or leader failover
    /// advances `catalog_epoch` or `storage_gen`. No-op in standalone mode.
    pub(super) fn sync_replicated_catalog(&mut self) {
        let Some(rep) = &self.replica else {
            return;
        };
        let epoch = rep.catalog_epoch.load(AtomicOrdering::Acquire);
        if self.replicated_spec.is_some() {
            // Whether this member leads changes under an open transaction too, and the same
            // reply's `in_hot_standby` reads it live once the epoch moved
            // (`Statements::in_recovery`), so `pg_is_in_recovery()` must not answer from before
            // a failover the transaction outlived.
            if epoch != self.replicated_catalog_epoch {
                self.catalog.in_recovery = rep.handle.in_recovery();
            }
            return;
        }
        let gen_id = self.storage.as_ref().map_or(0, |s| s.storage_gen());
        let schema_ver = self.current_schema_version();
        if epoch == self.replicated_catalog_epoch
            && gen_id == self.replicated_storage_gen
            && schema_ver == self.replicated_schema_version
        {
            return;
        }
        self.catalog.in_recovery = rep.handle.in_recovery();
        if let Some(conn) = &self.conn {
            // `maybe_reparse_schema` runs `Switch::refresh_if_needed()`, adopts or reparses any
            // new snapshot generation cleanly, and synchronizes `schema_gen_stale` without
            // tripping `CheckSchemaCookie -> SchemaUpdated`. Only advance the observed epoch/gen
            // AFTER reparsing succeeds so a transient error retries on the next call.
            if let Err(error) = conn.maybe_reparse_schema() {
                tracing::warn!(
                    target: "amphora.postgres.execute",
                    event = "replicated_catalog_reparse_failed",
                    %error
                );
                return;
            }
            conn.maybe_update_schema();
        }
        self.replicated_catalog_epoch = epoch;
        self.replicated_schema_version = schema_ver;
        self.replicated_storage_gen = gen_id;
        self.catalog.invalidate();
        self.prepared.invalidate_all_cached(self.lease.as_ref());
        self.coalesce_cache = CoalesceSessionCache::default();
        if self.block == Block::None {
            self.clear_portals();
        }
    }

    /// Runs a `SELECT` row collection; in replicated mode without an open write overlay, pins a
    /// wait-free `ReadOnlySnap` at `ReadIndex`'s linearizable `mvcc_ts` (handling concurrent
    /// snapshot generation swaps safely). Zero overhead in standalone mode.
    pub(super) fn collect_select(
        &self,
        statement: &mut Statement,
    ) -> (Vec<Vec<Value>>, Option<LimboError>) {
        let Some(rep) = self.replica.as_ref() else {
            return collect(statement);
        };
        if self.replicated_spec.is_some() {
            return collect(statement);
        }
        let Some(conn) = self.conn.as_ref().map(Arc::clone) else {
            return (
                Vec::new(),
                Some(LimboError::InternalError(
                    "connection was retired".to_owned(),
                )),
            );
        };
        let cur_gen = self.storage.as_ref().map_or(0, |s| s.storage_gen());
        let rp = match self.replicated_rp {
            Some(rp) if rp.gen_id == cur_gen => rp,
            _ => rep.published.load().0,
        };
        let mut collected: Option<(Vec<Vec<Value>>, Option<LimboError>)> = None;
        match conn.with_read_only_snap_at(rp.mvcc_ts, |_| {
            collected = Some(collect(statement));
            Ok(())
        }) {
            Ok(()) => collected.unwrap_or_else(|| (Vec::new(), None)),
            Err(err) => (Vec::new(), Some(err)),
        }
    }

    /// Opens an engine `ActiveTx::Speculative` overlay aligned atomically with the replica's
    /// published `(applied_index, applied_term, gen_id, mvcc_ts)` point.
    fn ensure_replicated_speculative(&mut self) -> Result<(), PgError> {
        if self.replicated_spec.is_some() || self.replica.is_none() {
            return Ok(());
        }
        let (at, orig_schema_cookie, initial_pg_next_oid, active_overlay) =
            self.open_capture(None)?;
        self.replicated_spec = Some(ReplicatedSpec {
            base: Point {
                index: at.applied_index,
                term: at.applied_term,
            },
            orig_schema_cookie,
            initial_pg_next_oid,
            read_index: at.applied_index,
            read_gen: at.gen_id,
            written: Vec::new(),
            overlay: None,
            active_overlay,
            changed_catalog: false,
            held: HeldBytes::ZERO,
        });
        Ok(())
    }

    /// Opens a speculative capture over what is published now, `overlay` shown over it: the point it
    /// reads, the schema cookie there and the dialect's next OID. The capture is pinned at the
    /// published point itself, so commits the replica applied and hasn't published yet never
    /// move it, and the replica holds a snapshot there, so garbage collection never passes it
    /// (`Machine::publish_read_point`). A pin fails only once the point went out of date: the
    /// replica published past it and let it go, the schema changed past it, or a snapshot install
    /// replaced the storage generation. Each try after the first is owed to a publish made since
    /// the one before; a try that finds the same point refused again is the typed `40001`.
    fn open_capture(
        &mut self,
        overlay: Option<&Arc<VersionedOverlay>>,
    ) -> Result<(AppliedReadPoint, u32, u32, SharedSpeculative), PgError> {
        let rep = self
            .replica
            .clone()
            .ok_or_else(|| internal("a speculative capture without a replica"))?;
        let storage = self
            .storage
            .as_ref()
            .cloned()
            .ok_or_else(|| internal("replicated postgres requires versioned storage"))?;
        let conn = Arc::clone(self.conn()?);
        let mut refused: Option<AppliedReadPoint> = None;
        loop {
            self.sync_replicated_catalog();
            let (at, _) = rep.published.load();
            if refused == Some(at) {
                return Err(PgError::error(
                    SqlState::new("40001"),
                    "the schema or storage generation changed past the published read point before the replica published the next one",
                ));
            }
            let orig_schema_cookie = storage.schema_cookie();
            let initial_pg_next_oid = conn.dialect().current_next_oid();
            if let Some(ov) = conn
                .begin_speculative_at(overlay.map(Arc::clone), at.gen_id, at.mvcc_ts)
                .map_err(engine)?
            {
                return Ok((at, orig_schema_cookie, initial_pg_next_oid, ov));
            }
            refused = Some(at);
        }
    }

    /// The next statement's snapshot under READ COMMITTED (`GetTransactionSnapshot`,
    /// src/backend/utils/time/snapmgr.c), in a transaction that has written: the open capture ends,
    /// and the next reads what is published now with everything the transaction wrote over it. What
    /// the ended one wrote stays checked since its own snapshot. Nothing changes while nothing
    /// was applied since, nor once the transaction changed the catalog.
    fn renew_capture(&mut self) -> Result<(), PgError> {
        let (Some(rep), Some(spec)) = (&self.replica, &self.replicated_spec) else {
            return Ok(());
        };
        let (now, _) = rep.published.load();
        if spec.changed_catalog || now.applied_index == spec.read_index {
            return Ok(());
        }
        let conn = Arc::clone(self.conn()?);
        let schema = conn.current_schema();
        let resolved = conn.finish_speculative().map_err(engine)?;
        let Some(mut spec) = self.replicated_spec.take() else {
            return Ok(());
        };
        demote_read_escrow_steps(
            &mut spec.written,
            spec.overlay.as_deref(),
            &resolved.read_set,
        );
        if !resolved.ops.is_empty() {
            let op_mem = resolved
                .ops
                .iter()
                .map(op_bytes)
                .fold(0, usize::saturating_add);
            let spec_mem = resolved
                .escrow_specs
                .iter()
                .map(|s| std::mem::size_of::<EscrowSpec>().saturating_add(s.key.len()))
                .fold(0, usize::saturating_add);
            let bytes = op_mem.saturating_add(spec_mem);
            match self.lease_charge(bytes) {
                Ok(charge) => spec.held.add(charge),
                Err(err) => {
                    self.drop_replicated_spec(spec);
                    return Err(err);
                }
            }
            spec.written.push(Written {
                base_index: spec.read_index,
                read_set: self.checked_reads(&spec, &resolved, &schema),
                ops: resolved.ops,
                escrow_specs: resolved.escrow_specs,
            });
            spec.overlay = Some(resolved.overlay);
        }
        let (at, orig_schema_cookie, _, active_overlay) =
            match self.open_capture(spec.overlay.as_ref()) {
                Ok(opened) => opened,
                Err(err) => {
                    self.drop_replicated_spec(spec);
                    return Err(err);
                }
            };
        if at.gen_id != spec.read_gen {
            self.drop_replicated_spec(spec);
            if let Err(error) = conn.abort_speculative() {
                tracing::warn!(target: "amphora.postgres.execute", event = "abort_speculative_failed", %error);
            }
            return Err(PgError::error(
                SqlState::new("40001"),
                "a snapshot replaced the replica's state during the transaction",
            ));
        }
        if spec.written.is_empty() {
            spec.base = Point {
                index: at.applied_index,
                term: at.applied_term,
            };
            spec.orig_schema_cookie = orig_schema_cookie;
        }
        spec.read_index = at.applied_index;
        spec.active_overlay = active_overlay;
        self.replicated_spec = Some(spec);
        Ok(())
    }

    /// What the transaction's commit is checked for since the snapshot `resolved` read: all it read,
    /// or under READ COMMITTED its constraints ([`LogicalReadSet::of_constraints`]).
    fn checked_reads(
        &self,
        spec: &ReplicatedSpec,
        resolved: &ResolvedCommit,
        schema: &amphora_engine::schema::Schema,
    ) -> LogicalReadSet {
        if self.level.statement_snapshots() && !spec.changed_catalog {
            LogicalReadSet::of_constraints(
                &resolved.read_set,
                &resolved.ops,
                schema,
                spec.orig_schema_cookie,
            )
        } else {
            LogicalReadSet::from(&resolved.read_set)
        }
    }

    /// Whether the next statement of the block reads a snapshot of its own, the block having written.
    fn renews_in_block(&self) -> bool {
        self.block == Block::Explicit
            && self.level.statement_snapshots()
            && self
                .replicated_spec
                .as_ref()
                .is_some_and(|spec| !spec.changed_catalog)
    }

    /// Whether a change that ran may have to run again: in a READ COMMITTED transaction the server
    /// began itself, on a replica.
    pub(super) fn may_try_again(&self) -> bool {
        self.replica.is_some()
            && self.level.statement_snapshots()
            && matches!(self.block, Block::Started | Block::Implicit)
    }

    /// Validates commit verdict and extracts a proposable [`ReplicatedPrepared`] `.v2` delta plus
    /// any spent `pg_next_oid` from the active speculative capture. Returns
    /// [`SpeculativeFinish::ReadOnly`] if the transaction performed zero mutations (pure read-only
    /// or 0-op write). On failure, aborts the speculative capture and returns
    /// [`SpeculativeFinish::Failed`] with any spent `pg_next_oid` so aborted DDL OIDs are always
    /// replicated to Raft quorum before replying.
    fn finish_replicated_speculative(&mut self) -> SpeculativeFinish {
        let Some(mut spec) = self.replicated_spec.take() else {
            return SpeculativeFinish::ReadOnly;
        };
        let conn = match self.conn() {
            Ok(conn) => Arc::clone(conn),
            Err(error) => {
                self.drop_replicated_spec(spec);
                return SpeculativeFinish::Failed {
                    error,
                    spent_oid: None,
                };
            }
        };
        let committed_oid = self
            .storage
            .as_ref()
            .map_or(0, |s| s.header_metadata().pg_next_oid);
        let initial_pg_next_oid = spec.initial_pg_next_oid;
        let compute_spent = |spent: u32| -> Option<u32> {
            if spent > initial_pg_next_oid && spent > committed_oid {
                Some(spent)
            } else {
                None
            }
        };
        // Capture speculative schema BEFORE `finish_speculative()` restores `speculative_base_schema`
        // so any newly created index / WITHOUT ROWID tree receives its `Op::Ordered`.
        let speculative_schema = conn.current_schema();
        let mut resolved = match conn.finish_speculative() {
            Ok(resolved) => resolved,
            Err(err) => {
                self.drop_replicated_spec(spec);
                let spent = match conn.abort_speculative() {
                    Ok(spent) => spent,
                    Err(abort_err) => {
                        tracing::warn!(
                            target: "amphora.postgres.execute",
                            event = "abort_speculative_failed",
                            error = %abort_err
                        );
                        conn.dialect().current_next_oid()
                    }
                };
                return SpeculativeFinish::Failed {
                    error: engine(err),
                    spent_oid: compute_spent(spent),
                };
            }
        };
        if let Err(e) =
            crate::db::Db::append_missing_made_tree_orders(&speculative_schema, &mut resolved.ops)
        {
            self.drop_replicated_spec(spec);
            let dialect_oid = conn.dialect().current_next_oid();
            return SpeculativeFinish::Failed {
                error: internal(&format!(
                    "failed encoding tree order for replicated PG DDL: {e}"
                )),
                spent_oid: compute_spent(dialect_oid),
            };
        }
        let dialect_oid = conn.dialect().current_next_oid();
        let spent_oid = compute_spent(dialect_oid).unwrap_or(0);
        if resolved.ops.is_empty() && spec.written.is_empty() && spent_oid == 0 {
            self.drop_replicated_spec(spec);
            return SpeculativeFinish::ReadOnly;
        }
        demote_read_escrow_steps(
            &mut spec.written,
            spec.overlay.as_deref(),
            &resolved.read_set,
        );
        let read_set = self.checked_reads(&spec, &resolved, &speculative_schema);
        let held = spec.held.take();
        let res = ReplicatedPrepared::from_resolved_pg(
            spec.base,
            spec.orig_schema_cookie,
            spec.written,
            (spec.read_index, resolved, read_set),
        );
        drop(spec.active_overlay);
        drop(spec.overlay);
        self.refund(held);
        let route_fences = self.route_fences.clone();
        let expected_schema_version = self.expected_schema_version;
        match res {
            Ok(prepared) => {
                let prepared = if route_fences.is_empty() {
                    prepared
                } else {
                    prepared.with_route_fences(route_fences)
                };
                let prepared = prepared.with_expected_schema_version(expected_schema_version);
                SpeculativeFinish::Prepared {
                    prepared: Box::new(prepared),
                    spent_oid,
                }
            }
            Err(refusal) => SpeculativeFinish::Failed {
                error: refusal_to_pg_error(refusal),
                spent_oid: Some(spent_oid).filter(|oid| *oid > 0),
            },
        }
    }

    /// Extracts (once, caching for `IntentConflict` retry) and proposes this session's speculative
    /// capture as a durable invisible PG intent (`PgIntentOp::Stage`) without mutating visible
    /// user tables (`AC-T1.14.4`).
    pub(crate) fn stage_replicated_intent(
        &mut self,
        mut op: PgIntentOp,
        until: Instant,
    ) -> Result<StageIntentOutcome, PgError> {
        let Some(rep) = self.replica.clone() else {
            // Standalone non-replicated fallback: commit directly without Raft staging.
            if let Some(conn) = &self.conn
                && !conn.get_auto_commit()
            {
                self.run_txn_control(TxnOp::Commit).map_err(engine)?;
            }
            let commit_ts = match &op {
                PgIntentOp::Stage { commit_ts, .. } => *commit_ts,
                _ => 0,
            };
            return Ok(StageIntentOutcome::Staged {
                applied_index: 0,
                commit_ts,
            });
        };
        let validate_reads = matches!(
            &op,
            PgIntentOp::Stage {
                validate_reads: true,
                ..
            }
        );
        if self.pending_intent_prepared.is_none() {
            let (base_prepared, spent_oid, snapshot_index) =
                if let Some(mut spec) = self.replicated_spec.take() {
                    let conn = match self.conn() {
                        Ok(conn) => Arc::clone(conn),
                        Err(error) => {
                            self.drop_replicated_spec(spec);
                            return Err(error);
                        }
                    };
                    let committed_oid = self
                        .storage
                        .as_ref()
                        .map_or(0, |s| s.header_metadata().pg_next_oid);
                    let initial_pg_next_oid = spec.initial_pg_next_oid;
                    let speculative_schema = conn.current_schema();
                    let mut resolved = match conn.finish_speculative() {
                        Ok(resolved) => resolved,
                        Err(err) => {
                            self.drop_replicated_spec(spec);
                            let _ = conn.abort_speculative();
                            return Err(engine(err));
                        }
                    };
                    if let Err(e) = crate::db::Db::append_missing_made_tree_orders(
                        &speculative_schema,
                        &mut resolved.ops,
                    ) {
                        self.drop_replicated_spec(spec);
                        return Err(internal(&format!(
                            "failed encoding tree order for replicated PG intent: {e}"
                        )));
                    }
                    let dialect_oid = conn.dialect().current_next_oid();
                    let spent_oid =
                        if dialect_oid > initial_pg_next_oid && dialect_oid > committed_oid {
                            dialect_oid
                        } else {
                            0
                        };
                    let snapshot_index = spec.base.index;
                    let read_set = if validate_reads {
                        LogicalReadSet::from(&resolved.read_set)
                    } else {
                        self.checked_reads(&spec, &resolved, &speculative_schema)
                    };
                    let route_fences = self.route_fences.clone();
                    let expected_schema_version = self.expected_schema_version;
                    let prepared = if resolved.ops.is_empty()
                        && spec.written.is_empty()
                        && spent_oid == 0
                        && !validate_reads
                    {
                        let base = spec.base;
                        self.drop_replicated_spec(spec);
                        let p = ReplicatedPrepared::pg_intent_control(base, op.clone());
                        let p = if route_fences.is_empty() {
                            p
                        } else {
                            p.with_route_fences(route_fences)
                        };
                        p.with_expected_schema_version(expected_schema_version)
                    } else {
                        demote_read_escrow_steps(
                            &mut spec.written,
                            spec.overlay.as_deref(),
                            &resolved.read_set,
                        );
                        let held = spec.held.take();
                        let res = ReplicatedPrepared::from_resolved_pg(
                            spec.base,
                            spec.orig_schema_cookie,
                            spec.written,
                            (spec.read_index, resolved, read_set),
                        );
                        drop(spec.active_overlay);
                        drop(spec.overlay);
                        self.refund(held);
                        let p = res.map_err(refusal_to_pg_error)?;
                        let p = if route_fences.is_empty() {
                            p
                        } else {
                            p.with_route_fences(route_fences)
                        };
                        p.with_expected_schema_version(expected_schema_version)
                    };
                    (prepared, spent_oid, snapshot_index)
                } else {
                    let rp = rep
                        .handle
                        .read_index_pg(until)
                        .map_err(refusal_to_pg_error)?;
                    let route_fences = self.route_fences.clone();
                    let expected_schema_version = self.expected_schema_version;
                    let base = Point {
                        index: rp.applied_index,
                        term: rp.applied_term,
                    };
                    let p = ReplicatedPrepared::pg_intent_control(base, op.clone());
                    let prepared = if route_fences.is_empty() {
                        p
                    } else {
                        p.with_route_fences(route_fences)
                    }
                    .with_expected_schema_version(expected_schema_version);
                    (prepared, 0, rp.applied_index)
                };
            self.pending_intent_prepared =
                Some((Box::new(base_prepared), spent_oid, snapshot_index));
        }

        let Some((cached, spent_oid, snapshot_index)) = self.pending_intent_prepared.as_ref()
        else {
            return Err(internal("missing cached PG intent proposal"));
        };
        let spent_oid = *spent_oid;
        let snapshot_index = *snapshot_index;
        let commit_ts = match &mut op {
            PgIntentOp::Stage {
                snapshot_index: slot,
                commit_ts,
                ..
            } => {
                *slot = snapshot_index;
                *commit_ts
            }
            _ => 0,
        };
        let proposal = cached.clone_with_pg_intent(op);
        match rep
            .handle
            .propose_pg_prepared_sync(proposal, spent_oid, until)
        {
            Ok(rp) => {
                self.pending_intent_prepared = None;
                Ok(StageIntentOutcome::Staged {
                    applied_index: rp.applied_index,
                    commit_ts,
                })
            }
            Err(refusal) => {
                if let Some(conflict) = decode_pg_intent_conflict(&refusal) {
                    // Retain `pending_intent_prepared` so caller can resolve conflict and retry.
                    Ok(StageIntentOutcome::Conflict(conflict))
                } else {
                    self.pending_intent_prepared = None;
                    Err(refusal_to_pg_error(refusal))
                }
            }
        }
    }

    /// Atomically applies `engine_sql` together with `RangeFenceOp::SetSchemaFence` on this
    /// replicated shard inside a single Raft entry (`AC-T1.14.5`, `safe-to-rerun`).
    ///
    /// Idempotent when `published.schema_version() >= target_version` or when the physical
    /// column/index is already in the desired state during retry or abort-revert. Retries
    /// transparently on transient `Serialization`/`Conflict` races with concurrent foreground
    /// writes until `until`.
    pub(crate) fn exec_replicated_ddl_with_schema_fence(
        &mut self,
        engine_sql: &str,
        fence: RangeFenceOp,
        target_version: u64,
        until: Instant,
    ) -> Result<(), PgError> {
        let Some(rep) = self.replica.clone() else {
            let rewritten = rewrite_create_index_sql(engine_sql);
            return self.change_schema(&rewritten);
        };
        if rep.published.schema_version() >= target_version {
            return Ok(());
        }
        let rewritten = rewrite_create_index_sql(engine_sql);
        let upper = rewritten.to_ascii_uppercase();
        let is_drop_col = upper.contains(" DROP COLUMN ");
        let is_add_col = upper.contains(" ADD COLUMN ");
        loop {
            if rep.published.schema_version() >= target_version {
                return Ok(());
            }
            if Instant::now() >= until {
                return Err(PgError::error(
                    SqlState::new("57014"),
                    "timed out applying online schema phase on shard",
                ));
            }
            let rp = rep
                .handle
                .read_index_pg(until)
                .map_err(refusal_to_pg_error)?;
            if rep.published.schema_version() >= target_version {
                return Ok(());
            }
            self.replicated_rp = Some(rp);
            self.sync_replicated_catalog();
            let fence_only = |base: Point| -> ReplicatedPrepared {
                match fence {
                    RangeFenceOp::SetSchemaFence {
                        schema_version,
                        lease_horizon_hlc,
                        prior_lease_horizon_hlc,
                    } => ReplicatedPrepared::set_schema_fence(
                        base,
                        schema_version,
                        lease_horizon_hlc,
                        prior_lease_horizon_hlc,
                    ),
                    _ => ReplicatedPrepared::set_range_fence(base, vec![fence.clone()]),
                }
            };
            let (prepared, spent_oid) = if is_add_col || is_drop_col {
                match self.prepare_replicated_alter_column(
                    &rewritten,
                    Point {
                        index: rp.applied_index,
                        term: rp.applied_term,
                    },
                    &fence,
                )? {
                    Some(p) => (p, 0),
                    None => (
                        fence_only(Point {
                            index: rp.applied_index,
                            term: rp.applied_term,
                        }),
                        0,
                    ),
                }
            } else {
                if let Err(err) = self.ensure_replicated_speculative() {
                    self.replicated_rp = None;
                    return Err(err);
                }
                if let Some(spec) = self.replicated_spec.as_mut() {
                    spec.changed_catalog = true;
                }
                let ddl_res = self.change_schema(&rewritten);
                match ddl_res {
                    Ok(()) => match self.finish_replicated_speculative() {
                        SpeculativeFinish::Prepared {
                            prepared,
                            spent_oid,
                        } => (
                            (*prepared).with_set_range_fences(vec![fence.clone()]),
                            spent_oid,
                        ),
                        SpeculativeFinish::ReadOnly => (
                            fence_only(Point {
                                index: rp.applied_index,
                                term: rp.applied_term,
                            }),
                            0,
                        ),
                        SpeculativeFinish::Failed { error, .. } => {
                            self.replicated_rp = None;
                            return Err(error);
                        }
                    },
                    Err(err) => {
                        let _ = self.abort_replicated_speculative();
                        self.replicated_rp = None;
                        return Err(err);
                    }
                }
            };
            self.replicated_rp = None;
            match rep
                .handle
                .propose_pg_prepared_sync(prepared, spent_oid, until)
            {
                Ok(_) => {
                    self.sync_replicated_catalog();
                    return Ok(());
                }
                Err(
                    amphora_api::Refusal::Serialization { .. }
                    | amphora_api::Refusal::Conflict { .. },
                ) => {
                    // Transient race with a concurrent foreground commit on this shard: retry cleanly.
                }
                Err(other) => return Err(refusal_to_pg_error(other)),
            }
        }
    }

    /// Rewrites a PostgreSQL table's `sqlite_schema` row via `PostgresDialect::format_rewritten_table_sql`
    /// so `ALTER TABLE ADD COLUMN` and `ALTER TABLE DROP COLUMN` preserve the table's exact
    /// `pg_class` OID and primary-key layout atomically inside one Raft entry (`AC-T1.14.5`).
    ///
    /// Returns `Ok(None)` when the column is already in the desired state (idempotent retry/revert).
    fn prepare_replicated_alter_column(
        &self,
        alter_sql: &str,
        base: Point,
        fence: &RangeFenceOp,
    ) -> Result<Option<ReplicatedPrepared>, PgError> {
        let mut parser = EngineParser::new(alter_sql.as_bytes());
        let cmd = parser
            .next_cmd()
            .map_err(|e| internal(&format!("failed parsing shard ALTER TABLE SQL: {e}")))?;
        let Some(engine_ast::Cmd::Stmt(engine_ast::Stmt::AlterTable(alter))) = cmd else {
            return Err(internal("expected ALTER TABLE statement for column phase"));
        };
        let table_name = alter.name.name.as_str().to_owned();
        let conn = self.conn()?;
        let orig_cookie = self.storage.as_ref().map_or(0, |s| s.schema_cookie());
        let Some(schema_rows) = self.catalog.rows(
            "SELECT rowid, type, name, tbl_name, rootpage, sql FROM sqlite_schema WHERE type = 'table' AND name = ?1",
            &[Value::build_text(table_name.clone())],
        ) else {
            return Err(PgError::error(
                SqlState::new("42P01"),
                format!("relation \"{table_name}\" does not exist"),
            ));
        };
        let Some(schema_row) = schema_rows.first() else {
            return Err(PgError::error(
                SqlState::new("42P01"),
                format!("relation \"{table_name}\" does not exist"),
            ));
        };
        let schema_rowid = match schema_row.first() {
            Some(Value::Numeric(amphora_engine::Numeric::Integer(i))) => *i,
            _ => return Err(internal("sqlite_schema rowid missing or non-integer")),
        };
        let Some(stored_name) = text_of(schema_row.get(2)) else {
            return Err(internal("sqlite_schema name missing"));
        };
        let Some(stored_tbl_name) = text_of(schema_row.get(3)) else {
            return Err(internal("sqlite_schema tbl_name missing"));
        };
        let rootpage = match schema_row.get(4) {
            Some(Value::Numeric(amphora_engine::Numeric::Integer(i))) => *i,
            _ => return Err(internal("sqlite_schema rootpage missing or non-integer")),
        };
        let Some(stored_sql) = text_of(schema_row.get(5)) else {
            return Err(internal("sqlite_schema sql missing"));
        };
        let def_sql = stored_sql
            .split_once("*/")
            .map_or(stored_sql.as_str(), |(_, rest)| rest);
        let mut def_parser = EngineParser::new(def_sql.as_bytes());
        let def_cmd = def_parser
            .next_cmd()
            .map_err(|e| internal(&format!("failed parsing stored CREATE TABLE SQL: {e}")))?;
        let Some(engine_ast::Cmd::Stmt(engine_ast::Stmt::CreateTable {
            tbl_name,
            temporary,
            if_not_exists,
            body:
                engine_ast::CreateTableBody::ColumnsAndConstraints {
                    mut columns,
                    constraints,
                    options,
                },
        })) = def_cmd
        else {
            return Err(internal("stored table definition is not CREATE TABLE"));
        };

        let mut ops: Vec<RedoOp> = Vec::new();
        match alter.body {
            engine_ast::AlterTableBody::AddColumn(col_def) => {
                let col_name = col_def.col_name.as_str();
                if columns
                    .iter()
                    .any(|c| c.col_name.as_str().eq_ignore_ascii_case(col_name))
                {
                    return Ok(None);
                }
                columns.push(col_def);
            }
            engine_ast::AlterTableBody::DropColumn(drop_col) => {
                let drop_name = drop_col.as_str();
                let Some(dropped_idx) = columns
                    .iter()
                    .position(|c| c.col_name.as_str().eq_ignore_ascii_case(drop_name))
                else {
                    return Ok(None);
                };
                columns.remove(dropped_idx);
                let root_u64 =
                    u64::try_from(rootpage).map_err(|_| internal("negative rootpage for table"))?;
                let mut proj_cols = Vec::with_capacity(columns.len());
                for c in &columns {
                    let quoted = format!("\"{}\"", c.col_name.as_str().replace('"', "\"\""));
                    proj_cols.push(quoted);
                }
                let q_tbl = format!("\"{}\"", stored_name.replace('"', "\"\""));
                let select_sql = format!("SELECT _rowid_, {} FROM {q_tbl}", proj_cols.join(", "));
                let rows = self.catalog.rows(&select_sql, &[]).unwrap_or_default();
                for row in rows {
                    let Some(Value::Numeric(amphora_engine::Numeric::Integer(rid))) = row.first()
                    else {
                        return Err(internal("non-integer _rowid_ during DROP COLUMN rewrite"));
                    };
                    let vals = row.get(1..).unwrap_or_default();
                    let rec = ImmutableRecord::from_values(vals, vals.len()).map_err(engine)?;
                    ops.push(RedoOp::Put {
                        tree: root_u64,
                        key: rowid_key(*rid).to_vec(),
                        value: rec.get_payload().to_vec(),
                    });
                }
            }
            _ => {
                return Err(internal(
                    "unsupported ALTER TABLE body in prepare_replicated_alter_column",
                ));
            }
        }

        let new_stmt = engine_ast::Stmt::CreateTable {
            tbl_name,
            temporary,
            if_not_exists,
            body: engine_ast::CreateTableBody::ColumnsAndConstraints {
                columns,
                constraints,
                options,
            },
        };
        let new_stored_sql = conn
            .dialect()
            .format_rewritten_table_sql(&stored_sql, &new_stmt)
            .map_err(engine)?;
        let schema_vals = [
            Value::build_text("table".to_owned()),
            Value::build_text(stored_name),
            Value::build_text(stored_tbl_name),
            Value::from_i64(rootpage),
            Value::build_text(new_stored_sql),
        ];
        let schema_rec =
            ImmutableRecord::from_values(&schema_vals, schema_vals.len()).map_err(engine)?;
        ops.push(RedoOp::Put {
            tree: 1,
            key: rowid_key(schema_rowid).to_vec(),
            value: schema_rec.get_payload().to_vec(),
        });

        Ok(Some(ReplicatedPrepared::schema_ops_with_fence(
            base,
            orig_cookie,
            ops,
            vec![fence.clone()],
        )))
    }

    /// Aborts any active speculative capture and returns `Some(spent_pg_next_oid)` iff this
    /// aborted transaction consumed a PostgreSQL OID above both its starting OID and the
    /// storage's committed `pg_next_oid` floor.
    fn abort_replicated_speculative(&mut self) -> Option<u32> {
        self.pending_intent_prepared = None;
        let spec = self.replicated_spec.take()?;
        let initial_pg_next_oid = spec.initial_pg_next_oid;
        self.drop_replicated_spec(spec);
        let conn = self.conn.as_ref()?;
        let spent = match conn.abort_speculative() {
            Ok(spent) => spent,
            Err(error) => {
                tracing::warn!(target: "amphora.postgres.execute", event = "abort_speculative_failed", %error);
                conn.dialect().current_next_oid()
            }
        };
        let committed = self
            .storage
            .as_ref()
            .map_or(0, |s| s.header_metadata().pg_next_oid);
        if spent > initial_pg_next_oid && spent > committed {
            Some(spent)
        } else {
            None
        }
    }

    /// Runs `BEGIN`, `COMMIT`, or `ROLLBACK` directly on the session's engine connection with
    /// zero SQL parses and zero per-connection cached statement memory.
    pub(super) fn run_txn_control(&self, op: TxnOp) -> Result<(), LimboError> {
        if self.replica.is_some() {
            return Err(LimboError::InternalError(
                "local engine transaction control is forbidden in replicated PostgreSQL mode"
                    .to_owned(),
            ));
        }
        let conn = self.conn.as_ref().ok_or_else(|| {
            LimboError::InternalError(
                "connection was retired after commit worker failure".to_owned(),
            )
        })?;
        run_txn_control_once(conn, op)
    }

    /// What analysis asks of the session; `now` is its transaction's start.
    pub(super) fn analysis(&self, now: Option<i64>) -> amphora_pg_analysis::Session<'_> {
        amphora_pg_analysis::Session {
            path: &self.path,
            relations: &self.catalog,
            time_zone: &self.time_zone,
            now,
        }
    }

    /// `start_xact_command` (postgres.c:2788): an extended message's transaction, begun by the first since
    /// the last Sync, and an implicit block from the first after an Execute.
    pub(super) fn start_command(&mut self) -> Result<(), PgError> {
        match self.block {
            Block::None => {
                self.block = Block::Started;
                self.pipelining = false;
                self.queried = false;
                self.began = (self.clock)();
            }
            Block::Started if self.pipelining => {
                if self.replica.is_none() {
                    self.ensure_transaction()?;
                }
                self.block = Block::Implicit;
            }
            Block::Started | Block::Implicit | Block::Explicit | Block::Failed => {}
        }
        Ok(())
    }

    /// The engine's transaction of the messages since the last Sync, begun before the first of them
    /// that changes anything: what they change is kept at Sync or not at all.
    pub(super) fn ensure_transaction(&mut self) -> Result<(), PgError> {
        if self.replica.is_some() {
            if matches!(
                self.block,
                Block::Started | Block::Implicit | Block::Explicit
            ) && self.replicated_spec.is_none()
            {
                self.ensure_replicated_speculative()?;
            }
            return Ok(());
        }
        let conn = self.conn()?;
        if matches!(self.block, Block::Started | Block::Implicit) && conn.get_auto_commit() {
            self.run_txn_control(TxnOp::Begin).map_err(engine)?;
        }
        Ok(())
    }

    /// `GetTransactionSnapshot` (src/backend/utils/time/snapmgr.c): the statement's, under READ COMMITTED.
    /// In replicated mode under `REPEATABLE READ` / `SERIALIZABLE`, pins `ActiveTx::Speculative`
    /// on the transaction's first statement so every subsequent read/write shares one exact snapshot
    /// and populates `SpeculativeReadSet` for Raft OCC / SSI validation; under `READ COMMITTED` a
    /// transaction that has written reads a new one over its writes ([`Self::renew_capture`]).
    pub(super) fn take_snapshot(&mut self) -> Result<(), PgError> {
        self.queried = true;
        if self.replica.is_some() {
            if self.level.statement_snapshots() {
                return self.renew_capture();
            }
            if self.block != Block::None {
                self.ensure_replicated_speculative()?;
            }
            return Ok(());
        }
        let conn = self.conn()?;
        if conn.get_auto_commit() {
            // Outside an open engine transaction, `Switch::renew` has no `shared_txn` to renew;
            // schema movement is picked up lock-free by `schema_generation_now()`.
            return Ok(());
        }
        conn.renew_snapshot().map_err(engine)
    }

    fn at_level(mut self, level: Level) -> Self {
        self.set_level(level);
        self
    }

    /// The level of the transactions begun from now on.
    fn set_level(&mut self, level: Level) {
        self.level = level;
        if let Some(conn) = &self.conn {
            conn.set_isolation(level);
        }
    }

    pub(super) fn statement(
        &mut self,
        sql: &str,
        tree: &Tree,
        id: NodeId,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        let Node::RawStmt {
            stmt: Some(stmt), ..
        } = tree
            .get(id)
            .map_err(|_| internal("a parse tree node is missing"))?
        else {
            return Err(internal("an empty statement").into());
        };
        if let Node::TransactionStmt {
            kind,
            options,
            chain,
            savepoint_name: None,
            gid: None,
            ..
        } = tree
            .get(*stmt)
            .map_err(|_| internal("a parse tree node is missing"))?
        {
            if *chain {
                return Err(unsupported("this transaction command").into());
            }
            let modes = transaction_modes(tree, options)?;
            return self.transaction(*kind, &modes, out);
        }
        if self.block == Block::Failed {
            return Err(aborted().into());
        }
        // Callers (`run_query_body` and `portal::analyzed`) validate `refuse_reserved_amphora_names`
        // BEFORE `rewrite_catalog_stmt` injects the reserved `__amphora_pg_database` CTE.
        let top = tree
            .get(*stmt)
            .map_err(|_| internal("a parse tree node is missing"))?;
        match top {
            Node::VariableShowStmt { name: Some(name) } => {
                return Ok(self.show(name, out)?);
            }
            Node::VariableSetStmt {
                kind,
                name: Some(name),
                args,
                is_local,
                ..
            } if Settings::has(name) => {
                return Ok(self.set(tree, *kind, name, args, *is_local, out)?);
            }
            Node::VariableSetStmt {
                kind: 3,
                name: Some(name),
                args,
                ..
            } if name == "TRANSACTION" => {
                let modes = transaction_modes(tree, args)?;
                return Ok(self.set_transaction(modes, out)?);
            }
            _ => {}
        }
        if let Node::CreatedbStmt { dbname, options } = top {
            if !matches!(self.block, Block::None | Block::Started) {
                return Err(PgError::error(
                    ACTIVE_SQL_TRANSACTION,
                    "CREATE DATABASE cannot run inside a transaction block",
                )
                .into());
            }
            self.writable("CREATE DATABASE")?;
            let catalog = self.catalog_snapshot();
            let owner = parse_createdb_options(tree, options, &self.role, &catalog)?;
            let Some(databases) = self.databases.clone() else {
                return Err(PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    "CREATE DATABASE requires a running database host",
                )
                .into());
            };
            let waiter = databases.start_create_database(dbname.clone(), owner)?;
            return Err(Stop::DatabaseOp(waiter));
        }
        if let Node::DropdbStmt {
            dbname,
            missing_ok,
            options,
        } = top
        {
            if !matches!(self.block, Block::None | Block::Started) {
                return Err(PgError::error(
                    ACTIVE_SQL_TRANSACTION,
                    "DROP DATABASE cannot run inside a transaction block",
                )
                .into());
            }
            self.writable("DROP DATABASE")?;
            let force = parse_dropdb_options(tree, options)?;
            let Some(databases) = self.databases.clone() else {
                return Err(PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    "DROP DATABASE requires a running database host",
                )
                .into());
            };
            let waiter = databases.start_drop_database(
                dbname.clone(),
                self.session_database_name().to_owned(),
                *missing_ok,
                force,
            )?;
            return Err(Stop::DatabaseOp(waiter));
        }
        if let Node::VacuumStmt {
            is_vacuumcmd: true, ..
        } = top
            && !matches!(self.block, Block::None | Block::Started)
        {
            // PreventInTransactionBlock (REL_19_0 src/backend/access/transam/xact.c:3745).
            return Err(PgError::error(
                SqlState::new("25001"),
                "VACUUM cannot run inside a transaction block",
            )
            .into());
        }
        if let Node::CopyStmt { is_from, .. } = top {
            if *is_from {
                self.writable("COPY FROM")?;
            }
            if self.block != Block::None {
                self.take_snapshot()?;
            } else if self.has_async_commit() {
                // Run single-statement COPY inside `Block::Started` so its final commit runs off
                // the event loop (or through Raft quorum) at the end of the Query after `CopyIn`
                // (and its `Statement`) drops.
                self.began = (self.clock)();
                self.queried = false;
                self.block = Block::Started;
            }
            return Err(Stop::copy(self.copy_begin(sql, tree, id, out)?));
        }
        if self.block != Block::None || self.in_active_txn() {
            self.take_snapshot()?;
        }
        let now = if self.block == Block::None {
            (self.clock)()
        } else {
            self.began
        };
        let lowered = {
            let utility = {
                let session = self.analysis(Some(now));
                utility(tree, id, &session).map_err(|e| refusal(e, sql))?
            };
            if let Some(utility) = utility {
                // ClassifyUtilityCommandAsReadOnly (REL_19_0 src/backend/tcop/utility.c): VACUUM
                // and ANALYZE change nothing pg_dump would see.
                if !matches!(utility.tag, "VACUUM" | "ANALYZE") {
                    self.writable(utility.tag)?;
                }
                if !utility.sql.is_empty() {
                    self.ensure_transaction()?;
                }
                return self.run_utility(&utility, out);
            }
            let session = self.analysis(Some(now));
            let query = analyze(tree, id, &session, &[]).map_err(|e| refusal(e, sql))?;
            self.may_run(&query)?;
            if !query.params.is_empty() {
                return Err(
                    PgError::error(SqlState::new("42P02"), "there is no parameter $1").into(),
                );
            }
            let now_range_epoch = self.current_range_epoch();
            if now_range_epoch != 0 {
                let range_plan = StatementKeyExtractor::extract(&query, &self.catalog);
                self.enforce_live_route(&range_plan, &[], &[], now_range_epoch)?;
            }
            let lowered = match self.lower_direct(&query, &session, &[], true) {
                Ok(lowered) => lowered,
                // Raised as the statement runs, behind its RowDescription.
                Err(error) if error.runs && query.command == Command::Select => {
                    let columns = fields(&query).map_err(|e| refusal(e, sql))?;
                    self.write_row_description(out, &columns, &FormatSpec::default())?;
                    return Err(refusal(error, sql).into());
                }
                Err(error) => return Err(refusal(error, sql).into()),
            };
            (query.command, lowered)
        };
        let (command, lowered) = lowered;
        self.run(command, lowered, out)
    }

    /// The tables a TRUNCATE empties or a DROP TABLE drops, as the engine names them: none for
    /// another utility.
    fn tables_of(&self, utility: &Utility) -> Result<Vec<String>, PgError> {
        match &utility.effect {
            Effect::Emptied(oids) => oids
                .iter()
                .map(|oid| {
                    self.catalog
                        .name(*oid)
                        .map(|(_, name)| name)
                        .ok_or_else(|| {
                            PgError::error(
                                SqlState::new("42P01"),
                                format!("relation with OID {oid} does not exist"),
                            )
                        })
                })
                .collect(),
            Effect::None if utility.tag == "DROP TABLE" => utility
                .sql
                .iter()
                .map(|sql| {
                    sql.strip_prefix("DROP TABLE ")
                        .and_then(unquoted)
                        .ok_or_else(|| {
                            PgError::error(
                                SqlState::INTERNAL_ERROR,
                                format!("a DROP TABLE names no table: {sql}"),
                            )
                        })
                })
                .collect(),
            Effect::None | Effect::Created(_) | Effect::Keyed(_) => Ok(Vec::new()),
        }
    }

    /// `heap_truncate_check_FKs` (src/backend/catalog/heap.c) for a TRUNCATE, and
    /// `reportDependentObjects` (src/backend/catalog/dependency.c) for a DROP TABLE: a key of a
    /// table outside `tables` that references one of them refuses the statement (0A000, 2BP01).
    /// A key of a table of the list, one referencing its own table included, goes with its rows.
    fn refuse_outside_keys(&self, utility: &Utility, tables: &[String]) -> Result<(), PgError> {
        let conn = self.conn()?;
        conn.maybe_update_schema();
        let schema = conn.current_schema();
        let listed = |name: &str| tables.iter().find(|table| table.eq_ignore_ascii_case(name));
        for table in schema.tables.values() {
            let Some(child) = table.btree() else {
                continue;
            };
            if listed(&child.name).is_some() {
                continue;
            }
            let Some(parent) = child
                .foreign_keys
                .iter()
                .find_map(|key| listed(&key.parent_table))
            else {
                continue;
            };
            let child = &child.name;
            return Err(match utility.effect {
                Effect::Emptied(_) => PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    "cannot truncate a table referenced in a foreign key constraint",
                )
                .with_detail(format!("Table \"{child}\" references \"{parent}\"."))
                .with_hint(format!(
                    "Truncate table \"{child}\" at the same time, or use TRUNCATE ... CASCADE."
                )),
                Effect::None | Effect::Created(_) | Effect::Keyed(_) => PgError::error(
                    SqlState::new("2BP01"),
                    format!("cannot drop table {parent} because other objects depend on it"),
                )
                .with_detail(format!(
                    "a foreign key of table {child} depends on table {parent}"
                ))
                .with_hint("Use DROP ... CASCADE to drop the dependent objects too."),
            });
        }
        Ok(())
    }

    /// Runs a utility statement's parts, all or none, and its notices and tag.
    fn run_utility(&mut self, utility: &Utility, out: &mut Vec<u8>) -> Result<(), Stop> {
        for notice in &utility.notices {
            wire::notice_response(out, "NOTICE", notice.sqlstate, &notice.message)?;
        }
        // Outside a block, multi-part utilities (and single-part DDL when committing off-thread or
        // through Raft quorum) wrap their work in one transaction.
        let own = self.block == Block::None
            && (utility.sql.len() > 1 || (self.has_async_commit() && !utility.sql.is_empty()));
        let tables = self.tables_of(utility)?;
        // Checked before BEGIN: `maybe_update_schema` takes up other sessions' DDL only outside
        // a transaction, and a refusal then opens none to roll back.
        let mut ran = if tables.is_empty() {
            Ok(())
        } else {
            self.refuse_outside_keys(utility, &tables)
        };
        if own && ran.is_ok() {
            if self.replica.is_some() {
                self.ensure_replicated_speculative()?;
            } else {
                self.run_txn_control(TxnOp::Begin).map_err(engine)?;
            }
        }
        // Every key referencing a table of the list is then the list's own, so the rows go as 19's
        // TRUNCATE and DROP TABLE take them: no key of theirs is checked or acted on
        // (`ExecuteTruncate` fires no RI trigger), whatever the list's order or its keys' graph.
        let keys = self.conn()?.foreign_keys_enabled();
        let unkeyed = ran.is_ok() && !tables.is_empty();
        if unkeyed {
            self.conn()?.set_foreign_keys_enabled(false);
        }
        if let Some(spec) = self.replicated_spec.as_mut() {
            spec.changed_catalog = true;
        }
        if ran.is_ok() {
            for sql in &utility.sql {
                let sql = rewrite_create_index_sql(sql);
                ran = self.change_schema(&sql);
                if ran.is_err() {
                    break;
                }
            }
        }
        if unkeyed {
            self.conn()?.set_foreign_keys_enabled(keys);
        }
        let keyed_index = match &utility.effect {
            Effect::Keyed(index) => Some(index.clone()),
            Effect::None | Effect::Created(_) | Effect::Emptied(_) => None,
        };
        if own && ran.is_ok() {
            if self.has_async_commit() && self.in_active_txn() {
                return Err(Stop::Commit {
                    tag: utility.tag.to_owned(),
                    keyed_index,
                });
            }
            if self.replica.is_none() {
                ran = self.run_txn_control(TxnOp::Commit).map_err(engine);
            }
        }
        if let Err(error) = ran {
            if own
                && self.replica.is_none()
                && let Some(conn) = &self.conn
                && !conn.get_auto_commit()
            {
                // A refused ROLLBACK has nothing more to undo: the engine's own refusal is logged.
                if let Err(error) = self.run_txn_control(TxnOp::Rollback) {
                    tracing::warn!(target: "amphora.postgres.execute", event = "rollback_failed", %error);
                }
            }
            return Err(map_utility_error(error, keyed_index.as_deref()).into());
        }
        if self.block != Block::None {
            match &utility.effect {
                Effect::Created(table) => {
                    let public = self.catalog.namespace("public");
                    if let Some(oid) = public.and_then(|ns| self.catalog.relation(ns, table)) {
                        self.fresh.insert(oid);
                    }
                }
                Effect::Emptied(oids) => self.fresh.extend(oids),
                Effect::None | Effect::Keyed(_) => {}
            }
        }
        Ok(complete(out, utility.tag)?)
    }

    /// Whether the open transaction made or emptied the table (copyfrom.c's check for COPY FREEZE).
    pub(super) fn made_or_emptied(&self, relation: u32) -> bool {
        self.fresh.contains(&relation)
    }

    /// `ThereAreNoReadyPortals` (src/backend/utils/mmgr/portalmem.c): whether one bound, or stopped partway, waits.
    pub(super) fn holds_a_ready_portal(&self) -> bool {
        self.portals.values().any(Portal::is_ready)
    }

    /// A statement of the engine's for a COPY's rows.
    pub(super) fn prepare(&self, sql: &str) -> Result<Statement, PgError> {
        self.conn()?.prepare(sql).map_err(engine)
    }

    /// Commits the transaction a COPY began for itself.
    pub(super) fn conn_commit(&mut self) -> Result<(), PgError> {
        let result = self.run_txn_control(TxnOp::Commit).map_err(engine);
        if result.is_err() {
            self.abandon();
        }
        result
    }

    /// Runs a statement that changes the catalog, whose transaction is validated in full from here on
    /// whatever its level (19 takes a lock that keeps the other sessions out of the table): an index it
    /// builds beside a commit that adds rows to the table would lack them, and is refused `40001`.
    fn change_schema(&self, sql: &str) -> Result<(), PgError> {
        // A transaction the statement begins, and one already open.
        let conn = self.conn()?;
        conn.validate_fully();
        let result = conn.execute(sql).map_err(engine);
        conn.clear_pending_validate_fully();
        result
    }

    /// Runs a lowered statement and writes its answer.
    fn run(
        &mut self,
        command: Command,
        lowered: LoweredStmt,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        match command {
            Command::Select if lowered.lock.is_some() => self.lock_rows(&lowered, out)?,
            Command::Select => {
                let lowered = &lowered;
                let mut statement = self.prepared(lowered).map_err(engine)?;
                let text = FormatSpec::default();
                self.write_row_description(out, &lowered.fields, &text)?;
                let (rows, refused) = self.collect_select(&mut statement);
                for row in &rows {
                    self.data_row(&lowered.fields, &text, row, out)?;
                }
                if let Some(error) = refused {
                    return Err(engine(error).into());
                }
                wire::complete_count(
                    out,
                    b"SELECT ",
                    i64::try_from(rows.len()).unwrap_or(i64::MAX),
                )?;
            }
            Command::Update | Command::Insert | Command::Delete => {
                if self.replica.is_some() {
                    if self.block == Block::None {
                        self.began = (self.clock)();
                        self.queried = false;
                        self.block = Block::Started;
                    }
                    self.ensure_replicated_speculative()?;
                } else {
                    let conn = self.conn()?;
                    if self.block == Block::None
                        && self.committer.is_some()
                        && conn.get_auto_commit()
                    {
                        self.run_txn_control(TxnOp::Begin).map_err(engine)?;
                    }
                }
                let running = self.begin_change(command, lowered, None, None)?;
                self.change(running, out)?;
            }
        }
        Ok(())
    }

    /// Runs a SELECT that locks its rows (`ExecLockRows`, REL_19_0
    /// src/backend/executor/nodeLockRows.c) and writes its answer: each row it reads, in its order,
    /// is taken by its [`RowLockStmt`] and given as the version that locked, until its LIMIT. A row
    /// another open transaction holds is waited for under the clause's wait policy (the statement
    /// runs again from its start once that transaction ends: what it took before is the block's
    /// still), refused `55P03` under NOWAIT, or passed by under SKIP LOCKED. Out of a block the
    /// statement's transaction is its own, ended without its writes: the locks were all it took.
    fn lock_rows(&mut self, lowered: &LoweredStmt, out: &mut Vec<u8>) -> Result<(), Stop> {
        let lock = lowered
            .lock
            .as_deref()
            .ok_or_else(|| internal("a SELECT that locks has no lock"))?;
        if self.replica.is_some() {
            if self.replicated_spec.is_none() {
                self.ensure_replicated_speculative()?;
            }
        } else {
            let conn = self.conn()?;
            if conn.get_auto_commit() {
                self.run_txn_control(TxnOp::Begin).map_err(engine)?;
            }
        }
        let LockedRows { rows, held } = self.locked(lowered, lock)?;
        let res = (|| -> Result<i64, Stop> {
            if self.block == Block::None {
                // Its snapshot ends with the statement's own transaction: the next BEGIN names modes
                // as before any query.
                self.queried = false;
                if self.replica.is_some() {
                    let _ = self.abort_replicated_speculative();
                } else {
                    self.run_txn_control(TxnOp::Rollback).map_err(engine)?;
                }
            }
            let text = FormatSpec::default();
            self.write_row_description(out, &lowered.fields, &text)?;
            for row in &rows {
                self.data_row(&lowered.fields, &text, row, out)?;
            }
            Ok(i64::try_from(rows.len()).unwrap_or(i64::MAX))
        })();
        drop(rows);
        self.refund(held);
        let count = res?;
        self.release_idle_lease();
        Ok(wire::complete_count(out, b"SELECT ", count)?)
    }

    /// The rows a SELECT that locks them took, each as its [`RowLockStmt`] gave it. Steps the
    /// candidate query one row at a time so `LIMIT` stops scanning immediately and charges every
    /// buffered row against the session's `Use::Sessions` memory budget.
    fn locked(&self, lowered: &LoweredStmt, lock: &RowLockStmt) -> Result<LockedRows, Stop> {
        let limit = lock
            .limit
            .map(|limit| usize::try_from(limit).unwrap_or(usize::MAX));
        if limit == Some(0) {
            return Ok(LockedRows {
                rows: Vec::new(),
                held: HeldBytes::ZERO,
            });
        }
        loop {
            let mut statement = self.prepared(lowered).map_err(engine)?;
            // Declared before `rows` so an early return frees the rows before refunding their
            // charge (`CLAUDE.md §2`).
            let mut held = ScopedLease::empty();
            let mut rows = Vec::new();
            let mut buffered = 0usize;
            let mut charged = 0usize;
            let mut renew = false;
            loop {
                if limit.is_some_and(|limit| rows.len() >= limit) {
                    break;
                }
                let Some(rowid) = next_locked_rowid(&mut statement).map_err(engine)? else {
                    break;
                };
                match self.lock_row(lock, rowid)? {
                    Took::Row(row) => {
                        let row_bytes = std::mem::size_of::<Vec<Value>>()
                            .saturating_add(stored_row_bytes(&row));
                        self.reserve_scoped_session_bytes(
                            &mut held,
                            &mut buffered,
                            &mut charged,
                            row_bytes,
                        )?;
                        rows.push(row);
                    }
                    Took::Passed => {}
                    Took::Held(holder) => match lock.wait {
                        LockWait::Block => {
                            return Err(Stop::Wait {
                                holder,
                                running: None,
                                undone: None,
                            });
                        }
                        LockWait::Error => return Err(not_locked(&lock.relation).into()),
                        LockWait::Skip => {}
                    },
                    Took::Renew => {
                        renew = true;
                        break;
                    }
                }
            }
            drop(statement);
            if renew {
                drop(rows);
                drop(held);
                self.conn()?.renew_snapshot().map_err(engine)?;
                continue;
            }
            return Ok(LockedRows {
                rows,
                held: held.into_held(),
            });
        }
    }

    /// Takes the row `rowid` by `lock`'s UPDATE of it, in a statement of its own undone when the row
    /// is held, judged again on a later commit's version under READ COMMITTED as a change's is
    /// ([`Self::change`]).
    fn lock_row(&self, lock: &RowLockStmt, rowid: i64) -> Result<Took, PgError> {
        let conn = self.conn()?;
        conn.open_statement().map_err(engine)?;
        let mut statement = match self.lock_statement(lock, rowid) {
            Ok(statement) => statement,
            Err(error) => {
                conn.close_statement(true).map_err(engine)?;
                return Err(engine(error));
            }
        };
        let (row, error) = self.take_row(&mut statement);
        drop(statement);
        match error {
            None => {
                conn.close_statement(false).map_err(engine)?;
                Ok(row.map_or(Took::Passed, Took::Row))
            }
            Some(error) => {
                conn.close_statement(true).map_err(engine)?;
                match error {
                    LimboError::RowTaken(Some(holder)) => Ok(Took::Held(holder)),
                    LimboError::RowTaken(None) if policy(self.level).needs_epq() => Ok(Took::Renew),
                    error => Err(engine(error)),
                }
            }
        }
    }

    fn lock_statement(&self, lock: &RowLockStmt, rowid: i64) -> Result<Statement, LimboError> {
        let conn = self.conn.as_ref().ok_or_else(|| {
            LimboError::InternalError(
                "connection was retired after commit worker failure".to_owned(),
            )
        })?;
        let mut statement = lock.source.prepare(conn)?;
        let at = |n: usize| {
            n.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
                LimboError::InternalError("a statement has too many parameters".to_owned())
            })
        };
        for (n, (type_oid, value)) in lock.binds.iter().enumerate() {
            let value = match value {
                None => Value::Null,
                Some(value) => to_engine(*type_oid, value)?,
            };
            statement.bind_at(at(n)?, value)?;
        }
        statement.bind_at(at(lock.binds.len())?, Value::from_i64(rowid))?;
        Ok(statement)
    }

    /// Steps a row's lock to its end: the row it gave, and what refused it, a row another open
    /// transaction holds being `RowTaken` of that one.
    fn take_row(&self, statement: &mut Statement) -> (Option<Vec<Value>>, Option<LimboError>) {
        let mut taken = None;
        loop {
            let refused = match statement.step() {
                Ok(StepResult::Done) => return (taken, None),
                Ok(StepResult::Row) => match statement.row() {
                    Some(row) => {
                        taken = Some(row.get_values().cloned().collect());
                        continue;
                    }
                    None => LimboError::InternalError("a row is missing".to_owned()),
                },
                Ok(StepResult::Yield | StepResult::IO | StepResult::Sleep { .. }) => {
                    match self.conn.as_ref().and_then(|conn| conn.take_row_wait()) {
                        Some(holder) => LimboError::RowTaken(Some(holder)),
                        None => match statement.get_pager().io.step() {
                            Ok(()) => continue,
                            Err(error) => error,
                        },
                    }
                }
                Ok(StepResult::Interrupt) => LimboError::Interrupt,
                Ok(StepResult::Busy) => LimboError::Busy,
                Err(error) => error,
            };
            return (taken, Some(refused));
        }
    }

    /// A statement that changes rows, ready to run: in a block, undone alone when it has to be.
    /// It runs `home`'s kept program where that serves it, and gives its program back to `home`
    /// once it ran to its end.
    pub(super) fn begin_change(
        &self,
        command: Command,
        lowered: LoweredStmt,
        home: Option<PreparedId>,
        catalog_epoch: Option<u64>,
    ) -> Result<Box<Running>, PgError> {
        self.begin_change_source(command, ChangeSource::Lowered(lowered), home, catalog_epoch)
    }

    /// A pre-bound `WireTemplate` DML statement, ready to run through [`Self::change`].
    pub(super) fn begin_template_change(
        &self,
        command: Command,
        source: StmtSource,
        values: Vec<Value>,
        home: PreparedId,
        catalog_epoch: Option<u64>,
    ) -> Result<Box<Running>, PgError> {
        self.begin_change_source(
            command,
            ChangeSource::Template { source, values },
            Some(home),
            catalog_epoch,
        )
    }

    /// Wraps an already-active `Statement` that paused mid-execution (`Ran::Waits`) inside a
    /// `Running` handle so `Session::resume` finishes it seamlessly.
    pub(super) fn suspended_template_change(
        statement: Box<Statement>,
        command: Command,
        source: StmtSource,
        values: Vec<Value>,
        in_block: bool,
        keep: Keep,
    ) -> Box<Running> {
        Box::new(Running {
            statement,
            command,
            source: ChangeSource::Template { source, values },
            in_block,
            keep: Some(keep),
        })
    }

    /// A pre-decoded single-row fused `INSERT`, ready to run through [`Self::change`].
    pub(super) fn begin_fused_change(
        &self,
        plan: Arc<FusedInsertPlan>,
        values: Vec<Value>,
    ) -> Result<Box<Running>, PgError> {
        self.begin_change_source(
            Command::Insert,
            ChangeSource::Fused { plan, values },
            None,
            None,
        )
    }

    fn begin_change_source(
        &self,
        command: Command,
        source: ChangeSource,
        home: Option<PreparedId>,
        catalog_epoch: Option<u64>,
    ) -> Result<Box<Running>, PgError> {
        let conn = self.conn()?;
        let in_block = self.in_active_txn();
        if in_block {
            conn.open_statement().map_err(engine)?;
        }
        let prepared = match (&source, home) {
            (ChangeSource::Lowered(lowered), Some(home)) => self
                .compiled(home, lowered, catalog_epoch)
                .map(|(statement, keep)| (statement, Some(keep))),
            (ChangeSource::Lowered(lowered), None) => self
                .prepared(lowered)
                .map(|statement| (Box::new(statement), None))
                .map_err(engine),
            (ChangeSource::Template { source, values }, Some(home)) => self
                .compiled_template_values(home, source, values, catalog_epoch)
                .map(|(statement, keep)| (statement, Some(keep))),
            (ChangeSource::Template { source, values }, None) => self
                .prepared_values(source, values)
                .map(|statement| (Box::new(statement), None))
                .map_err(engine),
            (ChangeSource::Fused { plan, values }, _) => self
                .prepared_values(&plan.insert_source, values)
                .map(|statement| (Box::new(statement), None))
                .map_err(engine),
        };
        match prepared {
            Ok((statement, keep)) => Ok(Box::new(Running {
                statement,
                command,
                source,
                in_block,
                keep,
            })),
            Err(error) => {
                if in_block {
                    conn.close_statement(true).map_err(engine)?;
                }
                Err(error)
            }
        }
    }

    fn prepared_values(
        &self,
        source: &StmtSource,
        values: &[Value],
    ) -> Result<Statement, LimboError> {
        let conn = self.conn.as_ref().ok_or_else(|| {
            LimboError::InternalError(
                "connection was retired after commit worker failure".to_owned(),
            )
        })?;
        let mut statement = source.prepare(conn)?;
        for (at, value) in values.iter().enumerate() {
            let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
                LimboError::InternalError("a statement has too many parameters".to_owned())
            })?;
            statement.bind_at(index, value.clone())?;
        }
        Ok(statement)
    }

    /// Runs a statement that changes rows to its end, and completes it. An UPDATE stops at a row that
    /// another session's open transaction changed, what it changed before kept, and goes on from there
    /// once that transaction has ended: with the row as it was before, or with the version that
    /// transaction committed, which is judged by the WHERE again (19's EvalPlanQual, in
    /// `Insn::LockRow`). A unique key taken so is an INSERT's whole row: undone and run again on a later
    /// snapshot under READ COMMITTED. Each turn of the loop follows a commit another session made
    /// since the last, so it ends with them.
    pub(super) fn change(&self, mut running: Box<Running>, out: &mut Vec<u8>) -> Result<(), Stop> {
        let conn = self.conn()?;
        loop {
            let error = match self.try_stage_replicated_escrow_change(&running) {
                Ok(Some(changed)) => Ok(Ran::Done(changed)),
                Ok(None) => self.step(&mut running.statement),
                Err(err) => Err(err),
            };
            let error = match error {
                Ok(Ran::Done(changed)) => {
                    if running.in_block {
                        conn.close_statement(false).map_err(engine)?;
                    }
                    let command = running.command;
                    let Running {
                        statement,
                        source,
                        keep,
                        ..
                    } = *running;
                    match (keep, source) {
                        (Some(keep), ChangeSource::Lowered(lowered)) => {
                            keep.give_back(&self.prepared, statement, &lowered.source);
                        }
                        (Some(keep), ChangeSource::Template { .. }) => {
                            keep.give_back_template(&self.prepared, statement);
                        }
                        _ => {}
                    }
                    if self.block == Block::None
                        && self.committer.is_some()
                        && !conn.get_auto_commit()
                    {
                        let tag = match command {
                            Command::Insert => format!("INSERT 0 {changed}"),
                            Command::Delete => format!("DELETE {changed}"),
                            Command::Select | Command::Update => format!("UPDATE {changed}"),
                        };
                        return Err(Stop::Commit {
                            tag,
                            keyed_index: None,
                        });
                    }
                    let prefix: &[u8] = match command {
                        Command::Insert => b"INSERT 0 ",
                        Command::Delete => b"DELETE ",
                        Command::Select | Command::Update => b"UPDATE ",
                    };
                    return Ok(wire::complete_count(out, prefix, changed)?);
                }
                Ok(Ran::Waits(holder)) => {
                    return Err(Stop::Wait {
                        holder,
                        running: Some(running),
                        undone: None,
                    });
                }
                Err(error) => error,
            };
            let undone = self.undo(*running)?;
            match error {
                LimboError::RowTaken(Some(holder)) => {
                    return Err(Stop::Wait {
                        holder,
                        running: None,
                        undone: Some(Box::new(undone)),
                    });
                }
                LimboError::RowTaken(None) if policy(self.level).needs_epq() => {
                    let Undone {
                        command,
                        source,
                        home,
                        catalog_epoch,
                    } = undone;
                    conn.renew_snapshot().map_err(engine)?;
                    running = self.begin_change_source(command, source, home, catalog_epoch)?;
                }
                error => return Err(engine(error).into()),
            }
        }
    }

    /// Ends a statement partway, what it changed undone, and lets go of its program: what it ran
    /// from, and the prepared statement its run is to keep its program in, if any.
    fn undo(&self, running: Running) -> Result<Undone, PgError> {
        let Running {
            statement,
            command,
            source,
            in_block,
            keep,
        } = running;
        drop(statement);
        if in_block {
            self.conn()?.close_statement(true).map_err(engine)?;
        }
        let (home, catalog_epoch) = match keep {
            Some(keep) => {
                let epoch = keep.catalog_epoch();
                (Some(keep.into_home()), epoch)
            }
            None => (None, None),
        };
        Ok(Undone {
            command,
            source,
            home,
            catalog_epoch,
        })
    }

    pub(super) fn step(&self, statement: &mut Statement) -> Result<Ran, LimboError> {
        loop {
            match statement.step()? {
                StepResult::Done => return Ok(Ran::Done(statement.n_change())),
                StepResult::Row => {}
                StepResult::Yield | StepResult::IO | StepResult::Sleep { .. } => {
                    if let Some(holder) = self.conn.as_ref().and_then(|conn| conn.take_row_wait()) {
                        return Ok(Ran::Waits(holder));
                    }
                    statement.get_pager().io.step()?;
                }
                StepResult::Interrupt => return Err(LimboError::Interrupt),
                StepResult::Busy => return Err(LimboError::Busy),
            }
        }
    }

    /// Recognizes blind single-row commutative `UPDATE t SET col = col +/- delta WHERE pk = k`
    /// under an active replicated speculative capture and stages an [`EscrowSpec`] (`Op::EscrowAdd`)
    /// directly via [`Connection::record_speculative_escrow`]. Any ineligible shape, missing row,
    /// NULL/non-int value, `WHERE`/`CHECK`/overflow violation, or overflow row returns `Ok(None)`
    /// so normal VDBE execution preserves exact PostgreSQL 19 behavior and SQLSTATEs.
    fn try_stage_replicated_escrow_change(
        &self,
        running: &Running,
    ) -> Result<Option<i64>, LimboError> {
        if running.command != Command::Update {
            return Ok(None);
        }
        let Some(spec) = self.replicated_spec.as_ref() else {
            return Ok(None);
        };
        let Some(conn) = self.conn.as_ref() else {
            return Ok(None);
        };
        let Some(storage) = self.storage.as_ref() else {
            return Ok(None);
        };

        type EscrowParamLookup<'a> = Box<dyn Fn(std::num::NonZeroU32) -> Option<i64> + 'a>;
        let (source, param_lookup): (&StmtSource, EscrowParamLookup<'_>) = match &running.source {
            ChangeSource::Lowered(lowered) => (
                &lowered.source,
                Box::new(|idx: std::num::NonZeroU32| {
                    let pos = usize::try_from(idx.get()).ok()?.checked_sub(1)?;
                    let (oid, val) = lowered.binds.get(pos)?;
                    let stored = to_engine(*oid, val.as_ref()?).ok()?;
                    match stored {
                        Value::Numeric(amphora_engine::Numeric::Integer(n)) => Some(n),
                        _ => None,
                    }
                }),
            ),
            ChangeSource::Template { source, values } => (
                source,
                Box::new(|idx: std::num::NonZeroU32| {
                    let pos = usize::try_from(idx.get()).ok()?.checked_sub(1)?;
                    match values.get(pos)? {
                        Value::Numeric(amphora_engine::Numeric::Integer(n)) => Some(*n),
                        _ => None,
                    }
                }),
            ),
            ChangeSource::Fused { .. } => return Ok(None),
        };

        let parsed_owned: Option<engine_ast::Update>;
        let upd: &engine_ast::Update = match source {
            StmtSource::Bridged { stmt, .. } => match stmt.as_ref() {
                engine_ast::Stmt::Update(u) => u,
                _ => return Ok(None),
            },
            StmtSource::Sql(sql) => {
                let mut parser = EngineParser::new(sql.as_bytes());
                let Some(Ok(engine_ast::Cmd::Stmt(engine_ast::Stmt::Update(u)))) = parser.next()
                else {
                    return Ok(None);
                };
                if parser.next().is_some() {
                    return Ok(None);
                }
                parsed_owned = Some(u);
                match parsed_owned.as_ref() {
                    Some(u) => u,
                    None => return Ok(None),
                }
            }
        };

        if upd.with.is_some()
            || !matches!(upd.or_conflict, None | Some(engine_ast::ResolveType::Abort))
            || upd.from.is_some()
            || !upd.returning.is_empty()
            || upd.indexed.is_some()
            || upd
                .tbl_name
                .db_name
                .as_ref()
                .is_some_and(|d| !d.as_str().eq_ignore_ascii_case("main"))
        {
            return Ok(None);
        }
        let [only_set] = upd.sets.as_slice() else {
            return Ok(None);
        };
        let [target_col_ident] = only_set.col_names.as_slice() else {
            return Ok(None);
        };
        let Some(where_expr) = upd.where_clause.as_deref() else {
            return Ok(None);
        };

        let schema = conn.current_schema();
        let Some(bt) = schema.get_btree_table(upd.tbl_name.name.as_str()) else {
            return Ok(None);
        };
        if !bt.has_rowid
            || bt.root_page <= 0
            || bt.has_virtual_columns
            || amphora_engine::schema::is_system_table(&bt.name)
            || !bt.foreign_keys.is_empty()
            || schema.has_child_fks(&bt.name)
            || schema.any_resolved_fks_referencing(&bt.name)
            || !schema.get_dependent_materialized_views(&bt.name).is_empty()
            || schema.is_materialized_view(&bt.name)
        {
            return Ok(None);
        }
        if schema.get_triggers_for_table(&bt.name).any(|trigger| {
            matches!(
                trigger.event,
                engine_ast::TriggerEvent::Update | engine_ast::TriggerEvent::UpdateOf(_)
            )
        }) {
            return Ok(None);
        }
        let Ok(table_tree) = u64::try_from(bt.root_page) else {
            return Ok(None);
        };

        let target_col_name = target_col_ident.as_str();
        let Some((target_logical_idx, target_col)) =
            bt.columns().iter().enumerate().find(|(_, c)| {
                c.name
                    .as_deref()
                    .is_some_and(|n| n.eq_ignore_ascii_case(target_col_name))
            })
        else {
            return Ok(None);
        };
        let Some(target_domain) = pg_col_escrow_domain(target_col) else {
            return Ok(None);
        };
        let Ok(target_col_idx) = u16::try_from(bt.logical_to_physical_column(target_logical_idx))
        else {
            return Ok(None);
        };

        // Target column must not be referenced by any index (key, expression, or partial WHERE).
        for idx in schema.get_indices(&bt.name) {
            if idx.where_clause.is_some()
                || idx
                    .columns
                    .iter()
                    .any(|c| c.pos_in_table == target_logical_idx || c.expr.is_some())
            {
                return Ok(None);
            }
        }

        let table_alias = upd.tbl_name.alias.as_ref().map(|a| a.as_str());
        let Some(norm_set) =
            normalize_pg_escrow_set_expr(&only_set.expr, &bt.name, table_alias, target_domain)
        else {
            return Ok(None);
        };
        let Some(norm_where) = strip_pg_table_qualifiers(where_expr, &bt.name, table_alias) else {
            return Ok(None);
        };

        // Extract the single PK equality predicate `pk_col = integer_operand` from `norm_where`.
        let Some((pk_col_name, pk_val, pk_route)) = extract_pg_escrow_pk(
            &bt,
            &schema,
            target_logical_idx,
            &norm_where,
            param_lookup.as_ref(),
        ) else {
            return Ok(None);
        };

        let mut guards: Vec<Guard<'_>> =
            Vec::with_capacity(bt.check_constraints.len().saturating_add(1));
        guards.push(Guard::Where(&norm_where));
        for chk in &bt.check_constraints {
            guards.push(Guard::Check(&chk.expr));
        }
        let Some(bounds) = classify_escrow_spec_bounds(
            target_col_name,
            pk_col_name,
            &norm_set,
            &guards,
            param_lookup.as_ref(),
        ) else {
            return Ok(None);
        };
        if target_domain == IntDomain::Int4 && i32::try_from(bounds.delta).is_err() {
            return Ok(None);
        }

        // Resolve the target row at the pinned `(base_gen, base_ts)` without recording a read key
        // on the table row itself (recording the unique-index key only if routed through a PK index).
        let (rowid, index_tree, row_bytes) = {
            let guard = spec.active_overlay.lock();
            let Some(overlay) = guard.as_ref() else {
                return Ok(None);
            };
            let generation = storage.current_generation();
            if generation.gen_id != overlay.base_gen() {
                return Ok(None);
            }
            let snap = overlay.base_snapshot();
            let mut desc = Descender::new();
            let (rowid, index_tree) = match pk_route {
                PgEscrowRoute::Rowid => (pk_val, None),
                PgEscrowRoute::UniqueIntIndex(idx_tree) => {
                    let key8 = rowid_key(pk_val);
                    let idx_val = match overlay.lookup(idx_tree, &key8) {
                        OverlayLookup::Put(bytes) => Some(bytes.to_vec()),
                        OverlayLookup::Removed | OverlayLookup::TreeNewEmpty => None,
                        OverlayLookup::Fallthrough => {
                            generation.db.get(&mut desc, &snap, idx_tree, &key8)?
                        }
                    };
                    let Some(idx_val) = idx_val else {
                        return Ok(None);
                    };
                    let Ok(raw_rowid): Result<[u8; 8], _> = idx_val.as_slice().try_into() else {
                        return Ok(None);
                    };
                    (i64::from_be_bytes(raw_rowid), Some(idx_tree))
                }
            };
            let rowid8 = rowid_key(rowid);
            let row = match overlay.lookup(table_tree, &rowid8) {
                OverlayLookup::Put(bytes) => Some(bytes.to_vec()),
                OverlayLookup::Removed | OverlayLookup::TreeNewEmpty => None,
                OverlayLookup::Fallthrough => {
                    generation.db.get(&mut desc, &snap, table_tree, &rowid8)?
                }
            };
            let Some(row) = row else {
                return Ok(None);
            };
            (rowid, index_tree, row)
        };

        let rowid8 = rowid_key(rowid);
        if overflow::continues(&rowid8, &row_bytes) {
            return Ok(None);
        }
        let Some(cur_val) = read_record_int_column(&row_bytes, target_col_idx)? else {
            return Ok(None);
        };
        if bounds.where_min.is_some_and(|w| cur_val < w)
            || bounds.where_max.is_some_and(|w| cur_val > w)
        {
            return Ok(None);
        }
        let Some(post_i128) = i128::from(cur_val).checked_add(i128::from(bounds.delta)) else {
            return Ok(None);
        };
        let (least, greatest) = target_domain.range();
        if post_i128 < i128::from(least) || post_i128 > i128::from(greatest) {
            return Ok(None);
        }
        if bounds.min_bound.is_some_and(|m| post_i128 < i128::from(m))
            || bounds.max_bound.is_some_and(|m| post_i128 > i128::from(m))
        {
            return Ok(None);
        }
        let Ok(post_i64) = i64::try_from(post_i128) else {
            return Ok(None);
        };
        let resolved_record =
            patch_record_int_column(&row_bytes, target_col_idx, |_| Ok(post_i64))?;
        let Some(max_inline_bytes) = overflow::inline_len(&rowid8).map(|n| n.saturating_sub(1))
        else {
            return Ok(None);
        };
        if resolved_record.len() > max_inline_bytes {
            return Ok(None);
        }

        let prior_step_read_or_wrote = spec.written.iter().any(|w| {
            w.read_set
                .read_keys
                .iter()
                .any(|(t, k)| *t == table_tree && k.as_slice() == rowid8.as_slice())
                || w.read_set.read_ranges.iter().any(|r| r.tree == table_tree)
                || w.ops.iter().any(|op| {
                    matches!(
                        op,
                        amphora_engine::storage::versioned::redo::Op::Put { tree, key, .. }
                        | amphora_engine::storage::versioned::redo::Op::Remove { tree, key }
                        if *tree == table_tree && key.as_slice() == rowid8.as_slice()
                    )
                })
        });

        if let Some(idx_tree) = index_tree {
            let mut guard = spec.active_overlay.lock();
            if let Some(overlay) = guard.as_mut() {
                overlay.record_read_key(idx_tree, &rowid_key(pk_val))?;
            }
        }

        let escrow_spec = EscrowSpec {
            tree: table_tree,
            key: rowid8.to_vec(),
            col_idx: target_col_idx,
            delta: bounds.delta,
            domain: target_domain,
            min_bound: bounds.min_bound,
            max_bound: bounds.max_bound,
            where_min: bounds.where_min,
            where_max: bounds.where_max,
            max_inline_bytes,
        };
        let eligibility = EscrowEligibility {
            has_returning: false,
            read_col_before: prior_step_read_or_wrote,
            read_col_after: false,
            has_triggers: false,
            has_secondary_index_on_col: false,
            has_foreign_key: false,
            is_generated_col: false,
            has_multi_col_check: false,
            is_non_null_int_cell: true,
            affected_rows: 1,
        };
        conn.record_speculative_escrow(escrow_spec, resolved_record, eligibility)?;
        Ok(Some(1))
    }

    /// `lowered`'s engine statement, compiled for this run alone, its parameters bound.
    pub(super) fn prepared(&self, lowered: &LoweredStmt) -> Result<Statement, LimboError> {
        let conn = self.conn.as_ref().ok_or_else(|| {
            LimboError::InternalError(
                "connection was retired after commit worker failure".to_owned(),
            )
        })?;
        let mut statement = lowered.source.prepare(conn)?;
        bind_lowered(&mut statement, lowered)?;
        Ok(statement)
    }

    /// What SHOW answers, the setting's name and its value: `transaction_isolation`, the level of the open
    /// transaction (READ COMMITTED out of one), and [`Settings`].
    pub(super) fn shown(&self, name: &str) -> Result<(String, String), PgError> {
        if name == "transaction_isolation" {
            return Ok((name.to_owned(), level_name(self.level).to_owned()));
        }
        let on = |set: bool| if set { "on" } else { "off" }.to_owned();
        if name == "transaction_read_only" {
            return Ok((name.to_owned(), on(self.read_only)));
        }
        if name == "transaction_deferrable" {
            return Ok((name.to_owned(), on(self.deferrable)));
        }
        if !Settings::has(name) {
            return Err(unsupported("this statement"));
        }
        let (name, value) = self.settings.current().show(name)?;
        Ok((name.to_owned(), value))
    }

    /// SET TRANSACTION (`ExecSetVariableStmt`'s VAR_SET_MULTI and `check_transaction_isolation`,
    /// `check_transaction_read_only` and `check_transaction_deferrable`, REL_19_0
    /// src/backend/utils/misc/guc_funcs.c and src/backend/commands/variable.c): out of a block it
    /// warns and is for the one statement. Each mode is set in the order written, as 19 sets them.
    fn set_transaction(&mut self, modes: Vec<Mode>, out: &mut Vec<u8>) -> Result<(), PgError> {
        if matches!(self.block, Block::None | Block::Started) {
            let text = "SET TRANSACTION can only be used in transaction blocks";
            wire::notice_response(out, "WARNING", "25P01", text)?;
            return complete(out, "SET");
        }
        self.apply_modes(&modes, self.queried)?;
        complete(out, "SET")
    }

    /// `PreventCommandIfReadOnly` (REL_19_0 src/backend/tcop/utility.c): the command `name` changes
    /// the database, refused `25006` in a READ ONLY transaction.
    fn writable(&self, name: &str) -> Result<(), PgError> {
        if self.read_only {
            return Err(PgError::error(
                SqlState::new("25006"),
                format!("cannot execute {name} in a read-only transaction"),
            ));
        }
        Ok(())
    }

    /// `ExecCheckXactReadOnly` (REL_19_0 src/backend/executor/execMain.c): a statement that changes
    /// rows, or locks them (its tag 19's `CreateCommandTag` of a SELECT with row marks), is refused
    /// in a READ ONLY transaction.
    pub(super) fn may_run(&self, query: &Analyzed) -> Result<(), PgError> {
        match (query.command, query.locking) {
            (Command::Select, None) => Ok(()),
            (Command::Select, Some(locking)) => self.writable(match locking.strength {
                LockStrength::ForKeyShare => "SELECT FOR KEY SHARE",
                LockStrength::ForShare => "SELECT FOR SHARE",
                LockStrength::ForNoKeyUpdate => "SELECT FOR NO KEY UPDATE",
                LockStrength::ForUpdate => "SELECT FOR UPDATE",
            }),
            (Command::Insert, _) => self.writable("INSERT"),
            (Command::Update, _) => self.writable("UPDATE"),
            (Command::Delete, _) => self.writable("DELETE"),
        }
    }

    /// `ExecCheckXactReadOnly` for a non-locking `WireTemplate` command without touching `Analyzed`.
    pub(super) fn may_run_command(&self, command: Command) -> Result<(), PgError> {
        match command {
            Command::Select => Ok(()),
            Command::Insert => self.writable("INSERT"),
            Command::Update => self.writable("UPDATE"),
            Command::Delete => self.writable("DELETE"),
        }
    }

    /// Whether the active transaction isolation level requires EvalPlanQual snapshot renewal on
    /// `RowTaken(None)`.
    pub(super) fn needs_epq(&self) -> bool {
        policy(self.level).needs_epq()
    }

    /// Executes a plain prepared transaction-control command (`BEGIN`/`START TRANSACTION`/
    /// `COMMIT`/`ROLLBACK`) with zero AST inspection or `Vec<Mode>` allocation.
    pub(super) fn run_txn_control_stmt(
        &mut self,
        control: TxnControl,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        let kind = match control {
            TxnControl::Begin { start_tag: true } => TransactionStmtKind::Start,
            TxnControl::Begin { start_tag: false } => TransactionStmtKind::Begin,
            TxnControl::Commit => TransactionStmtKind::Commit,
            TxnControl::Rollback => TransactionStmtKind::Rollback,
        };
        self.transaction(kind, &[], out)
    }

    fn show(&self, name: &str, out: &mut Vec<u8>) -> Result<(), PgError> {
        let (name, value) = self.shown(name)?;
        let columns = [setting_field(name)];
        let text = FormatSpec::default();
        self.write_row_description(out, &columns, &text)?;
        self.data_row(&columns, &text, &[Value::build_text(value)], out)?;
        complete(out, "SHOW")
    }

    /// SET, SET LOCAL and RESET of one of [`Settings`] (`ExecSetVariableStmt`, REL_19_0
    /// src/backend/utils/misc/guc_funcs.c): the value lasts as the transaction that set it does.
    fn set(
        &mut self,
        tree: &Tree,
        kind: i32,
        name: &str,
        args: &[NodeId],
        local: bool,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        // VAR_SET_VALUE, VAR_SET_DEFAULT and VAR_RESET.
        let value = match (kind, args) {
            (0, [arg]) => {
                let Ok(Node::AConst { val, .. }) = tree.get(*arg) else {
                    return Err(unsupported("this setting's value"));
                };
                Some(match val {
                    Val::Integer(i) => i.to_string(),
                    Val::Float(text) | Val::String(text) => text.clone(),
                    Val::Boolean(b) => b.to_string(),
                })
            }
            (1 | 4, []) => None,
            _ => return Err(unsupported("this form of SET")),
        };
        let changed = self
            .settings
            .current()
            .with(name, value.as_deref(), self.superuser)?;
        if local && matches!(self.block, Block::None | Block::Started) {
            let text = "SET LOCAL can only be used in transaction blocks";
            wire::notice_response(out, "WARNING", "25P01", text)?;
        }
        if self.block == Block::None {
            if !local {
                self.change_settings(|held| held.set(changed));
                self.set_level(changed.default_isolation());
            }
        } else if local {
            self.change_settings(|held| held.set_local(changed));
        } else {
            let session = self
                .settings
                .session()
                .with(name, value.as_deref(), self.superuser)?;
            self.change_settings(|held| held.set_in_block(changed, session));
        }
        complete(out, if kind == 4 { "RESET" } else { "SET" })
    }

    /// A row's columns in their formats, as 19's output and send functions write them (`None` for NULL).
    pub(super) fn row(
        &self,
        fields: &[Field],
        formats: &FormatSpec,
        row: &[Value],
    ) -> Result<Vec<Option<Vec<u8>>>, PgError> {
        let session = self.analysis(None);
        let mut written = Vec::with_capacity(fields.len());
        for (at, (field, stored)) in fields.iter().zip(row).enumerate() {
            written.push(self.column(field, formats.of(at), stored, &session)?);
        }
        Ok(written)
    }

    /// A column's value, stored as `stored`, in `format`, as 19's output or send function writes it
    /// (`None` for NULL).
    pub(super) fn column(
        &self,
        field: &Field,
        format: i16,
        stored: &Value,
        session: &amphora_pg_analysis::Session<'_>,
    ) -> Result<Option<Vec<u8>>, PgError> {
        let Some(mut value) = from_engine(field.type_oid, stored).map_err(engine)? else {
            return Ok(None);
        };
        if let (type_oid::BPCHAR, PgValue::Text(text)) = (field.type_oid, &mut value) {
            pad(text, field.typmod);
        }
        let bytes = if format == 0 {
            output(field.type_oid, &value, session).map(String::into_bytes)
        } else {
            binary::send(field.type_oid, &value)
        };
        Ok(Some(bytes.map_err(|e| refusal(e, ""))?))
    }

    /// BEGIN, COMMIT and ROLLBACK, each in each block (xact.c's `BeginTransactionBlock`,
    /// `EndTransactionBlock` and `UserAbortTransactionBlock`).
    fn transaction(
        &mut self,
        kind: TransactionStmtKind,
        modes: &[Mode],
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        let tag = match kind {
            TransactionStmtKind::Start => "START TRANSACTION",
            _ => "BEGIN",
        };
        match (kind, self.block) {
            (TransactionStmtKind::Begin | TransactionStmtKind::Start, Block::None) => {
                self.take_modes(modes)?;
                self.begin()?;
                self.block = Block::Explicit;
                Ok(complete(out, tag)?)
            }
            (TransactionStmtKind::Begin | TransactionStmtKind::Start, Block::Started) => {
                self.take_modes(modes)?;
                self.ensure_transaction()?;
                self.block = Block::Explicit;
                Ok(complete(out, tag)?)
            }
            (TransactionStmtKind::Begin | TransactionStmtKind::Start, Block::Implicit) => {
                if !modes.is_empty() {
                    return Err(unsupported("a mode in this transaction block").into());
                }
                self.ensure_transaction()?;
                self.block = Block::Explicit;
                Ok(complete(out, tag)?)
            }
            (TransactionStmtKind::Begin | TransactionStmtKind::Start, Block::Explicit) => {
                if !modes.is_empty() {
                    return Err(unsupported("a mode in this transaction block").into());
                }
                let text = "there is already a transaction in progress";
                wire::notice_response(out, "WARNING", "25001", text)?;
                Ok(complete(out, tag)?)
            }
            (TransactionStmtKind::Begin | TransactionStmtKind::Start, Block::Failed) => {
                Err(aborted().into())
            }
            (TransactionStmtKind::Commit, Block::Explicit) => self.commit(out),
            (TransactionStmtKind::Commit, Block::Started | Block::Implicit) => {
                no_transaction(out)?;
                self.commit(out)
            }
            (TransactionStmtKind::Commit, Block::None) => {
                no_transaction(out)?;
                Ok(complete(out, "COMMIT")?)
            }
            (TransactionStmtKind::Rollback, Block::None | Block::Started | Block::Implicit) => {
                no_transaction(out)?;
                if let Some(spent) = self.end_returning_oid() {
                    return Err(Stop::ReplicatedOidFloor {
                        spent,
                        tag: "ROLLBACK",
                    });
                }
                Ok(complete(out, "ROLLBACK")?)
            }
            (TransactionStmtKind::Commit, Block::Failed)
            | (TransactionStmtKind::Rollback, Block::Explicit | Block::Failed) => {
                if let Some(spent) = self.end_returning_oid() {
                    return Err(Stop::ReplicatedOidFloor {
                        spent,
                        tag: "ROLLBACK",
                    });
                }
                Ok(complete(out, "ROLLBACK")?)
            }
        }
    }

    /// Commits the block's transaction: one the engine refuses ends without its writes.
    fn commit(&mut self, out: &mut Vec<u8>) -> Result<(), Stop> {
        if self.in_active_txn() && self.has_async_commit() {
            return Err(Stop::Commit {
                tag: "COMMIT".to_owned(),
                keyed_index: None,
            });
        }
        self.commit_block()?;
        Ok(complete(out, "COMMIT")?)
    }

    /// Commits the transaction of a block synchronously and leaves it (used when no off-thread
    /// `Committer` is attached or no engine transaction is open).
    fn commit_block(&mut self) -> Result<(), PgError> {
        let result = if !self.in_active_txn() {
            Ok(())
        } else {
            self.run_txn_control(TxnOp::Commit).map_err(engine)
        };
        if result.is_ok() {
            self.change_settings(Transactional::commit);
        }
        self.end();
        result
    }

    /// The modes a BEGIN or START TRANSACTION names, in the order written (19 sets each in turn,
    /// the last of a kind standing), over the defaults: `default_transaction_isolation`'s level,
    /// READ WRITE and NOT DEFERRABLE. Once a query has taken a snapshot or the engine's transaction
    /// has begun, mode changes are checked by the same `25001` rules as [`Self::set_transaction`].
    fn take_modes(&mut self, modes: &[Mode]) -> Result<(), PgError> {
        let started = (self.queried && self.block != Block::None) || self.in_active_txn();
        if !started {
            self.read_only = false;
            self.deferrable = false;
            self.set_level(self.settings.current().default_isolation());
        }
        self.apply_modes(modes, started)
    }

    /// Validates and applies transaction `modes` in order (`check_transaction_isolation`,
    /// `check_transaction_read_only`, `check_transaction_deferrable`, REL_19_0
    /// src/backend/commands/variable.c), leaving session state unchanged on refusal.
    fn apply_modes(&mut self, modes: &[Mode], started: bool) -> Result<(), PgError> {
        let after_a_query = |text: &str| PgError::error(SqlState::new("25001"), text);
        let mut level = self.level;
        let mut read_only = self.read_only;
        let mut deferrable = self.deferrable;
        for &mode in modes {
            match mode {
                Mode::Level(named) if named != level => {
                    if started {
                        return Err(after_a_query(
                            "SET TRANSACTION ISOLATION LEVEL must be called before any query",
                        ));
                    }
                    level = named;
                }
                Mode::Level(_) => {}
                Mode::ReadOnly(want) => {
                    if !want && read_only && started {
                        return Err(after_a_query(
                            "transaction read-write mode must be set before any query",
                        ));
                    }
                    read_only = want;
                }
                Mode::Deferrable(want) => {
                    if started {
                        return Err(after_a_query(
                            "SET TRANSACTION [NOT] DEFERRABLE must be called before any query",
                        ));
                    }
                    deferrable = want;
                }
            }
        }
        self.read_only = read_only;
        self.deferrable = deferrable;
        self.set_level(level);
        Ok(())
    }

    pub(super) fn begin(&mut self) -> Result<(), PgError> {
        self.began = (self.clock)();
        self.queried = false;
        if self.replica.is_some() {
            return Ok(());
        }
        self.run_txn_control(TxnOp::Begin).map_err(engine)
    }

    /// Leaves the block, without the writes of the engine's transaction if one is open: its portals go
    /// with it (`AtCleanup_Portals`, REL_19_0 src/backend/utils/mmgr/portalmem.c).
    pub(super) fn end(&mut self) {
        let _ = self.end_returning_oid();
    }

    /// Like [`Self::end`], returning `Some(spent_pg_next_oid)` if an aborted replicated DDL
    /// transaction consumed `pg_next_oid` above the storage's committed floor.
    fn end_returning_oid(&mut self) -> Option<u32> {
        self.clear_fused();
        self.block = Block::None;
        self.queried = false;
        self.clear_portals();
        self.remote_portals.clear();
        self.txn_read_ts = None;
        self.route_fences.clear();
        self.expected_schema_version = None;
        self.pending_intent_prepared = None;
        self.fresh.clear();
        self.replicated_rp = None;
        self.replicated_lone = None;
        let spent_oid = self.abandon_returning_oid();
        self.read_only = false;
        self.deferrable = false;
        self.set_level(self.settings.current().default_isolation());
        if let Ok(mut scratch) = self.stored_scratch.try_borrow_mut() {
            scratch.clear();
            scratch.shrink_to_fit();
        }
        if let Ok(mut scratch) = self.select_batch_scratch.try_borrow_mut() {
            scratch.clear_and_shrink(self.lease.as_ref());
        }
        if let Ok(mut scratch) = self.txn_plan_scratch.try_borrow_mut() {
            scratch.clear_and_shrink(self.lease.as_ref());
        }
        if let Ok(mut scratch) = self.any_keys_scratch.try_borrow_mut() {
            scratch.clear_and_shrink(self.lease.as_ref());
        }
        self.release_idle_lease();
        spent_oid
    }

    /// Ends the engine's transaction if one is open, without its writes, and what it set
    /// (`AbortTransaction`, REL_19_0 src/backend/access/transam/xact.c): the sessions that wait for a
    /// row of its go on.
    fn abandon(&mut self) {
        let _ = self.abandon_returning_oid();
    }

    fn abandon_returning_oid(&mut self) -> Option<u32> {
        self.change_settings(Transactional::rollback);
        if self.replica.is_some() {
            return self.abort_replicated_speculative();
        }
        if let Some(conn) = &self.conn
            && !conn.get_auto_commit()
        {
            // A refused ROLLBACK has nothing more to undo: the engine's own refusal is logged.
            if let Err(error) = self.run_txn_control(TxnOp::Rollback) {
                tracing::warn!(target: "amphora.postgres.execute", event = "rollback_failed", %error);
            }
        }
        None
    }

    /// Answers with `error`, and ends what it ends: the transaction, at once
    /// (`AbortCurrentTransaction`), and the block but for END.
    pub(super) fn refused(&mut self, error: &PgError, out: &mut Vec<u8>) -> Result<(), PgError> {
        let _ = self.refuse_transition(error)?;
        wire::error_response(out, error)
    }

    /// Performs the transaction-abort state transition for a refusal and returns any spent
    /// `pg_next_oid` that must be replicated to Raft quorum before replying to the client.
    fn refuse_transition(&mut self, _error: &PgError) -> Result<Option<u32>, PgError> {
        // A statement stopped on a lock and refused before it resumed waits no more, and
        // [`Statements::resume`] finds nothing to go on with.
        if let Some(Stopped { work, running, .. }) = self.stopped.take() {
            self.stop_waiting();
            self.wait_refused = None;
            let unpin = running
                .as_ref()
                .and_then(|r| r.keep.as_ref().map(|k| k.home));
            if let Some(running) = running {
                let undone_res = self.undo(*running);
                if let Work::FusedReplay(replay) = work {
                    self.drop_fused_replay(replay);
                }
                if let Some(id) = unpin {
                    self.unpin_prepared(id);
                }
                undone_res?;
            } else if let Work::FusedReplay(replay) = work {
                self.drop_fused_replay(replay);
            }
        }
        self.clear_fused();
        self.copying = None;
        let spent_oid = match self.block {
            Block::None | Block::Started | Block::Implicit => self.end_returning_oid(),
            Block::Explicit | Block::Failed => {
                self.block = Block::Failed;
                self.replicated_rp = None;
                self.fail_portals();
                let spent = self.abandon_returning_oid();
                self.release_idle_lease();
                spent
            }
        };
        Ok(spent_oid)
    }

    /// Refuses with `error`; if an aborted replicated DDL consumed `pg_next_oid`, replicates that
    /// monotonic floor to Raft quorum BEFORE emitting `ErrorResponse`.
    pub(super) fn refuse_or_replicate_oid(
        &mut self,
        error: &PgError,
        flow_on_done: Flow,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let spent_oid = self.refuse_transition(error)?;
        if let (Some(spent), Some(rep)) = (spent_oid, self.replica.clone()) {
            match rep
                .handle
                .advance_pg_next_oid_async(spent, self.replicated_deadline())
            {
                Ok(waiter) => {
                    self.committing = Some(Box::new(Committing {
                        state: CommitState::RaftOidFloor {
                            waiter,
                            settled: None,
                        },
                        then: AfterCommit::ReplicatedRefused {
                            error: error.clone(),
                            flow_on_done,
                        },
                    }));
                    return Ok(Flow::Committing);
                }
                Err(refusal) => {
                    let mapped = refusal_to_pg_error(refusal);
                    wire::error_response(out, &mapped)?;
                    return Ok(flow_on_done);
                }
            }
        }
        wire::error_response(out, error)?;
        Ok(flow_on_done)
    }

    /// A Query's statements in order (`exec_simple_query`, REL_19_0 src/backend/tcop/postgres.c): several
    /// run in an implicit block, begun again after one that ends it.
    fn statements(
        &mut self,
        query: &mut Query,
        mut running: Option<Box<Running>>,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        while let Some(id) = query.statements.get(query.at).copied() {
            if self.block == Block::None {
                query.began = Some(Began {
                    at: query.at,
                    answered: out.len(),
                });
            }
            match running.take() {
                Some(running) => self.change(running, out)?,
                None => {
                    if query.statements.len() > 1 && self.block == Block::None {
                        self.set_level(self.settings.current().default_isolation());
                        self.begin()?;
                        self.block = Block::Implicit;
                    }
                    // exec_simple_query runs each statement in the unnamed portal.
                    self.close_portal("");
                    if self.block != Block::Failed {
                        refuse_reserved_amphora_names(&query.tree, id)?;
                        if super::catalog::may_need_catalog_rewrite(&query.sql) {
                            self.rewrite_catalog_stmt(&query.sql, &mut query.tree, id)?;
                        }
                    }
                    self.statement(&query.sql, &query.tree, id, out)?;
                }
            }
            query.at = query.at.saturating_add(1);
        }
        if matches!(self.block, Block::Started | Block::Implicit) {
            if self.in_active_txn() {
                return Err(Stop::CommitEnd);
            }
            self.commit_block()?;
        }
        Ok(())
    }

    /// Runs the rest of a Query, from `running` where a statement of it is under way: stopped where a
    /// statement waits, starts a COPY, or queues an off-thread commit; else answered to its end.
    pub(super) fn run_query(
        &mut self,
        mut query: Query,
        running: Option<Box<Running>>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let defer_implicit =
            self.replica.is_some() && !matches!(self.block, Block::Explicit | Block::Failed);
        let mut staged = if defer_implicit {
            self.replicated_deferred_out.take(self.lease.as_ref())
        } else {
            Vec::new()
        };
        let target: &mut Vec<u8> = if defer_implicit { &mut staged } else { out };
        let res = self.statements(&mut query, running, target);
        match res {
            Ok(()) => {
                if defer_implicit {
                    out.extend_from_slice(&staged);
                }
                self.replicated_rp = None;
                self.release_idle_lease();
                Ok(Flow::Done)
            }
            Err(Stop::Wait {
                holder, running, ..
            }) => {
                if defer_implicit {
                    out.extend_from_slice(&staged);
                }
                self.stopped = Some(Stopped {
                    work: Work::Query(query),
                    holder,
                    running,
                });
                Ok(Flow::Waiting)
            }
            Err(Stop::Copy(copy)) => {
                if defer_implicit {
                    // Emit `CopyInResponse` immediately so the client begins sending `CopyData`.
                    out.extend_from_slice(&staged);
                }
                query.began = None;
                self.copying = Some((copy, Then::Query(query)));
                Ok(Flow::CopyIn)
            }
            Err(Stop::Commit { tag, keyed_index }) => {
                if defer_implicit && let Err(error) = self.append_replicated_deferred(&staged) {
                    drop(staged);
                    return self.refuse_or_replicate_oid(&error, Flow::Done, out);
                }
                self.committing = Some(Box::new(Committing {
                    state: CommitState::Queued,
                    then: AfterCommit::QueryStatement {
                        query,
                        tag,
                        keyed_index,
                    },
                }));
                Ok(Flow::Committing)
            }
            Err(Stop::CommitEnd) => {
                let held = match self.lease_charge(staged.len()) {
                    Ok(held) => held,
                    Err(error) => {
                        drop(staged);
                        return self.refuse_or_replicate_oid(&error, Flow::Done, out);
                    }
                };
                self.committing = Some(Box::new(Committing {
                    state: CommitState::Queued,
                    then: AfterCommit::QueryEnd {
                        query,
                        deferred: staged,
                        held,
                    },
                }));
                Ok(Flow::Committing)
            }
            Err(Stop::ReplicatedOidFloor { spent, tag }) => {
                if defer_implicit {
                    out.extend_from_slice(&staged);
                }
                if let Some(rep) = self.replica.clone() {
                    match rep
                        .handle
                        .advance_pg_next_oid_async(spent, self.replicated_deadline())
                    {
                        Ok(waiter) => {
                            self.committing = Some(Box::new(Committing {
                                state: CommitState::RaftOidFloor {
                                    waiter,
                                    settled: None,
                                },
                                then: AfterCommit::ReplicatedRollback {
                                    query: Some(query),
                                    from_execute: false,
                                    tag,
                                },
                            }));
                            Ok(Flow::Committing)
                        }
                        Err(refusal) => {
                            wire::error_response(out, &refusal_to_pg_error(refusal))?;
                            Ok(Flow::Done)
                        }
                    }
                } else {
                    complete(out, tag)?;
                    query.at = query.at.saturating_add(1);
                    self.run_query(query, None, out)
                }
            }
            Err(Stop::DatabaseOp(waiter)) => {
                if defer_implicit {
                    out.extend_from_slice(&staged);
                }
                self.committing = Some(Box::new(Committing {
                    state: CommitState::DatabaseOp {
                        waiter,
                        settled: None,
                    },
                    then: AfterCommit::DatabaseOp { query: Some(query) },
                }));
                Ok(Flow::Committing)
            }
            Err(Stop::Refused(error)) => {
                // The statements before it, and its own rows, were answered before the refusal.
                out.extend_from_slice(&staged);
                drop(staged);
                self.refuse_or_replicate_oid(&error, Flow::Done, out)
            }
        }
    }

    /// How an Execute of the portal `name` ended: the messages until Sync are skipped after a refusal.
    pub(super) fn executed(
        &mut self,
        name: &str,
        ran: Result<(), Stop>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        match ran {
            Ok(()) => Ok(Flow::Done),
            Err(Stop::Wait {
                holder, running, ..
            }) => {
                self.stopped = Some(Stopped {
                    work: Work::Execute(name.to_owned()),
                    holder,
                    running,
                });
                Ok(Flow::Waiting)
            }
            Err(Stop::Copy(copy)) => {
                self.copying = Some((copy, Then::Execute));
                Ok(Flow::CopyIn)
            }
            Err(Stop::Commit { tag, keyed_index }) => {
                self.committing = Some(Box::new(Committing {
                    state: CommitState::Queued,
                    then: AfterCommit::Execute { tag, keyed_index },
                }));
                Ok(Flow::Committing)
            }
            Err(Stop::CommitEnd) => {
                self.committing = Some(Box::new(Committing {
                    state: CommitState::Queued,
                    then: AfterCommit::Sync,
                }));
                Ok(Flow::Committing)
            }
            Err(Stop::ReplicatedOidFloor { spent, tag }) => {
                if let Some(rep) = self.replica.clone() {
                    match rep
                        .handle
                        .advance_pg_next_oid_async(spent, self.replicated_deadline())
                    {
                        Ok(waiter) => {
                            self.committing = Some(Box::new(Committing {
                                state: CommitState::RaftOidFloor {
                                    waiter,
                                    settled: None,
                                },
                                then: AfterCommit::ReplicatedRollback {
                                    query: None,
                                    from_execute: true,
                                    tag,
                                },
                            }));
                            Ok(Flow::Committing)
                        }
                        Err(refusal) => {
                            wire::error_response(out, &refusal_to_pg_error(refusal))?;
                            Ok(Flow::Refused)
                        }
                    }
                } else {
                    complete(out, tag)?;
                    self.pipelining = true;
                    Ok(Flow::Done)
                }
            }
            Err(Stop::DatabaseOp(waiter)) => {
                self.committing = Some(Box::new(Committing {
                    state: CommitState::DatabaseOp {
                        waiter,
                        settled: None,
                    },
                    then: AfterCommit::DatabaseOp { query: None },
                }));
                Ok(Flow::Committing)
            }
            Err(Stop::Refused(error)) => self.refuse_or_replicate_oid(&error, Flow::Refused, out),
        }
    }

    /// Submits any queued commit to the off-thread `Committer` (standalone) or Raft quorum
    /// (replicated) at the `Statements` trait boundary, once every local `Statement` handle
    /// (including `CopyIn::insert`) has been dropped.
    pub(super) fn launch_commit(&mut self, flow: Flow, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if flow != Flow::Committing {
            return Ok(flow);
        }
        let Some(mut committing) = self.committing.take() else {
            return Ok(Flow::Done);
        };
        if matches!(
            committing.state,
            CommitState::InFlight(_)
                | CommitState::Coalesced(_)
                | CommitState::RaftReadIndex { .. }
                | CommitState::RaftCommit { .. }
                | CommitState::RaftOidFloor { .. }
                | CommitState::DatabaseOp { .. }
                | CommitState::RemoteRpc { .. }
                | CommitState::RemoteGather
        ) {
            self.committing = Some(committing);
            return Ok(Flow::Committing);
        }
        if let Some(rep) = self.replica.clone() {
            match self.finish_replicated_speculative() {
                SpeculativeFinish::Prepared {
                    prepared,
                    spent_oid,
                } => {
                    match rep.handle.propose_pg_prepared_async(
                        *prepared,
                        spent_oid,
                        self.replicated_deadline(),
                    ) {
                        Ok(waiter) => {
                            committing.state = CommitState::RaftCommit {
                                waiter,
                                settled: None,
                            };
                            self.committing = Some(committing);
                            return Ok(Flow::Committing);
                        }
                        Err(refusal) => {
                            let oid = if spent_oid > 0 { Some(spent_oid) } else { None };
                            return self.fail_commit_with_oid(
                                committing.then,
                                refusal_to_pg_error(refusal),
                                oid,
                                out,
                            );
                        }
                    }
                }
                SpeculativeFinish::ReadOnly => {
                    return self.succeed_commit(committing.then, out);
                }
                SpeculativeFinish::Failed { error, spent_oid } => {
                    return self.fail_commit_with_oid(committing.then, error, spent_oid, out);
                }
            }
        }
        let Some(committer) = self.committer.clone() else {
            let result = match self.conn() {
                Ok(conn) if conn.get_auto_commit() => Ok(()),
                Ok(_) => self.run_txn_control(TxnOp::Commit).map_err(engine),
                Err(error) => Err(error),
            };
            return self.fail_or_sync_complete(committing.then, result, out);
        };
        let conn = match self.conn() {
            Ok(conn) => Arc::clone(conn),
            Err(error) => return self.fail_commit(committing.then, error, out),
        };
        match committer.submit(conn) {
            Ok(pending) => {
                committing.state = CommitState::InFlight(pending);
                self.committing = Some(committing);
                Ok(Flow::Committing)
            }
            Err(error) => self.fail_commit(committing.then, error, out),
        }
    }

    /// Handles a failed commit (from either submission refusal or worker error) without recursion.
    fn fail_commit(
        &mut self,
        then: AfterCommit,
        error: PgError,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        self.fail_commit_with_oid(then, error, None, out)
    }

    fn fail_commit_with_oid(
        &mut self,
        then: AfterCommit,
        error: PgError,
        extra_spent_oid: Option<u32>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        match then {
            // Its CommandComplete follows its commit (`exec_simple_query`), so none of it is sent.
            AfterCommit::QueryEnd {
                query,
                deferred,
                held,
            } => {
                drop(query);
                drop(deferred);
                self.refund(held);
                self.replicated_deferred_out.clear(self.lease.as_ref());
                let end_oid = self.end_returning_oid();
                let spent_oid = match (extra_spent_oid, end_oid) {
                    (Some(a), Some(b)) => Some(a.max(b)),
                    (a, b) => a.or(b),
                };
                self.finish_failed_commit(error, Flow::Done, spent_oid, out)
            }
            AfterCommit::ReplicatedAgain { refused, .. } => {
                self.end();
                wire::error_response(out, &refused)?;
                Ok(Flow::Done)
            }
            AfterCommit::ReplicatedSimpleQuery { sql, held } => {
                drop(sql);
                self.refund(held);
                self.refuse_or_replicate_oid(&error, Flow::Done, out)
            }
            AfterCommit::ReplicatedExtended { msg, held } => {
                drop(msg);
                self.refund(held);
                self.refuse_or_replicate_oid(&error, Flow::Refused, out)
            }
            AfterCommit::CoalesceSync { batch, row_portal } => {
                if let Some((name, charge)) = row_portal {
                    drop(name);
                    self.refund(charge);
                }
                self.drop_fused(*batch);
                self.end();
                wire::message(out, b'2', |_| {})?;
                wire::error_response(out, &error)?;
                Ok(Flow::Done)
            }
            AfterCommit::ReplicatedRollback { from_execute, .. } => {
                self.end();
                wire::error_response(out, &error)?;
                Ok(if from_execute {
                    Flow::Refused
                } else {
                    Flow::Done
                })
            }
            AfterCommit::ReplicatedRefused { flow_on_done, .. } => {
                wire::error_response(out, &error)?;
                Ok(flow_on_done)
            }
            AfterCommit::DatabaseOp { query } => {
                if self.block == Block::Started {
                    self.end();
                }
                wire::error_response(out, &error)?;
                Ok(if query.is_some() {
                    Flow::Done
                } else {
                    Flow::Refused
                })
            }
            AfterCommit::OnlineDdlSimple => {
                self.routed_remaining.clear();
                wire::error_response(out, &error)?;
                Ok(Flow::Done)
            }
            other => {
                let (mapped_error, flow_on_done) = match other {
                    AfterCommit::QueryStatement { keyed_index, .. } => {
                        (map_utility_error(error, keyed_index.as_deref()), Flow::Done)
                    }
                    AfterCommit::Sync | AfterCommit::CoalesceQuery { .. } => (error, Flow::Done),
                    AfterCommit::Execute { keyed_index, .. } => (
                        map_utility_error(error, keyed_index.as_deref()),
                        Flow::Refused,
                    ),
                    AfterCommit::QueryEnd { .. }
                    | AfterCommit::CoalesceSync { .. }
                    | AfterCommit::ReplicatedSimpleQuery { .. }
                    | AfterCommit::ReplicatedExtended { .. }
                    | AfterCommit::ReplicatedRollback { .. }
                    | AfterCommit::ReplicatedAgain { .. }
                    | AfterCommit::ReplicatedRefused { .. }
                    | AfterCommit::DatabaseOp { .. }
                    | AfterCommit::OnlineDdlSimple
                    | AfterCommit::RemoteRpc(_)
                    | AfterCommit::RemoteGather(_)
                    | AfterCommit::ReplicatedRoutedHome { .. } => (error, Flow::Done),
                };
                let end_oid = self.end_returning_oid();
                let spent_oid = match (extra_spent_oid, end_oid) {
                    (Some(a), Some(b)) => Some(a.max(b)),
                    (a, b) => a.or(b),
                };
                self.finish_failed_commit(mapped_error, flow_on_done, spent_oid, out)
            }
        }
    }

    fn finish_failed_commit(
        &mut self,
        mapped_error: PgError,
        flow_on_done: Flow,
        spent_oid: Option<u32>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        if let (Some(spent), Some(rep)) = (spent_oid, self.replica.clone()) {
            match rep
                .handle
                .advance_pg_next_oid_async(spent, self.replicated_deadline())
            {
                Ok(waiter) => {
                    self.committing = Some(Box::new(Committing {
                        state: CommitState::RaftOidFloor {
                            waiter,
                            settled: None,
                        },
                        then: AfterCommit::ReplicatedRefused {
                            error: mapped_error,
                            flow_on_done,
                        },
                    }));
                    return Ok(Flow::Committing);
                }
                Err(refusal) => {
                    let mapped = refusal_to_pg_error(refusal);
                    wire::error_response(out, &mapped)?;
                    return Ok(flow_on_done);
                }
            }
        }
        wire::error_response(out, &mapped_error)?;
        Ok(flow_on_done)
    }

    /// Fallback completion used only if a commit was queued without a `Committer`.
    fn fail_or_sync_complete(
        &mut self,
        then: AfterCommit,
        result: Result<(), PgError>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        match result {
            Ok(()) => self.succeed_commit(then, out),
            Err(error) => self.fail_commit(then, error, out),
        }
    }

    /// Applies the successful commit's state transitions and resumes any trailing Query statements.
    fn succeed_commit(&mut self, then: AfterCommit, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.sync_replicated_catalog();
        let staged = match then {
            AfterCommit::QueryStatement { .. }
            | AfterCommit::QueryEnd { .. }
            | AfterCommit::Sync
            | AfterCommit::Execute { .. } => self.replicated_deferred_out.take(self.lease.as_ref()),
            _ => Vec::new(),
        };
        match then {
            AfterCommit::QueryStatement { mut query, tag, .. } => {
                self.change_settings(Transactional::commit);
                self.end();
                out.extend_from_slice(&staged);
                complete(out, &tag)?;
                query.at = query.at.saturating_add(1);
                self.run_query(query, None, out)
            }
            AfterCommit::QueryEnd { deferred, held, .. } => {
                self.change_settings(Transactional::commit);
                self.end();
                out.extend_from_slice(&staged);
                out.extend_from_slice(&deferred);
                drop(deferred);
                self.refund(held);
                Ok(Flow::Done)
            }
            AfterCommit::Sync => {
                self.change_settings(Transactional::commit);
                self.end();
                out.extend_from_slice(&staged);
                Ok(Flow::Done)
            }
            AfterCommit::Execute { tag, .. } => {
                self.change_settings(Transactional::commit);
                self.end();
                out.extend_from_slice(&staged);
                complete(out, &tag)?;
                self.pipelining = true;
                Ok(Flow::Done)
            }
            AfterCommit::CoalesceQuery { .. } => {
                self.change_settings(Transactional::commit);
                self.end();
                complete(out, "INSERT 0 1")?;
                Ok(Flow::Done)
            }
            AfterCommit::CoalesceSync { batch, row_portal } => {
                if let Some((name, charge)) = row_portal {
                    drop(name);
                    self.refund(charge);
                }
                self.drop_fused(*batch);
                self.change_settings(Transactional::commit);
                self.end();
                wire::message(out, b'2', |_| {})?;
                complete(out, "INSERT 0 1")?;
                Ok(Flow::Done)
            }
            AfterCommit::ReplicatedSimpleQuery { sql, held } => {
                let flow = self.run_simple_query_body(&sql, out);
                drop(sql);
                self.refund(held);
                let flow = flow?;
                self.launch_commit(flow, out)
            }
            AfterCommit::ReplicatedExtended { msg, held } => {
                let flow = self.dispatch_owned_extended(*msg, out);
                self.refund(held);
                let flow = flow?;
                self.launch_commit(flow, out)
            }
            AfterCommit::ReplicatedAgain { again, .. } => self.start_again(again, out),
            AfterCommit::ReplicatedRollback {
                query,
                from_execute,
                tag,
            } => {
                complete(out, tag)?;
                if from_execute {
                    self.pipelining = true;
                    Ok(Flow::Done)
                } else if let Some(mut query) = query {
                    query.at = query.at.saturating_add(1);
                    self.run_query(query, None, out)
                } else {
                    Ok(Flow::Done)
                }
            }
            AfterCommit::ReplicatedRefused {
                error,
                flow_on_done,
            } => {
                wire::error_response(out, &error)?;
                Ok(flow_on_done)
            }
            AfterCommit::DatabaseOp { .. }
            | AfterCommit::OnlineDdlSimple
            | AfterCommit::RemoteRpc(_)
            | AfterCommit::RemoteGather(_) => Ok(Flow::Done),
            AfterCommit::ReplicatedRoutedHome { stmt_sql, fences } => {
                self.set_route_fences(fences);
                let flow = self.in_order(out, |executor, out| {
                    let flow = executor.run_simple_query_body(&stmt_sql, out)?;
                    executor.launch_commit(flow, out)
                })?;
                if flow == Flow::Done && !self.routed_remaining.is_empty() {
                    return self.run_routed_simple_queue(out);
                }
                Ok(flow)
            }
        }
    }

    /// Reserves `Memory::Budget` room inside an active `FusedBatch` using Cormen §17.4 doubling
    /// grants with exact-deficit fallback (zero picked constants).
    fn reserve_fused_bytes(
        &self,
        batch: &mut FusedBatch,
        added_bytes: usize,
    ) -> Result<(), PgError> {
        self.reserve_session_bytes(
            &mut batch.held,
            &mut batch.bytes,
            &mut batch.charged,
            added_bytes,
        )
    }

    /// Reserves `Use::Sessions` budget room for buffered rows via the session's [`Lease`].
    fn reserve_session_bytes(
        &self,
        held: &mut HeldBytes,
        bytes: &mut usize,
        charged: &mut usize,
        added_bytes: usize,
    ) -> Result<(), PgError> {
        let needed = bytes.saturating_add(added_bytes);
        if needed <= *charged {
            *bytes = needed;
            return Ok(());
        }
        let deficit = needed.saturating_sub(*charged);
        let grant = deficit.max(*charged);
        if let Ok(charge) = self.lease_charge(grant) {
            held.add(charge);
            *charged = charged.saturating_add(grant);
            *bytes = needed;
            return Ok(());
        }
        if grant > deficit
            && let Ok(charge) = self.lease_charge(deficit)
        {
            held.add(charge);
            *charged = charged.saturating_add(deficit);
            *bytes = needed;
            return Ok(());
        }
        Err(PgError::error(SqlState::OUT_OF_MEMORY, "out of memory")
            .with_detail(format!("Failed on request of size {deficit}.")))
    }

    /// Scoped RAII variant of [`Self::reserve_session_bytes`] for stack-local row collection.
    fn reserve_scoped_session_bytes<'a>(
        &'a self,
        held: &mut ScopedLease<'a>,
        bytes: &mut usize,
        charged: &mut usize,
        added_bytes: usize,
    ) -> Result<(), PgError> {
        let needed = bytes.saturating_add(added_bytes);
        if needed <= *charged {
            *bytes = needed;
            return Ok(());
        }
        let deficit = needed.saturating_sub(*charged);
        let grant = deficit.max(*charged);
        if let Ok(charge) = self.lease_scoped(grant) {
            held.add(charge);
            *charged = charged.saturating_add(grant);
            *bytes = needed;
            return Ok(());
        }
        if grant > deficit
            && let Ok(charge) = self.lease_scoped(deficit)
        {
            held.add(charge);
            *charged = charged.saturating_add(deficit);
            *bytes = needed;
            return Ok(());
        }
        Err(PgError::error(SqlState::OUT_OF_MEMORY, "out of memory")
            .with_detail(format!("Failed on request of size {deficit}.")))
    }

    /// Records a completed fused row's portal in `self.portals` when inside an active block so
    /// subsequent `Describe`/`Close`/duplicate-`Bind` messages match PostgreSQL 19 verbatim.
    fn record_fused_portal(&mut self, portal: Option<(String, HeldBytes)>) {
        if self.block == Block::None {
            if let Some((name, charge)) = portal {
                drop(name);
                self.refund(charge);
            }
            return;
        }
        match portal {
            None => {
                self.insert_portal("", Portal::undefined());
            }
            Some((name, charge)) => {
                self.insert_portal(&name, Portal::done_with_charge(charge));
            }
        }
    }

    /// Materializes a pending unexecuted `Bind` into `self.portals` and emits its `BindComplete`.
    fn materialize_pending_bound(
        &mut self,
        plan: Arc<FusedInsertPlan>,
        range_epoch: u64,
        pending: PendingBound,
        mut carried_held: HeldBytes,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        let PendingBound {
            portal,
            values,
            bytes,
            portal_charge,
        } = pending;
        if self.block != Block::None {
            if carried_held.is_empty() {
                let extra_bytes = if !portal_charge.is_empty() {
                    bytes
                } else {
                    std::mem::size_of::<Portal>()
                        .saturating_add(portal.len())
                        .saturating_add(bytes)
                };
                match self.lease_charge(extra_bytes) {
                    Ok(charge) => carried_held.add(charge),
                    Err(err) => {
                        drop(values);
                        drop(portal);
                        self.refund(portal_charge);
                        self.refund(carried_held);
                        return Err(err);
                    }
                }
            }
            carried_held.add(portal_charge);
            self.insert_portal(
                &portal,
                Portal::fused_insert(plan, values, range_epoch, None, carried_held),
            );
        } else {
            drop(values);
            drop(portal);
            self.refund(portal_charge);
            self.refund(carried_held);
        }
        out.extend_from_slice(&wire::BIND_COMPLETE);
        Ok(())
    }

    /// Flushes any buffered homogeneous `INSERT` pipeline via `Connection::bulk_insert_rows`
    /// (`FkCheckMode::PerRow`), re-checking live `range_epoch` BEFORE writing so a split arriving
    /// while rows were buffered immediately re-routes (`AC-T1.14.2`).
    fn flush_fused(&mut self, out: &mut Vec<u8>) -> Result<FlushOutcome, PgError> {
        let Some(mut batch) = self.fused.take() else {
            return Ok(FlushOutcome::Done);
        };
        if batch.rows.is_empty() {
            let FusedBatch {
                prepared,
                plan,
                range_epoch,
                bound,
                fallback_charge,
                held,
                named_portals,
                rows,
                ..
            } = batch;
            drop(rows);
            drop(named_portals);
            drop(fallback_charge);
            self.unpin_prepared(prepared);
            if let Some(pending) = bound {
                if let Err(error) =
                    self.materialize_pending_bound(plan, range_epoch, pending, held, out)
                {
                    self.refused(&error, out)?;
                    return Ok(FlushOutcome::Refused);
                }
            } else {
                self.refund(held);
            }
            return Ok(FlushOutcome::Done);
        }

        let now_range_epoch = self.current_range_epoch();
        if now_range_epoch != 0 || batch.range_epoch != now_range_epoch {
            let range_plan = StatementKeyExtractor::extract_fused_insert(
                batch.plan.table_oid,
                &self.catalog,
                &batch.plan.col_attnums,
            );
            for row in &batch.rows {
                if let Err(error) = self.enforce_fused_insert_route(
                    &range_plan,
                    &batch.plan,
                    &row.values,
                    now_range_epoch,
                ) {
                    self.drop_fused(batch);
                    self.refused(&error, out)?;
                    return Ok(FlushOutcome::Refused);
                }
            }
            batch.range_epoch = now_range_epoch;
        }

        let Some(conn) = self.conn.as_ref().map(Arc::clone) else {
            self.drop_fused(batch);
            wire::error_response(out, &retired_connection_error())?;
            return Ok(FlushOutcome::Fatal);
        };
        let ready = self
            .ensure_transaction()
            .and_then(|()| self.take_snapshot())
            .is_ok();
        let bulk = if ready {
            conn.maybe_update_schema();
            if conn.schema_version() == batch.plan.schema_version {
                let cols: Vec<&str> = batch.plan.columns.iter().map(String::as_str).collect();
                Some(conn.bulk_insert_rows(
                    &batch.plan.table,
                    Some(&cols),
                    &batch.rows,
                    BulkInsertOpts {
                        fk_check_mode: FkCheckMode::PerRow,
                    },
                ))
            } else {
                // Before `replay_fused` opens a versioned statement savepoint on an unstarted
                // transaction, start the pager read so `Txn::schema_seen` reflects the newly
                // adopted schema cookie rather than a stale `Parse`-time header timestamp.
                if conn.transaction_id().is_none()
                    && let Ok(mut refresh) = conn.prepare("SELECT 1 FROM sqlite_schema LIMIT 1")
                {
                    let _ = refresh.run_ignore_rows();
                }
                None
            }
        } else {
            None
        };
        match bulk {
            Some(Ok(_)) => {
                let mut write_err = None;
                for row in batch.rows.drain(..) {
                    if let Err(err) =
                        wire::message(out, b'2', |_| {}).and_then(|()| complete(out, "INSERT 0 1"))
                    {
                        if let Some((name, charge)) = row.portal {
                            drop(name);
                            self.refund(charge);
                        }
                        write_err = Some(err);
                        break;
                    }
                    self.record_fused_portal(row.portal);
                }
                if let Some(err) = write_err {
                    self.drop_fused(batch);
                    return Err(err);
                }
                let FusedBatch {
                    prepared,
                    plan,
                    range_epoch,
                    rows,
                    bound,
                    named_portals,
                    fallback_charge,
                    held,
                    ..
                } = batch;
                // Free-before-refund: release row allocations before refunding `Budget` charges.
                drop(rows);
                drop(named_portals);
                drop(fallback_charge);
                self.refund(held);
                self.unpin_prepared(prepared);
                if let Some(pending) = bound
                    && let Err(error) = self.materialize_pending_bound(
                        plan,
                        range_epoch,
                        pending,
                        HeldBytes::ZERO,
                        out,
                    )
                {
                    self.refused(&error, out)?;
                    return Ok(FlushOutcome::Refused);
                }
                Ok(FlushOutcome::Done)
            }
            Some(Err(_)) | None => {
                // Replays sequentially when `schema_version` changed, transaction/snapshot setup
                // failed (preserving row 0's `BindComplete`), or `bulk_insert_rows` rolled back its
                // statement savepoint on error or `RowTaken`.
                let FusedBatch {
                    prepared,
                    plan,
                    rows,
                    bound,
                    named_portals,
                    fallback_charge,
                    held,
                    ..
                } = batch;
                drop(named_portals);
                self.unpin_prepared(prepared);
                let replay = Box::new(FusedReplay {
                    plan,
                    remaining: VecDeque::from(rows),
                    front_bind_emitted: false,
                    bound,
                    after: DeferredBarrier::None,
                    fallback_charge,
                    held,
                });
                match self.replay_fused(replay, None, out)? {
                    ReplayOutcome::Done(_) => Ok(FlushOutcome::Done),
                    ReplayOutcome::Refused => Ok(FlushOutcome::Refused),
                    ReplayOutcome::Waiting {
                        holder,
                        replay,
                        running,
                    } => Ok(FlushOutcome::Waiting {
                        holder,
                        replay,
                        running,
                    }),
                }
            }
        }
    }

    fn replay_fused(
        &mut self,
        mut replay: Box<FusedReplay>,
        mut running: Option<Box<Running>>,
        out: &mut Vec<u8>,
    ) -> Result<ReplayOutcome, PgError> {
        while !replay.remaining.is_empty() {
            if let Some(in_progress) = running.take() {
                match self.change(in_progress, out) {
                    Ok(()) => {
                        if let Some(row) = replay.remaining.pop_front()
                            && let Some((name, charge)) = row.portal
                        {
                            drop(name);
                            self.refund(charge);
                        }
                        replay.front_bind_emitted = false;
                        continue;
                    }
                    Err(Stop::Wait {
                        holder, running, ..
                    }) => {
                        return Ok(ReplayOutcome::Waiting {
                            holder,
                            replay,
                            running,
                        });
                    }
                    Err(Stop::Refused(error)) => {
                        self.drop_fused_replay(replay);
                        self.refused(&error, out)?;
                        return Ok(ReplayOutcome::Refused);
                    }
                    Err(
                        Stop::Copy(_)
                        | Stop::Commit { .. }
                        | Stop::CommitEnd
                        | Stop::ReplicatedOidFloor { .. }
                        | Stop::DatabaseOp(_),
                    ) => {
                        self.drop_fused_replay(replay);
                        self.refused(&internal("unexpected stop during fused replay"), out)?;
                        return Ok(ReplayOutcome::Refused);
                    }
                }
            }
            if !replay.front_bind_emitted {
                if let Err(err) = wire::message(out, b'2', |_| {}) {
                    self.drop_fused_replay(replay);
                    return Err(err);
                }
                let portal = replay
                    .remaining
                    .front_mut()
                    .and_then(|row| row.portal.take());
                self.record_fused_portal(portal);
                replay.front_bind_emitted = true;
            }
            let values = match replay.remaining.front() {
                Some(row) => row.values.clone(),
                None => break,
            };
            let ran = (|| -> Result<(), Stop> {
                self.ensure_transaction()?;
                self.take_snapshot()?;
                let stmt = self.begin_fused_change(Arc::clone(&replay.plan), values)?;
                self.change(stmt, out)
            })();
            match ran {
                Ok(()) => {
                    if let Some(row) = replay.remaining.pop_front()
                        && let Some((name, charge)) = row.portal
                    {
                        drop(name);
                        self.refund(charge);
                    }
                    replay.front_bind_emitted = false;
                }
                Err(Stop::Wait {
                    holder, running, ..
                }) => {
                    return Ok(ReplayOutcome::Waiting {
                        holder,
                        replay,
                        running,
                    });
                }
                Err(Stop::Refused(error)) => {
                    self.drop_fused_replay(replay);
                    self.refused(&error, out)?;
                    return Ok(ReplayOutcome::Refused);
                }
                Err(
                    Stop::Copy(_)
                    | Stop::Commit { .. }
                    | Stop::CommitEnd
                    | Stop::ReplicatedOidFloor { .. }
                    | Stop::DatabaseOp(_),
                ) => {
                    self.drop_fused_replay(replay);
                    self.refused(&internal("unexpected stop during fused replay"), out)?;
                    return Ok(ReplayOutcome::Refused);
                }
            }
        }
        let FusedReplay {
            plan,
            remaining,
            bound,
            after,
            fallback_charge,
            held,
            ..
        } = *replay;
        drop(remaining);
        drop(fallback_charge);
        self.refund(held);
        if let Some(pending) = bound
            && let Err(error) = self.materialize_pending_bound(
                plan,
                self.current_range_epoch(),
                pending,
                HeldBytes::ZERO,
                out,
            )
        {
            self.drop_deferred_barrier(after);
            self.refused(&error, out)?;
            return Ok(ReplayOutcome::Refused);
        }
        Ok(ReplayOutcome::Done(after))
    }

    fn suspend_fused(
        &mut self,
        holder: u64,
        mut replay: Box<FusedReplay>,
        running: Option<Box<Running>>,
        barrier: Result<DeferredBarrier, PgError>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        match barrier {
            Ok(after) => {
                replay.after = after;
                self.stopped = Some(Stopped {
                    work: Work::FusedReplay(replay),
                    holder,
                    running,
                });
                Ok(Flow::Waiting)
            }
            Err(error) => {
                if let Some(running) = running {
                    let undone_res = self.undo(*running);
                    self.drop_fused_replay(replay);
                    undone_res?;
                } else {
                    self.drop_fused_replay(replay);
                }
                self.refused(&error, out)?;
                Ok(Flow::Refused)
            }
        }
    }

    fn defer_bind(
        &self,
        portal: &str,
        statement: &str,
        raw: &[u8],
    ) -> Result<DeferredBarrier, PgError> {
        let bytes = portal
            .len()
            .saturating_add(statement.len())
            .saturating_add(raw.len());
        let held = self.lease_charge(bytes)?;
        Ok(DeferredBarrier::Bind {
            portal: portal.to_owned(),
            statement: statement.to_owned(),
            raw_values: raw.to_vec(),
            held,
        })
    }

    fn finish_deferred_barrier(
        &mut self,
        after: DeferredBarrier,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        match after {
            DeferredBarrier::None => Ok(Flow::Done),
            DeferredBarrier::Sync => self.finish_sync(out),
            DeferredBarrier::SimpleQuery { sql, held } => {
                let res = self.run_simple_query_body(&sql, out);
                drop(sql);
                self.refund(held);
                self.release_idle_lease();
                res
            }
            DeferredBarrier::Parse {
                statement,
                sql,
                types,
                held,
            } => {
                let res = self.parse(&statement, &sql, &types, out);
                drop(statement);
                drop(sql);
                drop(types);
                self.refund(held);
                let flow = self.finish_extended_unit(res, out);
                self.release_idle_lease();
                flow
            }
            DeferredBarrier::Bind {
                portal,
                statement,
                raw_values,
                held,
            } => {
                let res = self.bind(&portal, &statement, Values::from_bytes(&raw_values), out);
                drop(portal);
                drop(statement);
                drop(raw_values);
                self.refund(held);
                let flow = self.finish_extended_unit(res, out);
                self.release_idle_lease();
                flow
            }
            DeferredBarrier::Execute {
                portal,
                max_rows,
                held,
            } => {
                let ran = self.execute(&portal, max_rows, out);
                let flow = self.executed(&portal, ran, out);
                drop(portal);
                self.refund(held);
                self.release_idle_lease();
                flow
            }
            DeferredBarrier::Describe { object, held } => {
                let res = self.describe(object.as_ref(), out);
                drop(object);
                self.refund(held);
                let flow = self.finish_extended_unit(res, out);
                self.release_idle_lease();
                flow
            }
            DeferredBarrier::Close { object, held } => {
                let res = self.close(object.as_ref(), out);
                drop(object);
                self.refund(held);
                let flow = self.finish_extended_unit(res, out);
                self.release_idle_lease();
                flow
            }
        }
    }

    pub(super) fn finish_extended_unit(
        &mut self,
        done: Result<(), PgError>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        match done {
            Ok(()) => Ok(Flow::Done),
            Err(error) => self.refuse_or_replicate_oid(&error, Flow::Refused, out),
        }
    }

    fn run_simple_query_body(&mut self, sql: &str, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        // drop_unnamed_stmt (postgres.c:1067), and the transaction of messages no Sync has ended.
        self.prepared.clear_unnamed(self.lease.as_ref());
        if self.block == Block::Started {
            self.start_command()?;
        }
        let flow = match gram::parse_tree(sql.as_bytes()) {
            Ok(Parsed::Tree { tree, statements }) => {
                if statements.is_empty() {
                    wire::message(out, b'I', |_| {})?;
                }
                let query = Query {
                    sql: sql.to_owned(),
                    tree,
                    statements,
                    at: 0,
                    began: None,
                    until: None,
                };
                match self.try_coalesce_simple_query(query, out)? {
                    Ok(flow) => flow,
                    Err(query) => self.run_query(query, None, out)?,
                }
            }
            Ok(Parsed::Unported) => {
                if let Some(flow) = self.try_dispatch_online_ddl(sql, out)? {
                    return Ok(flow);
                }
                let err = PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    "a rule this statement needs has no ported action yet",
                );
                self.refuse_or_replicate_oid(&err, Flow::Done, out)?
            }
            Err(refused) => self.refuse_or_replicate_oid(&unparsed(refused), Flow::Done, out)?,
        };
        Ok(flow)
    }

    fn sync_coalesce_cache(&mut self, conn: &Arc<Connection>) -> u32 {
        conn.maybe_update_schema();
        let schema_version = conn.schema_version();
        if self.coalesce_cache.schema_version != Some(schema_version) {
            self.coalesce_cache = CoalesceSessionCache {
                schema_version: Some(schema_version),
                public_ns: self.catalog.namespace("public"),
                extended: None,
            };
        }
        schema_version
    }

    /// Strict fail-closed eligibility gate and submission for single-statement Simple Query
    /// autocommit `INSERT`s. Returns `Err(query)` whenever any exclusion triggers so the caller
    /// runs the normal per-session path unchanged.
    fn try_coalesce_simple_query(
        &mut self,
        query: Query,
        out: &mut Vec<u8>,
    ) -> Result<Result<Flow, Query>, PgError> {
        if self.coalescer.is_none()
            || self.async_commits
            || !self.default_gucs
            || self.block != Block::None
            || self.level != Level::ReadCommitted
            || query.statements.len() != 1
            || self.stopped.is_some()
            || self.copying.is_some()
            || self.committing.is_some()
        {
            return Ok(Err(query));
        }
        let Some(conn) = self.conn.as_ref().map(Arc::clone) else {
            return Ok(Err(query));
        };
        if !conn.get_auto_commit() {
            return Ok(Err(query));
        }
        let Some(&stmt_id) = query.statements.first() else {
            return Ok(Err(query));
        };
        if !is_plain_single_row_insert_ast(&query.tree, stmt_id) {
            return Ok(Err(query));
        }

        let _schema_version = self.sync_coalesce_cache(&conn);
        let Some(public_ns) = self.coalesce_cache.public_ns else {
            return Ok(Err(query));
        };

        let now = (self.clock)();
        let prepared_row = {
            let session = self.analysis(Some(now));
            let Ok(analyzed) = analyze(&query.tree, stmt_id, &session, &[]) else {
                return Ok(Err(query));
            };
            let Some((relation_oid, target_columns)) = eligible_simple_insert_target(&analyzed)
            else {
                return Ok(Err(query));
            };
            let Some((ns_oid, relname)) = self.catalog.name(relation_oid) else {
                return Ok(Err(query));
            };
            if ns_oid != public_ns {
                return Ok(Err(query));
            }
            let Some(staging) = check_table_eligibility(&conn, &relname, &target_columns) else {
                return Ok(Err(query));
            };
            let Some(table) = analyzed.tables.first() else {
                return Ok(Err(query));
            };
            let mut row = Vec::with_capacity(analyzed.targets.len());
            for target in &analyzed.targets {
                let Some(col) = target
                    .attnum
                    .checked_sub(1)
                    .and_then(|i| table.columns.get(i))
                else {
                    return Ok(Err(query));
                };
                let Ok(value) =
                    amphora_pg_analysis::func::eval(&analyzed.exprs, target.expr, &session, &[])
                else {
                    return Ok(Err(query));
                };
                let stored = match value {
                    None => Value::Null,
                    Some(val) => match to_engine(col.type_oid, &val) {
                        Ok(stored) => stored,
                        Err(_) => return Ok(Err(query)),
                    },
                };
                row.push(stored);
            }
            (ns_oid, relation_oid, relname, target_columns, staging, row)
        };

        let (ns_oid, relation_oid, relname, target_columns, staging, row) = prepared_row;
        let key = build_wave_key(
            ns_oid,
            relation_oid,
            relname,
            target_columns,
            staging.schema_version,
            WaveSession {
                effective_role: &self.role,
                search_path: self.path.fetch(true),
                foreign_keys_enabled: conn.foreign_keys_enabled(),
            },
        );
        self.close_portal("");
        let Some(coalescer) = self.coalescer.as_ref() else {
            return Ok(Err(query));
        };
        match coalescer.submit(&key, row, staging) {
            Ok(ticket) => {
                self.committing = Some(Box::new(Committing {
                    state: CommitState::Coalesced(ticket),
                    then: AfterCommit::CoalesceQuery { query },
                }));
                Ok(Ok(Flow::Committing))
            }
            Err(error) => {
                self.refused(&error, out)?;
                Ok(Ok(Flow::Done))
            }
        }
    }

    /// Strict fail-closed eligibility gate and submission for single-statement Extended Query
    /// autocommit `INSERT` (`[Parse] + Bind + Execute + Sync`).
    fn try_coalesce_extended_sync(&mut self, out: &mut Vec<u8>) -> Result<Option<Flow>, PgError> {
        if self.coalescer.is_none()
            || self.async_commits
            || !self.default_gucs
            || self.block != Block::Started
            || self.level != Level::ReadCommitted
            || !self.portals.is_empty()
            || !self.fresh.is_empty()
            || self.stopped.is_some()
            || self.copying.is_some()
            || self.committing.is_some()
        {
            return Ok(None);
        }
        let Some(batch) = self.fused.as_ref() else {
            return Ok(None);
        };
        if batch.rows.len() != 1 || batch.bound.is_some() {
            return Ok(None);
        }
        let plan = Arc::clone(&batch.plan);
        let Some(conn) = self.conn.as_ref().map(Arc::clone) else {
            return Ok(None);
        };
        if !conn.get_auto_commit() {
            return Ok(None);
        }
        let cur_schema_version = self.sync_coalesce_cache(&conn);
        if plan.schema_version != cur_schema_version {
            return Ok(None);
        }

        let fk_enabled = conn.foreign_keys_enabled();
        let cache_hit = self.coalesce_cache.extended.as_ref().is_some_and(|cached| {
            cached.staging.schema_version == cur_schema_version
                && cached.key.foreign_keys_enabled == fk_enabled
                && cached
                    .plan
                    .upgrade()
                    .is_some_and(|p| Arc::ptr_eq(&p, &plan))
        });

        if !cache_hit {
            if plan
                .cells
                .iter()
                .any(|(type_oid, _)| is_guc_sensitive_type(*type_oid))
            {
                return Ok(None);
            }
            let Some(public_ns) = self.coalesce_cache.public_ns else {
                return Ok(None);
            };
            let resolved = self
                .path
                .namespaces(amphora_pg_catalog::Kind::Relation)
                .find_map(|ns| self.catalog.relation(ns, &plan.table).map(|oid| (ns, oid)));
            let Some((ns_oid, relation_oid)) = resolved else {
                return Ok(None);
            };
            if ns_oid != public_ns {
                return Ok(None);
            }
            let Some(staging) = check_table_eligibility(&conn, &plan.table, &plan.columns) else {
                return Ok(None);
            };
            if staging.schema_version != cur_schema_version {
                return Ok(None);
            }
            let key = build_wave_key(
                ns_oid,
                relation_oid,
                plan.table.clone(),
                plan.columns.clone(),
                staging.schema_version,
                WaveSession {
                    effective_role: &self.role,
                    search_path: self.path.fetch(true),
                    foreign_keys_enabled: fk_enabled,
                },
            );
            self.coalesce_cache.extended = Some(CachedExtendedCoalesce {
                plan: Arc::downgrade(&plan),
                key,
                staging,
            });
        }

        let Some(mut batch) = self.fused.take() else {
            return Ok(None);
        };
        let Some(FusedRow { values, portal }) = batch.rows.pop() else {
            self.fused = Some(batch);
            return Ok(None);
        };
        // Release the session-side `Use::Sessions` staging charge before taking `Use::Queues` so
        // tight memory budgets never double-charge a queued row.
        batch.fallback_charge = None;
        self.refund(batch.held.take());
        batch.bytes = 0;
        batch.charged = 0;
        self.release_idle_lease();

        let submitted = match (&self.coalescer, &self.coalesce_cache.extended) {
            (Some(coalescer), Some(cached)) => {
                coalescer.submit(&cached.key, values, cached.staging)
            }
            _ => {
                batch.rows.push(FusedRow { values, portal });
                self.fused = Some(batch);
                return Ok(None);
            }
        };
        match submitted {
            Ok(ticket) => {
                self.committing = Some(Box::new(Committing {
                    state: CommitState::Coalesced(ticket),
                    then: AfterCommit::CoalesceSync {
                        batch: Box::new(batch),
                        row_portal: portal,
                    },
                }));
                Ok(Some(Flow::Committing))
            }
            Err(error) => {
                if let Some((name, charge)) = portal {
                    drop(name);
                    self.refund(charge);
                }
                self.drop_fused(batch);
                wire::message(out, b'2', |_| {})?;
                self.refused(&error, out)?;
                Ok(Some(Flow::Done))
            }
        }
    }

    fn finish_coalesced_outcome(
        &mut self,
        then: AfterCommit,
        outcome: CoalesceOutcome,
        charge: Option<Charge>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        match outcome {
            CoalesceOutcome::Committed { rows, fence } => {
                drop(charge);
                // Made on the coalescer's connection: this session's answers wait for it, and its
                // later statements read it, as they do a commit of its own.
                if let Some(conn) = &self.conn {
                    conn.depend_on_commit(fence).map_err(engine)?;
                }
                match then {
                    AfterCommit::CoalesceQuery { .. } => {
                        self.change_settings(Transactional::commit);
                        self.end();
                        complete(out, &format!("INSERT 0 {rows}"))?;
                        Ok(Flow::Done)
                    }
                    AfterCommit::CoalesceSync { batch, row_portal } => {
                        if let Some((name, charge)) = row_portal {
                            drop(name);
                            self.refund(charge);
                        }
                        self.drop_fused(*batch);
                        self.change_settings(Transactional::commit);
                        self.end();
                        wire::message(out, b'2', |_| {})?;
                        complete(out, &format!("INSERT 0 {rows}"))?;
                        Ok(Flow::Done)
                    }
                    other => self.succeed_commit(other, out),
                }
            }
            CoalesceOutcome::RowError(error) => {
                drop(charge);
                match then {
                    AfterCommit::CoalesceQuery { .. } => {
                        self.end();
                        wire::error_response(out, &error)?;
                        Ok(Flow::Done)
                    }
                    AfterCommit::CoalesceSync { batch, row_portal } => {
                        if let Some((name, charge)) = row_portal {
                            drop(name);
                            self.refund(charge);
                        }
                        self.drop_fused(*batch);
                        self.end();
                        wire::message(out, b'2', |_| {})?;
                        wire::error_response(out, &error)?;
                        Ok(Flow::Done)
                    }
                    other => self.fail_commit(other, error, out),
                }
            }
            CoalesceOutcome::CommitError(error) => {
                drop(charge);
                match then {
                    AfterCommit::CoalesceQuery { .. } => {
                        self.end();
                        wire::error_response(out, &error)?;
                        Ok(Flow::Done)
                    }
                    AfterCommit::CoalesceSync { batch, row_portal } => {
                        if let Some((name, charge)) = row_portal {
                            drop(name);
                            self.refund(charge);
                        }
                        self.drop_fused(*batch);
                        self.end();
                        wire::message(out, b'2', |_| {})?;
                        complete(out, "INSERT 0 1")?;
                        wire::error_response(out, &error)?;
                        Ok(Flow::Done)
                    }
                    other => self.fail_commit(other, error, out),
                }
            }
            CoalesceOutcome::Fallback(values) => match then {
                AfterCommit::CoalesceQuery { query } => {
                    drop(values);
                    drop(charge);
                    let flow = self.run_query(query, None, out)?;
                    self.launch_commit(flow, out)
                }
                AfterCommit::CoalesceSync {
                    mut batch,
                    row_portal,
                } => {
                    batch.rows.push(FusedRow {
                        values,
                        portal: row_portal,
                    });
                    batch.fallback_charge = charge;
                    self.fused = Some(*batch);
                    let flow = match self.flush_fused(out)? {
                        FlushOutcome::Done => self.finish_sync(out)?,
                        FlushOutcome::Refused => Flow::Done,
                        FlushOutcome::Fatal => Flow::Fatal,
                        FlushOutcome::Waiting {
                            holder,
                            replay,
                            running,
                        } => self.suspend_fused(
                            holder,
                            replay,
                            running,
                            Ok(DeferredBarrier::Sync),
                            out,
                        )?,
                    };
                    self.launch_commit(flow, out)
                }
                other => {
                    drop(values);
                    drop(charge);
                    self.fail_commit(other, internal("unexpected coalesced fallback"), out)
                }
            },
            CoalesceOutcome::WorkerUnwound => {
                self.drop_after_commit(then);
                drop(charge);
                self.retire();
                wire::error_response(out, &retired_connection_error())?;
                Ok(Flow::Fatal)
            }
            CoalesceOutcome::NoWorker(reason) => {
                drop(charge);
                let error = PgError::error(SqlState::OUT_OF_MEMORY, reason);
                self.fail_commit(then, error, out)
            }
        }
    }

    fn finish_sync(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.in_order(out, Self::end_cycle)
    }

    fn end_cycle(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if matches!(self.block, Block::Started | Block::Implicit) {
            if self.in_active_txn() && self.has_async_commit() {
                self.committing = Some(Box::new(Committing {
                    state: CommitState::Queued,
                    then: AfterCommit::Sync,
                }));
                return self.launch_commit(Flow::Committing, out);
            }
            if !self.replicated_deferred_out.is_empty() {
                let deferred = self.replicated_deferred_out.take(self.lease.as_ref());
                out.extend_from_slice(&deferred);
            }
            if let Err(error) = self.commit_block() {
                wire::error_response(out, &error)?;
            }
        } else if self.block != Block::Explicit {
            self.replicated_rp = None;
            self.release_idle_lease();
        } else {
            self.replicated_rp = None;
            if self.shrink_empty_scratch()
                && let Some(lease) = &self.lease
            {
                lease.release();
            }
        }
        Ok(Flow::Done)
    }

    fn dispatch_owned_extended(
        &mut self,
        msg: OwnedExtendedMessage,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let res = match msg {
            OwnedExtendedMessage::Parse {
                statement,
                sql,
                types,
            } => self.extended_immediate(
                Message::Parse {
                    statement: &statement,
                    sql: &sql,
                    types,
                },
                out,
            ),
            OwnedExtendedMessage::Bind {
                portal,
                statement,
                raw_values,
            } => self.extended_immediate(
                Message::Bind {
                    portal: &portal,
                    statement: &statement,
                    values: Values::from_bytes(&raw_values),
                },
                out,
            ),
            OwnedExtendedMessage::Describe(object) => {
                self.extended_immediate(Message::Describe(object.as_ref()), out)
            }
            OwnedExtendedMessage::Execute { portal, max_rows } => self.extended_immediate(
                Message::Execute {
                    portal: &portal,
                    max_rows,
                },
                out,
            ),
            OwnedExtendedMessage::Close(object) => {
                self.extended_immediate(Message::Close(object.as_ref()), out)
            }
        };
        self.replicated_rp = None;
        res
    }

    /// Whether the replies `step` made wait for the commit of the implicit transaction it left
    /// open: from its first write on, all of them, for the client reads them in order. The answer
    /// that begins a COPY doesn't, nor what came before it: the client sends no data until then.
    fn holds_replies(&self, flow: Flow) -> bool {
        self.replica.is_some()
            && flow != Flow::CopyIn
            && matches!(self.block, Block::Started | Block::Implicit)
            && (self.replicated_spec.is_some() || self.committing.is_some())
    }

    /// Runs one step of the protocol and leaves in `out` what the client may read now: what `step`
    /// wrote, behind the replies held before it, or neither while they are held. The one place held
    /// replies leave by, so they keep the order PostgreSQL gives them (REL_19_0
    /// doc/src/sgml/protocol.sgml, "Pipelining"), an ErrorResponse's included.
    fn in_order(
        &mut self,
        out: &mut Vec<u8>,
        step: impl FnOnce(&mut Self, &mut Vec<u8>) -> Result<Flow, PgError>,
    ) -> Result<Flow, PgError> {
        let sent = out.len();
        let mut flow = step(self, out)?;
        if self.holds_replies(flow) {
            let held = match out.get(sent..) {
                Some(made) => self.append_replicated_deferred(made),
                None => Ok(()),
            };
            match held {
                Ok(()) => {
                    out.truncate(sent);
                    return Ok(flow);
                }
                // Its commit is under way, so it can't be refused any more: what there is no room
                // to hold goes now, which 19 does with every reply, and can't be made again.
                Err(_) if self.committing.is_some() => self.replicated_lone = None,
                Err(error) => {
                    out.truncate(sent);
                    flow = self.refuse_or_replicate_oid(&error, Flow::Refused, out)?;
                }
            }
        }
        if !self.replicated_deferred_out.is_empty() {
            let mut ordered = self.replicated_deferred_out.take(self.lease.as_ref());
            ordered.extend_from_slice(out.get(sent..).unwrap_or_default());
            out.truncate(sent);
            out.extend_from_slice(&ordered);
        }
        Ok(flow)
    }

    /// What to run again for a transaction `then` would have ended, its commit refused: one the
    /// server began itself, under READ COMMITTED, with nothing of it answered. 19 waits there for the
    /// session that holds the row and judges the version it left (`EvalPlanQual`,
    /// src/backend/executor/execMain.c), so it never answers 40001; here the statement runs again
    /// on that version. Each try follows another session's commit, and comes a quorum round trip
    /// after it. None is begun once the group's own deadline for an operation has gone by since the
    /// first refusal: the refusal is then the answer.
    fn again(
        &mut self,
        then: AfterCommit,
        refused: &amphora_api::Refusal,
    ) -> Result<Again, Box<AfterCommit>> {
        if !matches!(refused, amphora_api::Refusal::Serialization { .. })
            || is_stale_range_refusal(refused)
            || !self.level.statement_snapshots()
        {
            return Err(Box::new(then));
        }
        let deadline = self.replicated_deadline();
        let open = |until: &mut Option<Instant>| Instant::now() < *until.get_or_insert(deadline);
        match then {
            AfterCommit::QueryEnd {
                mut query,
                mut deferred,
                held,
            } => match query.began {
                Some(began) if open(&mut query.until) => {
                    deferred.truncate(began.answered);
                    if self.append_replicated_deferred(&deferred).is_err() {
                        return Err(Box::new(AfterCommit::QueryEnd {
                            query,
                            deferred,
                            held,
                        }));
                    }
                    drop(deferred);
                    self.refund(held);
                    query.at = began.at;
                    Ok(Again::Query(query))
                }
                _ => Err(Box::new(AfterCommit::QueryEnd {
                    query,
                    deferred,
                    held,
                })),
            },
            AfterCommit::Sync => {
                let Some(mut lone) = self.replicated_lone.take() else {
                    return Err(Box::new(AfterCommit::Sync));
                };
                if open(&mut lone.until) {
                    Ok(Again::Execute(lone))
                } else {
                    Err(Box::new(AfterCommit::Sync))
                }
            }
            then => Err(Box::new(then)),
        }
    }

    /// Answers a refused commit, or waits for the point to run its transaction again at.
    fn try_again(
        &mut self,
        then: AfterCommit,
        refusal: amphora_api::Refusal,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        if let Some(conflict) = decode_pg_intent_conflict(&refusal)
            && let Some(hub) = self
                .databases
                .as_ref()
                .and_then(|dbs| dbs.remote_hub().cloned())
            && let Some(home) = self
                .database_target
                .as_ref()
                .map(DatabaseTarget::home_group)
        {
            let _ = hub.resolve_pg_intent_via_anchor(
                self.session_database_name(),
                home,
                &conflict,
                self.effective_deadline(),
            );
        }
        let again = match self.again(then, &refusal) {
            Ok(again) => again,
            Err(then) => return self.fail_commit(*then, refusal_to_pg_error(refusal), out),
        };
        let refused = refusal_to_pg_error(refusal);
        let Some(rep) = self.replica.clone() else {
            return self.fail_commit(
                AfterCommit::ReplicatedAgain { again, refused },
                internal("a replicated commit without a replica"),
                out,
            );
        };
        match rep.handle.read_index_async(self.replicated_deadline()) {
            Ok(waiter) => {
                self.committing = Some(Box::new(Committing {
                    state: CommitState::RaftReadIndex {
                        waiter,
                        settled: None,
                    },
                    then: AfterCommit::ReplicatedAgain { again, refused },
                }));
                Ok(Flow::Committing)
            }
            Err(error) => self.fail_commit(
                AfterCommit::ReplicatedAgain { again, refused },
                refusal_to_pg_error(error),
                out,
            ),
        }
    }

    /// Runs a refused transaction again at the point just read.
    fn start_again(&mut self, again: Again, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        match again {
            Again::Query(query) => {
                let point = self.replicated_rp;
                let fences = std::mem::take(&mut self.route_fences);
                self.end();
                self.replicated_rp = point;
                self.route_fences = fences;
                self.run_query(query, None, out)
            }
            Again::Execute(lone) => {
                self.replicated_deferred_out.clear(self.lease.as_ref());
                let ready = match self.portals.remove(&lone.portal) {
                    Some(mut portal) => {
                        let ready = portal.rewind();
                        self.insert_portal(&lone.portal, portal);
                        ready
                    }
                    None => false,
                };
                if !ready {
                    let error = internal("a portal to run again is gone");
                    return self.refuse_or_replicate_oid(&error, Flow::Done, out);
                }
                // Its replies are held before its commit is proposed, while it can still be refused.
                let ran = self.in_order(out, |executor, out| {
                    executor.extended_execute(&lone.portal, lone.max_rows, out)
                })?;
                let flow = match ran {
                    Flow::Done => {
                        if let Some(next) = self.replicated_lone.as_mut() {
                            next.until = lone.until;
                        }
                        self.finish_sync(out)?
                    }
                    // Its Sync has come: nothing is left to skip.
                    Flow::Refused => Flow::Done,
                    flow => flow,
                };
                Ok(flow)
            }
        }
    }

    fn extended_immediate(
        &mut self,
        message: Message<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        self.in_order(out, |executor, out| executor.extended_message(message, out))
    }

    fn extended_message(
        &mut self,
        message: Message<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        self.sync_replicated_catalog();
        match message {
            Message::Bind {
                portal,
                statement,
                values,
            } => self.extended_bind(portal, statement, values, out),
            Message::Execute { portal, max_rows } => self.extended_execute(portal, max_rows, out),
            Message::Parse {
                statement,
                sql,
                types,
            } => {
                match self.flush_fused(out)? {
                    FlushOutcome::Done => {}
                    FlushOutcome::Refused => return Ok(Flow::Refused),
                    FlushOutcome::Fatal => return Ok(Flow::Fatal),
                    FlushOutcome::Waiting {
                        holder,
                        replay,
                        running,
                    } => {
                        let bytes = statement
                            .len()
                            .saturating_add(sql.len())
                            .saturating_add(std::mem::size_of_val(types.as_slice()));
                        let barrier = self.lease_charge(bytes).map(|held| DeferredBarrier::Parse {
                            statement: statement.to_owned(),
                            sql: sql.to_owned(),
                            types,
                            held,
                        });
                        return self.suspend_fused(holder, replay, running, barrier, out);
                    }
                }
                let done = self.parse(statement, sql, &types, out);
                self.finish_extended_unit(done, out)
            }
            Message::Describe(object) => {
                match self.flush_fused(out)? {
                    FlushOutcome::Done => {}
                    FlushOutcome::Refused => return Ok(Flow::Refused),
                    FlushOutcome::Fatal => return Ok(Flow::Fatal),
                    FlushOutcome::Waiting {
                        holder,
                        replay,
                        running,
                    } => {
                        let (owned, bytes) = match object {
                            Object::Statement(name) => {
                                (OwnedObject::Statement(name.to_owned()), name.len())
                            }
                            Object::Portal(name) => {
                                (OwnedObject::Portal(name.to_owned()), name.len())
                            }
                        };
                        let barrier =
                            self.lease_charge(bytes)
                                .map(|held| DeferredBarrier::Describe {
                                    object: owned,
                                    held,
                                });
                        return self.suspend_fused(holder, replay, running, barrier, out);
                    }
                }
                let done = self.describe(object, out);
                self.finish_extended_unit(done, out)
            }
            Message::Close(object) => {
                match self.flush_fused(out)? {
                    FlushOutcome::Done => {}
                    FlushOutcome::Refused => return Ok(Flow::Refused),
                    FlushOutcome::Fatal => return Ok(Flow::Fatal),
                    FlushOutcome::Waiting {
                        holder,
                        replay,
                        running,
                    } => {
                        let (owned, bytes) = match object {
                            Object::Statement(name) => {
                                (OwnedObject::Statement(name.to_owned()), name.len())
                            }
                            Object::Portal(name) => {
                                (OwnedObject::Portal(name.to_owned()), name.len())
                            }
                        };
                        let barrier = self.lease_charge(bytes).map(|held| DeferredBarrier::Close {
                            object: owned,
                            held,
                        });
                        return self.suspend_fused(holder, replay, running, barrier, out);
                    }
                }
                let done = self.close(object, out);
                self.finish_extended_unit(done, out)
            }
        }
    }

    fn extended_bind(
        &mut self,
        portal: &str,
        statement: &str,
        values: Values<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let raw = values.into_bytes();
        let now_range_epoch = self.current_range_epoch();
        // A READ ONLY transaction's INSERT goes through Bind, which refuses it.
        // In replicated mode or once ranges/local_holders are active (`range_epoch != 0`), skip
        // local `FusedBatch` buffering so every write routes live.
        let candidate = if self.block == Block::Failed
            || self.read_only
            || self.replica.is_some()
            || now_range_epoch != 0
        {
            None
        } else {
            self.fetched_id(statement).ok().and_then(|prepared_id| {
                let prepared = self.prepared.get(prepared_id)?;
                let plan = prepared.fused.as_ref().map(Arc::clone)?;
                let schema_ok = self.conn_opt().is_some_and(|conn| {
                    conn.maybe_update_schema();
                    conn.schema_version() == plan.schema_version
                });
                if schema_ok {
                    Some((prepared_id, plan))
                } else {
                    None
                }
            })
        };

        let must_flush = match (&self.fused, &candidate) {
            (None, _) => false,
            (Some(_), None) => true,
            (Some(batch), Some((prepared_id, _))) => {
                batch.bound.is_some()
                    || batch.prepared != *prepared_id
                    || batch.range_epoch != now_range_epoch
                    || (!portal.is_empty()
                        && (self.portals.contains_key(portal)
                            || batch.named_portals.contains(portal)))
            }
        };
        if must_flush {
            match self.flush_fused(out)? {
                FlushOutcome::Done => {}
                FlushOutcome::Refused => return Ok(Flow::Refused),
                FlushOutcome::Fatal => return Ok(Flow::Fatal),
                FlushOutcome::Waiting {
                    holder,
                    replay,
                    running,
                } => {
                    let barrier = self.defer_bind(portal, statement, raw);
                    return self.suspend_fused(holder, replay, running, barrier, out);
                }
            }
        }

        let Some((prepared_id, plan)) =
            candidate.filter(|_| portal.is_empty() || !self.portals.contains_key(portal))
        else {
            let done = self.bind(portal, statement, Values::from_bytes(raw), out);
            return self.finish_extended_unit(done, out);
        };

        let decoded = self
            .prepared
            .get(prepared_id)
            .ok_or_else(|| internal("prepared statement disappeared during fused bind"))
            .and_then(|prepared| {
                self.decode_fused_bind(prepared, &plan, portal, Values::from_bytes(raw))
            });
        let row_values = match decoded {
            Ok(row) => row,
            Err(_) => {
                // Flush any previously buffered rows FIRST so earlier Executes emit their
                // `BindComplete + CommandComplete` (or earlier error) before this Bind fails.
                match self.flush_fused(out)? {
                    FlushOutcome::Done => {
                        let done = self.bind(portal, statement, Values::from_bytes(raw), out);
                        return self.finish_extended_unit(done, out);
                    }
                    FlushOutcome::Refused => return Ok(Flow::Refused),
                    FlushOutcome::Fatal => return Ok(Flow::Fatal),
                    FlushOutcome::Waiting {
                        holder,
                        replay,
                        running,
                    } => {
                        let barrier = self.defer_bind(portal, statement, raw);
                        return self.suspend_fused(holder, replay, running, barrier, out);
                    }
                }
            }
        };

        let pending_bytes = stored_row_bytes(&row_values);
        let row_size = fused_row_bytes(&plan, &row_values);
        let portal_size = if portal.is_empty() {
            0
        } else {
            std::mem::size_of::<Portal>().saturating_add(portal.len())
        };

        let mut portal_charge = HeldBytes::ZERO;
        if let Some(mut batch) = self.fused.take() {
            let reserved = self
                .reserve_fused_bytes(&mut batch, row_size)
                .and_then(|()| {
                    if portal_size > 0 {
                        self.lease_charge(portal_size)
                    } else {
                        Ok(HeldBytes::ZERO)
                    }
                });
            match reserved {
                Ok(p_charge) => {
                    portal_charge = p_charge;
                    self.fused = Some(batch);
                }
                Err(_) if !batch.rows.is_empty() => {
                    self.fused = Some(batch);
                    match self.flush_fused(out)? {
                        FlushOutcome::Done => {}
                        FlushOutcome::Refused => return Ok(Flow::Refused),
                        FlushOutcome::Fatal => return Ok(Flow::Fatal),
                        FlushOutcome::Waiting {
                            holder,
                            replay,
                            running,
                        } => {
                            let barrier = self.defer_bind(portal, statement, raw);
                            return self.suspend_fused(holder, replay, running, barrier, out);
                        }
                    }
                }
                Err(_) => {
                    drop(row_values);
                    self.drop_fused(batch);
                    let done = self.bind(portal, statement, Values::from_bytes(raw), out);
                    return self.finish_extended_unit(done, out);
                }
            }
        }

        if self.fused.is_none() {
            let initial = std::mem::size_of::<FusedBatch>().saturating_add(row_size);
            let Ok(batch_charge) = self.lease_charge(initial) else {
                drop(row_values);
                let done = self.bind(portal, statement, Values::from_bytes(raw), out);
                return self.finish_extended_unit(done, out);
            };
            if portal_size > 0 {
                match self.lease_charge(portal_size) {
                    Ok(charge) => portal_charge = charge,
                    Err(_) => {
                        drop(row_values);
                        self.refund(batch_charge);
                        let done = self.bind(portal, statement, Values::from_bytes(raw), out);
                        return self.finish_extended_unit(done, out);
                    }
                }
            }
            if let Err(error) = self.start_command().and_then(|()| self.take_snapshot()) {
                drop(row_values);
                self.refund(batch_charge);
                self.refund(portal_charge);
                self.refused(&error, out)?;
                return Ok(Flow::Refused);
            }
            if portal.is_empty() {
                self.close_portal("");
            }
            self.prepared.pin(prepared_id);
            self.fused = Some(FusedBatch {
                prepared: prepared_id,
                plan,
                range_epoch: now_range_epoch,
                rows: Vec::new(),
                bound: Some(PendingBound {
                    portal: portal.to_owned(),
                    values: row_values,
                    bytes: pending_bytes,
                    portal_charge,
                }),
                named_portals: BTreeSet::new(),
                bytes: initial,
                charged: initial,
                fallback_charge: None,
                held: batch_charge,
            });
            return Ok(Flow::Done);
        }

        if self.start_command().is_err() {
            // Never discard prior deferred rows without emitting their replies: flush first, then
            // handle this Bind via the standard non-fused path.
            drop(row_values);
            self.refund(portal_charge);
            return match self.flush_fused(out)? {
                FlushOutcome::Done => {
                    let done = self.bind(portal, statement, Values::from_bytes(raw), out);
                    self.finish_extended_unit(done, out)
                }
                FlushOutcome::Refused => Ok(Flow::Refused),
                FlushOutcome::Fatal => Ok(Flow::Fatal),
                FlushOutcome::Waiting {
                    holder,
                    replay,
                    running,
                } => {
                    let barrier = self.defer_bind(portal, statement, raw);
                    self.suspend_fused(holder, replay, running, barrier, out)
                }
            };
        }
        if portal.is_empty() {
            self.close_portal("");
        }
        if let Some(batch) = self.fused.as_mut() {
            batch.bound = Some(PendingBound {
                portal: portal.to_owned(),
                values: row_values,
                bytes: pending_bytes,
                portal_charge,
            });
        }
        Ok(Flow::Done)
    }

    fn extended_execute(
        &mut self,
        portal: &str,
        max_rows: i32,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        if max_rows == 0
            && self.block != Block::Failed
            && self.fused.as_ref().is_some_and(|batch| {
                batch
                    .bound
                    .as_ref()
                    .is_some_and(|pending| pending.portal == portal)
            })
            && self.start_command().is_ok()
            && let Some(batch) = self.fused.as_mut()
            && let Some(pending) = batch.bound.take()
        {
            let row_portal = if pending.portal.is_empty() {
                pending.portal_charge.refund(self.lease.as_ref());
                None
            } else {
                batch.named_portals.insert(pending.portal.clone());
                Some((pending.portal, pending.portal_charge))
            };
            batch.rows.push(FusedRow {
                values: pending.values,
                portal: row_portal,
            });
            self.pipelining = true;
            return Ok(Flow::Done);
        }
        match self.flush_fused(out)? {
            FlushOutcome::Done => {}
            FlushOutcome::Refused => return Ok(Flow::Refused),
            FlushOutcome::Fatal => return Ok(Flow::Fatal),
            FlushOutcome::Waiting {
                holder,
                replay,
                running,
            } => {
                let barrier =
                    self.lease_charge(portal.len())
                        .map(|held| DeferredBarrier::Execute {
                            portal: portal.to_owned(),
                            max_rows,
                            held,
                        });
                return self.suspend_fused(holder, replay, running, barrier, out);
            }
        }
        // Nothing of the cycle is held, so this Execute's own write would be all there is to run
        // again.
        let first = self.replicated_spec.is_none() && self.replicated_deferred_out.is_empty();
        let ran = self.execute(portal, max_rows, out);
        if first && ran.is_ok() && self.replicated_spec.is_some() && self.may_try_again() {
            self.replicated_lone = Some(LoneExecute {
                portal: portal.to_owned(),
                max_rows,
                until: None,
            });
        }
        let flow = self.executed(portal, ran, out)?;
        self.launch_commit(flow, out)
    }
}

enum ReplayOutcome {
    Done(DeferredBarrier),
    Refused,
    Waiting {
        holder: u64,
        replay: Box<FusedReplay>,
        running: Option<Box<Running>>,
    },
}

/// A client that goes away mid-transaction leaves none of its writes (`AbortOutOfAnyTransaction` as a
/// backend exits, REL_19_0 src/backend/access/transam/xact.c).
impl Drop for Executor {
    fn drop(&mut self) {
        self.clear_fused();
        if let Some(committing) = self.committing.take() {
            // While a commit is in flight on a worker thread, the worker owns `conn` until its
            // commit (and rollback on error) completes; dropping `committing` marks the slot
            // `Abandoned` so the worker drops its `Arc<Connection>` cleanly without waking.
            match committing.state {
                CommitState::InFlight(mut pending) => {
                    // The programs kept on `conn` go with the commit, let go by the worker
                    // once it has ended, never beside it on this thread: those of its prepared
                    // statements, and of those only an open portal still holds.
                    pending.held = self.prepared.take_all_kept();
                    drop(pending);
                    self.drop_after_commit(committing.then);
                    self.block = Block::None;
                    self.queried = false;
                    self.clear_portals();
                    self.fresh.clear();
                    self.change_settings(Transactional::rollback);
                    return;
                }
                CommitState::Coalesced(ticket) => {
                    if let Some(coalescer) = &self.coalescer {
                        coalescer.abandon(ticket);
                    }
                    self.drop_committing(committing);
                }
                CommitState::Queued
                | CommitState::RaftReadIndex { .. }
                | CommitState::RaftCommit { .. }
                | CommitState::RaftOidFloor { .. }
                | CommitState::DatabaseOp { .. }
                | CommitState::RemoteRpc { .. }
                | CommitState::RemoteGather => {
                    if let AfterCommit::RemoteRpc(ctx) = &committing.then
                        && matches!(ctx.op, RemoteRpcOp::BeginAndExec { .. } | RemoteRpcOp::Exec)
                        && let Some(hub) = self.databases.as_ref().and_then(|dbs| dbs.remote_hub())
                    {
                        hub.send_abort_best_effort(
                            ctx.peer,
                            ctx.request.database.clone(),
                            ctx.request.group,
                            ctx.request.txn_id,
                            ctx.request.req_id.saturating_add(1),
                        );
                    }
                    self.drop_committing(committing);
                }
            }
        }
        self.abort_active_group_txn_best_effort();
        self.stop_waiting();
        if let Some(stopped) = self.stopped.take() {
            self.drop_stopped(stopped);
        }
        if let (Some(spent), Some(rep)) = (self.end_returning_oid(), self.replica.as_ref()) {
            let _ = rep
                .handle
                .advance_pg_next_oid_async(spent, self.replicated_deadline());
        }
    }
}

impl Executor {
    /// What a finished commit, read point or OID floor answers, and what goes on after it.
    fn settle_commit(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if self.conn.is_none() {
            wire::error_response(out, &retired_connection_error())?;
            return Ok(Flow::Fatal);
        }
        if self.is_database_evicted() {
            wire::error_response(
                out,
                &PgError::fatal(
                    ADMIN_SHUTDOWN,
                    "terminating connection due to administrator command",
                ),
            )?;
            return Ok(Flow::Fatal);
        }
        let Some(mut committing) = self.committing.take() else {
            return Ok(Flow::Done);
        };
        if let CommitState::Coalesced(ticket) = committing.state {
            let polled = match &self.coalescer {
                Some(coalescer) => coalescer.try_take(ticket),
                None => {
                    return self.fail_commit(
                        committing.then,
                        internal("coalesced commit finished without coalescer"),
                        out,
                    );
                }
            };
            return match polled {
                Poll::Pending => {
                    self.committing = Some(committing);
                    Ok(Flow::Committing)
                }
                Poll::Ready(Ok((outcome, charge))) => {
                    self.finish_coalesced_outcome(committing.then, outcome, charge, out)
                }
                Poll::Ready(Err(error)) => self.fail_commit(committing.then, error, out),
            };
        }
        match committing.state {
            CommitState::RaftReadIndex {
                mut waiter,
                settled,
            } => {
                let res = match settled {
                    Some(res) => res,
                    None => {
                        let waker = std::task::Waker::noop();
                        let mut cx = Context::from_waker(waker);
                        match waiter.poll(&mut cx) {
                            Poll::Ready(res) => res,
                            Poll::Pending => {
                                committing.state = CommitState::RaftReadIndex {
                                    waiter,
                                    settled: None,
                                };
                                self.committing = Some(committing);
                                return Ok(Flow::Committing);
                            }
                        }
                    }
                };
                match res {
                    Ok(rp) => {
                        self.replicated_rp = Some(rp);
                        let flow = self.succeed_commit(committing.then, out)?;
                        return self.launch_commit(flow, out);
                    }
                    Err(refusal) => {
                        return self.fail_commit(
                            committing.then,
                            refusal_to_pg_error(refusal),
                            out,
                        );
                    }
                }
            }
            CommitState::RaftCommit {
                mut waiter,
                settled,
            } => {
                let res = match settled {
                    Some(res) => res,
                    None => {
                        let waker = std::task::Waker::noop();
                        let mut cx = Context::from_waker(waker);
                        match waiter.poll(&mut cx) {
                            Poll::Ready(res) => res,
                            Poll::Pending => {
                                committing.state = CommitState::RaftCommit {
                                    waiter,
                                    settled: None,
                                };
                                self.committing = Some(committing);
                                return Ok(Flow::Committing);
                            }
                        }
                    }
                };
                match res {
                    Ok(rp) => {
                        self.replicated_rp = Some(rp);
                        let flow = self.succeed_commit(committing.then, out)?;
                        let flow = self.launch_commit(flow, out)?;
                        if flow == Flow::Done && !self.routed_remaining.is_empty() {
                            return self.run_routed_simple_queue(out);
                        }
                        return Ok(flow);
                    }
                    Err(refusal) => return self.try_again(committing.then, refusal, out),
                }
            }
            CommitState::RaftOidFloor {
                mut waiter,
                settled,
            } => {
                let res = match settled {
                    Some(res) => res,
                    None => {
                        let waker = std::task::Waker::noop();
                        let mut cx = Context::from_waker(waker);
                        match waiter.poll(&mut cx) {
                            Poll::Ready(res) => res,
                            Poll::Pending => {
                                committing.state = CommitState::RaftOidFloor {
                                    waiter,
                                    settled: None,
                                };
                                self.committing = Some(committing);
                                return Ok(Flow::Committing);
                            }
                        }
                    }
                };
                match res {
                    Ok(()) => {
                        let flow = self.succeed_commit(committing.then, out)?;
                        return self.launch_commit(flow, out);
                    }
                    Err(refusal) => {
                        return self.fail_commit(
                            committing.then,
                            refusal_to_pg_error(refusal),
                            out,
                        );
                    }
                }
            }
            CommitState::DatabaseOp { waiter, settled } => {
                let res = match settled {
                    Some(res) => res,
                    None => {
                        let waker = std::task::Waker::noop();
                        let mut cx = Context::from_waker(waker);
                        match waiter.poll(&mut cx) {
                            Poll::Ready(res) => res,
                            Poll::Pending => {
                                committing.state = CommitState::DatabaseOp {
                                    waiter,
                                    settled: None,
                                };
                                self.committing = Some(committing);
                                return Ok(Flow::Committing);
                            }
                        }
                    }
                };
                match res {
                    Ok(done) => {
                        match done {
                            DatabaseOpDone::Created => complete(out, "CREATE DATABASE")?,
                            DatabaseOpDone::Dropped { notice } => {
                                if let Some(msg) = notice {
                                    wire::notice_response(out, "NOTICE", "00000", &msg)?;
                                }
                                complete(out, "DROP DATABASE")?;
                            }
                            DatabaseOpDone::OnlineDdl { tag, notice } => {
                                self.sync_live_schema_barrier();
                                if let Some(msg) = notice {
                                    wire::notice_response(out, "NOTICE", "00000", &msg)?;
                                }
                                complete(out, tag)?;
                            }
                        }
                        match committing.then {
                            AfterCommit::DatabaseOp {
                                query: Some(mut query),
                            } => {
                                query.at = query.at.saturating_add(1);
                                let flow = self.run_query(query, None, out)?;
                                return self.launch_commit(flow, out);
                            }
                            AfterCommit::DatabaseOp { query: None } => {
                                self.pipelining = true;
                                return Ok(Flow::Done);
                            }
                            AfterCommit::OnlineDdlSimple => {
                                if !self.routed_remaining.is_empty() {
                                    return self.run_routed_simple_queue(out);
                                }
                                return Ok(Flow::Done);
                            }
                            other => {
                                return self.succeed_commit(other, out);
                            }
                        }
                    }
                    Err(error) => {
                        return self.fail_commit(committing.then, error, out);
                    }
                }
            }
            CommitState::RemoteRpc {
                mut waiter,
                settled,
            } => {
                let res = match settled {
                    Some(res) => res,
                    None => {
                        let waker = std::task::Waker::noop();
                        let mut cx = Context::from_waker(waker);
                        match waiter.poll(&mut cx) {
                            Poll::Ready(res) => res,
                            Poll::Pending => {
                                committing.state = CommitState::RemoteRpc {
                                    waiter,
                                    settled: None,
                                };
                                self.committing = Some(committing);
                                return Ok(Flow::Committing);
                            }
                        }
                    }
                };
                if let AfterCommit::RemoteRpc(ctx) = committing.then {
                    return self.settle_remote_rpc(*ctx, res, out);
                }
                return self.fail_commit(
                    committing.then,
                    internal("RemoteRpc state paired with unexpected continuation"),
                    out,
                );
            }
            CommitState::RemoteGather => {
                if let AfterCommit::RemoteGather(mut ctx) = committing.then {
                    let waker = std::task::Waker::noop();
                    let mut cx = Context::from_waker(waker);
                    let mut any_pending = false;
                    for slot in &mut ctx.shards {
                        if let GatherShardSlot::Pending(pending) = slot
                            && pending.settled.is_none()
                        {
                            match pending.waiter.poll(&mut cx) {
                                Poll::Ready(res) => pending.settled = Some(res),
                                Poll::Pending => any_pending = true,
                            }
                        }
                    }
                    if any_pending {
                        self.committing = Some(Box::new(Committing {
                            state: CommitState::RemoteGather,
                            then: AfterCommit::RemoteGather(ctx),
                        }));
                        return Ok(Flow::Committing);
                    }
                    return self.settle_remote_gather(*ctx, out);
                }
                return self.fail_commit(
                    committing.then,
                    internal("RemoteGather state paired with unexpected continuation"),
                    out,
                );
            }
            CommitState::InFlight(pending) => {
                committing.state = CommitState::InFlight(pending);
            }
            CommitState::Queued => {
                committing.state = CommitState::Queued;
            }
            CommitState::Coalesced(_) => {
                return self.fail_commit(
                    committing.then,
                    internal("coalesced commit state handled earlier"),
                    out,
                );
            }
        }
        let outcome = match &mut committing.state {
            CommitState::InFlight(pending) => match pending.try_take() {
                Poll::Pending => {
                    self.committing = Some(committing);
                    return Ok(Flow::Committing);
                }
                Poll::Ready(outcome) => outcome,
            },
            CommitState::Queued => {
                let result = match self.conn() {
                    Ok(conn) if conn.get_auto_commit() => Ok(()),
                    Ok(_) => self.run_txn_control(TxnOp::Commit),
                    Err(error) => return self.fail_commit(committing.then, error, out),
                };
                Ok(CommitOutcome::Completed(result))
            }
            CommitState::Coalesced(_)
            | CommitState::RaftReadIndex { .. }
            | CommitState::RaftCommit { .. }
            | CommitState::RaftOidFloor { .. }
            | CommitState::DatabaseOp { .. }
            | CommitState::RemoteRpc { .. }
            | CommitState::RemoteGather => {
                return self.fail_commit(
                    committing.then,
                    internal("async commit state handled earlier"),
                    out,
                );
            }
        };
        let flow = match outcome {
            Ok(CommitOutcome::Completed(Ok(()))) => self.succeed_commit(committing.then, out)?,
            Ok(CommitOutcome::Completed(Err(error))) => {
                return self.fail_commit(committing.then, engine(error), out);
            }
            Ok(CommitOutcome::NoWorker(reason)) => {
                return self.fail_commit(
                    committing.then,
                    PgError::error(SqlState::OUT_OF_MEMORY, reason),
                    out,
                );
            }
            Ok(CommitOutcome::WorkerUnwound) => {
                self.retire();
                wire::error_response(out, &retired_connection_error())?;
                return Ok(Flow::Fatal);
            }
            Err(error) => return self.fail_commit(committing.then, error, out),
        };
        self.launch_commit(flow, out)
    }

    fn take_copy(&mut self, message: Copy<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if self.conn.is_none() {
            wire::error_response(out, &retired_connection_error())?;
            return Ok(Flow::Fatal);
        }
        if self.is_database_evicted() {
            wire::error_response(
                out,
                &PgError::fatal(
                    ADMIN_SHUTDOWN,
                    "terminating connection due to administrator command",
                ),
            )?;
            return Ok(Flow::Fatal);
        }
        let defer_complete = matches!(message, Copy::Done)
            && matches!(self.block, Block::Started | Block::Implicit)
            && match self.copying.as_ref() {
                Some((_, Then::Query(query))) => {
                    query.at.saturating_add(1) >= query.statements.len()
                }
                Some((_, Then::Execute)) => self.replica.is_some(),
                None => false,
            };
        // `copy_message` drops `CopyIn` (including its `insert: Statement`) before returning,
        // so `launch_commit` submits `conn` only once no local `Statement` remains alive.
        let flow = if defer_complete {
            let mut staged = Vec::new();
            let flow = self.copy_message(message, &mut staged)?;
            if flow == Flow::Committing {
                let staged_len = staged.len();
                let is_query_end = self
                    .committing
                    .as_deref()
                    .is_some_and(|c| matches!(c.then, AfterCommit::QueryEnd { .. }));
                if is_query_end {
                    let held = match self.lease_charge(staged_len) {
                        Ok(held) => held,
                        Err(error) => {
                            if let Some(committing) = self.committing.take() {
                                self.drop_committing(committing);
                            }
                            drop(staged);
                            return self.refuse_or_replicate_oid(&error, Flow::Done, out);
                        }
                    };
                    if let Some(committing) = self.committing.as_deref_mut()
                        && let AfterCommit::QueryEnd {
                            deferred,
                            held: slot_held,
                            ..
                        } = &mut committing.then
                    {
                        *deferred = staged;
                        let old = slot_held.take();
                        *slot_held = held;
                        self.refund(old);
                    } else {
                        drop(staged);
                        self.refund(held);
                    }
                } else {
                    out.extend_from_slice(&staged);
                }
            } else if self.replica.is_some()
                && matches!(self.block, Block::Started | Block::Implicit)
                && self.replicated_spec.is_some()
                && flow == Flow::Done
            {
                if let Err(error) = self.append_replicated_deferred(&staged) {
                    drop(staged);
                    return self.refuse_or_replicate_oid(&error, Flow::Refused, out);
                }
            } else {
                out.extend_from_slice(&staged);
            }
            flow
        } else {
            self.copy_message(message, out)?
        };
        self.launch_commit(flow, out)
    }
}

impl Statements for Executor {
    fn status(&self) -> TxStatus {
        match self.block {
            Block::None | Block::Started | Block::Implicit => TxStatus::Idle,
            Block::Explicit => TxStatus::InTransaction,
            Block::Failed => TxStatus::Failed,
        }
    }

    fn in_recovery(&self) -> bool {
        match &self.replica {
            Some(rep)
                if rep.catalog_epoch.load(AtomicOrdering::Acquire)
                    != self.replicated_catalog_epoch =>
            {
                rep.handle.in_recovery()
            }
            _ => self.catalog.in_recovery,
        }
    }

    fn mark(&self) -> DurableFence {
        if self.replica.is_some() {
            return DurableFence::ZERO;
        }
        self.conn
            .as_ref()
            .map_or(DurableFence::ZERO, |conn| conn.last_dependency_fence())
    }

    /// The engine's own record of the newest commit this connection's answers depend on: one it
    /// made, read, was refused by or had the coalescer make. What it did at
    /// `synchronous_commit = off` is none of them.
    fn fence(&self, mark: DurableFence) -> Option<DurableFence> {
        if self.replica.is_some() {
            // Replicated PG commits are already Raft-quorum durable before CommandComplete/RFQ.
            return None;
        }
        let (conn, storage) = (self.conn.as_ref()?, self.storage.as_ref()?);
        let needed = conn.last_dependency_fence();
        if needed.ts == 0 {
            return None;
        }
        if needed > mark {
            return Some(needed);
        }
        let known = self.durable_known.get();
        if needed.gen_id == known.gen_id && needed.ts <= known.ts {
            return None;
        }
        let durable = storage.durable_fence();
        self.durable_known.set(durable);
        if needed > durable { Some(needed) } else { None }
    }

    fn durable(&self) -> DurableFence {
        if self.replica.is_some() {
            return DurableFence::MAX;
        }
        self.storage
            .as_ref()
            .map_or(DurableFence::MAX, |storage| storage.durable_fence())
    }

    /// Registers with the storage's group-commit flusher, which wakes it if it sleeps
    /// (`Storage::register_durable_waker_fence`); a flush that failed refuses `58030` (`io_error`),
    /// as a commit whose redo write the device refuses is ([`device_failed`]).
    fn poll_durable(
        &mut self,
        fence: DurableFence,
        cx: &mut Context<'_>,
    ) -> Poll<Result<(), PgError>> {
        if self.replica.is_some() {
            return Poll::Ready(Ok(()));
        }
        let Some(storage) = &self.storage else {
            return Poll::Ready(Ok(()));
        };
        if storage.durable_fence() >= fence {
            return Poll::Ready(Ok(()));
        }
        let flushed = storage
            .durable_wait_error_for(fence)
            .and_then(|()| storage.register_durable_waker_fence(fence, cx.waker()));
        match flushed {
            Ok(true) => Poll::Ready(Ok(())),
            Ok(false) => Poll::Pending,
            Err(error) => {
                tracing::error!(target: "amphora.postgres.execute", event = "commit_not_durable", %error);
                Poll::Ready(Err(PgError::error(
                    SqlState::new("58030"),
                    "could not make a commit durable",
                )
                .with_detail(error.to_string())))
            }
        }
    }

    fn simple_query(&mut self, sql: &str, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if self.conn.is_none() {
            wire::error_response(out, &retired_connection_error())?;
            return Ok(Flow::Fatal);
        }
        if self.is_database_evicted() {
            wire::error_response(
                out,
                &PgError::fatal(
                    ADMIN_SHUTDOWN,
                    "terminating connection due to administrator command",
                ),
            )?;
            return Ok(Flow::Fatal);
        }
        // Zero-overhead unsplit fast path: 2 `AtomicU64::load(Acquire)`, 0 locks, 0 allocs.
        // When any table has split, `local_holders` is non-empty, or F1 `schema_version != 0`,
        // evaluate range + F1 routing BEFORE home-group `ReadIndex` (`AC-T1.14.3`, `AC-T1.14.5`).
        if (self.current_range_epoch() | self.current_schema_version()) != 0
            || !self.group_txn.is_none()
        {
            return self.run_routed_simple_query(sql, out);
        }
        if let Some(rep) = self.replica.clone() {
            if rep.published.has_active_pg_intents()
                && let Some(hub) = self
                    .databases
                    .as_ref()
                    .and_then(|dbs| dbs.remote_hub().cloned())
                && let Some(home) = self
                    .database_target
                    .as_ref()
                    .map(DatabaseTarget::home_group)
                && let Err(err) = hub.ensure_read_visibility_barrier(
                    self.session_database_name(),
                    home,
                    self.txn_read_ts,
                    self.effective_deadline(),
                )
            {
                return self.refuse_or_replicate_oid(&err, Flow::Done, out);
            }
            self.sync_replicated_catalog();
            if self.block != Block::Failed
                && !is_pure_tx_control(sql)
                && (self.replicated_spec.is_none() || (self.renews_in_block() && !ends_block(sql)))
            {
                let held = match self.lease_charge(sql.len()) {
                    Ok(held) => held,
                    Err(error) => return self.refuse_or_replicate_oid(&error, Flow::Done, out),
                };
                match rep.handle.read_index_async(self.replicated_deadline()) {
                    Ok(waiter) => {
                        self.committing = Some(Box::new(Committing {
                            state: CommitState::RaftReadIndex {
                                waiter,
                                settled: None,
                            },
                            then: AfterCommit::ReplicatedSimpleQuery {
                                sql: sql.to_owned(),
                                held,
                            },
                        }));
                        return Ok(Flow::Committing);
                    }
                    Err(refusal) => {
                        self.refund(held);
                        let mapped = refusal_to_pg_error(refusal);
                        return self.refuse_or_replicate_oid(&mapped, Flow::Done, out);
                    }
                }
            }
        }
        match self.flush_fused(out)? {
            FlushOutcome::Done => {}
            FlushOutcome::Refused => return Ok(Flow::Refused),
            FlushOutcome::Fatal => return Ok(Flow::Fatal),
            FlushOutcome::Waiting {
                holder,
                replay,
                running,
            } => {
                let barrier =
                    self.lease_charge(sql.len())
                        .map(|held| DeferredBarrier::SimpleQuery {
                            sql: sql.to_owned(),
                            held,
                        });
                return self.suspend_fused(holder, replay, running, barrier, out);
            }
        }
        self.in_order(out, |executor, out| {
            let flow = executor.run_simple_query_body(sql, out)?;
            executor.launch_commit(flow, out)
        })
    }

    fn extended(&mut self, message: Message<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if self.conn.is_none() {
            wire::error_response(out, &retired_connection_error())?;
            return Ok(Flow::Fatal);
        }
        if self.is_database_evicted() {
            wire::error_response(
                out,
                &PgError::fatal(
                    ADMIN_SHUTDOWN,
                    "terminating connection due to administrator command",
                ),
            )?;
            return Ok(Flow::Fatal);
        }
        // When ranges / `local_holders` / F1 `schema_version` are active or a single-group
        // transaction is open, evaluate Extended Query routing BEFORE home-group `ReadIndex`
        // (`AC-T1.14.3`, `AC-T1.14.5`). Unsplit DBs bypass this branch with 2 atomic loads.
        if (self.current_range_epoch() | self.current_schema_version()) != 0
            || !self.group_txn.is_none()
        {
            return self.run_routed_extended(message, out);
        }
        if self.has_database_target() {
            match &message {
                Message::Parse {
                    statement,
                    sql,
                    types,
                } => {
                    self.remote_prepared.insert(
                        (*statement).to_owned(),
                        RemotePreparedSource {
                            sql: (*sql).to_owned(),
                            requested_types: types.clone(),
                        },
                    );
                }
                Message::Close(Object::Statement(name)) => {
                    self.remote_prepared.remove(*name);
                }
                Message::Close(Object::Portal(name)) => {
                    self.remote_portals.remove(*name);
                }
                _ => {}
            }
        }
        if let Some(rep) = self.replica.clone() {
            if rep.published.has_active_pg_intents()
                && let Some(hub) = self
                    .databases
                    .as_ref()
                    .and_then(|dbs| dbs.remote_hub().cloned())
                && let Some(home) = self
                    .database_target
                    .as_ref()
                    .map(DatabaseTarget::home_group)
                && let Err(err) = hub.ensure_read_visibility_barrier(
                    self.session_database_name(),
                    home,
                    self.txn_read_ts,
                    self.effective_deadline(),
                )
            {
                return self.refuse_or_replicate_oid(&err, Flow::Refused, out);
            }
            self.sync_replicated_catalog();
            self.replicated_lone = None;
            let needs_read_index = match &message {
                // A portal's description was fixed when it was bound (`Statements::describe`):
                // describing one reads nothing a barrier orders.
                Message::Close(_) | Message::Describe(Object::Portal(_)) => false,
                Message::Parse { .. } | Message::Describe(Object::Statement(_)) => {
                    self.replicated_spec.is_none()
                }
                Message::Bind { statement, .. } => {
                    if self.is_select(statement) {
                        self.replicated_spec.is_none() || self.renews_in_block()
                    } else {
                        self.replicated_spec.is_none()
                            && !self
                                .fetched_id(statement)
                                .ok()
                                .and_then(|id| self.prepared.get(id))
                                .is_some_and(|p| {
                                    matches!(
                                        p.paired_kind(),
                                        Some(PairedKind::Dml(..) | PairedKind::Txn(..))
                                    )
                                })
                    }
                }
                Message::Execute { portal, .. } => {
                    let runs = self
                        .portals
                        .get(portal)
                        .is_none_or(|p| p.runs_at_execute(&self.prepared));
                    runs && (self.replicated_spec.is_none() || self.renews_in_block())
                }
            };
            if self.block != Block::Failed && needs_read_index {
                let owned = match message {
                    Message::Parse {
                        statement,
                        sql,
                        types,
                    } => OwnedExtendedMessage::Parse {
                        statement: statement.to_owned(),
                        sql: sql.to_owned(),
                        types,
                    },
                    Message::Bind {
                        portal,
                        statement,
                        values,
                    } => OwnedExtendedMessage::Bind {
                        portal: portal.to_owned(),
                        statement: statement.to_owned(),
                        raw_values: values.into_bytes().to_vec(),
                    },
                    Message::Describe(Object::Statement(name)) => {
                        OwnedExtendedMessage::Describe(OwnedObject::Statement(name.to_owned()))
                    }
                    Message::Describe(Object::Portal(name)) => {
                        OwnedExtendedMessage::Describe(OwnedObject::Portal(name.to_owned()))
                    }
                    Message::Execute { portal, max_rows } => OwnedExtendedMessage::Execute {
                        portal: portal.to_owned(),
                        max_rows,
                    },
                    Message::Close(Object::Statement(name)) => {
                        OwnedExtendedMessage::Close(OwnedObject::Statement(name.to_owned()))
                    }
                    Message::Close(Object::Portal(name)) => {
                        OwnedExtendedMessage::Close(OwnedObject::Portal(name.to_owned()))
                    }
                };
                let held = match self.lease_charge(owned.heap_bytes()) {
                    Ok(held) => held,
                    Err(error) => {
                        drop(owned);
                        return self.refuse_or_replicate_oid(&error, Flow::Refused, out);
                    }
                };
                match rep.handle.read_index_async(self.replicated_deadline()) {
                    Ok(waiter) => {
                        self.committing = Some(Box::new(Committing {
                            state: CommitState::RaftReadIndex {
                                waiter,
                                settled: None,
                            },
                            then: AfterCommit::ReplicatedExtended {
                                msg: Box::new(owned),
                                held,
                            },
                        }));
                        return Ok(Flow::Committing);
                    }
                    Err(refusal) => {
                        drop(owned);
                        self.refund(held);
                        let mapped = refusal_to_pg_error(refusal);
                        return self.refuse_or_replicate_oid(&mapped, Flow::Refused, out);
                    }
                }
            }
        }
        self.extended_immediate(message, out)
    }

    /// A `SELECT`, DML (`UPDATE`/`INSERT`/`DELETE`), or plain transaction-control (`BEGIN`/
    /// `COMMIT`/`ROLLBACK`) bound to the unnamed portal with no fused `INSERT` batch held before
    /// it, in a transaction that hasn't failed; anything else is run a message at a time. On a
    /// replica only a SELECT its lease answers now ([`Self::reads_under_lease`]).
    fn bind_execute(
        &mut self,
        unit: Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Option<Flow>, PgError> {
        if self.is_database_evicted() {
            wire::error_response(
                out,
                &PgError::fatal(
                    ADMIN_SHUTDOWN,
                    "terminating connection due to administrator command",
                ),
            )?;
            return Ok(Some(Flow::Fatal));
        }
        if self.conn.is_none() || self.fused.is_some() || self.block == Block::Failed {
            return Ok(None);
        }
        self.sync_replicated_catalog();
        // Lock-free unsplit fast path: 2 `AtomicU64::load(Acquire)` (0 locks, 0 heap allocs).
        // As soon as any table splits, `local_holders` changes, or F1 `schema_version != 0`, fall
        // back immediately to live-routed `Bind + Execute`.
        let now_range_epoch = self.current_range_epoch();
        if (now_range_epoch | self.current_schema_version()) != 0 || !self.group_txn.is_none() {
            return Ok(None);
        }
        let Some(prepared_id) = self.prepared.lookup_cached(unit.statement) else {
            return Ok(None);
        };
        let (has_fused, kind, range_stale) = {
            let Some(prepared) = self.prepared.get(prepared_id) else {
                return Ok(None);
            };
            (
                prepared.fused.is_some(),
                prepared.paired_kind(),
                prepared.range_epoch.get() != now_range_epoch,
            )
        };
        if range_stale {
            return Ok(None);
        }
        // Preserve multi-row `FusedBatch` / `Coalescer` pipelining for `Bind+Execute` INSERTs
        // without `Describe`; libpq's `Bind+Describe+Execute` runs through the unified `WireTemplate`.
        if has_fused && !unit.describe {
            return Ok(None);
        }
        let Some(kind) = kind else {
            return Ok(None);
        };
        if self.replica.is_some() && !self.reads_under_lease(&kind, &unit) {
            return Ok(None);
        }
        match kind {
            PairedKind::Select(id) => {
                if self.block == Block::None {
                    if let Some(pipeline) = unit.pipeline.as_ref()
                        && pipeline.rest.len() > unit.sync_len
                        && let Some(flow) =
                            self.try_bind_paired_select_amac_batch(prepared_id, id, &unit, out)?
                    {
                        return Ok(Some(flow));
                    }
                    if unit.sync_len > 0
                        && let Some(flow) =
                            self.try_bind_paired_select_single_fast(prepared_id, &unit, out)?
                    {
                        return Ok(Some(flow));
                    }
                }
                let done = self.bind_paired_select(prepared_id, id, unit, out);
                self.finish_extended_unit(done, out).map(Some)
            }
            PairedKind::Dml(command, id) => {
                let ran = self.bind_paired_dml(prepared_id, command, id, unit, out);
                let flow = self.executed("", ran, out)?;
                self.launch_commit(flow, out).map(Some)
            }
            PairedKind::Txn(control) => {
                if let TxnControl::Begin { start_tag } = control
                    && self.block == Block::None
                    && unit.pipeline.is_some()
                    && let Some(flow) = self.try_bind_paired_txn_plan(start_tag, &unit, out)?
                {
                    return Ok(Some(flow));
                }
                let ran = self.bind_paired_txn(control, unit, out);
                let flow = self.executed("", ran, out)?;
                self.launch_commit(flow, out).map(Some)
            }
        }
    }

    fn flush(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if self.conn.is_none() {
            wire::error_response(out, &retired_connection_error())?;
            return Ok(Flow::Fatal);
        }
        if self.is_database_evicted() {
            wire::error_response(
                out,
                &PgError::fatal(
                    ADMIN_SHUTDOWN,
                    "terminating connection due to administrator command",
                ),
            )?;
            return Ok(Flow::Fatal);
        }
        // Never emit deferred `CommandComplete` / write replies for an uncommitted implicit
        // replicated cycle before `Sync` commits to Raft quorum (`docs/design/postgres.md`).
        let hold_uncommitted_implicit = self.replicated_spec.is_some()
            && matches!(self.block, Block::Started | Block::Implicit);
        if !hold_uncommitted_implicit && !self.replicated_deferred_out.is_empty() {
            let deferred = self.replicated_deferred_out.take(self.lease.as_ref());
            out.extend_from_slice(&deferred);
        }
        self.replicated_rp = None;
        match self.flush_fused(out)? {
            FlushOutcome::Done => {
                self.release_idle_lease();
                Ok(Flow::Done)
            }
            FlushOutcome::Refused => Ok(Flow::Refused),
            FlushOutcome::Fatal => Ok(Flow::Fatal),
            FlushOutcome::Waiting {
                holder,
                replay,
                running,
            } => self.suspend_fused(holder, replay, running, Ok(DeferredBarrier::None), out),
        }
    }

    fn sync(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if self.conn.is_none() {
            wire::error_response(out, &retired_connection_error())?;
            return Ok(Flow::Fatal);
        }
        if self.is_database_evicted() {
            wire::error_response(
                out,
                &PgError::fatal(
                    ADMIN_SHUTDOWN,
                    "terminating connection due to administrator command",
                ),
            )?;
            return Ok(Flow::Fatal);
        }
        if !self.group_txn.is_none()
            && (self.block == Block::Explicit
                || matches!(
                    self.group_txn,
                    ActiveGroupTxn::LocalRange { .. }
                        | ActiveGroupTxn::Remote { .. }
                        | ActiveGroupTxn::MultiGroup(..)
                ))
        {
            self.replicated_rp = None;
            return Ok(Flow::Done);
        }
        if let Some(flow) = self.try_coalesce_extended_sync(out)? {
            return Ok(flow);
        }
        match self.flush_fused(out)? {
            FlushOutcome::Done => self.finish_sync(out),
            FlushOutcome::Refused => Ok(Flow::Done),
            FlushOutcome::Fatal => Ok(Flow::Fatal),
            FlushOutcome::Waiting {
                holder,
                replay,
                running,
            } => self.suspend_fused(holder, replay, running, Ok(DeferredBarrier::Sync), out),
        }
    }

    fn refuse(&mut self, error: &PgError, out: &mut Vec<u8>) -> Result<(), PgError> {
        self.in_order(out, |executor, out| {
            executor.refused(error, out)?;
            Ok(Flow::Refused)
        })?;
        Ok(())
    }

    fn refuse_flow(
        &mut self,
        error: &PgError,
        flow_on_done: Flow,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        self.in_order(out, |executor, out| {
            executor.refuse_or_replicate_oid(error, flow_on_done, out)
        })
    }

    fn copy(&mut self, message: Copy<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.in_order(out, |executor, out| executor.take_copy(message, out))
    }

    fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(holder) = self.stopped.as_ref().map(|stopped| stopped.holder) else {
            return Poll::Ready(());
        };
        let Some(conn) = &self.conn else {
            return Poll::Ready(());
        };
        if let Some(waiter) = conn.transaction_id() {
            self.waiting
                .change(|waiting| waiting.insert(waiter, self.process_id));
        }
        match conn.wait_for(holder, cx.waker()) {
            Ok(true) => Poll::Pending,
            Ok(false) => Poll::Ready(()),
            Err(error) => {
                self.wait_refused = Some(engine(error));
                Poll::Ready(())
            }
        }
    }

    fn wait_limits(&self) -> WaitLimits {
        self.settings.current().wait_limits()
    }

    fn check_deadlock(&mut self) -> bool {
        if self.committing.is_some() || self.stopped.is_none() {
            return false;
        }
        let Some(conn) = &self.conn else {
            return false;
        };
        let ring = conn.deadlock();
        if ring.is_empty() {
            return false;
        }
        let lines: Vec<String> = self.waiting.change(|waiting| {
            let pid = |id: u64| waiting.get(&id).copied().unwrap_or(0);
            ring.iter()
                .map(|(waiter, holder)| {
                    format!(
                        "Process {} waits for ShareLock on transaction {}; blocked by process {}.",
                        pid(*waiter),
                        transaction_number(*holder),
                        pid(*holder)
                    )
                })
                .collect()
        });
        self.stop_waiting();
        self.wait_refused = Some(
            PgError::error(SqlState::new("40P01"), "deadlock detected")
                .with_detail(lines.join("\n"))
                .with_hint("See server log for query details."),
        );
        true
    }

    fn lock_timed_out(&mut self) {
        if self.committing.is_some() || self.stopped.is_none() {
            return;
        }
        self.stop_waiting();
        self.wait_refused = Some(PgError::error(
            SqlState::new("55P03"),
            "canceling statement due to lock timeout",
        ));
    }

    fn resume(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        if self.conn.is_none() {
            wire::error_response(out, &retired_connection_error())?;
            return Ok(Flow::Fatal);
        }
        if self.is_database_evicted() {
            wire::error_response(
                out,
                &PgError::fatal(
                    ADMIN_SHUTDOWN,
                    "terminating connection due to administrator command",
                ),
            )?;
            return Ok(Flow::Fatal);
        }
        self.stop_waiting();
        let Some(Stopped { work, running, .. }) = self.stopped.take() else {
            return Ok(Flow::Done);
        };
        if let Some(error) = self.wait_refused.take() {
            if let Some(conn) = &self.conn {
                conn.record_versioned_refusal();
            }
            let unpin = running
                .as_ref()
                .and_then(|r| r.keep.as_ref().map(|k| k.home));
            let undo_res = running.map_or(Ok(()), |r| self.undo(*r).map(|_| ()));
            let flow = match work {
                Work::Query(_) => Flow::Done,
                Work::Execute(_) => Flow::Refused,
                Work::FusedReplay(replay) => {
                    self.drop_fused_replay(replay);
                    Flow::Refused
                }
            };
            if let Some(id) = unpin {
                self.unpin_prepared(id);
            }
            undo_res?;
            return self.refuse_or_replicate_oid(&error, flow, out);
        }
        let flow = match work {
            Work::Query(query) => self.run_query(query, running, out)?,
            Work::Execute(name) => {
                let ran = match running {
                    Some(running) => {
                        let pinned_home = running.keep.as_ref().map(|k| k.home);
                        match self.change(running, out) {
                            Err(Stop::Wait {
                                holder,
                                running: Some(running),
                                undone,
                            }) => Err(Stop::Wait {
                                holder,
                                running: Some(running),
                                undone,
                            }),
                            Err(Stop::Wait {
                                holder,
                                running: None,
                                undone: Some(undone),
                            }) => {
                                // `restore_undone_portal` transfers `undone.home`'s pin into
                                // `Portal.run` (and unpins on failure).
                                match self.restore_undone_portal(&name, *undone) {
                                    Ok(()) => Err(Stop::Wait {
                                        holder,
                                        running: None,
                                        undone: None,
                                    }),
                                    Err(error) => Err(error.into()),
                                }
                            }
                            other => {
                                if let Some(id) = pinned_home {
                                    self.unpin_prepared(id);
                                }
                                other
                            }
                        }
                    }
                    None => self.execute(&name, 0, out),
                };
                if ran.is_ok() {
                    self.pipelining = true;
                }
                self.executed(&name, ran, out)?
            }
            Work::FusedReplay(replay) => match self.replay_fused(replay, running, out)? {
                ReplayOutcome::Done(after) => self.finish_deferred_barrier(after, out)?,
                ReplayOutcome::Refused => return Ok(Flow::Refused),
                ReplayOutcome::Waiting {
                    holder,
                    replay,
                    running,
                } => {
                    self.stopped = Some(Stopped {
                        work: Work::FusedReplay(replay),
                        holder,
                        running,
                    });
                    return Ok(Flow::Waiting);
                }
            },
        };
        self.launch_commit(flow, out)
    }

    fn poll_commit(&mut self, cx: &mut Context<'_>) -> Poll<()> {
        let Some(committing) = &mut self.committing else {
            return Poll::Ready(());
        };
        match &mut committing.state {
            CommitState::InFlight(pending) => pending.poll(cx),
            CommitState::Coalesced(ticket) => match &self.coalescer {
                Some(coalescer) => coalescer.poll(*ticket, cx),
                None => Poll::Ready(()),
            },
            CommitState::RaftReadIndex { waiter, settled }
            | CommitState::RaftCommit { waiter, settled } => {
                if settled.is_some() {
                    return Poll::Ready(());
                }
                match waiter.poll(cx) {
                    Poll::Ready(res) => {
                        *settled = Some(res);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
            CommitState::RaftOidFloor { waiter, settled } => {
                if settled.is_some() {
                    return Poll::Ready(());
                }
                match waiter.poll(cx) {
                    Poll::Ready(res) => {
                        *settled = Some(res);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
            CommitState::DatabaseOp { waiter, settled } => {
                if settled.is_some() {
                    return Poll::Ready(());
                }
                match waiter.poll(cx) {
                    Poll::Ready(res) => {
                        *settled = Some(res);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
            CommitState::RemoteRpc { waiter, settled } => {
                if settled.is_some() {
                    return Poll::Ready(());
                }
                match waiter.poll(cx) {
                    Poll::Ready(res) => {
                        *settled = Some(res);
                        Poll::Ready(())
                    }
                    Poll::Pending => Poll::Pending,
                }
            }
            CommitState::RemoteGather => {
                if let AfterCommit::RemoteGather(ctx) = &mut committing.then {
                    let mut all_ready = true;
                    for slot in &mut ctx.shards {
                        if let GatherShardSlot::Pending(pending) = slot
                            && pending.settled.is_none()
                        {
                            match pending.waiter.poll(cx) {
                                Poll::Ready(res) => pending.settled = Some(res),
                                Poll::Pending => all_ready = false,
                            }
                        }
                    }
                    if all_ready {
                        Poll::Ready(())
                    } else {
                        Poll::Pending
                    }
                } else {
                    Poll::Ready(())
                }
            }
            CommitState::Queued => Poll::Ready(()),
        }
    }

    fn finish_commit(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.in_order(out, Self::settle_commit)
    }

    fn park(&mut self) {
        self.release_idle_lease();
    }

    fn can_migrate(&self) -> bool {
        if self.block != Block::None
            || !self.group_txn.is_none()
            || !self.portals.is_empty()
            || !self.remote_portals.is_empty()
            || self.fused.is_some()
            || self.committing.is_some()
            || self.copying.is_some()
            || self.stopped.is_some()
            || self.wait_refused.is_some()
            || self.replicated_spec.is_some()
            || self.replicated_rp.is_some()
            || !self.replicated_deferred_out.is_empty()
            || self.replicated_lone.is_some()
        {
            return false;
        }
        let Some(conn) = self.conn.as_ref() else {
            return false;
        };
        if !conn.get_auto_commit() {
            return false;
        }
        let mark = self.mark();
        let durable = self.durable();
        (mark.ts == 0 || mark <= durable) && self.fence(mark).is_none()
    }
}

impl Executor {
    /// The session waits no more: its wait is over, or refused.
    fn stop_waiting(&self) {
        if let Some(conn) = &self.conn
            && let Some(waiter) = conn.transaction_id()
        {
            conn.stop_waiting();
            self.waiting.change(|waiting| waiting.remove(&waiter));
        }
    }
}

fn retired_connection_error() -> PgError {
    PgError::fatal(
        SqlState::INTERNAL_ERROR,
        "commit worker terminated unexpectedly; connection retired with unknown commit outcome",
    )
}

/// `name` as pg-analysis's `quoted` wrote it: in double quotes, each one inside it doubled.
fn unquoted(text: &str) -> Option<String> {
    text.strip_prefix('"')?
        .strip_suffix('"')
        .map(|name| name.replace("\"\"", "\""))
}

/// Prefix for case-preserving SQLite index storage names. SQLite folds index names ASCII
/// case-insensitively (`normalize_ident`), so encoding PG index names that contain ASCII
/// uppercase bytes or already start with this prefix into lowercase hex keeps quoted mixed-case
/// PG index identifiers (e.g. `"Tag"` vs `tag` vs `"TAG"`) disjoint in `sqlite_schema` and engine
/// `Schema::indexes` while leaving plain lowercase index names unchanged.
const PG_CASE_INDEX_PREFIX: &str = "__pg_ci_";

fn engine_index_name(pg_name: &str) -> String {
    if !pg_name.bytes().any(|b| b.is_ascii_uppercase())
        && !pg_name.starts_with(PG_CASE_INDEX_PREFIX)
    {
        return pg_name.to_owned();
    }
    let mut out = String::with_capacity(
        PG_CASE_INDEX_PREFIX
            .len()
            .saturating_add(pg_name.len().saturating_mul(2)),
    );
    out.push_str(PG_CASE_INDEX_PREFIX);
    for byte in pg_name.bytes() {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

fn parse_leading_quoted_ident(text: &str) -> Option<(String, &str)> {
    let inner = text.strip_prefix('"')?;
    let mut name = String::new();
    let mut chars = inner.char_indices().peekable();
    while let Some((_, ch)) = chars.next() {
        if ch == '"' {
            if let Some(&(_, '"')) = chars.peek() {
                let _ = chars.next();
                name.push('"');
                continue;
            }
            let rest = match chars.peek() {
                Some(&(next_idx, _)) => inner.get(next_idx..)?,
                None => "",
            };
            return Some((name, rest));
        }
        name.push(ch);
    }
    None
}

/// Parses the ordered column names inside `CREATE UNIQUE INDEX ... ON <table>(<cols>)`, handling
/// multi-column composite PKs, escaped double quotes (`""`), and table/column names containing
/// parentheses (`AC-T1.14.2`, zero panics / zero slice indexing).
fn parse_index_key_columns(sql: &str) -> Vec<String> {
    let mut in_quotes = false;
    let mut depth: usize = 0;
    let mut last_open: Option<usize> = None;
    let mut last_close: Option<usize> = None;
    let mut chars = sql.char_indices().peekable();
    while let Some((idx, ch)) = chars.next() {
        if in_quotes {
            if ch == '"' {
                if let Some(&(_, '"')) = chars.peek() {
                    let _ = chars.next();
                } else {
                    in_quotes = false;
                }
            }
            continue;
        }
        match ch {
            '"' => in_quotes = true,
            '(' => {
                if depth == 0 {
                    last_open = Some(idx);
                    last_close = None;
                }
                depth = depth.saturating_add(1);
            }
            ')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 && last_open.is_some() {
                    last_close = Some(idx);
                }
            }
            _ => {}
        }
    }
    let (Some(open), Some(close)) = (last_open, last_close) else {
        return Vec::new();
    };
    let Some(inner) = sql.get(open.saturating_add(1)..close) else {
        return Vec::new();
    };
    let mut parts: Vec<&str> = Vec::new();
    let mut seg_start = 0usize;
    let mut quoted = false;
    let mut sub_depth: usize = 0;
    let mut iter = inner.char_indices().peekable();
    while let Some((idx, ch)) = iter.next() {
        if quoted {
            if ch == '"' {
                if let Some(&(_, '"')) = iter.peek() {
                    let _ = iter.next();
                } else {
                    quoted = false;
                }
            }
            continue;
        }
        match ch {
            '"' => quoted = true,
            '(' => sub_depth = sub_depth.saturating_add(1),
            ')' => sub_depth = sub_depth.saturating_sub(1),
            ',' if sub_depth == 0 => {
                if let Some(seg) = inner.get(seg_start..idx) {
                    parts.push(seg);
                }
                seg_start = idx.saturating_add(1);
            }
            _ => {}
        }
    }
    if let Some(seg) = inner.get(seg_start..) {
        parts.push(seg);
    }
    let mut cols = Vec::with_capacity(parts.len());
    for part in parts {
        let trimmed = part.trim();
        if trimmed.is_empty() {
            return Vec::new();
        }
        if trimmed.starts_with('"') {
            let Some((name, _rest)) = parse_leading_quoted_ident(trimmed) else {
                return Vec::new();
            };
            cols.push(name);
        } else {
            let name = trimmed.split_whitespace().next().unwrap_or("");
            if name.is_empty() {
                return Vec::new();
            }
            cols.push(name.to_owned());
        }
    }
    cols
}

/// Checks whether a live [`RouteDecision`] can run strictly locally on `home`; refuses
/// unsupported shapes or statements routed to non-home groups with `0A000` before touching local
/// storage (`AC-T1.14.2`, `R48 §5.5`).
fn check_local_route_allowed(
    home: crate::reshard::GroupId,
    decision: &RouteDecision,
) -> Result<(), PgError> {
    if decision.is_local_to(home) {
        return Ok(());
    }
    match decision {
        RouteDecision::UnsupportedSplit { reason } => Err(PgError::error(
            SqlState::FEATURE_NOT_SUPPORTED,
            format!("{reason} is not supported yet"),
        )),
        RouteDecision::SingleGroup { group, .. } => Err(PgError::error(
            SqlState::FEATURE_NOT_SUPPORTED,
            format!(
                "statement routed to non-home range group {}; remote execution is not enabled yet",
                group.0
            ),
        )),
        RouteDecision::MultiGroup { groups }
        | RouteDecision::SpanScan { groups, .. }
        | RouteDecision::FullScan { groups } => {
            let ids: Vec<u64> = groups.iter().map(|g| g.0).collect();
            Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                format!(
                    "statement routed across range groups {ids:?}; distributed execution is not enabled yet"
                ),
            ))
        }
        RouteDecision::Home(_) | RouteDecision::Empty => Ok(()),
    }
}

/// Pure helper slicing one `RawStmt` out of its parent SQL text without panics or slice indexing.
fn slice_raw_stmt(sql: &str, stmt_location: i32, stmt_len: i32) -> &str {
    let start = usize::try_from(stmt_location).unwrap_or(0).min(sql.len());
    let slice = if stmt_len > 0 {
        let len = usize::try_from(stmt_len).unwrap_or(0);
        let end = start.saturating_add(len).min(sql.len());
        sql.get(start..end).unwrap_or(sql)
    } else {
        sql.get(start..).unwrap_or(sql)
    };
    slice.trim().trim_end_matches(';').trim()
}

/// Builds deduplicated [`RouteFence`]s for every split table touched by `plan` on `target_group`.
fn route_fences_for_plan(
    live: &LiveRanges,
    plan: &RangePlan,
    target_group: GroupId,
) -> Vec<RouteFence> {
    let mut fences = Vec::new();
    match plan {
        RangePlan::SingleTable(table) => {
            if let Some(tr) = live.ranges.tables.get(&table.table_oid)
                && let Some(span) = tr.directory.span_of(target_group)
            {
                fences.push(RouteFence {
                    table_id: table.table_oid,
                    span,
                    epoch: tr.epoch,
                });
            }
        }
        RangePlan::MultiTable { tables } => {
            for &(oid, _) in tables {
                if let Some(tr) = live.ranges.tables.get(&oid)
                    && let Some(span) = tr.directory.span_of(target_group)
                {
                    merge_route_fences(
                        &mut fences,
                        &[RouteFence {
                            table_id: oid,
                            span,
                            epoch: tr.epoch,
                        }],
                    );
                }
            }
        }
        RangePlan::NoUserTables | RangePlan::Unsupported { .. } => {}
    }
    fences
}

/// Returns `true` when `plan` writes to a `KeyMap::Local` table (e.g. `pgbench_history`).
fn is_local_table_write(plan: &RangePlan, live: &LiveRanges) -> bool {
    match plan {
        RangePlan::SingleTable(table) => {
            if table.command == Command::Select {
                return false;
            }
            matches!(table.key_map, KeyMap::Local)
                || live
                    .ranges
                    .tables
                    .get(&table.table_oid)
                    .is_some_and(|tr| matches!(tr.key, KeyMap::Local))
        }
        RangePlan::NoUserTables | RangePlan::MultiTable { .. } | RangePlan::Unsupported { .. } => {
            false
        }
    }
}

/// Returns `true` when `group` is hosted on this node AND either standalone (no replica) or
/// currently led by this node's Raft member.
fn is_group_local_leader(databases: &PgDatabases, group: GroupId) -> bool {
    let Some(rt) = databases.group_runtime(group) else {
        return false;
    };
    let Some(replica) = &rt.replica else {
        return true;
    };
    let node_id = databases.node_id().0;
    replica
        .status()
        .is_ok_and(|st| st.fenced.is_none() && st.leader == node_id)
}

/// Builds the ordered list of remote peer candidates for `group`, prioritizing the live local
/// replica's known leader, then the catalog's preferred leader, then remaining configured peers.
fn candidate_peers_for_group(
    databases: &PgDatabases,
    live: &LiveRanges,
    home: GroupId,
    group: GroupId,
    hub: &RemotePgHub,
) -> Vec<ReshardNodeId> {
    let self_id = hub.node_id();
    let mut ordered = Vec::new();
    let mut push_unique = |id: ReshardNodeId| {
        if id != self_id && id.0 != 0 && !ordered.contains(&id) {
            ordered.push(id);
        }
    };
    if let Some(rt) = databases.group_runtime(group)
        && let Some(rep) = &rt.replica
        && let Ok(st) = rep.status()
        && st.leader != 0
    {
        push_unique(ReshardNodeId(st.leader));
    }
    if group == home {
        if let Some(db) = databases.open_database(home) {
            push_unique(db.row().lead);
        }
    } else {
        for tr in live.ranges.tables.values() {
            if let Some(lead) = tr.leader_of(group) {
                push_unique(lead);
                break;
            }
        }
    }
    for peer in hub.peer_ids() {
        push_unique(peer);
    }
    ordered
}

/// Decodes raw Extended `Bind` parameter bytes into [`PgValue`]s for live range routing
/// (`check-your-boundaries`).
fn decode_bind_routing_params(
    executor: &Executor,
    resolved_types: &[u32],
    raw_bytes: &[u8],
) -> Result<(Vec<Option<PgValue>>, FormatSpec), PgError> {
    let mut values = Values::from_bytes(raw_bytes);
    let param_formats = values.formats()?;
    let count = values.count()?;
    if count != resolved_types.len() {
        return Err(PgError::error(
            SqlState::PROTOCOL_VIOLATION,
            format!(
                "bind message supplies {} parameters, but prepared statement requires {}",
                count,
                resolved_types.len()
            ),
        ));
    }
    if param_formats.given() > 1 && param_formats.given() != count {
        return Err(PgError::error(
            SqlState::PROTOCOL_VIOLATION,
            "bind message has mismatched parameter format count",
        ));
    }
    let mut params = Vec::with_capacity(count);
    for (idx, &oid) in resolved_types.iter().enumerate() {
        let fmt = param_formats.of(idx);
        let raw_opt = values.value()?;
        let decoded = match (fmt, raw_opt) {
            (0, None) => None,
            (0, Some(bytes)) => {
                let s = pg_text(bytes)?;
                let val = input(oid, s, &executor.analysis(None)).map_err(|e| refusal(e, ""))?;
                Some(val)
            }
            (1, None) => {
                binary::receivable(oid).map_err(|e| refusal(e, ""))?;
                None
            }
            (1, Some(bytes)) => {
                let (val, read) = binary::receive(oid, bytes).map_err(|e| refusal(e, ""))?;
                if read != bytes.len() {
                    return Err(PgError::error(
                        SqlState::INVALID_BINARY_REPRESENTATION,
                        format!(
                            "incorrect binary data format in bind parameter {}",
                            idx.saturating_add(1)
                        ),
                    ));
                }
                Some(val)
            }
            (other, _) => {
                return Err(PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    format!("unsupported format code: {other}"),
                ));
            }
        };
        params.push(decoded);
    }
    let result_formats = values.formats()?;
    values.end()?;
    Ok((params, result_formats))
}

struct SingleGroupCall<'a> {
    group: GroupId,
    home: GroupId,
    live: &'a LiveRanges,
    fences: Vec<RouteFence>,
    local_write: bool,
    stmt: RemoteStmt,
    origin: RemoteRpcOrigin,
    retry_sql: Option<String>,
    schema_retries: u32,
}

struct RemoteRpcLaunch {
    peer: ReshardNodeId,
    candidates: Vec<ReshardNodeId>,
    attempts_left: usize,
    request: RemotePgRequest,
    op: RemoteRpcOp,
    origin: RemoteRpcOrigin,
    retry_sql: Option<String>,
    schema_retries: u32,
}

struct MultiGroupSelectCall<'a> {
    tree: &'a Tree,
    stmt_node: NodeId,
    routed_groups: Option<&'a [GroupId]>,
    home: GroupId,
    live: &'a LiveRanges,
    params: &'a [Option<PgValue>],
    param_oids: &'a [u32],
    requested_types: &'a [u32],
    raw_bind_bytes: Option<&'a [u8]>,
    include_row_description: bool,
    portal_name: Option<String>,
    max_rows: i32,
    origin: RemoteRpcOrigin,
    retry_sql: Option<String>,
    schema_retries: u32,
}

/// Parsed online F1 DDL command (`AC-T1.14.5`) validated by PostgreSQL 19's Bison grammar first.
enum ParsedOnlineDdl {
    AddColumn {
        table: String,
        if_exists: bool,
        column: String,
        if_not_exists: bool,
        type_name: String,
        type_mods: Vec<i64>,
        column_type_sql: String,
        default_sql: Option<String>,
        not_null: bool,
    },
    DropColumn {
        table: String,
        if_exists: bool,
        column: String,
        if_exists_col: bool,
    },
    CreateIndex {
        index: String,
        table: String,
        columns: Vec<String>,
        unique: bool,
        if_not_exists: bool,
    },
    DropIndex {
        index: String,
        if_exists: bool,
    },
}

fn pg_token_ident(tok: &amphora_pg_parser::lex::Token) -> Option<String> {
    match &tok.value {
        PgLexValue::Str(bytes) => std::str::from_utf8(bytes).ok().map(str::to_owned),
        PgLexValue::Keyword(kw) => Some((*kw).to_owned()),
        _ => None,
    }
}

fn pg_token_is_kw(tok: &amphora_pg_parser::lex::Token, kw: &str) -> bool {
    matches!(&tok.value, PgLexValue::Keyword(k) if k.eq_ignore_ascii_case(kw))
}

fn pg_token_is_char(tok: &amphora_pg_parser::lex::Token, ch: u8) -> bool {
    tok.token == i32::from(ch)
}

fn parse_optional_public_ident(
    tokens: &[amphora_pg_parser::lex::Token],
    pos: &mut usize,
) -> Option<String> {
    let first = pg_token_ident(tokens.get(*pos)?)?;
    *pos = pos.saturating_add(1);
    if tokens.get(*pos).is_some_and(|t| pg_token_is_char(t, b'.')) {
        if !first.eq_ignore_ascii_case("public") {
            return None;
        }
        *pos = pos.saturating_add(1);
        let second = pg_token_ident(tokens.get(*pos)?)?;
        *pos = pos.saturating_add(1);
        Some(second)
    } else {
        Some(first)
    }
}

fn parse_signed_i64_token(
    tokens: &[amphora_pg_parser::lex::Token],
    pos: &mut usize,
) -> Option<i64> {
    let mut neg = false;
    if tokens.get(*pos).is_some_and(|t| pg_token_is_char(t, b'-')) {
        neg = true;
        *pos = pos.saturating_add(1);
    }
    let t = tokens.get(*pos)?;
    let val = match &t.value {
        PgLexValue::Int(i) => i64::from(*i),
        PgLexValue::Str(bytes) => std::str::from_utf8(bytes).ok()?.parse::<i64>().ok()?,
        _ => return None,
    };
    *pos = pos.saturating_add(1);
    if neg { val.checked_neg() } else { Some(val) }
}

fn parse_online_ddl_default_expr(
    sql: &str,
    tokens: &[amphora_pg_parser::lex::Token],
    pos: &mut usize,
) -> Option<String> {
    let start_tok = tokens.get(*pos)?;
    if pg_token_is_kw(start_tok, "null") {
        *pos = pos.saturating_add(1);
        return Some("NULL".to_owned());
    }
    if pg_token_is_kw(start_tok, "true") {
        *pos = pos.saturating_add(1);
        return Some("1".to_owned());
    }
    if pg_token_is_kw(start_tok, "false") {
        *pos = pos.saturating_add(1);
        return Some("0".to_owned());
    }
    let mut sign = "";
    if pg_token_is_char(start_tok, b'-') {
        sign = "-";
        *pos = pos.saturating_add(1);
    } else if pg_token_is_char(start_tok, b'+') {
        *pos = pos.saturating_add(1);
    }
    let tok = tokens.get(*pos)?;
    match tok.token {
        scan_tokens::SCONST => {
            let PgLexValue::Str(bytes) = &tok.value else {
                return None;
            };
            let s = std::str::from_utf8(bytes).ok()?;
            *pos = pos.saturating_add(1);
            // Skip optional `::type` cast suffix accepted by PG grammar.
            if tokens
                .get(*pos)
                .is_some_and(|t| t.token == scan_tokens::TYPECAST)
            {
                *pos = pos.saturating_add(1);
                if tokens.get(*pos).is_some() {
                    *pos = pos.saturating_add(1);
                }
            }
            Some(format!("'{}'", s.replace('\'', "''")))
        }
        scan_tokens::ICONST => {
            let PgLexValue::Int(i) = tok.value else {
                return None;
            };
            *pos = pos.saturating_add(1);
            Some(format!("{sign}{i}"))
        }
        scan_tokens::FCONST => {
            let PgLexValue::Str(bytes) = &tok.value else {
                return None;
            };
            let s = std::str::from_utf8(bytes).ok()?;
            *pos = pos.saturating_add(1);
            Some(format!("{sign}{s}"))
        }
        _ => {
            // Bounded fallback for simple parenthesized constant expression.
            if pg_token_is_char(tok, b'(') {
                let start_off = tok.offset;
                let mut depth = 0usize;
                while let Some(t) = tokens.get(*pos) {
                    if pg_token_is_char(t, b'(') {
                        depth = depth.saturating_add(1);
                    } else if pg_token_is_char(t, b')') {
                        depth = depth.saturating_sub(1);
                        *pos = pos.saturating_add(1);
                        if depth == 0 {
                            let end_off = t.offset.saturating_add(1);
                            return sql.get(start_off..end_off).map(str::to_owned);
                        }
                        continue;
                    }
                    *pos = pos.saturating_add(1);
                }
            }
            None
        }
    }
}

/// Parses an online multi-range F1 DDL statement (`ALTER TABLE ADD/DROP COLUMN`,
/// `CREATE [UNIQUE] INDEX [CONCURRENTLY]`, `DROP INDEX [CONCURRENTLY]`) AFTER PostgreSQL 19's
/// full Bison grammar (`gram::parse_tree`) has already validated exact PG 19 syntax (`AC-T1.14.5`).
fn parse_online_ddl_stmt(sql: &str) -> Result<Option<ParsedOnlineDdl>, PgError> {
    let mut lexer = PgLexer::new(sql.as_bytes());
    let mut tokens = Vec::new();
    while let Some(tok) = lexer.next_token().map_err(|e| unparsed(e.into()))? {
        if pg_token_is_char(&tok, b';') {
            continue;
        }
        tokens.push(tok);
    }
    if tokens.is_empty() {
        return Ok(None);
    }
    let mut pos = 0usize;
    let first = tokens.get(pos);
    // 1. `ALTER TABLE [IF EXISTS] [public.]<table> ADD/DROP [COLUMN] ...`
    if first.is_some_and(|t| pg_token_is_kw(t, "alter"))
        && tokens.get(1).is_some_and(|t| pg_token_is_kw(t, "table"))
    {
        pos = 2;
        let mut if_exists = false;
        if tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "if"))
            && tokens
                .get(pos.saturating_add(1))
                .is_some_and(|t| pg_token_is_kw(t, "exists"))
        {
            if_exists = true;
            pos = pos.saturating_add(2);
        }
        let Some(table) = parse_optional_public_ident(&tokens, &mut pos) else {
            return Ok(None);
        };
        if tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "add")) {
            pos = pos.saturating_add(1);
            if tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "column")) {
                pos = pos.saturating_add(1);
            }
            let mut if_not_exists = false;
            if tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "if"))
                && tokens
                    .get(pos.saturating_add(1))
                    .is_some_and(|t| pg_token_is_kw(t, "not"))
                && tokens
                    .get(pos.saturating_add(2))
                    .is_some_and(|t| pg_token_is_kw(t, "exists"))
            {
                if_not_exists = true;
                pos = pos.saturating_add(3);
            }
            let Some(column) = tokens.get(pos).and_then(pg_token_ident) else {
                return Ok(None);
            };
            pos = pos.saturating_add(1);
            let Some(type_first) = tokens.get(pos).and_then(pg_token_ident) else {
                return Ok(None);
            };
            pos = pos.saturating_add(1);
            let mut type_name = type_first.to_ascii_lowercase();
            // Handle standard multi-word PostgreSQL 19 type names.
            if type_name == "double"
                && tokens
                    .get(pos)
                    .is_some_and(|t| pg_token_is_kw(t, "precision"))
            {
                type_name = "double precision".to_owned();
                pos = pos.saturating_add(1);
            } else if type_name == "character"
                && tokens
                    .get(pos)
                    .is_some_and(|t| pg_token_is_kw(t, "varying"))
            {
                type_name = "varchar".to_owned();
                pos = pos.saturating_add(1);
            }
            let mut type_mods = Vec::new();
            if tokens.get(pos).is_some_and(|t| pg_token_is_char(t, b'(')) {
                pos = pos.saturating_add(1);
                while let Some(tok) = tokens.get(pos) {
                    if pg_token_is_char(tok, b')') {
                        pos = pos.saturating_add(1);
                        break;
                    }
                    if pg_token_is_char(tok, b',') {
                        pos = pos.saturating_add(1);
                        continue;
                    }
                    let Some(m) = parse_signed_i64_token(&tokens, &mut pos) else {
                        return Ok(None);
                    };
                    type_mods.push(m);
                }
            }
            let mut column_type_sql = type_name.to_ascii_uppercase();
            if !type_mods.is_empty() {
                let rendered: Vec<String> = type_mods.iter().map(i64::to_string).collect();
                column_type_sql.push('(');
                column_type_sql.push_str(&rendered.join(", "));
                column_type_sql.push(')');
            }
            let mut default_sql: Option<String> = None;
            let mut not_null = false;
            while let Some(tok) = tokens.get(pos) {
                if pg_token_is_kw(tok, "default") {
                    pos = pos.saturating_add(1);
                    let Some(expr) = parse_online_ddl_default_expr(sql, &tokens, &mut pos) else {
                        return Ok(None);
                    };
                    default_sql = Some(expr);
                } else if pg_token_is_kw(tok, "not")
                    && tokens
                        .get(pos.saturating_add(1))
                        .is_some_and(|t| pg_token_is_kw(t, "null"))
                {
                    not_null = true;
                    pos = pos.saturating_add(2);
                } else if pg_token_is_kw(tok, "null") {
                    pos = pos.saturating_add(1);
                } else {
                    return Ok(None);
                }
            }
            return Ok(Some(ParsedOnlineDdl::AddColumn {
                table,
                if_exists,
                column,
                if_not_exists,
                type_name,
                type_mods,
                column_type_sql,
                default_sql,
                not_null,
            }));
        }
        if tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "drop")) {
            pos = pos.saturating_add(1);
            if tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "column")) {
                pos = pos.saturating_add(1);
            }
            let mut if_exists_col = false;
            if tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "if"))
                && tokens
                    .get(pos.saturating_add(1))
                    .is_some_and(|t| pg_token_is_kw(t, "exists"))
            {
                if_exists_col = true;
                pos = pos.saturating_add(2);
            }
            let Some(column) = tokens.get(pos).and_then(pg_token_ident) else {
                return Ok(None);
            };
            pos = pos.saturating_add(1);
            if let Some(tok) = tokens.get(pos)
                && (pg_token_is_kw(tok, "restrict") || pg_token_is_kw(tok, "cascade"))
            {
                pos = pos.saturating_add(1);
            }
            if pos == tokens.len() {
                return Ok(Some(ParsedOnlineDdl::DropColumn {
                    table,
                    if_exists,
                    column,
                    if_exists_col,
                }));
            }
        }
        return Ok(None);
    }

    // 2. `CREATE [UNIQUE] INDEX [CONCURRENTLY] [IF NOT EXISTS] <idx> ON [public.]<table> (<cols>)`
    if first.is_some_and(|t| pg_token_is_kw(t, "create")) {
        pos = 1;
        let mut unique = false;
        if tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "unique")) {
            unique = true;
            pos = pos.saturating_add(1);
        }
        if !tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "index")) {
            return Ok(None);
        }
        pos = pos.saturating_add(1);
        if tokens
            .get(pos)
            .is_some_and(|t| pg_token_is_kw(t, "concurrently"))
        {
            pos = pos.saturating_add(1);
        }
        let mut if_not_exists = false;
        if tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "if"))
            && tokens
                .get(pos.saturating_add(1))
                .is_some_and(|t| pg_token_is_kw(t, "not"))
            && tokens
                .get(pos.saturating_add(2))
                .is_some_and(|t| pg_token_is_kw(t, "exists"))
        {
            if_not_exists = true;
            pos = pos.saturating_add(3);
        }
        let Some(index) = tokens.get(pos).and_then(pg_token_ident) else {
            return Ok(None);
        };
        pos = pos.saturating_add(1);
        if !tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "on")) {
            return Ok(None);
        }
        pos = pos.saturating_add(1);
        let Some(table) = parse_optional_public_ident(&tokens, &mut pos) else {
            return Ok(None);
        };
        if !tokens.get(pos).is_some_and(|t| pg_token_is_char(t, b'(')) {
            return Ok(None);
        }
        pos = pos.saturating_add(1);
        let mut columns = Vec::new();
        while let Some(tok) = tokens.get(pos) {
            if pg_token_is_char(tok, b')') {
                pos = pos.saturating_add(1);
                break;
            }
            if pg_token_is_char(tok, b',') {
                pos = pos.saturating_add(1);
                continue;
            }
            let Some(col) = pg_token_ident(tok) else {
                return Ok(None);
            };
            pos = pos.saturating_add(1);
            // Skip optional ASC/DESC ordering modifier.
            if let Some(mod_tok) = tokens.get(pos)
                && (pg_token_is_kw(mod_tok, "asc") || pg_token_is_kw(mod_tok, "desc"))
            {
                pos = pos.saturating_add(1);
            }
            columns.push(col);
        }
        if !columns.is_empty() && pos == tokens.len() {
            return Ok(Some(ParsedOnlineDdl::CreateIndex {
                index,
                table,
                columns,
                unique,
                if_not_exists,
            }));
        }
        return Ok(None);
    }

    // 3. `DROP INDEX [CONCURRENTLY] [IF EXISTS] [public.]<idx> [RESTRICT | CASCADE]`
    if first.is_some_and(|t| pg_token_is_kw(t, "drop"))
        && tokens.get(1).is_some_and(|t| pg_token_is_kw(t, "index"))
    {
        pos = 2;
        if tokens
            .get(pos)
            .is_some_and(|t| pg_token_is_kw(t, "concurrently"))
        {
            pos = pos.saturating_add(1);
        }
        let mut if_exists = false;
        if tokens.get(pos).is_some_and(|t| pg_token_is_kw(t, "if"))
            && tokens
                .get(pos.saturating_add(1))
                .is_some_and(|t| pg_token_is_kw(t, "exists"))
        {
            if_exists = true;
            pos = pos.saturating_add(2);
        }
        let Some(index) = parse_optional_public_ident(&tokens, &mut pos) else {
            return Ok(None);
        };
        if let Some(tok) = tokens.get(pos)
            && (pg_token_is_kw(tok, "restrict") || pg_token_is_kw(tok, "cascade"))
        {
            pos = pos.saturating_add(1);
        }
        if pos == tokens.len() {
            return Ok(Some(ParsedOnlineDdl::DropIndex { index, if_exists }));
        }
    }

    Ok(None)
}

/// Splits a multi-statement Simple Query string on top-level semicolons using PostgreSQL 19's
/// lexer (respecting strings, dollar quotes, and comments) when `gram::parse_tree` returned
/// `Parsed::Unported`.
fn split_simple_statements_lexed(sql: &str) -> Result<Vec<String>, PgError> {
    let mut lexer = PgLexer::new(sql.as_bytes());
    let mut stmts = Vec::new();
    let mut start = 0usize;
    while let Some(tok) = lexer.next_token().map_err(|e| unparsed(e.into()))? {
        if pg_token_is_char(&tok, b';') {
            if let Some(part) = sql.get(start..tok.offset) {
                let trimmed = part.trim();
                if !trimmed.is_empty() {
                    stmts.push(trimmed.to_owned());
                }
            }
            start = tok.offset.saturating_add(1);
        }
    }
    if let Some(tail) = sql.get(start..) {
        let trimmed = tail.trim();
        if !trimmed.is_empty() {
            stmts.push(trimmed.to_owned());
        }
    }
    Ok(stmts)
}

impl Executor {
    /// Initializes the transaction-level cross-group snapshot read timestamp once on the first
    /// statement/read of an explicit `REPEATABLE READ` or `SERIALIZABLE` transaction on a split
    /// database (`AC-T1.14.5`).
    fn ensure_txn_read_ts(&mut self) -> Option<u64> {
        if self.block != Block::Explicit
            || !matches!(self.level, Level::RepeatableRead | Level::Serializable)
        {
            return None;
        }
        if let Some(ts) = self.txn_read_ts {
            return Some(ts);
        }
        let ts = self
            .databases
            .as_ref()
            .and_then(|dbs| dbs.remote_hub())
            .map_or_else(|| advance_hlc_ns(0), |hub| hub.next_commit_ts());
        self.txn_read_ts = Some(ts);
        Some(ts)
    }

    fn remote_isolation(&self) -> RemoteIsolation {
        match self.level {
            Level::ReadUncommitted | Level::ReadCommitted => RemoteIsolation::ReadCommitted,
            Level::RepeatableRead => RemoteIsolation::RepeatableRead,
            Level::Serializable => RemoteIsolation::Serializable,
        }
    }

    fn time_zone_name(&self) -> String {
        self.shown("TimeZone")
            .map(|(_, v)| v)
            .unwrap_or_else(|_| "UTC".to_owned())
    }

    fn effective_deadline(&self) -> Instant {
        if self.replica.is_some() {
            self.replicated_deadline()
        } else {
            let base = self
                .databases
                .as_ref()
                .map_or(Duration::from_secs(30), |dbs| dbs.deadline());
            Instant::now()
                .checked_add(base)
                .unwrap_or_else(Instant::now)
        }
    }

    /// Fresh bounded cleanup deadline derived from the database/hub RPC deadline (never reusing a
    /// potentially expired statement deadline, `no-picked-constants`).
    fn cleanup_deadline(&self, hub: Option<&Arc<RemotePgHub>>) -> Instant {
        let base = hub
            .map(|h| h.deadline())
            .or_else(|| self.databases.as_ref().map(|dbs| dbs.deadline()))
            .or_else(|| self.replica.as_ref().map(|r| r.deadline));
        match base {
            Some(d) => Instant::now().checked_add(d).unwrap_or_else(Instant::now),
            None => self.effective_deadline(),
        }
    }

    fn effective_budget(&self) -> Arc<Budget> {
        self.budget.clone().unwrap_or_else(crate::memory::process)
    }

    /// Best-effort cleanup of any open non-home or multi-group transaction on disconnect / `Drop`
    /// (`fail-safely`, `cleanup`).
    fn abort_active_group_txn_best_effort(&mut self) {
        let until = self.effective_deadline();
        match std::mem::replace(&mut self.group_txn, ActiveGroupTxn::None) {
            ActiveGroupTxn::None | ActiveGroupTxn::HomeLocal { .. } => {}
            ActiveGroupTxn::LocalRange { txn, .. } => {
                let _ = txn.rollback(until);
            }
            ActiveGroupTxn::Remote {
                group,
                peer,
                txn_id,
                next_req_id,
                started_remote,
                ..
            } => {
                if started_remote
                    && let Some(hub) = self.databases.as_ref().and_then(|dbs| dbs.remote_hub())
                {
                    hub.send_abort_best_effort(
                        peer,
                        self.session_database_name().to_owned(),
                        group,
                        txn_id,
                        next_req_id,
                    );
                }
            }
            ActiveGroupTxn::MultiGroup(mg) => {
                let hub_opt = self
                    .databases
                    .as_ref()
                    .and_then(|dbs| dbs.remote_hub().cloned());
                let db_name = self.session_database_name().to_owned();
                for (group, part) in mg.participants {
                    match part {
                        MultiGroupParticipant::HomeSelf { .. } => {
                            let _ = self.abort_replicated_speculative();
                        }
                        MultiGroupParticipant::Local { txn } => {
                            let _ = txn.rollback(until);
                        }
                        MultiGroupParticipant::Remote {
                            peer,
                            txn_id,
                            next_req_id,
                            ..
                        } => {
                            if let Some(hub) = &hub_opt {
                                hub.send_abort_best_effort(
                                    peer,
                                    db_name.clone(),
                                    group,
                                    txn_id,
                                    next_req_id,
                                );
                            }
                        }
                    }
                }
            }
        }
    }

    fn record_routed_error(&mut self, err: &PgError, out: &mut Vec<u8>) -> Result<(), PgError> {
        if self.block == Block::Explicit {
            self.block = Block::Failed;
        }
        self.routed_remaining.clear();
        wire::error_response(out, err)
    }

    /// Entry point for Simple Query when `range_epoch != 0 || !self.group_txn.is_none()`.
    /// Evaluates range routing BEFORE home-group `ReadIndex` (`AC-T1.14.3`).
    fn run_routed_simple_query(&mut self, sql: &str, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        self.sync_replicated_catalog();
        match self.flush_fused(out)? {
            FlushOutcome::Done => {}
            FlushOutcome::Refused => return Ok(Flow::Refused),
            FlushOutcome::Fatal => return Ok(Flow::Fatal),
            FlushOutcome::Waiting {
                holder,
                replay,
                running,
            } => {
                let barrier =
                    self.lease_charge(sql.len())
                        .map(|held| DeferredBarrier::SimpleQuery {
                            sql: sql.to_owned(),
                            held,
                        });
                return self.suspend_fused(holder, replay, running, barrier, out);
            }
        }
        self.prepared.clear_unnamed(self.lease.as_ref());
        self.remote_prepared.remove("");
        self.routed_remaining.clear();

        let (tree, statements) = match gram::parse_tree(sql.as_bytes()) {
            Ok(Parsed::Tree { tree, statements }) => (tree, statements),
            Ok(Parsed::Unported) => {
                let parts = match split_simple_statements_lexed(sql) {
                    Ok(p) => p,
                    Err(err) => {
                        return self.refuse_or_replicate_oid(&err, Flow::Done, out);
                    }
                };
                if parts.is_empty() {
                    wire::message(out, b'I', |_| {})?;
                    return Ok(Flow::Done);
                }
                for part in parts {
                    self.routed_remaining.push_back(PendingRoutedStmt {
                        sql: part,
                        schema_retries: 0,
                    });
                }
                return self.run_routed_simple_queue(out);
            }
            Err(refused) => {
                return self.refuse_or_replicate_oid(&unparsed(refused), Flow::Done, out);
            }
        };
        if statements.is_empty() {
            wire::message(out, b'I', |_| {})?;
            return Ok(Flow::Done);
        }
        for raw_id in statements {
            if let Ok(Node::RawStmt {
                stmt: Some(_),
                stmt_location,
                stmt_len,
            }) = tree.get(raw_id)
            {
                let slice = slice_raw_stmt(sql, *stmt_location, *stmt_len);
                if !slice.is_empty() {
                    self.routed_remaining.push_back(PendingRoutedStmt {
                        sql: slice.to_owned(),
                        schema_retries: 0,
                    });
                }
            }
        }
        if self.routed_remaining.is_empty() {
            wire::message(out, b'I', |_| {})?;
            return Ok(Flow::Done);
        }
        self.run_routed_simple_queue(out)
    }

    fn run_routed_simple_queue(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        while let Some(mut next_stmt) = self.routed_remaining.pop_front() {
            let flow = loop {
                match self.run_one_routed_simple_stmt_step(
                    &next_stmt.sql,
                    next_stmt.schema_retries,
                    out,
                )? {
                    RoutedStepOutcome::Done(flow) => break flow,
                    RoutedStepOutcome::RetrySchema {
                        sql,
                        target_ver,
                        next_retries,
                    } => {
                        let _ = self.wait_for_schema_refresh(target_ver);
                        next_stmt = PendingRoutedStmt {
                            sql,
                            schema_retries: next_retries,
                        };
                    }
                }
            };
            if flow != Flow::Done {
                return Ok(flow);
            }
        }
        Ok(Flow::Done)
    }

    /// Dispatches an online multi-range F1 DDL statement (`ALTER TABLE ADD/DROP COLUMN`,
    /// `CREATE [UNIQUE] INDEX [CONCURRENTLY]`, `DROP INDEX [CONCURRENTLY]`) off the `hyper-rt`
    /// shard via `PgDatabases::spawn_online_ddl` (`AC-T1.14.5`). Returns `Ok(None)` if `stmt_sql`
    /// is not an online F1 DDL command or has no bound `PgDatabases` registry.
    fn try_dispatch_online_ddl(
        &mut self,
        stmt_sql: &str,
        out: &mut Vec<u8>,
    ) -> Result<Option<Flow>, PgError> {
        let Some(parsed) = parse_online_ddl_stmt(stmt_sql)? else {
            return Ok(None);
        };
        let Some(databases) = self.databases.clone() else {
            return Ok(None);
        };
        if self.database_target.is_none() {
            return Ok(None);
        }
        if self.block != Block::None {
            let err = PgError::error(
                ACTIVE_SQL_TRANSACTION,
                "online schema change cannot run inside a transaction block",
            );
            self.record_routed_error(&err, out)?;
            return Ok(Some(Flow::Done));
        }
        self.sync_live_schema_barrier();
        let Some(public_ns) = self.catalog.namespace("public") else {
            let err = internal("public namespace missing from catalog");
            self.record_routed_error(&err, out)?;
            return Ok(Some(Flow::Done));
        };
        let Some(target) = self.database_target.as_ref() else {
            return Ok(None);
        };
        let live_ranges = target.live_ranges();
        let home = target.home_group();
        let db_name = self.session_database_name().to_owned();

        let (table_name, table_oid, spec, goal, command_tag) = match parsed {
            ParsedOnlineDdl::AddColumn {
                table,
                if_exists,
                column,
                if_not_exists,
                type_name,
                type_mods,
                column_type_sql,
                default_sql,
                not_null,
            } => {
                if table.starts_with("__amphora_") || column.starts_with("__amphora_") {
                    let err = PgError::error(
                        SqlState::new("42939"),
                        "reserved __amphora_ prefix cannot be altered by user DDL",
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                }
                let Some(oid) = self.catalog.relation(public_ns, &table) else {
                    if if_exists {
                        wire::notice_response(
                            out,
                            "NOTICE",
                            "00000",
                            &format!("relation \"{table}\" does not exist, skipping"),
                        )?;
                        complete(out, "ALTER TABLE")?;
                        return Ok(Some(Flow::Done));
                    }
                    let err = PgError::error(
                        SqlState::new("42P01"),
                        format!("relation \"{table}\" does not exist"),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                };
                if let Err(type_err) = amphora_pg_catalog::column_type(&type_name, &type_mods) {
                    let err = PgError::error(SqlState::new("42704"), type_err.to_string());
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                }
                let cols = self.catalog.columns(oid);
                if cols.iter().any(|c| c.name.eq_ignore_ascii_case(&column)) {
                    if if_not_exists {
                        wire::notice_response(
                            out,
                            "NOTICE",
                            "00000",
                            &format!(
                                "column \"{column}\" of relation \"{table}\" already exists, skipping"
                            ),
                        )?;
                        complete(out, "ALTER TABLE")?;
                        return Ok(Some(Flow::Done));
                    }
                    let err = PgError::error(
                        SqlState::new("42701"),
                        format!("column \"{column}\" of relation \"{table}\" already exists"),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                }
                let spec = OnlineDdlSpec::AddColumn {
                    table_name: table.clone(),
                    column_name: column,
                    column_type_sql,
                    default_sql,
                    not_null,
                };
                (table, oid, spec, JobGoal::Add, "ALTER TABLE")
            }
            ParsedOnlineDdl::DropColumn {
                table,
                if_exists,
                column,
                if_exists_col,
            } => {
                if table.starts_with("__amphora_") || column.starts_with("__amphora_") {
                    let err = PgError::error(
                        SqlState::new("42939"),
                        "reserved __amphora_ prefix cannot be altered by user DDL",
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                }
                let Some(oid) = self.catalog.relation(public_ns, &table) else {
                    if if_exists {
                        wire::notice_response(
                            out,
                            "NOTICE",
                            "00000",
                            &format!("relation \"{table}\" does not exist, skipping"),
                        )?;
                        complete(out, "ALTER TABLE")?;
                        return Ok(Some(Flow::Done));
                    }
                    let err = PgError::error(
                        SqlState::new("42P01"),
                        format!("relation \"{table}\" does not exist"),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                };
                let cols = self.catalog.columns(oid);
                if !cols.iter().any(|c| c.name.eq_ignore_ascii_case(&column)) {
                    if if_exists_col {
                        wire::notice_response(
                            out,
                            "NOTICE",
                            "00000",
                            &format!(
                                "column \"{column}\" of relation \"{table}\" does not exist, skipping"
                            ),
                        )?;
                        complete(out, "ALTER TABLE")?;
                        return Ok(Some(Flow::Done));
                    }
                    let err = PgError::error(
                        SqlState::new("42703"),
                        format!("column \"{column}\" of relation \"{table}\" does not exist"),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                }
                if self.catalog.column_referenced_by_index(&table, &column) {
                    let err = PgError::error(
                        SqlState::new("2BP01"),
                        format!(
                            "cannot drop column \"{column}\" of table \"{table}\" because an index or primary key depends on it"
                        ),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                }
                let spec = OnlineDdlSpec::DropColumn {
                    table_name: table.clone(),
                    column_name: column,
                };
                (table, oid, spec, JobGoal::Drop, "ALTER TABLE")
            }
            ParsedOnlineDdl::CreateIndex {
                index,
                table,
                columns,
                unique,
                if_not_exists,
            } => {
                if table.starts_with("__amphora_") || index.starts_with("__amphora_") {
                    let err = PgError::error(
                        SqlState::new("42939"),
                        "reserved __amphora_ prefix cannot be indexed by user DDL",
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                }
                let Some(oid) = self.catalog.relation(public_ns, &table) else {
                    let err = PgError::error(
                        SqlState::new("42P01"),
                        format!("relation \"{table}\" does not exist"),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                };
                let is_split_table = live_ranges.ranges.tables.contains_key(&oid);
                if !is_split_table
                    && self.current_range_epoch() == 0
                    && self.current_schema_version() == 0
                {
                    // Preserve existing single-node `CREATE INDEX` utility path on unsplit DBs.
                    return Ok(None);
                }
                if self.catalog.index_in_namespace(public_ns, &index) {
                    if if_not_exists {
                        wire::notice_response(
                            out,
                            "NOTICE",
                            "00000",
                            &format!("relation \"{index}\" already exists, skipping"),
                        )?;
                        complete(out, "CREATE INDEX")?;
                        return Ok(Some(Flow::Done));
                    }
                    let err = PgError::error(
                        SqlState::new("42P07"),
                        format!("relation \"{index}\" already exists"),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                }
                let table_cols = self.catalog.columns(oid);
                for col in &columns {
                    if !table_cols.iter().any(|c| c.name.eq_ignore_ascii_case(col)) {
                        let err = PgError::error(
                            SqlState::new("42703"),
                            format!("column \"{col}\" does not exist"),
                        );
                        self.record_routed_error(&err, out)?;
                        return Ok(Some(Flow::Done));
                    }
                }
                let spec = OnlineDdlSpec::CreateIndex {
                    table_name: table.clone(),
                    index_name: index,
                    columns_sql: columns,
                    unique,
                };
                (table, oid, spec, JobGoal::Add, "CREATE INDEX")
            }
            ParsedOnlineDdl::DropIndex { index, if_exists } => {
                if index.starts_with("__amphora_") {
                    let err = PgError::error(
                        SqlState::new("42939"),
                        "reserved __amphora_ index cannot be dropped by user DDL",
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                }
                let Some(table) = self.catalog.index_owner_table(&index) else {
                    if if_exists {
                        wire::notice_response(
                            out,
                            "NOTICE",
                            "00000",
                            &format!("index \"{index}\" does not exist, skipping"),
                        )?;
                        complete(out, "DROP INDEX")?;
                        return Ok(Some(Flow::Done));
                    }
                    let err = PgError::error(
                        SqlState::new("42704"),
                        format!("index \"{index}\" does not exist"),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                };
                let Some(oid) = self.catalog.relation(public_ns, &table) else {
                    let err = PgError::error(
                        SqlState::new("42P01"),
                        format!("relation \"{table}\" does not exist"),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Some(Flow::Done));
                };
                let spec = OnlineDdlSpec::DropIndex {
                    table_name: table.clone(),
                    index_name: index,
                };
                (table, oid, spec, JobGoal::Drop, "DROP INDEX")
            }
        };

        let mut group_set = BTreeSet::new();
        group_set.insert(home);
        if let Some(tbl_map) = live_ranges.ranges.tables.get(&table_oid) {
            for (g, _) in tbl_map.directory.groups() {
                group_set.insert(g);
            }
        }
        let pk_column = {
            let pk_attnums = self.catalog.read_primary_key(table_oid);
            let cols = self.catalog.columns(table_oid);
            pk_attnums
                .first()
                .and_then(|att| att.checked_sub(1))
                .and_then(|idx| cols.get(idx))
                .map(|c| c.name.clone())
        };
        let target_groups: Vec<GroupId> = group_set.into_iter().collect();
        let _ = table_name;
        let req = OnlineDdlRequest {
            database: db_name,
            table_oid,
            pk_column,
            spec,
            goal,
            target_groups,
            command_tag,
        };
        let until = self.effective_deadline();
        let dbs = Arc::clone(&databases);
        let waiter = match databases.spawn_online_ddl(move || run_online_ddl(&dbs, req, until)) {
            Ok(w) => w,
            Err(err) => {
                self.record_routed_error(&err, out)?;
                return Ok(Some(Flow::Done));
            }
        };
        self.committing = Some(Box::new(Committing {
            state: CommitState::DatabaseOp {
                waiter,
                settled: None,
            },
            then: AfterCommit::OnlineDdlSimple,
        }));
        Ok(Some(Flow::Committing))
    }

    fn run_one_routed_simple_stmt_step(
        &mut self,
        stmt_sql: &str,
        schema_retries: u32,
        out: &mut Vec<u8>,
    ) -> Result<RoutedStepOutcome, PgError> {
        self.sync_live_schema_barrier();
        let (tree, statements) = match gram::parse_tree(stmt_sql.as_bytes()) {
            Ok(Parsed::Tree { tree, statements }) => (tree, statements),
            Ok(Parsed::Unported) => {
                if let Some(flow) = self.try_dispatch_online_ddl(stmt_sql, out)? {
                    return Ok(RoutedStepOutcome::Done(flow));
                }
                let err = PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    "a rule this statement needs has no ported action yet",
                );
                self.record_routed_error(&err, out)?;
                return Ok(RoutedStepOutcome::Done(Flow::Done));
            }
            Err(refused) => {
                let err = unparsed(refused);
                self.record_routed_error(&err, out)?;
                return Ok(RoutedStepOutcome::Done(Flow::Done));
            }
        };
        let Some(&raw_id) = statements.first() else {
            wire::message(out, b'I', |_| {})?;
            return Ok(RoutedStepOutcome::Done(Flow::Done));
        };
        let Ok(Node::RawStmt {
            stmt: Some(stmt_node),
            ..
        }) = tree.get(raw_id)
        else {
            wire::message(out, b'I', |_| {})?;
            return Ok(RoutedStepOutcome::Done(Flow::Done));
        };
        let Ok(top) = tree.get(*stmt_node) else {
            let err = internal("parse tree node missing");
            self.record_routed_error(&err, out)?;
            return Ok(RoutedStepOutcome::Done(Flow::Done));
        };

        // 1. Transaction control (`BEGIN` / `START TRANSACTION` / `COMMIT` / `END` / `ROLLBACK`).
        if let Node::TransactionStmt {
            kind,
            options,
            chain,
            savepoint_name: None,
            gid: None,
            ..
        } = top
        {
            if *chain {
                let err = unsupported("this transaction command");
                self.record_routed_error(&err, out)?;
                return Ok(RoutedStepOutcome::Done(Flow::Done));
            }
            let modes = match transaction_modes(&tree, options) {
                Ok(m) => m,
                Err(err) => {
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(Flow::Done));
                }
            };
            return self
                .handle_routed_transaction_stmt(*kind, &modes, RemoteRpcOrigin::Simple, out)
                .map(RoutedStepOutcome::Done);
        }

        if self.block == Block::Failed {
            let err = aborted();
            self.routed_remaining.clear();
            wire::error_response(out, &err)?;
            return Ok(RoutedStepOutcome::Done(Flow::Done));
        }

        // 2. Session-local GUCs, `CREATE DATABASE`, `DROP DATABASE`, `COPY`, and Utility DDL.
        if matches!(top, Node::IndexStmt(_))
            && let Some(flow) = self.try_dispatch_online_ddl(stmt_sql, out)?
        {
            return Ok(RoutedStepOutcome::Done(flow));
        }
        if matches!(
            top,
            Node::VariableShowStmt { .. }
                | Node::VariableSetStmt { .. }
                | Node::CreatedbStmt { .. }
                | Node::DropdbStmt { .. }
                | Node::CopyStmt { .. }
                | Node::VacuumStmt { .. }
        ) {
            return self
                .run_home_local_simple_stmt(stmt_sql, Vec::new(), out)
                .map(RoutedStepOutcome::Done);
        }
        let now = if self.block == Block::None {
            (self.clock)()
        } else {
            self.began
        };
        let is_utility = {
            let session = self.analysis(Some(now));
            match utility(&tree, raw_id, &session) {
                Ok(Some(_)) => true,
                Ok(None) => false,
                Err(e) => {
                    let err = refusal(e, stmt_sql);
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(Flow::Done));
                }
            }
        };
        if is_utility {
            return self
                .run_home_local_simple_stmt(stmt_sql, Vec::new(), out)
                .map(RoutedStepOutcome::Done);
        }

        // 2b. Distributed `SELECT` shapes using `AVG(...)` or `OFFSET` bypass `pg-analysis` and
        // plan directly through `postgres/gather.rs` (rewriting shards to PG-valid SQL, `AC-T1.14.5`).
        if matches!(top, Node::SelectStmt(_))
            && needs_gather_rewrite(&tree, *stmt_node)
            && let Some(target) = self.database_target.as_ref()
        {
            let live = target.live_ranges();
            let home = target.home_group();
            return self.dispatch_multi_group_select(
                MultiGroupSelectCall {
                    tree: &tree,
                    stmt_node: *stmt_node,
                    routed_groups: None,
                    home,
                    live: &live,
                    params: &[],
                    param_oids: &[],
                    requested_types: &[],
                    raw_bind_bytes: None,
                    include_row_description: true,
                    portal_name: None,
                    max_rows: 0,
                    origin: RemoteRpcOrigin::Simple,
                    retry_sql: Some(stmt_sql.to_owned()),
                    schema_retries,
                },
                out,
            );
        }

        // 3. Analyze DML / `SELECT` and evaluate live range routing.
        let query = {
            let session = self.analysis(Some(now));
            match analyze(&tree, raw_id, &session, &[]) {
                Ok(q) => q,
                Err(e) => {
                    let err = refusal(e, stmt_sql);
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(Flow::Done));
                }
            }
        };
        if let Err(err) = self.may_run(&query) {
            self.record_routed_error(&err, out)?;
            return Ok(RoutedStepOutcome::Done(Flow::Done));
        }
        if !query.params.is_empty() {
            let err = PgError::error(SqlState::new("42P02"), "there is no parameter $1");
            self.record_routed_error(&err, out)?;
            return Ok(RoutedStepOutcome::Done(Flow::Done));
        }
        let range_plan = StatementKeyExtractor::extract(&query, &self.catalog);
        let Some(target) = self.database_target.as_ref() else {
            return self
                .run_home_local_simple_stmt(stmt_sql, Vec::new(), out)
                .map(RoutedStepOutcome::Done);
        };
        let live = target.live_ranges();
        let home = target.home_group();
        let decision = route_statement_with_inputs(
            &live.ranges,
            &live.local_holders,
            home,
            &range_plan,
            &RouteInputs {
                txn_group: self.group_txn.group(),
                params: &[],
                array_params: &[],
                tz: &self.time_zone,
            },
        );
        self.record_live_route(live.epoch, &decision);

        match decision {
            RouteDecision::UnsupportedSplit { reason } => {
                let err = PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    format!("{reason} is not supported yet"),
                );
                self.record_routed_error(&err, out)?;
                Ok(RoutedStepOutcome::Done(Flow::Done))
            }
            RouteDecision::Empty => {
                self.emit_empty_route_result(&query, stmt_sql, true, out)?;
                Ok(RoutedStepOutcome::Done(Flow::Done))
            }
            RouteDecision::Home(group) | RouteDecision::SingleGroup { group, .. } => {
                let fences = route_fences_for_plan(&live, &range_plan, group);
                let local_write = is_local_table_write(&range_plan, &live);
                self.dispatch_single_group_stmt(
                    SingleGroupCall {
                        group,
                        home,
                        live: &live,
                        fences,
                        local_write,
                        stmt: RemoteStmt::Simple {
                            sql: stmt_sql.to_owned(),
                        },
                        origin: RemoteRpcOrigin::Simple,
                        retry_sql: Some(stmt_sql.to_owned()),
                        schema_retries,
                    },
                    out,
                )
            }
            RouteDecision::MultiGroup { groups }
            | RouteDecision::SpanScan { groups, .. }
            | RouteDecision::FullScan { groups } => {
                if query.command != Command::Select || query.locking.is_some() {
                    let ids: Vec<u64> = groups.iter().map(|g| g.0).collect();
                    let err = PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!(
                            "cross-group write across range groups {ids:?} requires Parallel Commits"
                        ),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(Flow::Done));
                }
                self.dispatch_multi_group_select(
                    MultiGroupSelectCall {
                        tree: &tree,
                        stmt_node: *stmt_node,
                        routed_groups: Some(&groups),
                        home,
                        live: &live,
                        params: &[],
                        param_oids: &[],
                        requested_types: &[],
                        raw_bind_bytes: None,
                        include_row_description: true,
                        portal_name: None,
                        max_rows: 0,
                        origin: RemoteRpcOrigin::Simple,
                        retry_sql: Some(stmt_sql.to_owned()),
                        schema_retries,
                    },
                    out,
                )
            }
        }
    }

    fn emit_empty_route_result(
        &self,
        query: &Analyzed,
        sql: &str,
        include_row_description: bool,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        match query.command {
            Command::Select => {
                if include_row_description {
                    let cols = fields(query).map_err(|e| refusal(e, sql))?;
                    self.write_row_description(out, &cols, &FormatSpec::default())?;
                }
                complete(out, "SELECT 0")
            }
            Command::Insert => complete(out, "INSERT 0 0"),
            Command::Update => complete(out, "UPDATE 0"),
            Command::Delete => complete(out, "DELETE 0"),
        }
    }

    /// Executes a `BEGIN` / `COMMIT` / `ROLLBACK` statement across `ActiveGroupTxn` states
    /// (`no-implicit-states`, zero network hops on `BEGIN` and empty txns).
    fn handle_routed_transaction_stmt(
        &mut self,
        kind: TransactionStmtKind,
        modes: &[Mode],
        origin: RemoteRpcOrigin,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let is_extended = !matches!(origin, RemoteRpcOrigin::Simple);
        let refused_flow = if is_extended {
            Flow::Refused
        } else {
            Flow::Done
        };
        let tag = match kind {
            TransactionStmtKind::Start => "START TRANSACTION",
            _ => "BEGIN",
        };
        match (kind, self.block) {
            (TransactionStmtKind::Begin | TransactionStmtKind::Start, Block::None) => {
                if let Err(err) = self.take_modes(modes) {
                    self.record_routed_error(&err, out)?;
                    return Ok(refused_flow);
                }
                self.began = (self.clock)();
                self.queried = false;
                self.block = Block::Explicit;
                self.group_txn = ActiveGroupTxn::None;
                self.txn_read_ts = None;
                complete(out, tag)?;
                if is_extended {
                    self.pipelining = true;
                }
                Ok(Flow::Done)
            }
            (TransactionStmtKind::Begin | TransactionStmtKind::Start, Block::Explicit) => {
                if !modes.is_empty() {
                    let err = unsupported("a mode in this transaction block");
                    self.record_routed_error(&err, out)?;
                    return Ok(refused_flow);
                }
                wire::notice_response(
                    out,
                    "WARNING",
                    "25001",
                    "there is already a transaction in progress",
                )?;
                complete(out, tag)?;
                if is_extended {
                    self.pipelining = true;
                }
                Ok(Flow::Done)
            }
            (TransactionStmtKind::Begin | TransactionStmtKind::Start, Block::Failed) => {
                let err = aborted();
                self.routed_remaining.clear();
                wire::error_response(out, &err)?;
                Ok(refused_flow)
            }
            (
                TransactionStmtKind::Begin | TransactionStmtKind::Start,
                Block::Started | Block::Implicit,
            ) => {
                if let Err(err) = self.take_modes(modes) {
                    self.record_routed_error(&err, out)?;
                    return Ok(refused_flow);
                }
                self.block = Block::Explicit;
                complete(out, tag)?;
                if is_extended {
                    self.pipelining = true;
                }
                Ok(Flow::Done)
            }
            (TransactionStmtKind::Commit, Block::Explicit) => {
                let active = std::mem::replace(&mut self.group_txn, ActiveGroupTxn::None);
                match active {
                    ActiveGroupTxn::None => {
                        self.change_settings(Transactional::commit);
                        self.end();
                        complete(out, "COMMIT")?;
                        if is_extended {
                            self.pipelining = true;
                        }
                        Ok(Flow::Done)
                    }
                    ActiveGroupTxn::HomeLocal { fences, .. } => {
                        self.set_route_fences(fences);
                        let flow = self.in_order(out, |executor, out| {
                            let flow = executor.run_simple_query_body("COMMIT", out)?;
                            executor.launch_commit(flow, out)
                        })?;
                        if flow == Flow::Done && is_extended {
                            self.pipelining = true;
                        }
                        Ok(flow)
                    }
                    ActiveGroupTxn::LocalRange { txn, .. } => {
                        let until = self.effective_deadline();
                        match txn.commit(until) {
                            Ok((bytes, _)) => {
                                let has_err = extract_wire_error(&bytes).is_some();
                                if !has_err {
                                    self.change_settings(Transactional::commit);
                                }
                                self.end();
                                out.extend_from_slice(&bytes);
                                if is_extended && !has_err {
                                    self.pipelining = true;
                                }
                                Ok(if has_err { refused_flow } else { Flow::Done })
                            }
                            Err(err) => {
                                self.end();
                                wire::error_response(out, &err)?;
                                Ok(refused_flow)
                            }
                        }
                    }
                    ActiveGroupTxn::Remote {
                        group,
                        peer,
                        txn_id,
                        next_req_id,
                        fences,
                        started_remote,
                    } => {
                        if !started_remote {
                            self.change_settings(Transactional::commit);
                            self.end();
                            complete(out, "COMMIT")?;
                            if is_extended {
                                self.pipelining = true;
                            }
                            return Ok(Flow::Done);
                        }
                        let Some(hub) = self
                            .databases
                            .as_ref()
                            .and_then(|dbs| dbs.remote_hub().cloned())
                        else {
                            self.end();
                            let err = internal("remote PG hub missing during COMMIT");
                            wire::error_response(out, &err)?;
                            return Ok(refused_flow);
                        };
                        let (expected_schema_version, lease_expiry_hlc) =
                            self.current_schema_fence();
                        let request = RemotePgRequest {
                            txn_id,
                            req_id: next_req_id,
                            database: self.session_database_name().to_owned(),
                            group,
                            role: self.role.clone(),
                            superuser: self.superuser,
                            time_zone: self.time_zone_name(),
                            route_fences: fences,
                            kind: RemoteReqKind::Commit,
                        }
                        .with_schema_fence(expected_schema_version, lease_expiry_hlc);
                        let attempts = hub.peer_ids().len().saturating_add(1);
                        let commit_origin = if is_extended {
                            RemoteRpcOrigin::ExtendedCommit
                        } else {
                            RemoteRpcOrigin::Simple
                        };
                        self.launch_remote_rpc(
                            &hub,
                            RemoteRpcLaunch {
                                peer,
                                candidates: vec![peer],
                                attempts_left: attempts,
                                request,
                                op: RemoteRpcOp::Commit,
                                origin: commit_origin,
                                retry_sql: None,
                                schema_retries: 0,
                            },
                            out,
                        )
                    }
                    ActiveGroupTxn::MultiGroup(mg) => {
                        self.commit_multi_group_txn(*mg, is_extended, out)
                    }
                }
            }
            (TransactionStmtKind::Commit, Block::None) => {
                no_transaction(out)?;
                complete(out, "COMMIT")?;
                if is_extended {
                    self.pipelining = true;
                }
                Ok(Flow::Done)
            }
            (TransactionStmtKind::Commit, Block::Started | Block::Implicit) => {
                no_transaction(out)?;
                self.change_settings(Transactional::commit);
                self.end();
                complete(out, "COMMIT")?;
                if is_extended {
                    self.pipelining = true;
                }
                Ok(Flow::Done)
            }
            (TransactionStmtKind::Commit, Block::Failed)
            | (
                TransactionStmtKind::Rollback,
                Block::None | Block::Started | Block::Implicit | Block::Explicit | Block::Failed,
            ) => {
                if kind == TransactionStmtKind::Rollback
                    && matches!(self.block, Block::None | Block::Started | Block::Implicit)
                {
                    no_transaction(out)?;
                }
                let active = std::mem::replace(&mut self.group_txn, ActiveGroupTxn::None);
                match active {
                    ActiveGroupTxn::None => {
                        self.end();
                        complete(out, "ROLLBACK")?;
                        if is_extended {
                            self.pipelining = true;
                        }
                        Ok(Flow::Done)
                    }
                    ActiveGroupTxn::HomeLocal { .. } => {
                        if let Some(spent) = self.end_returning_oid()
                            && let Some(rep) = self.replica.clone()
                        {
                            match rep
                                .handle
                                .advance_pg_next_oid_async(spent, self.replicated_deadline())
                            {
                                Ok(waiter) => {
                                    self.committing = Some(Box::new(Committing {
                                        state: CommitState::RaftOidFloor {
                                            waiter,
                                            settled: None,
                                        },
                                        then: AfterCommit::ReplicatedRollback {
                                            query: None,
                                            from_execute: is_extended,
                                            tag: "ROLLBACK",
                                        },
                                    }));
                                    return Ok(Flow::Committing);
                                }
                                Err(refusal) => {
                                    let err = refusal_to_pg_error(refusal);
                                    wire::error_response(out, &err)?;
                                    return Ok(refused_flow);
                                }
                            }
                        }
                        complete(out, "ROLLBACK")?;
                        if is_extended {
                            self.pipelining = true;
                        }
                        Ok(Flow::Done)
                    }
                    ActiveGroupTxn::LocalRange { txn, .. } => {
                        let until = self.effective_deadline();
                        let _ = txn.rollback(until);
                        self.end();
                        complete(out, "ROLLBACK")?;
                        if is_extended {
                            self.pipelining = true;
                        }
                        Ok(Flow::Done)
                    }
                    ActiveGroupTxn::Remote {
                        group,
                        peer,
                        txn_id,
                        next_req_id,
                        started_remote,
                        ..
                    } => {
                        if !started_remote {
                            self.end();
                            complete(out, "ROLLBACK")?;
                            if is_extended {
                                self.pipelining = true;
                            }
                            return Ok(Flow::Done);
                        }
                        let Some(hub) = self
                            .databases
                            .as_ref()
                            .and_then(|dbs| dbs.remote_hub().cloned())
                        else {
                            self.end();
                            complete(out, "ROLLBACK")?;
                            if is_extended {
                                self.pipelining = true;
                            }
                            return Ok(Flow::Done);
                        };
                        let request = RemotePgRequest {
                            txn_id,
                            req_id: next_req_id,
                            database: self.session_database_name().to_owned(),
                            group,
                            role: self.role.clone(),
                            superuser: self.superuser,
                            time_zone: self.time_zone_name(),
                            route_fences: Vec::new(),
                            kind: RemoteReqKind::Rollback,
                        };
                        let attempts = hub.peer_ids().len().saturating_add(1);
                        let rb_origin = if is_extended {
                            RemoteRpcOrigin::ExtendedRollback
                        } else {
                            RemoteRpcOrigin::Simple
                        };
                        self.launch_remote_rpc(
                            &hub,
                            RemoteRpcLaunch {
                                peer,
                                candidates: vec![peer],
                                attempts_left: attempts,
                                request,
                                op: RemoteRpcOp::Rollback,
                                origin: rb_origin,
                                retry_sql: None,
                                schema_retries: 0,
                            },
                            out,
                        )
                    }
                    ActiveGroupTxn::MultiGroup(mg) => {
                        self.rollback_multi_group_txn(*mg, is_extended, out)
                    }
                }
            }
        }
    }

    /// Runs a single statement locally on `self.conn` (home group), ensuring a home `ReadIndex`
    /// when replicated and attaching `fences` onto the speculative Raft proposal.
    fn run_home_local_simple_stmt(
        &mut self,
        stmt_sql: &str,
        fences: Vec<RouteFence>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        if let Some(rep) = self.replica.clone() {
            if rep.published.has_active_pg_intents()
                && let Some(hub) = self
                    .databases
                    .as_ref()
                    .and_then(|dbs| dbs.remote_hub().cloned())
                && let Some(home) = self
                    .database_target
                    .as_ref()
                    .map(DatabaseTarget::home_group)
                && let Err(err) = hub.ensure_read_visibility_barrier(
                    self.session_database_name(),
                    home,
                    self.txn_read_ts,
                    self.effective_deadline(),
                )
            {
                self.record_routed_error(&err, out)?;
                return Ok(Flow::Done);
            }
            self.sync_replicated_catalog();
            if self.block != Block::Failed
                && !is_pure_tx_control(stmt_sql)
                && (self.replicated_spec.is_none()
                    || (self.renews_in_block() && !ends_block(stmt_sql)))
            {
                match rep.handle.read_index_async(self.replicated_deadline()) {
                    Ok(mut waiter) => {
                        let waker = std::task::Waker::noop();
                        let mut cx = Context::from_waker(waker);
                        match waiter.poll(&mut cx) {
                            Poll::Ready(Ok(rp)) => {
                                self.replicated_rp = Some(rp);
                            }
                            Poll::Ready(Err(refusal)) => {
                                let mapped = refusal_to_pg_error(refusal);
                                self.routed_remaining.clear();
                                return self.refuse_or_replicate_oid(&mapped, Flow::Done, out);
                            }
                            Poll::Pending => {
                                self.committing = Some(Box::new(Committing {
                                    state: CommitState::RaftReadIndex {
                                        waiter,
                                        settled: None,
                                    },
                                    then: AfterCommit::ReplicatedRoutedHome {
                                        stmt_sql: stmt_sql.to_owned(),
                                        fences,
                                    },
                                }));
                                return Ok(Flow::Committing);
                            }
                        }
                    }
                    Err(refusal) => {
                        let mapped = refusal_to_pg_error(refusal);
                        self.routed_remaining.clear();
                        return self.refuse_or_replicate_oid(&mapped, Flow::Done, out);
                    }
                }
            }
        }
        self.sync_live_schema_barrier();
        let (expected_schema_version, lease_expiry_hlc) = self.current_schema_fence();
        if expected_schema_version.is_some()
            && let Some(dbs) = &self.databases
            && let Some(home) = self
                .database_target
                .as_ref()
                .map(DatabaseTarget::home_group)
            && let Some(rt) = dbs.group_runtime(home)
        {
            let db_opt = dbs.open_database_by_name(self.session_database_name());
            if let Err(err) = Self::check_local_shard_schema_fence(
                db_opt.as_deref(),
                &rt,
                home,
                expected_schema_version,
                lease_expiry_hlc,
            ) {
                self.record_routed_error(&err, out)?;
                return Ok(Flow::Done);
            }
        }
        self.set_expected_schema_version(expected_schema_version);
        if self.block == Block::Explicit {
            if let Some(home) = self
                .database_target
                .as_ref()
                .map(DatabaseTarget::home_group)
            {
                match &mut self.group_txn {
                    ActiveGroupTxn::HomeLocal {
                        fences: active_fences,
                        ..
                    } => {
                        merge_route_fences(active_fences, &fences);
                    }
                    ActiveGroupTxn::None => {
                        if !self.in_active_txn()
                            && self.replica.is_none()
                            && let Err(err) = self.begin()
                        {
                            self.record_routed_error(&err, out)?;
                            return Ok(Flow::Done);
                        }
                        self.group_txn = ActiveGroupTxn::HomeLocal {
                            group: home,
                            fences: fences.clone(),
                        };
                    }
                    ActiveGroupTxn::MultiGroup(mg) => {
                        if let Some(MultiGroupParticipant::HomeSelf {
                            fences: active_fences,
                        }) = mg.participants.get_mut(&home)
                        {
                            merge_route_fences(active_fences, &fences);
                        }
                    }
                    ActiveGroupTxn::LocalRange { .. } | ActiveGroupTxn::Remote { .. } => {}
                }
            }
        } else {
            self.set_route_fences(fences);
        }
        self.in_order(out, |executor, out| {
            let flow = executor.run_simple_query_body(stmt_sql, out)?;
            executor.launch_commit(flow, out)
        })
    }

    /// Routes and executes one single-group statement (local home, local non-home range, remote
    /// peer leader over `MUX_PG_REMOTE`, or `0A000` when unreachable).
    fn dispatch_single_group_stmt(
        &mut self,
        call: SingleGroupCall<'_>,
        out: &mut Vec<u8>,
    ) -> Result<RoutedStepOutcome, PgError> {
        let SingleGroupCall {
            group,
            home,
            live,
            fences,
            local_write,
            stmt,
            origin,
            retry_sql,
            schema_retries,
        } = call;
        let is_extended = !matches!(origin, RemoteRpcOrigin::Simple);
        let refused_flow = if is_extended {
            Flow::Refused
        } else {
            Flow::Done
        };
        let (expected_schema_version, lease_expiry_hlc) = self.current_schema_fence();
        let prior_read_ts = self.txn_read_ts;
        let read_ts = self.ensure_txn_read_ts();
        // Promote explicit transactions touching >= 2 distinct groups into Parallel Commits
        // (`Protocol::Parallel`, `AC-T1.14.4`). Single-group transactions remain on the exact
        // zero-2PC fast path below!
        if self.block == Block::Explicit
            && (matches!(self.group_txn, ActiveGroupTxn::MultiGroup(_))
                || self.group_txn.group().is_some_and(|pinned| pinned != group))
        {
            return self
                .dispatch_multi_group_stmt(
                    SingleGroupCall {
                        group,
                        home,
                        live,
                        fences,
                        local_write,
                        stmt,
                        origin,
                        retry_sql,
                        schema_retries,
                    },
                    out,
                )
                .map(RoutedStepOutcome::Done);
        }

        let Some(databases) = self.databases.clone() else {
            return match stmt {
                RemoteStmt::Simple { sql } => self
                    .run_home_local_simple_stmt(&sql, fences, out)
                    .map(RoutedStepOutcome::Done),
                RemoteStmt::Extended { .. } => {
                    let err = PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        "range routing requires a bound database registry",
                    );
                    self.record_routed_error(&err, out)?;
                    Ok(RoutedStepOutcome::Done(refused_flow))
                }
            };
        };

        // Durably record `group` in `DatabaseRow::local_holders` BEFORE acknowledging the first
        // `KeyMap::Local` write targeting a non-home group (`AC-T1.14.3`, `safe-to-rerun`).
        if local_write
            && group != home
            && !live.local_holders.contains(&group)
            && let Err(err) = databases.ensure_local_holder(self.session_database_name(), group)
        {
            self.record_routed_error(&err, out)?;
            return Ok(RoutedStepOutcome::Done(refused_flow));
        }

        // Case 1: Already pinned to an open explicit transaction (`HomeLocal`, `LocalRange`, `Remote`).
        let until = self.effective_deadline();
        let session_db_name = self.session_database_name().to_owned();
        match &mut self.group_txn {
            ActiveGroupTxn::HomeLocal { .. } => {
                self.group_txn.merge_fences(&fences);
                return self
                    .exec_home_local_stmt(stmt, fences, origin, out)
                    .map(RoutedStepOutcome::Done);
            }
            ActiveGroupTxn::LocalRange { group: g, txn } => {
                let active_g = *g;
                if expected_schema_version.is_some()
                    && let Some(rt) = databases.group_runtime(active_g)
                {
                    let db_opt = databases.open_database_by_name(&session_db_name);
                    if let Err(err) = Self::check_local_shard_schema_fence(
                        db_opt.as_deref(),
                        &rt,
                        active_g,
                        expected_schema_version,
                        lease_expiry_hlc,
                    ) {
                        self.record_routed_error(&err, out)?;
                        return Ok(RoutedStepOutcome::Done(refused_flow));
                    }
                }
                txn.set_expected_schema_version(expected_schema_version);
                txn.merge_fences(&fences);
                return match txn.exec_stmt(&stmt, until) {
                    Ok((bytes, _)) => {
                        let has_err = extract_wire_error(&bytes).is_some();
                        if has_err && self.block == Block::Explicit {
                            self.block = Block::Failed;
                            self.routed_remaining.clear();
                        }
                        out.extend_from_slice(&bytes);
                        if is_extended && !has_err {
                            self.pipelining = true;
                        }
                        Ok(RoutedStepOutcome::Done(if has_err {
                            refused_flow
                        } else {
                            Flow::Done
                        }))
                    }
                    Err(err) => {
                        self.record_routed_error(&err, out)?;
                        Ok(RoutedStepOutcome::Done(refused_flow))
                    }
                };
            }
            ActiveGroupTxn::Remote {
                group: active_group,
                peer,
                txn_id,
                next_req_id,
                fences: active_fences,
                started_remote,
            } => {
                merge_route_fences(active_fences, &fences);
                let g = *active_group;
                let p = *peer;
                let tid = *txn_id;
                let req_id = *next_req_id;
                *next_req_id = next_req_id.saturating_add(1);
                let started = *started_remote;
                let all_fences = active_fences.clone();
                let Some(hub) = databases.remote_hub().cloned() else {
                    let err = internal("remote PG hub missing for active remote transaction");
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(refused_flow));
                };
                let kind = if started {
                    RemoteReqKind::Exec { stmt }
                } else if read_ts.is_some() {
                    RemoteReqKind::BeginAndExecAt {
                        stmt,
                        isolation: self.remote_isolation(),
                        read_only: self.read_only,
                        read_ts,
                    }
                } else {
                    RemoteReqKind::BeginAndExec {
                        stmt,
                        isolation: self.remote_isolation(),
                        read_only: self.read_only,
                    }
                };
                let request = RemotePgRequest {
                    txn_id: tid,
                    req_id,
                    database: self.session_database_name().to_owned(),
                    group: g,
                    role: self.role.clone(),
                    superuser: self.superuser,
                    time_zone: self.time_zone_name(),
                    route_fences: all_fences.clone(),
                    kind,
                }
                .with_schema_fence(expected_schema_version, lease_expiry_hlc);
                let op = if started {
                    RemoteRpcOp::Exec
                } else {
                    RemoteRpcOp::BeginAndExec {
                        group: g,
                        fences: all_fences,
                    }
                };
                return self
                    .launch_remote_rpc(
                        &hub,
                        RemoteRpcLaunch {
                            peer: p,
                            candidates: vec![p],
                            attempts_left: 1,
                            request,
                            op,
                            origin,
                            retry_sql: None,
                            schema_retries: 0,
                        },
                        out,
                    )
                    .map(RoutedStepOutcome::Done);
            }
            ActiveGroupTxn::None | ActiveGroupTxn::MultiGroup(_) => {}
        }

        // Case 2: Fresh autocommit statement OR first routed statement inside `BEGIN`.
        let has_hub = databases.remote_hub().is_some();
        let local_leader = is_group_local_leader(&databases, group);
        if group == home && (local_leader || !has_hub) {
            if self.block == Block::Explicit
                && read_ts.is_some()
                && let Some(rt) = databases.group_runtime(group)
            {
                if let Some(hub) = databases.remote_hub().cloned()
                    && let Err(err) = hub.ensure_read_visibility_barrier(
                        self.session_database_name(),
                        group,
                        read_ts,
                        until,
                    )
                {
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(refused_flow));
                }
                if prior_read_ts.is_some()
                    && let Err(err) = check_local_read_snapshot_ts(&rt, group, prior_read_ts, until)
                {
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(refused_flow));
                }
            }
            return self
                .exec_home_local_stmt(stmt, fences, origin, out)
                .map(RoutedStepOutcome::Done);
        }
        if group != home
            && local_leader
            && let Some(rt) = databases.group_runtime(group)
        {
            let budget = self.effective_budget();
            let tz = self.time_zone_name();
            let until = self.effective_deadline();
            let barrier_read_ts = if self.block == Block::Explicit {
                read_ts
            } else {
                None
            };
            if let Some(hub) = databases.remote_hub().cloned()
                && let Err(err) = hub.ensure_read_visibility_barrier(
                    self.session_database_name(),
                    group,
                    barrier_read_ts,
                    until,
                )
            {
                self.record_routed_error(&err, out)?;
                return Ok(RoutedStepOutcome::Done(refused_flow));
            }
            if self.block == Block::Explicit {
                if prior_read_ts.is_some()
                    && let Err(err) = check_local_read_snapshot_ts(&rt, group, prior_read_ts, until)
                {
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(refused_flow));
                }
                let db_opt = databases.open_database_by_name(self.session_database_name());
                if let Err(err) = Self::check_local_shard_schema_fence(
                    db_opt.as_deref(),
                    &rt,
                    group,
                    expected_schema_version,
                    lease_expiry_hlc,
                ) {
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(refused_flow));
                }
                let mut txn = match LocalGroupTxn::open(
                    group,
                    &rt,
                    &budget,
                    &self.role,
                    self.superuser,
                    &tz,
                    fences,
                ) {
                    Ok(mut t) => {
                        t.set_expected_schema_version(expected_schema_version);
                        if expected_schema_version.is_some()
                            && let Some(db) = db_opt.as_ref()
                        {
                            t.set_schema_source(Arc::clone(db));
                        }
                        t
                    }
                    Err(err) => {
                        self.record_routed_error(&err, out)?;
                        return Ok(RoutedStepOutcome::Done(refused_flow));
                    }
                };
                if let Err(err) = txn.begin_explicit(self.remote_isolation(), self.read_only, until)
                {
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(refused_flow));
                }
                if let Err(err) = check_local_read_snapshot_ts_post(&rt, group, prior_read_ts) {
                    let _ = txn.rollback(until);
                    self.record_routed_error(&err, out)?;
                    return Ok(RoutedStepOutcome::Done(refused_flow));
                }
                match txn.exec_stmt(&stmt, until) {
                    Ok((bytes, _)) => {
                        let has_err = extract_wire_error(&bytes).is_some();
                        if has_err {
                            self.block = Block::Failed;
                            self.routed_remaining.clear();
                        }
                        self.group_txn = ActiveGroupTxn::LocalRange {
                            group,
                            txn: Box::new(txn),
                        };
                        out.extend_from_slice(&bytes);
                        if is_extended && !has_err {
                            self.pipelining = true;
                        }
                        return Ok(RoutedStepOutcome::Done(if has_err {
                            refused_flow
                        } else {
                            Flow::Done
                        }));
                    }
                    Err(err) => {
                        let _ = txn.rollback(until);
                        self.record_routed_error(&err, out)?;
                        return Ok(RoutedStepOutcome::Done(refused_flow));
                    }
                }
            }
            let hub_opt = databases.remote_hub().cloned();
            let db_opt = databases.open_database_by_name(self.session_database_name());
            if let Err(err) = Self::check_local_shard_schema_fence(
                db_opt.as_deref(),
                &rt,
                group,
                expected_schema_version,
                lease_expiry_hlc,
            ) {
                let max_schema_retries = u32::try_from(
                    hub_opt
                        .as_ref()
                        .map_or(2, |h| h.peer_ids().len().saturating_add(4)),
                )
                .unwrap_or(8);
                if !is_extended
                    && self.block == Block::None
                    && self.group_txn.is_none()
                    && is_stale_schema_pg_error(&err)
                    && schema_retries < max_schema_retries
                    && let Some(sql) = retry_sql
                {
                    let target_ver = rt
                        .replica
                        .as_ref()
                        .map_or(0, |r| r.published_read_point().schema_version())
                        .max(expected_schema_version.unwrap_or(0).saturating_add(1));
                    return Ok(RoutedStepOutcome::RetrySchema {
                        sql,
                        target_ver,
                        next_retries: schema_retries.saturating_add(1),
                    });
                }
                self.record_routed_error(&err, out)?;
                return Ok(RoutedStepOutcome::Done(refused_flow));
            }
            let max_attempts = hub_opt
                .as_ref()
                .map_or(1, |h| h.peer_ids().len().saturating_add(2))
                .max(2);
            let mut attempt = 0usize;
            loop {
                attempt = attempt.saturating_add(1);
                let mut txn = match LocalGroupTxn::open(
                    group,
                    &rt,
                    &budget,
                    &self.role,
                    self.superuser,
                    &tz,
                    fences.clone(),
                ) {
                    Ok(mut t) => {
                        t.set_expected_schema_version(expected_schema_version);
                        if expected_schema_version.is_some()
                            && let Some(db) = db_opt.as_ref()
                        {
                            t.set_schema_source(Arc::clone(db));
                        }
                        t
                    }
                    Err(err) => {
                        self.record_routed_error(&err, out)?;
                        return Ok(RoutedStepOutcome::Done(refused_flow));
                    }
                };
                match txn.exec_stmt(&stmt, until) {
                    Ok((bytes, _)) => {
                        if let Some(err) = extract_wire_error(&bytes) {
                            if is_stale_schema_pg_error(&err)
                                && !is_extended
                                && self.block == Block::None
                                && self.group_txn.is_none()
                                && schema_retries
                                    < u32::try_from(max_attempts.saturating_add(2)).unwrap_or(6)
                                && let Some(sql) = retry_sql
                            {
                                let target_ver = rt
                                    .replica
                                    .as_ref()
                                    .map_or(0, |r| r.published_read_point().schema_version())
                                    .max(expected_schema_version.unwrap_or(0).saturating_add(1));
                                return Ok(RoutedStepOutcome::RetrySchema {
                                    sql,
                                    target_ver,
                                    next_retries: schema_retries.saturating_add(1),
                                });
                            }
                            if let Some(conflict) = decode_pg_intent_conflict_pg_error(&err)
                                && let Some(hub) = &hub_opt
                                && attempt < max_attempts
                                && Instant::now() < until
                                && hub
                                    .resolve_pg_intent_via_anchor(
                                        self.session_database_name(),
                                        group,
                                        &conflict,
                                        until,
                                    )
                                    .is_ok()
                            {
                                continue;
                            }
                        }
                        let has_err = extract_wire_error(&bytes).is_some();
                        out.extend_from_slice(&bytes);
                        if is_extended && !has_err {
                            self.pipelining = true;
                        }
                        return Ok(RoutedStepOutcome::Done(if has_err {
                            refused_flow
                        } else {
                            Flow::Done
                        }));
                    }
                    Err(err) => {
                        if is_stale_schema_pg_error(&err)
                            && !is_extended
                            && self.block == Block::None
                            && self.group_txn.is_none()
                            && schema_retries
                                < u32::try_from(max_attempts.saturating_add(2)).unwrap_or(6)
                            && let Some(sql) = retry_sql
                        {
                            let target_ver = rt
                                .replica
                                .as_ref()
                                .map_or(0, |r| r.published_read_point().schema_version())
                                .max(expected_schema_version.unwrap_or(0).saturating_add(1));
                            return Ok(RoutedStepOutcome::RetrySchema {
                                sql,
                                target_ver,
                                next_retries: schema_retries.saturating_add(1),
                            });
                        }
                        if let Some(conflict) = decode_pg_intent_conflict_pg_error(&err)
                            && let Some(hub) = &hub_opt
                            && attempt < max_attempts
                            && Instant::now() < until
                            && hub
                                .resolve_pg_intent_via_anchor(
                                    self.session_database_name(),
                                    group,
                                    &conflict,
                                    until,
                                )
                                .is_ok()
                        {
                            continue;
                        }
                        self.record_routed_error(&err, out)?;
                        return Ok(RoutedStepOutcome::Done(refused_flow));
                    }
                }
            }
        }

        if let Some(hub) = databases.remote_hub().cloned() {
            let candidates = candidate_peers_for_group(&databases, live, home, group, &hub);
            let Some(&first_peer) = candidates.first() else {
                let err = PgError::error(
                    SqlState::new("08006"),
                    format!("no peer leader reachable for range group {}", group.0),
                );
                self.record_routed_error(&err, out)?;
                return Ok(RoutedStepOutcome::Done(refused_flow));
            };
            let txn_id = hub.next_txn_id();
            let attempts = candidates.len().saturating_add(1);
            let (kind, op) = if self.block == Block::Explicit {
                let begin_kind = if read_ts.is_some() {
                    RemoteReqKind::BeginAndExecAt {
                        stmt,
                        isolation: self.remote_isolation(),
                        read_only: self.read_only,
                        read_ts,
                    }
                } else {
                    RemoteReqKind::BeginAndExec {
                        stmt,
                        isolation: self.remote_isolation(),
                        read_only: self.read_only,
                    }
                };
                (
                    begin_kind,
                    RemoteRpcOp::BeginAndExec {
                        group,
                        fences: fences.clone(),
                    },
                )
            } else {
                (RemoteReqKind::Autocommit { stmt }, RemoteRpcOp::Autocommit)
            };
            let request = RemotePgRequest {
                txn_id,
                req_id: 1,
                database: self.session_database_name().to_owned(),
                group,
                role: self.role.clone(),
                superuser: self.superuser,
                time_zone: self.time_zone_name(),
                route_fences: fences,
                kind,
            }
            .with_schema_fence(expected_schema_version, lease_expiry_hlc);
            return self
                .launch_remote_rpc(
                    &hub,
                    RemoteRpcLaunch {
                        peer: first_peer,
                        candidates,
                        attempts_left: attempts,
                        request,
                        op,
                        origin,
                        retry_sql,
                        schema_retries,
                    },
                    out,
                )
                .map(RoutedStepOutcome::Done);
        }

        // Standalone mode without local range runtime or remote hub (preserves W49-1 `0A000`
        // contract in `ranges.rs::w49_1_split_racing_register_and_between_bind_and_execute_reroutes_immediately`).
        let err = PgError::error(
            SqlState::FEATURE_NOT_SUPPORTED,
            format!(
                "statement routed to non-home range group {}; remote execution is not enabled yet",
                group.0
            ),
        );
        self.record_routed_error(&err, out)?;
        Ok(RoutedStepOutcome::Done(refused_flow))
    }

    /// Promotes an open explicit single-group transaction into `ActiveGroupTxn::MultiGroup` and
    /// executes `stmt` on `group`'s participant (`Protocol::Parallel`, `AC-T1.14.4`).
    fn dispatch_multi_group_stmt(
        &mut self,
        call: SingleGroupCall<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let SingleGroupCall {
            group,
            home,
            live,
            fences,
            local_write,
            stmt,
            origin,
            ..
        } = call;
        let (expected_schema_version, lease_expiry_hlc) = self.current_schema_fence();
        let is_extended = !matches!(origin, RemoteRpcOrigin::Simple);
        let refused_flow = if is_extended {
            Flow::Refused
        } else {
            Flow::Done
        };
        let Some(databases) = self.databases.clone() else {
            let err = PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "cross-group transactions require a bound database registry",
            );
            self.record_routed_error(&err, out)?;
            return Ok(refused_flow);
        };
        let hub_opt = databases.remote_hub().cloned();
        let local_leader = is_group_local_leader(&databases, group);
        if !local_leader && hub_opt.is_none() && databases.group_runtime(group).is_none() {
            let err = PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                format!(
                    "statement routed to non-home range group {}; remote execution is not enabled yet",
                    group.0
                ),
            );
            self.record_routed_error(&err, out)?;
            return Ok(refused_flow);
        }
        if local_write
            && group != home
            && !live.local_holders.contains(&group)
            && let Err(err) = databases.ensure_local_holder(self.session_database_name(), group)
        {
            self.record_routed_error(&err, out)?;
            return Ok(refused_flow);
        }

        // Promote existing single-group affinity into `MultiGroup` once.
        if !matches!(self.group_txn, ActiveGroupTxn::MultiGroup(_)) {
            let prev = std::mem::replace(&mut self.group_txn, ActiveGroupTxn::None);
            let mut participants = BTreeMap::new();
            match prev {
                ActiveGroupTxn::None => {}
                ActiveGroupTxn::HomeLocal {
                    group: g,
                    fences: fs,
                } => {
                    participants.insert(g, MultiGroupParticipant::HomeSelf { fences: fs });
                }
                ActiveGroupTxn::LocalRange { group: g, txn } => {
                    participants.insert(g, MultiGroupParticipant::Local { txn });
                }
                ActiveGroupTxn::Remote {
                    group: g,
                    peer,
                    txn_id,
                    next_req_id,
                    fences: fs,
                    started_remote,
                } => {
                    if started_remote {
                        participants.insert(
                            g,
                            MultiGroupParticipant::Remote {
                                peer,
                                txn_id,
                                next_req_id,
                                fences: fs,
                            },
                        );
                    }
                }
                ActiveGroupTxn::MultiGroup(_) => {}
            }
            let (pg_txn, begin_hlc) = if let Some(hub) = &hub_opt {
                (hub.next_pg_intent_txn_id(), hub.next_commit_ts())
            } else {
                static STANDALONE_SEQ: AtomicU64 = AtomicU64::new(1);
                let seq = STANDALONE_SEQ.fetch_add(1, AtomicOrdering::Relaxed);
                let ts = u64::try_from(self.began).unwrap_or(seq).max(1);
                (
                    PgIntentTxnId {
                        coordinator: databases.node_id().0,
                        epoch: 1,
                        seq,
                    },
                    ts,
                )
            };
            self.group_txn = ActiveGroupTxn::MultiGroup(Box::new(MultiGroupTxn {
                pg_txn,
                priority: PgIntentPriority {
                    begin_hlc,
                    txn: pg_txn,
                },
                participants,
            }));
        }

        let until = self.effective_deadline();
        let has_existing = match &self.group_txn {
            ActiveGroupTxn::MultiGroup(mg) => mg.participants.contains_key(&group),
            _ => false,
        };

        if has_existing {
            let is_home_self = match &self.group_txn {
                ActiveGroupTxn::MultiGroup(mg) => matches!(
                    mg.participants.get(&group),
                    Some(MultiGroupParticipant::HomeSelf { .. })
                ),
                _ => false,
            };
            if is_home_self {
                return match stmt {
                    RemoteStmt::Simple { sql } => {
                        self.run_home_local_simple_stmt(&sql, fences, out)
                    }
                    RemoteStmt::Extended { .. } => {
                        let err = PgError::error(
                            SqlState::FEATURE_NOT_SUPPORTED,
                            "mixing Simple and Extended statements on home group inside one cross-group transaction is not supported",
                        );
                        self.record_routed_error(&err, out)?;
                        Ok(refused_flow)
                    }
                };
            }
            let db_name = self.session_database_name().to_owned();
            let txn_read_ts = self.txn_read_ts;
            let local_outcome = if let ActiveGroupTxn::MultiGroup(mg) = &mut self.group_txn
                && let Some(MultiGroupParticipant::Local { txn }) = mg.participants.get_mut(&group)
            {
                txn.set_expected_schema_version(expected_schema_version);
                txn.merge_fences(&fences);
                let barrier_res = if let Some(hub) = &hub_opt {
                    hub.ensure_read_visibility_barrier(&db_name, group, txn_read_ts, until)
                } else {
                    Ok(())
                };
                Some(barrier_res.and_then(|()| txn.exec_stmt(&stmt, until)))
            } else {
                None
            };
            if let Some(res) = local_outcome {
                return match res {
                    Ok((bytes, _)) => {
                        let has_err = extract_wire_error(&bytes).is_some();
                        if has_err {
                            self.block = Block::Failed;
                            self.routed_remaining.clear();
                        }
                        out.extend_from_slice(&bytes);
                        if is_extended && !has_err {
                            self.pipelining = true;
                        }
                        Ok(if has_err { refused_flow } else { Flow::Done })
                    }
                    Err(err) => {
                        self.record_routed_error(&err, out)?;
                        Ok(refused_flow)
                    }
                };
            }
            let remote_call = if let ActiveGroupTxn::MultiGroup(mg) = &mut self.group_txn
                && let Some(MultiGroupParticipant::Remote {
                    peer,
                    txn_id,
                    next_req_id,
                    fences: active_fences,
                }) = mg.participants.get_mut(&group)
            {
                merge_route_fences(active_fences, &fences);
                let req_id = *next_req_id;
                *next_req_id = next_req_id.saturating_add(1);
                Some((*peer, *txn_id, req_id, active_fences.clone()))
            } else {
                None
            };
            if let Some((peer, txn_id, req_id, all_fences)) = remote_call {
                let Some(hub) = &hub_opt else {
                    let err = internal("remote PG hub missing during cross-group Exec");
                    self.record_routed_error(&err, out)?;
                    return Ok(refused_flow);
                };
                let request = RemotePgRequest {
                    txn_id,
                    req_id,
                    database: self.session_database_name().to_owned(),
                    group,
                    role: self.role.clone(),
                    superuser: self.superuser,
                    time_zone: self.time_zone_name(),
                    route_fences: all_fences,
                    kind: RemoteReqKind::Exec { stmt },
                }
                .with_schema_fence(expected_schema_version, lease_expiry_hlc);
                return match hub
                    .send_request(peer, request)
                    .and_then(|w| w.wait_until(until))
                {
                    Ok(RemotePgReply::Wire { bytes, .. }) => {
                        let has_err = extract_wire_error(&bytes).is_some();
                        if has_err {
                            self.block = Block::Failed;
                            self.routed_remaining.clear();
                        }
                        out.extend_from_slice(&bytes);
                        if is_extended && !has_err {
                            self.pipelining = true;
                        }
                        Ok(if has_err { refused_flow } else { Flow::Done })
                    }
                    Ok(RemotePgReply::StaleRange { message }) => {
                        let err = PgError::error(SqlState::new("40001"), message)
                            .with_detail(STALE_RANGE_WHAT);
                        self.record_routed_error(&err, out)?;
                        Ok(refused_flow)
                    }
                    Ok(RemotePgReply::StaleSchema { message, .. }) => {
                        let err = stale_schema_pg_error(message);
                        self.record_routed_error(&err, out)?;
                        Ok(refused_flow)
                    }
                    Ok(RemotePgReply::PgError(werr)) => {
                        self.record_routed_error(&werr.into_pg(), out)?;
                        Ok(refused_flow)
                    }
                    Ok(other) => {
                        let err =
                            internal(&format!("unexpected cross-group Exec reply: {other:?}"));
                        self.record_routed_error(&err, out)?;
                        Ok(refused_flow)
                    }
                    Err(err) => {
                        self.record_routed_error(&err, out)?;
                        Ok(refused_flow)
                    }
                };
            }
        }

        // Open a brand-new participant for `group` inside the active `MultiGroupTxn`.
        let read_ts = self.ensure_txn_read_ts();
        if group == home
            && (local_leader || hub_opt.is_none())
            && matches!(stmt, RemoteStmt::Simple { .. })
        {
            if let Some(rt) = databases.group_runtime(group) {
                if let Some(hub) = &hub_opt
                    && let Err(err) = hub.ensure_read_visibility_barrier(
                        self.session_database_name(),
                        group,
                        read_ts,
                        until,
                    )
                {
                    self.record_routed_error(&err, out)?;
                    return Ok(refused_flow);
                }
                if let Err(err) = check_local_read_snapshot_ts(&rt, group, read_ts, until) {
                    self.record_routed_error(&err, out)?;
                    return Ok(refused_flow);
                }
            }
            if let ActiveGroupTxn::MultiGroup(mg) = &mut self.group_txn {
                mg.participants.insert(
                    group,
                    MultiGroupParticipant::HomeSelf {
                        fences: fences.clone(),
                    },
                );
            }
            if let RemoteStmt::Simple { sql } = stmt {
                return self.run_home_local_simple_stmt(&sql, fences, out);
            }
        }

        if (local_leader || hub_opt.is_none())
            && let Some(rt) = databases.group_runtime(group)
        {
            let db_opt = databases.open_database_by_name(self.session_database_name());
            if let Err(err) = Self::check_local_shard_schema_fence(
                db_opt.as_deref(),
                &rt,
                group,
                expected_schema_version,
                lease_expiry_hlc,
            ) {
                self.record_routed_error(&err, out)?;
                return Ok(refused_flow);
            }
            let budget = self.effective_budget();
            let tz = self.time_zone_name();
            let mut txn = match LocalGroupTxn::open_at(LocalGroupOpenAtArgs {
                database: self.session_database_name(),
                group,
                runtime: &rt,
                hub: hub_opt.as_ref(),
                budget: &budget,
                role: &self.role,
                superuser: self.superuser,
                time_zone: &tz,
                route_fences: fences,
                read_ts,
                until,
            }) {
                Ok(mut t) => {
                    t.set_expected_schema_version(expected_schema_version);
                    if expected_schema_version.is_some()
                        && let Some(db) = db_opt.as_ref()
                    {
                        t.set_schema_source(Arc::clone(db));
                    }
                    t
                }
                Err(err) => {
                    self.record_routed_error(&err, out)?;
                    return Ok(refused_flow);
                }
            };
            if let Err(err) = txn.begin_explicit(self.remote_isolation(), self.read_only, until) {
                self.record_routed_error(&err, out)?;
                return Ok(refused_flow);
            }
            if let Err(err) = check_local_read_snapshot_ts_post(&rt, group, read_ts) {
                let _ = txn.rollback(until);
                self.record_routed_error(&err, out)?;
                return Ok(refused_flow);
            }
            return match txn.exec_stmt(&stmt, until) {
                Ok((bytes, _)) => {
                    let has_err = extract_wire_error(&bytes).is_some();
                    if has_err {
                        self.block = Block::Failed;
                        self.routed_remaining.clear();
                    }
                    if let ActiveGroupTxn::MultiGroup(mg) = &mut self.group_txn {
                        mg.participants
                            .insert(group, MultiGroupParticipant::Local { txn: Box::new(txn) });
                    }
                    out.extend_from_slice(&bytes);
                    if is_extended && !has_err {
                        self.pipelining = true;
                    }
                    Ok(if has_err { refused_flow } else { Flow::Done })
                }
                Err(err) => {
                    let _ = txn.rollback(until);
                    self.record_routed_error(&err, out)?;
                    Ok(refused_flow)
                }
            };
        }

        let Some(hub) = hub_opt else {
            let err = PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                format!(
                    "statement routed to non-home range group {}; remote execution is not enabled yet",
                    group.0
                ),
            );
            self.record_routed_error(&err, out)?;
            return Ok(refused_flow);
        };
        let candidates = candidate_peers_for_group(&databases, live, home, group, &hub);
        let txn_id = hub.next_txn_id();
        let request = RemotePgRequest {
            txn_id,
            req_id: 1,
            database: self.session_database_name().to_owned(),
            group,
            role: self.role.clone(),
            superuser: self.superuser,
            time_zone: self.time_zone_name(),
            route_fences: fences.clone(),
            kind: RemoteReqKind::BeginAndExecAt {
                stmt,
                isolation: self.remote_isolation(),
                read_only: self.read_only,
                read_ts,
            },
        }
        .with_schema_fence(expected_schema_version, lease_expiry_hlc);
        match self.send_multi_group_remote_sync(&hub, &candidates, request, until) {
            Ok((peer, RemotePgReply::Wire { bytes, .. })) => {
                let has_err = extract_wire_error(&bytes).is_some();
                if has_err {
                    self.block = Block::Failed;
                    self.routed_remaining.clear();
                }
                if let ActiveGroupTxn::MultiGroup(mg) = &mut self.group_txn {
                    mg.participants.insert(
                        group,
                        MultiGroupParticipant::Remote {
                            peer,
                            txn_id,
                            next_req_id: 2,
                            fences,
                        },
                    );
                }
                out.extend_from_slice(&bytes);
                if is_extended && !has_err {
                    self.pipelining = true;
                }
                Ok(if has_err { refused_flow } else { Flow::Done })
            }
            Ok((_, RemotePgReply::StaleRange { message })) => {
                let err =
                    PgError::error(SqlState::new("40001"), message).with_detail(STALE_RANGE_WHAT);
                self.record_routed_error(&err, out)?;
                Ok(refused_flow)
            }
            Ok((_, RemotePgReply::StaleSchema { message, .. })) => {
                let err = stale_schema_pg_error(message);
                self.record_routed_error(&err, out)?;
                Ok(refused_flow)
            }
            Ok((_, RemotePgReply::PgError(werr))) => {
                self.record_routed_error(&werr.into_pg(), out)?;
                Ok(refused_flow)
            }
            Ok((_, other)) => {
                let err = internal(&format!(
                    "unexpected cross-group BeginAndExec reply: {other:?}"
                ));
                self.record_routed_error(&err, out)?;
                Ok(refused_flow)
            }
            Err(err) => {
                self.record_routed_error(&err, out)?;
                Ok(refused_flow)
            }
        }
    }

    fn send_multi_group_remote_sync(
        &self,
        hub: &Arc<RemotePgHub>,
        candidates: &[ReshardNodeId],
        request: RemotePgRequest,
        until: Instant,
    ) -> Result<(ReshardNodeId, RemotePgReply), PgError> {
        let mut preferred: Option<ReshardNodeId> = None;
        let mut idx = 0usize;
        let max_attempts = candidates.len().saturating_mul(2).max(1);
        let mut last_err: Option<PgError> = None;
        for _ in 0..max_attempts {
            if Instant::now() >= until {
                break;
            }
            let target = if let Some(p) = preferred.take() {
                p
            } else if let Some(&p) = candidates.get(idx) {
                idx = idx.saturating_add(1);
                if idx >= candidates.len() {
                    idx = 0;
                }
                p
            } else {
                break;
            };
            match hub
                .send_request(target, request.clone())
                .and_then(|w| w.wait_until(until))
            {
                Ok(RemotePgReply::NotLeader { leader }) => {
                    if let Some(id) = leader
                        && id != 0
                        && id != hub.node_id().0
                    {
                        preferred = Some(ReshardNodeId(id));
                    }
                }
                Ok(reply) => return Ok((target, reply)),
                Err(err) => {
                    last_err = Some(err);
                }
            }
        }
        Err(last_err.unwrap_or_else(|| {
            PgError::error(
                SqlState::new("25006"),
                format!("range group {} has no reachable leader", request.group.0),
            )
        }))
    }

    /// Commits a cross-group transaction in ONE parallel consensus round (`Protocol::Parallel`,
    /// `AC-T1.14.4`): stages durable invisible PG intents across all participants in parallel with
    /// an atomic `Staging` anchor on `anchor_group = min(participants)`, acks `COMMIT` immediately
    /// once all participants stage, and resolves visible materialization asynchronously.
    fn commit_multi_group_txn(
        &mut self,
        mut mg: MultiGroupTxn,
        is_extended: bool,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let refused_flow = if is_extended {
            Flow::Refused
        } else {
            Flow::Done
        };
        let participant_groups: Vec<GroupId> = mg.participants.keys().copied().collect();
        let Some(&anchor_group) = participant_groups.first() else {
            self.change_settings(Transactional::commit);
            self.end();
            complete(out, "COMMIT")?;
            if is_extended {
                self.pipelining = true;
            }
            return Ok(Flow::Done);
        };
        let hub_opt = self
            .databases
            .as_ref()
            .and_then(|dbs| dbs.remote_hub().cloned());
        let db_name = self.session_database_name().to_owned();
        let until = self.effective_deadline();
        let commit_ts = hub_opt
            .as_ref()
            .map_or(mg.priority.begin_hlc.saturating_add(1), |h| {
                h.next_commit_ts()
            });
        let (expected_schema_version, lease_expiry_hlc) = self.current_schema_fence();
        let validate_reads = self.level == Level::Serializable;
        let max_conflict_rounds = participant_groups.len().saturating_add(4);

        let mut staged_groups: BTreeSet<GroupId> = BTreeSet::new();
        let mut to_stage: Vec<GroupId> = participant_groups.clone();
        let mut failure: Option<PgError> = None;

        for _round in 0..max_conflict_rounds {
            if to_stage.is_empty() {
                break;
            }
            // 1. Dispatch ALL remote `StageIntent` proposals concurrently BEFORE waiting so every
            //    remote group's Raft consensus round executes in parallel (`Protocol::Parallel`).
            let mut pending_remote: Vec<(GroupId, RemoteRpcWaiter)> = Vec::new();
            let mut local_targets: Vec<GroupId> = Vec::new();
            let mut round_conflicts: Vec<(GroupId, PgIntentConflict)> = Vec::new();

            for &g in &to_stage {
                let is_anchor = g == anchor_group;
                let staging_participants = if is_anchor {
                    Some(participant_groups.clone())
                } else {
                    None
                };
                match mg.participants.get_mut(&g) {
                    Some(MultiGroupParticipant::Remote {
                        peer,
                        txn_id,
                        next_req_id,
                        fences,
                    }) => {
                        let Some(hub) = &hub_opt else {
                            failure = Some(internal("remote PG hub missing during StageIntent"));
                            break;
                        };
                        let req_id = *next_req_id;
                        *next_req_id = next_req_id.saturating_add(1);
                        let req = RemotePgRequest {
                            txn_id: *txn_id,
                            req_id,
                            database: db_name.clone(),
                            group: g,
                            role: self.role.clone(),
                            superuser: self.superuser,
                            time_zone: self.time_zone_name(),
                            route_fences: fences.clone(),
                            kind: RemoteReqKind::StageIntent {
                                pg_txn: mg.pg_txn,
                                anchor_group,
                                priority: mg.priority,
                                commit_ts,
                                staging_participants,
                                validate_reads,
                            },
                        }
                        .with_schema_fence(expected_schema_version, lease_expiry_hlc);
                        match hub.send_request(*peer, req) {
                            Ok(waiter) => pending_remote.push((g, waiter)),
                            Err(err) => {
                                failure = Some(err);
                                break;
                            }
                        }
                    }
                    Some(
                        MultiGroupParticipant::HomeSelf { .. }
                        | MultiGroupParticipant::Local { .. },
                    ) => {
                        local_targets.push(g);
                    }
                    None => {}
                }
            }

            // 2. While remote Raft rounds are in flight, stage local participants.
            if failure.is_none() {
                for g in local_targets {
                    let is_anchor = g == anchor_group;
                    let staging_participants = if is_anchor {
                        Some(participant_groups.iter().map(|id| id.0).collect())
                    } else {
                        None
                    };
                    let op = PgIntentOp::Stage {
                        txn: mg.pg_txn,
                        anchor_group: anchor_group.0,
                        priority: mg.priority,
                        commit_ts,
                        staging_participants,
                        validate_reads,
                        snapshot_index: 0,
                    };
                    let outcome = match mg.participants.get_mut(&g) {
                        Some(MultiGroupParticipant::HomeSelf { fences }) => {
                            self.set_expected_schema_version(expected_schema_version);
                            self.set_route_fences(fences.clone());
                            self.stage_replicated_intent(op, until)
                        }
                        Some(MultiGroupParticipant::Local { txn }) => {
                            txn.set_expected_schema_version(expected_schema_version);
                            txn.stage_intent(op, until).map(|(out, _)| out)
                        }
                        _ => continue,
                    };
                    match outcome {
                        Ok(StageIntentOutcome::Staged { .. }) => {
                            staged_groups.insert(g);
                        }
                        Ok(StageIntentOutcome::Conflict(conflict)) => {
                            round_conflicts.push((g, conflict));
                        }
                        Err(err) => {
                            failure = Some(err);
                            break;
                        }
                    }
                }
            }

            // 3. Collect all parallel remote `StageIntent` replies.
            for (g, waiter) in pending_remote {
                match waiter.wait_until(until) {
                    Ok(RemotePgReply::IntentStaged { .. }) => {
                        staged_groups.insert(g);
                    }
                    Ok(RemotePgReply::IntentConflict { conflict }) => {
                        round_conflicts.push((g, conflict));
                    }
                    Ok(RemotePgReply::StaleRange { message }) => {
                        if failure.is_none() {
                            failure = Some(
                                PgError::error(SqlState::new("40001"), message)
                                    .with_detail(STALE_RANGE_WHAT),
                            );
                        }
                    }
                    Ok(RemotePgReply::StaleSchema { message, .. }) => {
                        if failure.is_none() {
                            failure = Some(stale_schema_pg_error(message));
                        }
                    }
                    Ok(RemotePgReply::NotLeader { .. }) => {
                        if failure.is_none() {
                            failure = Some(PgError::error(
                                SqlState::new("25006"),
                                format!("range group {} lost leadership during commit", g.0),
                            ));
                        }
                    }
                    Ok(RemotePgReply::PgError(werr)) => {
                        if failure.is_none() {
                            failure = Some(werr.into_pg());
                        }
                    }
                    Ok(other) => {
                        if failure.is_none() {
                            failure = Some(internal(&format!(
                                "unexpected StageIntent reply from group {}: {other:?}",
                                g.0
                            )));
                        }
                    }
                    Err(err) => {
                        if failure.is_none() {
                            failure = Some(err);
                        }
                    }
                }
            }

            if failure.is_some() {
                break;
            }
            if round_conflicts.is_empty() {
                to_stage.clear();
                break;
            }
            // Resolve each conflicting holder via its durable anchor record and retry ONLY the
            // conflicted participant(s) (`AC-T1.14.4`).
            to_stage.clear();
            for (g, conflict) in round_conflicts {
                let resolved = if let Some(hub) = &hub_opt {
                    hub.resolve_pg_intent_via_anchor(&db_name, g, &conflict, until)
                } else {
                    Err(PgError::error(
                        SqlState::new("40001"),
                        "serialization conflict with concurrent cross-group intent",
                    ))
                };
                match resolved {
                    Ok(_) => to_stage.push(g),
                    Err(err) => {
                        failure = Some(err);
                        break;
                    }
                }
            }
            if failure.is_some() {
                break;
            }
        }

        if failure.is_none() && staged_groups.len() != participant_groups.len() {
            failure = Some(PgError::error(
                SqlState::new("40001"),
                "could not serialize cross-group transaction after conflict recovery retries",
            ));
        }

        if let Some(err) = failure {
            let outcome = self.abort_failed_multi_group(
                mg,
                MultiGroupAbortContext {
                    participant_groups: &participant_groups,
                    staged_groups: &staged_groups,
                    anchor_group,
                    db_name: &db_name,
                    hub: hub_opt.as_ref(),
                    cause: &err,
                },
            );
            match outcome {
                MultiGroupAbortOutcome::Committed { .. } => {
                    if let Some(hub) = &hub_opt {
                        hub.record_parallel_commit(1);
                    }
                    self.change_settings(Transactional::commit);
                    self.end();
                    complete(out, "COMMIT")?;
                    if is_extended {
                        self.pipelining = true;
                    }
                    return Ok(Flow::Done);
                }
                MultiGroupAbortOutcome::Aborted => {
                    self.end();
                    self.routed_remaining.clear();
                    wire::error_response(out, &err)?;
                    return Ok(refused_flow);
                }
                MultiGroupAbortOutcome::OutcomeUnknown(unknown_err) => {
                    self.end();
                    self.routed_remaining.clear();
                    wire::error_response(out, &unknown_err)?;
                    return Ok(refused_flow);
                }
            }
        }

        // ALL participants staged durably (and anchor holds `Staging { participants, commit_ts }`):
        // transaction is atomically committed in ONE consensus round! Dispatch async resolve across
        // all participants and immediately acknowledge `COMMIT` to the client (`Protocol::Parallel`).
        if let Some(hub) = &hub_opt {
            hub.record_parallel_commit(1);
            for &g in &participant_groups {
                hub.enqueue_async_resolve(AsyncResolveJob {
                    database: db_name.clone(),
                    group: g,
                    pg_txn: mg.pg_txn,
                    outcome: PgIntentOutcome::Committed,
                    commit_ts,
                    finalize_anchor: g == anchor_group,
                });
            }
        } else if let Some(databases) = &self.databases {
            // Standalone local multi-group fallback (no `RemotePgHub`): resolve directly on local replicas.
            for &g in &participant_groups {
                if let Some(rt) = databases.group_runtime(g)
                    && let Some(rep) = rt.replica.as_ref()
                    && let Ok(rp) = rep.read_index_pg(until)
                {
                    let prepared = ReplicatedPrepared::pg_intent_control(
                        Point {
                            index: rp.applied_index,
                            term: rp.applied_term,
                        },
                        PgIntentOp::Commit {
                            txn: mg.pg_txn,
                            commit_ts,
                            finalize_anchor: g == anchor_group,
                        },
                    );
                    let _ = rep.propose_pg_prepared_sync(prepared, 0, until);
                }
            }
        }
        self.change_settings(Transactional::commit);
        self.end();
        complete(out, "COMMIT")?;
        if is_extended {
            self.pipelining = true;
        }
        Ok(Flow::Done)
    }

    fn abort_failed_multi_group(
        &mut self,
        mg: MultiGroupTxn,
        ctx: MultiGroupAbortContext<'_>,
    ) -> MultiGroupAbortOutcome {
        let cleanup_until = self.cleanup_deadline(ctx.hub);
        let outcome = if let Some(hub) = ctx.hub {
            hub.resolve_failed_multi_group_commit(FailedMultiGroupAbortArgs {
                database: ctx.db_name,
                anchor_group: ctx.anchor_group,
                participant_groups: ctx.participant_groups,
                staged_groups: ctx.staged_groups,
                pg_txn: mg.pg_txn,
                cause: ctx.cause,
            })
        } else if let Some(databases) = &self.databases {
            // Standalone local multi-group fallback: apply the exact same anchor-first rule
            // with a fresh bounded cleanup deadline (never abort non-anchor participants unless
            // the anchor durably confirmed `PgAnchorStatus::Aborted`).
            let anchor_decision = (|| -> Result<Option<PgAnchorStatus>, PgError> {
                let rt = databases.group_runtime(ctx.anchor_group).ok_or_else(|| {
                    PgError::error(
                        SqlState::new("25006"),
                        format!("anchor group {} runtime unavailable", ctx.anchor_group.0),
                    )
                })?;
                let rep = rt.replica.as_ref().ok_or_else(|| {
                    PgError::error(
                        SqlState::new("25006"),
                        format!("anchor group {} replica unavailable", ctx.anchor_group.0),
                    )
                })?;
                let rp = rep
                    .read_index_pg(cleanup_until)
                    .map_err(refusal_to_pg_error)?;
                let prepared = ReplicatedPrepared::pg_intent_control(
                    Point {
                        index: rp.applied_index,
                        term: rp.applied_term,
                    },
                    PgIntentOp::DecideAnchor {
                        txn: mg.pg_txn,
                        outcome: PgIntentOutcome::Aborted,
                        commit_ts: 0,
                    },
                );
                match rep.propose_pg_prepared_sync(prepared, 0, cleanup_until) {
                    Ok(_) => {}
                    Err(amphora_api::Refusal::Serialization { ref what, .. })
                        if what == PG_INTENT_DECISION_MISMATCH_WHAT =>
                    {
                        rep.read_index_pg(cleanup_until)
                            .map_err(refusal_to_pg_error)?;
                    }
                    Err(refusal) => return Err(refusal_to_pg_error(refusal)),
                }
                Ok(rep.published_read_point().pg_anchor_status(mg.pg_txn))
            })();
            match anchor_decision {
                Ok(Some(PgAnchorStatus::Committed { commit_ts })) => {
                    for &g in ctx.participant_groups {
                        if let Some(rt) = databases.group_runtime(g)
                            && let Some(rep) = rt.replica.as_ref()
                            && let Ok(rp) = rep.read_index_pg(cleanup_until)
                        {
                            let prepared = ReplicatedPrepared::pg_intent_control(
                                Point {
                                    index: rp.applied_index,
                                    term: rp.applied_term,
                                },
                                PgIntentOp::Commit {
                                    txn: mg.pg_txn,
                                    commit_ts,
                                    finalize_anchor: g == ctx.anchor_group,
                                },
                            );
                            let _ = rep.propose_pg_prepared_sync(prepared, 0, cleanup_until);
                        }
                    }
                    MultiGroupAbortOutcome::Committed { commit_ts }
                }
                Ok(Some(PgAnchorStatus::Aborted)) => {
                    for &g in ctx.participant_groups {
                        if (ctx.staged_groups.contains(&g) || g == ctx.anchor_group)
                            && let Some(rt) = databases.group_runtime(g)
                            && let Some(rep) = rt.replica.as_ref()
                            && let Ok(rp) = rep.read_index_pg(cleanup_until)
                        {
                            let prepared = ReplicatedPrepared::pg_intent_control(
                                Point {
                                    index: rp.applied_index,
                                    term: rp.applied_term,
                                },
                                PgIntentOp::Abort {
                                    txn: mg.pg_txn,
                                    finalize_anchor: g == ctx.anchor_group,
                                },
                            );
                            let _ = rep.propose_pg_prepared_sync(prepared, 0, cleanup_until);
                        }
                    }
                    MultiGroupAbortOutcome::Aborted
                }
                Ok(other) => MultiGroupAbortOutcome::OutcomeUnknown(unknown_txn_outcome_pg_error(
                    ctx.cause,
                    &format!("undecided ({other:?})"),
                )),
                Err(anchor_err) => {
                    MultiGroupAbortOutcome::OutcomeUnknown(unknown_txn_outcome_pg_error(
                        ctx.cause,
                        &format!("{} ({})", anchor_err.message, anchor_err.code.code()),
                    ))
                }
            }
        } else {
            MultiGroupAbortOutcome::OutcomeUnknown(unknown_txn_outcome_pg_error(
                ctx.cause,
                "no database registry or remote hub available to confirm anchor",
            ))
        };

        // Clean up local/remote un-staged speculative sessions cleanly (note: `HomeSelf` speculative
        // cleanup and `RemoteReqKind::Rollback` only discard in-memory un-staged overlays and NEVER
        // propose a Raft `PgIntentOp::Abort`!).
        for (g, part) in mg.participants {
            if ctx.staged_groups.contains(&g) {
                continue;
            }
            match part {
                MultiGroupParticipant::HomeSelf { .. } => {
                    let _ = self.abort_replicated_speculative();
                }
                MultiGroupParticipant::Local { txn } => {
                    let _ = txn.rollback(cleanup_until);
                }
                MultiGroupParticipant::Remote {
                    peer,
                    txn_id,
                    next_req_id,
                    ..
                } => {
                    if let Some(hub) = ctx.hub {
                        hub.send_abort_best_effort(
                            peer,
                            ctx.db_name.to_owned(),
                            g,
                            txn_id,
                            next_req_id,
                        );
                    }
                }
            }
        }
        outcome
    }

    fn rollback_multi_group_txn(
        &mut self,
        mg: MultiGroupTxn,
        is_extended: bool,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let until = self.effective_deadline();
        let hub_opt = self
            .databases
            .as_ref()
            .and_then(|dbs| dbs.remote_hub().cloned());
        let db_name = self.session_database_name().to_owned();
        for (group, part) in mg.participants {
            match part {
                MultiGroupParticipant::HomeSelf { .. } => {
                    let _ = self.abort_replicated_speculative();
                }
                MultiGroupParticipant::Local { txn } => {
                    let _ = txn.rollback(until);
                }
                MultiGroupParticipant::Remote {
                    peer,
                    txn_id,
                    next_req_id,
                    ..
                } => {
                    if let Some(hub) = &hub_opt {
                        let req = RemotePgRequest {
                            txn_id,
                            req_id: next_req_id,
                            database: db_name.clone(),
                            group,
                            role: self.role.clone(),
                            superuser: self.superuser,
                            time_zone: self.time_zone_name(),
                            route_fences: Vec::new(),
                            kind: RemoteReqKind::Rollback,
                        };
                        let _ = hub.send_idempotent_sync(peer, req, until);
                    }
                }
            }
        }
        self.end();
        complete(out, "ROLLBACK")?;
        if is_extended {
            self.pipelining = true;
        }
        Ok(Flow::Done)
    }

    fn exec_home_local_stmt(
        &mut self,
        stmt: RemoteStmt,
        fences: Vec<RouteFence>,
        origin: RemoteRpcOrigin,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        match stmt {
            RemoteStmt::Simple { sql } => self.run_home_local_simple_stmt(&sql, fences, out),
            RemoteStmt::Extended {
                sql,
                param_oids,
                raw_bind_bytes,
                max_rows,
            } => {
                let is_extended = !matches!(origin, RemoteRpcOrigin::Simple);
                let refused_flow = if is_extended {
                    Flow::Refused
                } else {
                    Flow::Done
                };
                let Some(home_rt) = self
                    .database_target
                    .as_ref()
                    .map(|t| (t.home_group(), t.database().home_arc()))
                else {
                    let err = internal("missing home runtime for extended local execution");
                    self.record_routed_error(&err, out)?;
                    return Ok(refused_flow);
                };
                let (home, rt) = home_rt;
                let ext_stmt = RemoteStmt::Extended {
                    sql,
                    param_oids,
                    raw_bind_bytes,
                    max_rows,
                };
                let (expected_schema_version, lease_expiry_hlc) = self.current_schema_fence();
                let db_opt = self
                    .databases
                    .as_ref()
                    .and_then(|dbs| dbs.open_database_by_name(self.session_database_name()));
                if let Err(err) = Self::check_local_shard_schema_fence(
                    db_opt.as_deref(),
                    &rt,
                    home,
                    expected_schema_version,
                    lease_expiry_hlc,
                ) {
                    self.record_routed_error(&err, out)?;
                    return Ok(refused_flow);
                }
                if self.block == Block::Explicit {
                    // Use `LocalGroupTxn` on `home_rt` so Extended explicit transactions run on
                    // one unified code path (`no-bolt-ons`) with zero duplicate bind/portal state.
                    let until = self.effective_deadline();
                    let budget = self.effective_budget();
                    let tz = self.time_zone_name();
                    let mut txn = match LocalGroupTxn::open(
                        home,
                        &rt,
                        &budget,
                        &self.role,
                        self.superuser,
                        &tz,
                        fences,
                    ) {
                        Ok(mut t) => {
                            t.set_expected_schema_version(expected_schema_version);
                            if expected_schema_version.is_some()
                                && let Some(db) = db_opt.as_ref()
                            {
                                t.set_schema_source(Arc::clone(db));
                            }
                            t
                        }
                        Err(err) => {
                            self.record_routed_error(&err, out)?;
                            return Ok(refused_flow);
                        }
                    };
                    if let Err(err) =
                        txn.begin_explicit(self.remote_isolation(), self.read_only, until)
                    {
                        self.record_routed_error(&err, out)?;
                        return Ok(refused_flow);
                    }
                    return match txn.exec_stmt(&ext_stmt, until) {
                        Ok((bytes, _)) => {
                            let has_err = extract_wire_error(&bytes).is_some();
                            if has_err {
                                self.block = Block::Failed;
                            }
                            self.group_txn = ActiveGroupTxn::LocalRange {
                                group: home,
                                txn: Box::new(txn),
                            };
                            out.extend_from_slice(&bytes);
                            if !has_err {
                                self.pipelining = true;
                            }
                            Ok(if has_err { refused_flow } else { Flow::Done })
                        }
                        Err(err) => {
                            let _ = txn.rollback(until);
                            self.record_routed_error(&err, out)?;
                            Ok(refused_flow)
                        }
                    };
                }
                let until = self.effective_deadline();
                let budget = self.effective_budget();
                let tz = self.time_zone_name();
                let mut txn = match LocalGroupTxn::open(
                    home,
                    &rt,
                    &budget,
                    &self.role,
                    self.superuser,
                    &tz,
                    fences,
                ) {
                    Ok(mut t) => {
                        t.set_expected_schema_version(expected_schema_version);
                        if expected_schema_version.is_some()
                            && let Some(db) = db_opt.as_ref()
                        {
                            t.set_schema_source(Arc::clone(db));
                        }
                        t
                    }
                    Err(err) => {
                        self.record_routed_error(&err, out)?;
                        return Ok(refused_flow);
                    }
                };
                match txn.exec_stmt(&ext_stmt, until) {
                    Ok((bytes, _)) => {
                        let has_err = extract_wire_error(&bytes).is_some();
                        out.extend_from_slice(&bytes);
                        if !has_err {
                            self.pipelining = true;
                        }
                        Ok(if has_err { refused_flow } else { Flow::Done })
                    }
                    Err(err) => {
                        self.record_routed_error(&err, out)?;
                        Ok(refused_flow)
                    }
                }
            }
        }
    }

    fn launch_remote_rpc(
        &mut self,
        hub: &Arc<RemotePgHub>,
        launch: RemoteRpcLaunch,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let RemoteRpcLaunch {
            peer,
            candidates,
            attempts_left,
            request,
            op,
            origin,
            retry_sql,
            schema_retries,
        } = launch;
        let is_extended = !matches!(origin, RemoteRpcOrigin::Simple);
        let refused_flow = if is_extended {
            Flow::Refused
        } else {
            Flow::Done
        };
        match hub.send_request(peer, request.clone()) {
            Ok(waiter) => {
                self.committing = Some(Box::new(Committing {
                    state: CommitState::RemoteRpc {
                        waiter,
                        settled: None,
                    },
                    then: AfterCommit::RemoteRpc(Box::new(RemoteRpcCtx {
                        peer,
                        candidates,
                        attempts_left,
                        request,
                        op,
                        origin,
                        retry_sql,
                        schema_retries,
                    })),
                }));
                Ok(Flow::Committing)
            }
            Err(err) => {
                if matches!(op, RemoteRpcOp::Commit | RemoteRpcOp::Rollback) {
                    self.end();
                } else {
                    self.record_routed_error(&err, out)?;
                    return Ok(refused_flow);
                }
                wire::error_response(out, &err)?;
                Ok(refused_flow)
            }
        }
    }

    /// Settles an event-driven `CommitState::RemoteRpc` completion, handling `NotLeader`
    /// redirects, idempotent `Commit`/`Rollback` retry on link drop (`08006`), `StaleRange`
    /// fencing refusals, and multi-statement Simple Query continuation.
    fn settle_remote_rpc(
        &mut self,
        mut ctx: RemoteRpcCtx,
        res: Result<RemotePgReply, PgError>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let is_extended = !matches!(ctx.origin, RemoteRpcOrigin::Simple);
        let refused_flow = if is_extended {
            Flow::Refused
        } else {
            Flow::Done
        };

        // 1. Transient peer link drop (`08006`): retry idempotent `Commit`/`Rollback` with the
        //    EXACT SAME `(txn_id, req_id)` so `CompletedCache` deduplicates without re-applying.
        if let Err(ref err) = res
            && err.code.code() == "08006"
            && matches!(ctx.op, RemoteRpcOp::Commit | RemoteRpcOp::Rollback)
            && ctx.attempts_left > 1
            && let Some(hub) = self
                .databases
                .as_ref()
                .and_then(|dbs| dbs.remote_hub().cloned())
        {
            ctx.attempts_left = ctx.attempts_left.saturating_sub(1);
            return self.launch_remote_rpc(
                &hub,
                RemoteRpcLaunch {
                    peer: ctx.peer,
                    candidates: ctx.candidates,
                    attempts_left: ctx.attempts_left,
                    request: ctx.request,
                    op: ctx.op,
                    origin: ctx.origin,
                    retry_sql: ctx.retry_sql,
                    schema_retries: ctx.schema_retries,
                },
                out,
            );
        }

        // 2. `NotLeader` redirect before a remote session was pinned (`Autocommit` / `BeginAndExec`).
        if let Ok(RemotePgReply::NotLeader { leader }) = &res
            && matches!(
                ctx.op,
                RemoteRpcOp::Autocommit | RemoteRpcOp::BeginAndExec { .. }
            )
            && ctx.attempts_left > 1
            && let Some(databases) = self.databases.clone()
            && let Some(hub) = databases.remote_hub().cloned()
        {
            ctx.attempts_left = ctx.attempts_left.saturating_sub(1);
            if *leader == Some(hub.node_id().0)
                && let Some(target) = self.database_target.as_ref()
            {
                let live = target.live_ranges();
                let home = target.home_group();
                let group = ctx.request.group;
                let fences = ctx.request.route_fences;
                let inner_kind = match ctx.request.kind {
                    RemoteReqKind::SchemaFenced { inner, .. } => *inner,
                    other => other,
                };
                let stmt = match inner_kind {
                    RemoteReqKind::Autocommit { stmt }
                    | RemoteReqKind::BeginAndExec { stmt, .. }
                    | RemoteReqKind::BeginAndExecAt { stmt, .. } => stmt,
                    _ => {
                        let err = internal("unexpected request kind on local leader redirect");
                        self.record_routed_error(&err, out)?;
                        return Ok(refused_flow);
                    }
                };
                match self.dispatch_single_group_stmt(
                    SingleGroupCall {
                        group,
                        home,
                        live: &live,
                        fences,
                        local_write: false,
                        stmt,
                        origin: ctx.origin,
                        retry_sql: ctx.retry_sql,
                        schema_retries: ctx.schema_retries,
                    },
                    out,
                )? {
                    RoutedStepOutcome::Done(flow) => {
                        if flow == Flow::Done && !is_extended && !self.routed_remaining.is_empty() {
                            return self.run_routed_simple_queue(out);
                        }
                        return Ok(flow);
                    }
                    RoutedStepOutcome::RetrySchema {
                        sql,
                        target_ver,
                        next_retries,
                    } => {
                        let _ = self.wait_for_schema_refresh(target_ver);
                        self.routed_remaining.push_front(PendingRoutedStmt {
                            sql,
                            schema_retries: next_retries,
                        });
                        return self.run_routed_simple_queue(out);
                    }
                }
            }
            let next_peer = leader
                .map(ReshardNodeId)
                .filter(|&id| id != hub.node_id() && id != ctx.peer && id.0 != 0)
                .or_else(|| {
                    ctx.candidates
                        .iter()
                        .copied()
                        .find(|&p| p != ctx.peer && p != hub.node_id())
                });
            if let Some(next_peer) = next_peer {
                return self.launch_remote_rpc(
                    &hub,
                    RemoteRpcLaunch {
                        peer: next_peer,
                        candidates: ctx.candidates,
                        attempts_left: ctx.attempts_left,
                        request: ctx.request,
                        op: ctx.op,
                        origin: ctx.origin,
                        retry_sql: ctx.retry_sql,
                        schema_retries: ctx.schema_retries,
                    },
                    out,
                );
            }
        }

        // 3. Terminal reply handling.
        match res {
            Ok(RemotePgReply::Wire { bytes, .. }) => {
                let wire_err = extract_wire_error(&bytes);
                let has_err = wire_err.is_some();
                match ctx.op {
                    RemoteRpcOp::Autocommit => {
                        out.extend_from_slice(&bytes);
                        if has_err {
                            self.routed_remaining.clear();
                            return Ok(refused_flow);
                        }
                    }
                    RemoteRpcOp::BeginAndExec { group, fences } => {
                        self.group_txn = ActiveGroupTxn::Remote {
                            group,
                            peer: ctx.peer,
                            txn_id: ctx.request.txn_id,
                            next_req_id: ctx.request.req_id.saturating_add(1),
                            fences,
                            started_remote: true,
                        };
                        if has_err && self.block == Block::Explicit {
                            self.block = Block::Failed;
                            self.routed_remaining.clear();
                        }
                        out.extend_from_slice(&bytes);
                        if has_err {
                            return Ok(refused_flow);
                        }
                    }
                    RemoteRpcOp::Exec => {
                        if has_err && self.block == Block::Explicit {
                            self.block = Block::Failed;
                            self.routed_remaining.clear();
                        }
                        out.extend_from_slice(&bytes);
                        if has_err {
                            return Ok(refused_flow);
                        }
                    }
                    RemoteRpcOp::Commit => {
                        self.group_txn = ActiveGroupTxn::None;
                        if !has_err {
                            self.change_settings(Transactional::commit);
                        }
                        self.end();
                        out.extend_from_slice(&bytes);
                        if has_err {
                            self.routed_remaining.clear();
                            return Ok(refused_flow);
                        }
                    }
                    RemoteRpcOp::Rollback => {
                        self.group_txn = ActiveGroupTxn::None;
                        self.end();
                        complete(out, "ROLLBACK")?;
                    }
                }
                if is_extended {
                    self.pipelining = true;
                    return Ok(Flow::Done);
                }
                if !self.routed_remaining.is_empty() {
                    return self.run_routed_simple_queue(out);
                }
                Ok(Flow::Done)
            }
            Ok(RemotePgReply::Ok { .. }) => {
                match ctx.op {
                    RemoteRpcOp::Rollback => {
                        self.group_txn = ActiveGroupTxn::None;
                        self.end();
                        complete(out, "ROLLBACK")?;
                    }
                    RemoteRpcOp::Commit => {
                        self.group_txn = ActiveGroupTxn::None;
                        self.change_settings(Transactional::commit);
                        self.end();
                        complete(out, "COMMIT")?;
                    }
                    _ => {}
                }
                if is_extended {
                    self.pipelining = true;
                    return Ok(Flow::Done);
                }
                if !self.routed_remaining.is_empty() {
                    return self.run_routed_simple_queue(out);
                }
                Ok(Flow::Done)
            }
            Ok(RemotePgReply::StaleRange { message }) => {
                let err =
                    PgError::error(SqlState::new("40001"), message).with_detail(STALE_RANGE_WHAT);
                match ctx.op {
                    RemoteRpcOp::Commit | RemoteRpcOp::Rollback => {
                        self.group_txn = ActiveGroupTxn::None;
                        self.end();
                        self.routed_remaining.clear();
                        wire::error_response(out, &err)?;
                    }
                    _ => {
                        self.record_routed_error(&err, out)?;
                    }
                }
                Ok(refused_flow)
            }
            Ok(RemotePgReply::StaleSchema {
                expected,
                found,
                message,
            }) => {
                let max_schema_retries =
                    u32::try_from(ctx.candidates.len().saturating_add(4)).unwrap_or(8);
                if matches!(ctx.op, RemoteRpcOp::Autocommit)
                    && !is_extended
                    && self.block == Block::None
                    && self.group_txn.is_none()
                    && ctx.schema_retries < max_schema_retries
                    && let Some(sql) = ctx.retry_sql
                {
                    let target_ver = found.max(expected.saturating_add(1));
                    let _ = self.wait_for_schema_refresh(target_ver);
                    self.routed_remaining.push_front(PendingRoutedStmt {
                        sql,
                        schema_retries: ctx.schema_retries.saturating_add(1),
                    });
                    return self.run_routed_simple_queue(out);
                }
                let err = stale_schema_pg_error(message);
                match ctx.op {
                    RemoteRpcOp::Commit | RemoteRpcOp::Rollback => {
                        self.group_txn = ActiveGroupTxn::None;
                        self.end();
                        self.routed_remaining.clear();
                        wire::error_response(out, &err)?;
                    }
                    _ => {
                        self.record_routed_error(&err, out)?;
                    }
                }
                Ok(refused_flow)
            }
            Ok(RemotePgReply::NotLeader { .. }) => {
                let err = PgError::error(
                    SqlState::new("25006"),
                    format!(
                        "range group {} has no reachable leader",
                        ctx.request.group.0
                    ),
                );
                if matches!(ctx.op, RemoteRpcOp::Commit | RemoteRpcOp::Rollback) {
                    self.group_txn = ActiveGroupTxn::None;
                    self.end();
                    self.routed_remaining.clear();
                    wire::error_response(out, &err)?;
                } else {
                    self.record_routed_error(&err, out)?;
                }
                Ok(refused_flow)
            }
            Ok(RemotePgReply::PgError(werr)) => {
                let err = werr.into_pg();
                if matches!(ctx.op, RemoteRpcOp::Commit | RemoteRpcOp::Rollback) {
                    self.group_txn = ActiveGroupTxn::None;
                    self.end();
                    self.routed_remaining.clear();
                    wire::error_response(out, &err)?;
                } else {
                    self.record_routed_error(&err, out)?;
                }
                Ok(refused_flow)
            }
            Ok(
                RemotePgReply::IntentStaged { .. }
                | RemotePgReply::IntentConflict { .. }
                | RemotePgReply::AnchorStatus { .. }
                | RemotePgReply::IntentState { .. }
                | RemotePgReply::BackfillBatchResult { .. },
            ) => {
                let err = internal("unexpected PG intent control reply on single-group RPC");
                if matches!(ctx.op, RemoteRpcOp::Commit | RemoteRpcOp::Rollback) {
                    self.group_txn = ActiveGroupTxn::None;
                    self.end();
                    self.routed_remaining.clear();
                    wire::error_response(out, &err)?;
                } else {
                    self.record_routed_error(&err, out)?;
                }
                Ok(refused_flow)
            }
            Err(err) => {
                if matches!(ctx.op, RemoteRpcOp::Commit | RemoteRpcOp::Rollback) {
                    self.group_txn = ActiveGroupTxn::None;
                    self.end();
                    self.routed_remaining.clear();
                    wire::error_response(out, &err)?;
                } else {
                    self.record_routed_error(&err, out)?;
                }
                Ok(refused_flow)
            }
        }
    }

    /// Plans and executes a distributed read-only `SELECT` via `postgres/gather.rs` (`AC-T1.14.5`):
    /// targeted `IN`/`ANY` pruning, partial/final aggregates (`AVG`, `COUNT(DISTINCT)`, `GROUP BY`,
    /// `HAVING`), streaming `ORDER BY`/`LIMIT`/`OFFSET` + Extended portal suspend/resume, secondary
    /// index scans, `KeyMap::Local` scans, colocated and coordinator `INNER`/`LEFT` joins, and
    /// consistent cross-group read snapshot timestamps under `REPEATABLE READ`/`SERIALIZABLE`.
    fn dispatch_multi_group_select(
        &mut self,
        call: MultiGroupSelectCall<'_>,
        out: &mut Vec<u8>,
    ) -> Result<RoutedStepOutcome, PgError> {
        let MultiGroupSelectCall {
            tree,
            stmt_node,
            routed_groups,
            home,
            live,
            params,
            param_oids,
            requested_types,
            raw_bind_bytes,
            include_row_description,
            portal_name,
            max_rows,
            origin,
            retry_sql,
            schema_retries,
        } = call;
        let is_extended = !matches!(origin, RemoteRpcOrigin::Simple);
        let refused_flow = if is_extended {
            Flow::Refused
        } else {
            Flow::Done
        };
        let Some(databases) = self.databases.clone() else {
            let err = PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "distributed SELECT requires a bound database registry",
            );
            self.record_routed_error(&err, out)?;
            return Ok(RoutedStepOutcome::Done(refused_flow));
        };
        let hub_opt = databases.remote_hub().cloned();
        let read_ts = self.ensure_txn_read_ts();
        let (fallback_schema_ver, lease_expiry_hlc) = self.current_schema_fence();
        let db_opt = databases.open_database_by_name(self.session_database_name());

        let plan = match plan_gather_select(GatherPlanRequest {
            tree,
            stmt_node,
            catalog: &self.catalog,
            live,
            home,
            routed_groups,
            params,
            param_oids,
            requested_types,
            raw_bind_bytes,
        }) {
            Ok(p) => p,
            Err(err) => {
                self.record_routed_error(&err, out)?;
                return Ok(RoutedStepOutcome::Done(refused_flow));
            }
        };

        let until = self.effective_deadline();
        let budget = self.effective_budget();
        let tz = self.time_zone_name();

        match plan {
            GatherPlan::CoordinatorJoin(join_plan) => {
                let expected_schema_version =
                    join_plan.expected_schema_version.or(fallback_schema_ver);
                let mut total_shards = 0usize;
                let join_res = execute_coordinator_join(&join_plan, &budget, |fetch| {
                    let mut rows = Vec::new();
                    for &group in &fetch.groups {
                        total_shards = total_shards.saturating_add(1);
                        let wire = self.exec_gather_shard_sync(SyncShardExecArgs {
                            databases: &databases,
                            hub_opt: hub_opt.as_ref(),
                            live,
                            home,
                            group,
                            stmt: &fetch.stmt,
                            read_ts,
                            expected_schema_version,
                            lease_expiry_hlc,
                            until,
                            budget: &budget,
                            tz: &tz,
                        })?;
                        let dec = decode_wire_select_result(&wire)?;
                        rows.extend(dec.rows);
                    }
                    Ok(rows)
                });
                if let Some(hub) = &hub_opt {
                    hub.record_gather_query(
                        u64::try_from(total_shards).unwrap_or(u64::MAX),
                        false,
                        true,
                    );
                }
                match join_res {
                    Ok(result) => self
                        .finish_gathered_result(
                            FinishGatherArgs {
                                result,
                                include_row_description,
                                portal_name,
                                max_rows,
                                is_extended,
                            },
                            out,
                        )
                        .map(RoutedStepOutcome::Done),
                    Err(err) => {
                        let max_schema_retries =
                            u32::try_from(total_shards.saturating_add(4)).unwrap_or(8);
                        if !is_extended
                            && self.block == Block::None
                            && self.group_txn.is_none()
                            && is_stale_schema_pg_error(&err)
                            && schema_retries < max_schema_retries
                            && let Some(sql) = retry_sql
                        {
                            let target_ver = expected_schema_version.unwrap_or(0).saturating_add(1);
                            return Ok(RoutedStepOutcome::RetrySchema {
                                sql,
                                target_ver,
                                next_retries: schema_retries.saturating_add(1),
                            });
                        }
                        self.record_routed_error(&err, out)?;
                        Ok(RoutedStepOutcome::Done(refused_flow))
                    }
                }
            }
            GatherPlan::ShardFanout(fanout_plan) => {
                let expected_schema_version =
                    fanout_plan.expected_schema_version.or(fallback_schema_ver);
                for &g in &fanout_plan.groups {
                    if databases.group_runtime(g).is_none() && hub_opt.is_none() {
                        let ids: Vec<u64> = fanout_plan.groups.iter().map(|id| id.0).collect();
                        let err = PgError::error(
                            SqlState::FEATURE_NOT_SUPPORTED,
                            format!(
                                "statement routed across range groups {ids:?}; distributed execution is not enabled yet"
                            ),
                        );
                        self.record_routed_error(&err, out)?;
                        return Ok(RoutedStepOutcome::Done(refused_flow));
                    }
                }
                if let Some(hub) = &hub_opt {
                    hub.record_gather_query(
                        u64::try_from(fanout_plan.groups.len()).unwrap_or(u64::MAX),
                        fanout_plan.is_colocated_join,
                        false,
                    );
                }
                if fanout_plan.groups.is_empty() {
                    return match merge_shard_fanout(&fanout_plan, &[], &budget) {
                        Ok(result) => self
                            .finish_gathered_result(
                                FinishGatherArgs {
                                    result,
                                    include_row_description,
                                    portal_name,
                                    max_rows,
                                    is_extended,
                                },
                                out,
                            )
                            .map(RoutedStepOutcome::Done),
                        Err(err) => {
                            self.record_routed_error(&err, out)?;
                            Ok(RoutedStepOutcome::Done(refused_flow))
                        }
                    };
                }

                let mut shards = Vec::with_capacity(fanout_plan.groups.len());
                let mut any_pending = false;

                for &group in &fanout_plan.groups {
                    if let Some(slot) = self.try_dispatch_open_txn_gather_shard(
                        OpenTxnGatherArgs {
                            group,
                            stmt: &fanout_plan.shard_stmt,
                            hub_opt: hub_opt.as_ref(),
                            expected_schema_version,
                            lease_expiry_hlc,
                            until,
                            tz: &tz,
                        },
                        &mut any_pending,
                    )? {
                        shards.push(slot);
                        continue;
                    }

                    let local_leader = is_group_local_leader(&databases, group);
                    if (local_leader || hub_opt.is_none())
                        && let Some(rt) = databases.group_runtime(group)
                    {
                        if let Err(err) = Self::check_local_shard_schema_fence(
                            db_opt.as_deref(),
                            &rt,
                            group,
                            expected_schema_version,
                            lease_expiry_hlc,
                        ) {
                            shards.push(GatherShardSlot::Done(Err(err)));
                            continue;
                        }
                        let res = LocalGroupTxn::open_at(LocalGroupOpenAtArgs {
                            database: self.session_database_name(),
                            group,
                            runtime: &rt,
                            hub: hub_opt.as_ref(),
                            budget: &budget,
                            role: &self.role,
                            superuser: self.superuser,
                            time_zone: &tz,
                            route_fences: Vec::new(),
                            read_ts,
                            until,
                        })
                        .and_then(|mut txn| {
                            txn.set_expected_schema_version(expected_schema_version);
                            if expected_schema_version.is_some()
                                && let Some(db) = db_opt.as_ref()
                            {
                                txn.set_schema_source(Arc::clone(db));
                            }
                            let (bytes, _) = txn.exec_stmt(&fanout_plan.shard_stmt, until)?;
                            check_local_read_snapshot_ts_post(&rt, group, read_ts)?;
                            Ok(bytes)
                        });
                        shards.push(GatherShardSlot::Done(res));
                    } else if let Some(hub) = &hub_opt {
                        let candidates =
                            candidate_peers_for_group(&databases, live, home, group, hub);
                        let Some(&first_peer) = candidates.first() else {
                            let err = PgError::error(
                                SqlState::new("08006"),
                                format!("no peer leader reachable for range group {}", group.0),
                            );
                            self.record_routed_error(&err, out)?;
                            return Ok(RoutedStepOutcome::Done(refused_flow));
                        };
                        let kind = if read_ts.is_some() {
                            RemoteReqKind::ReadQueryAt {
                                stmt: fanout_plan.shard_stmt.clone(),
                                read_ts,
                            }
                        } else {
                            RemoteReqKind::ReadQuery {
                                stmt: fanout_plan.shard_stmt.clone(),
                            }
                        };
                        let request = RemotePgRequest {
                            txn_id: hub.next_txn_id(),
                            req_id: 1,
                            database: self.session_database_name().to_owned(),
                            group,
                            role: self.role.clone(),
                            superuser: self.superuser,
                            time_zone: tz.clone(),
                            route_fences: Vec::new(),
                            kind,
                        }
                        .with_schema_fence(expected_schema_version, lease_expiry_hlc);
                        let attempts = candidates.len().saturating_add(1);
                        match hub.send_request(first_peer, request.clone()) {
                            Ok(waiter) => {
                                any_pending = true;
                                shards.push(GatherShardSlot::Pending(Box::new(
                                    GatherPendingShard {
                                        group,
                                        peer: first_peer,
                                        candidates,
                                        attempts_left: attempts,
                                        request,
                                        waiter,
                                        settled: None,
                                    },
                                )));
                            }
                            Err(err) => {
                                shards.push(GatherShardSlot::Done(Err(err)));
                            }
                        }
                    }
                }

                let ctx = RemoteGatherCtx {
                    plan: fanout_plan,
                    include_row_description,
                    origin,
                    portal_name,
                    max_rows,
                    shards,
                    retry_sql,
                    schema_retries,
                };
                if any_pending {
                    self.committing = Some(Box::new(Committing {
                        state: CommitState::RemoteGather,
                        then: AfterCommit::RemoteGather(Box::new(ctx)),
                    }));
                    Ok(RoutedStepOutcome::Done(Flow::Committing))
                } else {
                    self.settle_remote_gather_step(ctx, out)
                }
            }
        }
    }

    fn try_dispatch_open_txn_gather_shard(
        &mut self,
        args: OpenTxnGatherArgs<'_>,
        any_pending: &mut bool,
    ) -> Result<Option<GatherShardSlot>, PgError> {
        let OpenTxnGatherArgs {
            group,
            stmt,
            hub_opt,
            expected_schema_version,
            lease_expiry_hlc,
            until,
            tz,
        } = args;
        let db_name = self.session_database_name().to_owned();
        let role = self.role.clone();
        let superuser = self.superuser;
        let has_home_writes = self.replicated_spec.is_some();

        match &mut self.group_txn {
            ActiveGroupTxn::None => Ok(None),
            ActiveGroupTxn::HomeLocal { group: g, .. } if *g == group => {
                if has_home_writes {
                    Ok(Some(GatherShardSlot::Done(Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        "distributed SELECT over uncommitted home-group writes is not supported",
                    )))))
                } else {
                    // Read-only `HomeLocal` executes through the local runtime path below with
                    // `read_ts` enforced so concurrent commits on `home` cannot leak.
                    Ok(None)
                }
            }
            ActiveGroupTxn::LocalRange { group: g, txn } if *g == group => {
                if let Some(hub) = hub_opt
                    && let Err(err) =
                        hub.ensure_read_visibility_barrier(&db_name, group, self.txn_read_ts, until)
                {
                    return Ok(Some(GatherShardSlot::Done(Err(err))));
                }
                txn.set_expected_schema_version(expected_schema_version);
                let res = txn.exec_stmt(stmt, until).map(|(bytes, _)| bytes);
                Ok(Some(GatherShardSlot::Done(res)))
            }
            ActiveGroupTxn::Remote {
                group: g,
                peer,
                txn_id,
                next_req_id,
                fences,
                started_remote,
            } if *g == group && *started_remote => {
                let Some(hub) = hub_opt else {
                    return Ok(Some(GatherShardSlot::Done(Err(internal(
                        "remote PG hub missing for active remote transaction",
                    )))));
                };
                let req_id = *next_req_id;
                *next_req_id = next_req_id.saturating_add(1);
                let request = RemotePgRequest {
                    txn_id: *txn_id,
                    req_id,
                    database: db_name,
                    group,
                    role,
                    superuser,
                    time_zone: tz.to_owned(),
                    route_fences: fences.clone(),
                    kind: RemoteReqKind::Exec { stmt: stmt.clone() },
                }
                .with_schema_fence(expected_schema_version, lease_expiry_hlc);
                match hub.send_request(*peer, request.clone()) {
                    Ok(waiter) => {
                        *any_pending = true;
                        Ok(Some(GatherShardSlot::Pending(Box::new(
                            GatherPendingShard {
                                group,
                                peer: *peer,
                                candidates: vec![*peer],
                                attempts_left: 1,
                                request,
                                waiter,
                                settled: None,
                            },
                        ))))
                    }
                    Err(err) => Ok(Some(GatherShardSlot::Done(Err(err)))),
                }
            }
            ActiveGroupTxn::MultiGroup(mg) => match mg.participants.get_mut(&group) {
                Some(MultiGroupParticipant::HomeSelf { .. }) => {
                    if has_home_writes {
                        Ok(Some(GatherShardSlot::Done(Err(PgError::error(
                            SqlState::FEATURE_NOT_SUPPORTED,
                            "distributed SELECT over uncommitted home-group writes is not supported",
                        )))))
                    } else {
                        Ok(None)
                    }
                }
                Some(MultiGroupParticipant::Local { txn }) => {
                    if let Some(hub) = hub_opt
                        && let Err(err) = hub.ensure_read_visibility_barrier(
                            &db_name,
                            group,
                            self.txn_read_ts,
                            until,
                        )
                    {
                        return Ok(Some(GatherShardSlot::Done(Err(err))));
                    }
                    txn.set_expected_schema_version(expected_schema_version);
                    let res = txn.exec_stmt(stmt, until).map(|(bytes, _)| bytes);
                    Ok(Some(GatherShardSlot::Done(res)))
                }
                Some(MultiGroupParticipant::Remote {
                    peer,
                    txn_id,
                    next_req_id,
                    fences,
                }) => {
                    let Some(hub) = hub_opt else {
                        return Ok(Some(GatherShardSlot::Done(Err(internal(
                            "remote PG hub missing for active multi-group transaction",
                        )))));
                    };
                    let req_id = *next_req_id;
                    *next_req_id = next_req_id.saturating_add(1);
                    let request = RemotePgRequest {
                        txn_id: *txn_id,
                        req_id,
                        database: db_name,
                        group,
                        role,
                        superuser,
                        time_zone: tz.to_owned(),
                        route_fences: fences.clone(),
                        kind: RemoteReqKind::Exec { stmt: stmt.clone() },
                    }
                    .with_schema_fence(expected_schema_version, lease_expiry_hlc);
                    match hub.send_request(*peer, request.clone()) {
                        Ok(waiter) => {
                            *any_pending = true;
                            Ok(Some(GatherShardSlot::Pending(Box::new(
                                GatherPendingShard {
                                    group,
                                    peer: *peer,
                                    candidates: vec![*peer],
                                    attempts_left: 1,
                                    request,
                                    waiter,
                                    settled: None,
                                },
                            ))))
                        }
                        Err(err) => Ok(Some(GatherShardSlot::Done(Err(err)))),
                    }
                }
                None => Ok(None),
            },
            _ => Ok(None),
        }
    }

    fn exec_gather_shard_sync(&mut self, args: SyncShardExecArgs<'_>) -> Result<Vec<u8>, PgError> {
        let SyncShardExecArgs {
            databases,
            hub_opt,
            live,
            home,
            group,
            stmt,
            read_ts,
            expected_schema_version,
            lease_expiry_hlc,
            until,
            budget,
            tz,
        } = args;
        let db_opt = databases.open_database_by_name(self.session_database_name());
        let mut open_pending = false;
        if let Some(slot) = self.try_dispatch_open_txn_gather_shard(
            OpenTxnGatherArgs {
                group,
                stmt,
                hub_opt,
                expected_schema_version,
                lease_expiry_hlc,
                until,
                tz,
            },
            &mut open_pending,
        )? {
            return match slot {
                GatherShardSlot::Done(res) => res,
                GatherShardSlot::Pending(pending) => match pending.waiter.wait_until(until)? {
                    RemotePgReply::Wire { bytes, .. } => Ok(bytes),
                    RemotePgReply::PgError(werr) => Err(werr.into_pg()),
                    RemotePgReply::StaleRange { message } => {
                        Err(PgError::error(SqlState::new("40001"), message)
                            .with_detail(STALE_RANGE_WHAT))
                    }
                    RemotePgReply::StaleSchema { message, .. } => {
                        Err(stale_schema_pg_error(message))
                    }
                    RemotePgReply::Ok { .. } => Ok(Vec::new()),
                    other => Err(internal(&format!(
                        "unexpected open-txn coordinator join reply: {other:?}"
                    ))),
                },
            };
        }

        let local_leader = is_group_local_leader(databases, group);
        if (local_leader || hub_opt.is_none())
            && let Some(rt) = databases.group_runtime(group)
        {
            Self::check_local_shard_schema_fence(
                db_opt.as_deref(),
                &rt,
                group,
                expected_schema_version,
                lease_expiry_hlc,
            )?;
            let mut txn = LocalGroupTxn::open_at(LocalGroupOpenAtArgs {
                database: self.session_database_name(),
                group,
                runtime: &rt,
                hub: hub_opt,
                budget,
                role: &self.role,
                superuser: self.superuser,
                time_zone: tz,
                route_fences: Vec::new(),
                read_ts,
                until,
            })?;
            txn.set_expected_schema_version(expected_schema_version);
            if expected_schema_version.is_some()
                && let Some(db) = db_opt.as_ref()
            {
                txn.set_schema_source(Arc::clone(db));
            }
            let (bytes, _) = txn.exec_stmt(stmt, until)?;
            check_local_read_snapshot_ts_post(&rt, group, read_ts)?;
            return Ok(bytes);
        }

        let Some(hub) = hub_opt else {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                format!(
                    "range group {} is not reachable locally or remotely",
                    group.0
                ),
            ));
        };
        let candidates = candidate_peers_for_group(databases, live, home, group, hub);
        let Some(&first_peer) = candidates.first() else {
            return Err(PgError::error(
                SqlState::new("08006"),
                format!("no peer leader reachable for range group {}", group.0),
            ));
        };
        let kind = if read_ts.is_some() {
            RemoteReqKind::ReadQueryAt {
                stmt: stmt.clone(),
                read_ts,
            }
        } else {
            RemoteReqKind::ReadQuery { stmt: stmt.clone() }
        };
        let request = RemotePgRequest {
            txn_id: hub.next_txn_id(),
            req_id: 1,
            database: self.session_database_name().to_owned(),
            group,
            role: self.role.clone(),
            superuser: self.superuser,
            time_zone: tz.to_owned(),
            route_fences: Vec::new(),
            kind,
        }
        .with_schema_fence(expected_schema_version, lease_expiry_hlc);
        let mut peer = first_peer;
        let mut attempts_left = candidates.len().saturating_add(1);
        loop {
            let reply = hub.send_request(peer, request.clone())?.wait_until(until)?;
            match reply {
                RemotePgReply::Wire { bytes, .. } => return Ok(bytes),
                RemotePgReply::Ok { .. } => return Ok(Vec::new()),
                RemotePgReply::PgError(werr) => return Err(werr.into_pg()),
                RemotePgReply::StaleRange { message } => {
                    return Err(PgError::error(SqlState::new("40001"), message)
                        .with_detail(STALE_RANGE_WHAT));
                }
                RemotePgReply::StaleSchema { message, .. } => {
                    return Err(stale_schema_pg_error(message));
                }
                RemotePgReply::NotLeader { leader } if attempts_left > 1 => {
                    attempts_left = attempts_left.saturating_sub(1);
                    if leader == Some(hub.node_id().0)
                        && let Some(rt) = databases.group_runtime(group)
                    {
                        Self::check_local_shard_schema_fence(
                            db_opt.as_deref(),
                            &rt,
                            group,
                            expected_schema_version,
                            lease_expiry_hlc,
                        )?;
                        let mut txn = LocalGroupTxn::open_at(LocalGroupOpenAtArgs {
                            database: self.session_database_name(),
                            group,
                            runtime: &rt,
                            hub: Some(hub),
                            budget,
                            role: &self.role,
                            superuser: self.superuser,
                            time_zone: tz,
                            route_fences: Vec::new(),
                            read_ts,
                            until,
                        })?;
                        txn.set_expected_schema_version(expected_schema_version);
                        if expected_schema_version.is_some()
                            && let Some(db) = db_opt.as_ref()
                        {
                            txn.set_schema_source(Arc::clone(db));
                        }
                        let (bytes, _) = txn.exec_stmt(stmt, until)?;
                        check_local_read_snapshot_ts_post(&rt, group, read_ts)?;
                        return Ok(bytes);
                    }
                    let next_peer = leader
                        .map(ReshardNodeId)
                        .filter(|&id| id != hub.node_id() && id != peer && id.0 != 0)
                        .or_else(|| {
                            candidates
                                .iter()
                                .copied()
                                .find(|&p| p != peer && p != hub.node_id())
                        });
                    if let Some(np) = next_peer {
                        peer = np;
                        continue;
                    }
                    return Err(PgError::error(
                        SqlState::new("25006"),
                        format!("range group {} has no reachable leader", group.0),
                    ));
                }
                RemotePgReply::NotLeader { .. } => {
                    return Err(PgError::error(
                        SqlState::new("25006"),
                        format!("range group {} has no reachable leader", group.0),
                    ));
                }
                other => {
                    return Err(internal(&format!(
                        "unexpected coordinator join shard reply: {other:?}"
                    )));
                }
            }
        }
    }

    fn finish_gathered_result(
        &mut self,
        args: FinishGatherArgs,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let FinishGatherArgs {
            result,
            include_row_description,
            portal_name,
            max_rows,
            is_extended,
        } = args;
        if include_row_description {
            encode_wire_select_result(&result.columns, &result.rows, true, out)?;
            return Ok(Flow::Done);
        }

        if max_rows > 0
            && let Some(portal) = portal_name
        {
            let mut cursor = GatherPortalCursor::from_result(result);
            let finished = cursor.emit_chunk(max_rows, out)?;
            if let Some(bound) = self.remote_portals.get_mut(&portal) {
                bound.cursor = if finished { None } else { Some(cursor) };
            }
        } else {
            encode_wire_select_result(&result.columns, &result.rows, false, out)?;
            if let Some(portal) = portal_name
                && let Some(bound) = self.remote_portals.get_mut(&portal)
            {
                bound.cursor = None;
            }
        }
        if is_extended {
            self.pipelining = true;
        }
        Ok(Flow::Done)
    }

    /// Async completion entry point called ONLY from `finish_commit` (after `Flow::Committing`
    /// unwound the stack). Drives any `stale_schema` retry or remaining Simple Query statements
    /// iteratively through `run_routed_simple_queue` with zero recursion (`CLAUDE.md §11`).
    fn settle_remote_gather(
        &mut self,
        ctx: RemoteGatherCtx,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let is_extended = !matches!(ctx.origin, RemoteRpcOrigin::Simple);
        match self.settle_remote_gather_step(ctx, out)? {
            RoutedStepOutcome::Done(flow) => {
                if flow == Flow::Done && !is_extended && !self.routed_remaining.is_empty() {
                    return self.run_routed_simple_queue(out);
                }
                Ok(flow)
            }
            RoutedStepOutcome::RetrySchema {
                sql,
                target_ver,
                next_retries,
            } => {
                let _ = self.wait_for_schema_refresh(target_ver);
                self.routed_remaining.push_front(PendingRoutedStmt {
                    sql,
                    schema_retries: next_retries,
                });
                self.run_routed_simple_queue(out)
            }
        }
    }

    fn settle_remote_gather_step(
        &mut self,
        mut ctx: RemoteGatherCtx,
        out: &mut Vec<u8>,
    ) -> Result<RoutedStepOutcome, PgError> {
        let is_extended = !matches!(ctx.origin, RemoteRpcOrigin::Simple);
        let refused_flow = if is_extended {
            Flow::Refused
        } else {
            Flow::Done
        };
        let databases = self.databases.clone();
        let hub_opt = databases.as_ref().and_then(|dbs| dbs.remote_hub().cloned());
        let until = self.effective_deadline();
        let budget = self.effective_budget();
        let tz = self.time_zone_name();

        let mut re_queued = false;
        let old_shards = std::mem::take(&mut ctx.shards);
        let mut next_shards = Vec::with_capacity(old_shards.len());
        for slot in old_shards {
            match slot {
                GatherShardSlot::Done(res) => next_shards.push(GatherShardSlot::Done(res)),
                GatherShardSlot::Pending(pending) => {
                    let GatherPendingShard {
                        group,
                        peer,
                        candidates,
                        attempts_left,
                        request,
                        waiter,
                        settled,
                    } = *pending;
                    let Some(reply_res) = settled else {
                        re_queued = true;
                        next_shards.push(GatherShardSlot::Pending(Box::new(GatherPendingShard {
                            group,
                            peer,
                            candidates,
                            attempts_left,
                            request,
                            waiter,
                            settled: None,
                        })));
                        continue;
                    };
                    match reply_res {
                        Ok(RemotePgReply::Wire { bytes, .. }) => {
                            next_shards.push(GatherShardSlot::Done(Ok(bytes)));
                        }
                        Ok(RemotePgReply::NotLeader { leader }) if attempts_left > 1 => {
                            let next_attempts = attempts_left.saturating_sub(1);
                            if let Some(hub) = &hub_opt
                                && leader == Some(hub.node_id().0)
                                && let Some(dbs) = &databases
                                && let Some(rt) = dbs.group_runtime(group)
                            {
                                let (exp_ver, lease_exp, inner_kind) = match &request.kind {
                                    RemoteReqKind::SchemaFenced {
                                        expected_schema_version,
                                        lease_expiry_hlc,
                                        inner,
                                    } => (
                                        Some(*expected_schema_version),
                                        *lease_expiry_hlc,
                                        inner.as_ref(),
                                    ),
                                    other => (None, None, other),
                                };
                                let (stmt, read_ts) = match inner_kind {
                                    RemoteReqKind::ReadQuery { stmt } => (stmt, None),
                                    RemoteReqKind::ReadQueryAt { stmt, read_ts } => {
                                        (stmt, *read_ts)
                                    }
                                    _ => {
                                        next_shards.push(GatherShardSlot::Done(Err(internal(
                                            "unexpected gather request kind",
                                        ))));
                                        continue;
                                    }
                                };
                                let db_opt =
                                    dbs.open_database_by_name(self.session_database_name());
                                if let Err(err) = Self::check_local_shard_schema_fence(
                                    db_opt.as_deref(),
                                    &rt,
                                    group,
                                    exp_ver,
                                    lease_exp,
                                ) {
                                    next_shards.push(GatherShardSlot::Done(Err(err)));
                                    continue;
                                }
                                let local_res = LocalGroupTxn::open_at(LocalGroupOpenAtArgs {
                                    database: self.session_database_name(),
                                    group,
                                    runtime: &rt,
                                    hub: Some(hub),
                                    budget: &budget,
                                    role: &self.role,
                                    superuser: self.superuser,
                                    time_zone: &tz,
                                    route_fences: Vec::new(),
                                    read_ts,
                                    until,
                                })
                                .and_then(|mut txn| {
                                    txn.set_expected_schema_version(exp_ver);
                                    if exp_ver.is_some()
                                        && let Some(db) = db_opt.as_ref()
                                    {
                                        txn.set_schema_source(Arc::clone(db));
                                    }
                                    let (b, _) = txn.exec_stmt(stmt, until)?;
                                    check_local_read_snapshot_ts_post(&rt, group, read_ts)?;
                                    Ok(b)
                                });
                                next_shards.push(GatherShardSlot::Done(local_res));
                            } else if let Some(hub) = &hub_opt {
                                let next_peer = leader
                                    .map(ReshardNodeId)
                                    .filter(|&id| id != hub.node_id() && id != peer && id.0 != 0)
                                    .or_else(|| {
                                        candidates
                                            .iter()
                                            .copied()
                                            .find(|&p| p != peer && p != hub.node_id())
                                    });
                                if let Some(np) = next_peer {
                                    match hub.send_request(np, request.clone()) {
                                        Ok(w) => {
                                            re_queued = true;
                                            next_shards.push(GatherShardSlot::Pending(Box::new(
                                                GatherPendingShard {
                                                    group,
                                                    peer: np,
                                                    candidates,
                                                    attempts_left: next_attempts,
                                                    request,
                                                    waiter: w,
                                                    settled: None,
                                                },
                                            )));
                                        }
                                        Err(err) => {
                                            next_shards.push(GatherShardSlot::Done(Err(err)));
                                        }
                                    }
                                } else {
                                    next_shards.push(GatherShardSlot::Done(Err(PgError::error(
                                        SqlState::new("25006"),
                                        format!("range group {} has no reachable leader", group.0),
                                    ))));
                                }
                            } else {
                                next_shards.push(GatherShardSlot::Done(Err(PgError::error(
                                    SqlState::new("25006"),
                                    format!("range group {} has no reachable leader", group.0),
                                ))));
                            }
                        }
                        Ok(RemotePgReply::PgError(werr)) => {
                            next_shards.push(GatherShardSlot::Done(Err(werr.into_pg())));
                        }
                        Ok(RemotePgReply::StaleRange { message }) => {
                            next_shards.push(GatherShardSlot::Done(Err(PgError::error(
                                SqlState::new("40001"),
                                message,
                            )
                            .with_detail(STALE_RANGE_WHAT))));
                        }
                        Ok(RemotePgReply::StaleSchema { message, .. }) => {
                            next_shards
                                .push(GatherShardSlot::Done(Err(stale_schema_pg_error(message))));
                        }
                        Ok(RemotePgReply::NotLeader { .. }) => {
                            next_shards.push(GatherShardSlot::Done(Err(PgError::error(
                                SqlState::new("25006"),
                                format!("range group {} has no reachable leader", group.0),
                            ))));
                        }
                        Ok(RemotePgReply::Ok { .. }) => {
                            next_shards.push(GatherShardSlot::Done(Ok(Vec::new())));
                        }
                        Ok(
                            RemotePgReply::IntentStaged { .. }
                            | RemotePgReply::IntentConflict { .. }
                            | RemotePgReply::AnchorStatus { .. }
                            | RemotePgReply::IntentState { .. }
                            | RemotePgReply::BackfillBatchResult { .. },
                        ) => {
                            next_shards.push(GatherShardSlot::Done(Err(internal(
                                "unexpected PG intent control reply on scatter-gather read",
                            ))));
                        }
                        Err(err) => {
                            next_shards.push(GatherShardSlot::Done(Err(err)));
                        }
                    }
                }
            }
        }
        ctx.shards = next_shards;
        if re_queued {
            self.committing = Some(Box::new(Committing {
                state: CommitState::RemoteGather,
                then: AfterCommit::RemoteGather(Box::new(ctx)),
            }));
            return Ok(RoutedStepOutcome::Done(Flow::Committing));
        }

        let mut shard_wires = Vec::with_capacity(ctx.shards.len());
        let mut first_err: Option<PgError> = None;
        let mut any_stale_schema = false;
        for slot in ctx.shards {
            let GatherShardSlot::Done(res) = slot else {
                continue;
            };
            match res {
                Ok(bytes) => {
                    if let Some(err) = extract_wire_error(&bytes) {
                        if is_stale_schema_pg_error(&err) {
                            any_stale_schema = true;
                        }
                        if first_err.is_none() {
                            first_err = Some(err);
                        }
                    } else {
                        shard_wires.push(bytes);
                    }
                }
                Err(err) => {
                    if is_stale_schema_pg_error(&err) {
                        any_stale_schema = true;
                    }
                    if first_err.is_none() {
                        first_err = Some(err);
                    }
                }
            }
        }
        // Fail-closed: if ANY shard refused with `stale_schema`, discard ALL partial shard rows
        // (never mixing rows from two schema versions). In autocommit, signal iterative retry at
        // the top-level queue loop; in explicit txns, surface `40001`.
        if let Some(err) = first_err {
            drop(shard_wires);
            let max_schema_retries =
                u32::try_from(ctx.plan.groups.len().saturating_add(4)).unwrap_or(8);
            if any_stale_schema
                && !is_extended
                && self.block == Block::None
                && self.group_txn.is_none()
                && ctx.schema_retries < max_schema_retries
                && let Some(sql) = ctx.retry_sql
            {
                let target_ver = ctx
                    .plan
                    .expected_schema_version
                    .unwrap_or(0)
                    .saturating_add(1);
                return Ok(RoutedStepOutcome::RetrySchema {
                    sql,
                    target_ver,
                    next_retries: ctx.schema_retries.saturating_add(1),
                });
            }
            self.record_routed_error(&err, out)?;
            return Ok(RoutedStepOutcome::Done(refused_flow));
        }
        match merge_shard_fanout(&ctx.plan, &shard_wires, &budget) {
            Ok(result) => self
                .finish_gathered_result(
                    FinishGatherArgs {
                        result,
                        include_row_description: ctx.include_row_description,
                        portal_name: ctx.portal_name,
                        max_rows: ctx.max_rows,
                        is_extended,
                    },
                    out,
                )
                .map(RoutedStepOutcome::Done),
            Err(err) => {
                self.record_routed_error(&err, out)?;
                Ok(RoutedStepOutcome::Done(refused_flow))
            }
        }
    }

    /// Extended Query handler when `range_epoch != 0 || !self.group_txn.is_none()`.
    /// Evaluates routing BEFORE home-group `ReadIndex` (`AC-T1.14.3`, `AC-T1.14.5`).
    fn run_routed_extended(
        &mut self,
        message: Message<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        self.sync_live_schema_barrier();
        self.replicated_lone = None;
        match message {
            Message::Parse {
                statement,
                sql,
                types,
            } => {
                if needs_gather_rewrite_sql(sql) {
                    let (tree, stmts) = match gram::parse(sql.as_bytes()) {
                        Ok(p) => p,
                        Err(e) => {
                            let err = unparsed(e);
                            self.record_routed_error(&err, out)?;
                            return Ok(Flow::Refused);
                        }
                    };
                    if let Some(&raw_id) = stmts.first()
                        && let Ok(Node::RawStmt {
                            stmt: Some(stmt_node),
                            ..
                        }) = tree.get(raw_id)
                        && let Err(err) = validate_gather_supported(&tree, *stmt_node)
                    {
                        self.record_routed_error(&err, out)?;
                        return Ok(Flow::Refused);
                    }
                    self.remote_prepared.insert(
                        statement.to_owned(),
                        RemotePreparedSource {
                            sql: sql.to_owned(),
                            requested_types: types,
                        },
                    );
                    wire::message(out, b'1', |_| {})?;
                    return Ok(Flow::Done);
                }
                let flow = self.extended_immediate(
                    Message::Parse {
                        statement,
                        sql,
                        types: types.clone(),
                    },
                    out,
                )?;
                if flow == Flow::Done {
                    self.remote_prepared.insert(
                        statement.to_owned(),
                        RemotePreparedSource {
                            sql: sql.to_owned(),
                            requested_types: types,
                        },
                    );
                }
                Ok(flow)
            }
            Message::Close(object) => {
                match object {
                    Object::Statement(name) => {
                        self.remote_prepared.remove(name);
                    }
                    Object::Portal(name) => {
                        self.remote_portals.remove(name);
                    }
                }
                self.extended_immediate(Message::Close(object), out)
            }
            Message::Describe(Object::Portal(name)) => {
                if let Some(bound) = self.remote_portals.get(name) {
                    let spec = bound.spec.clone();
                    return self.describe_remote_bound_portal(&spec, out);
                }
                self.extended_immediate(Message::Describe(Object::Portal(name)), out)
            }
            Message::Describe(Object::Statement(name)) => {
                if let Some(source) = self.remote_prepared.get(name).cloned()
                    && needs_gather_rewrite_sql(&source.sql)
                {
                    return self.describe_gather_prepared_statement(&source, out);
                }
                self.extended_immediate(Message::Describe(Object::Statement(name)), out)
            }
            Message::Bind {
                portal,
                statement,
                values,
            } => {
                if self.block == Block::Failed {
                    let err = aborted();
                    wire::error_response(out, &err)?;
                    return Ok(Flow::Refused);
                }
                let Some(source) = self.remote_prepared.get(statement).cloned() else {
                    return self.extended_immediate(
                        Message::Bind {
                            portal,
                            statement,
                            values,
                        },
                        out,
                    );
                };
                let raw_bind_bytes = values.into_bytes().to_vec();
                let resolved_types = match self.resolve_remote_param_types(&source) {
                    Ok(t) => t,
                    Err(err) => {
                        self.record_routed_error(&err, out)?;
                        return Ok(Flow::Refused);
                    }
                };
                let (params, result_formats) =
                    match decode_bind_routing_params(self, &resolved_types, &raw_bind_bytes) {
                        Ok(pair) => pair,
                        Err(err) => {
                            self.record_routed_error(&err, out)?;
                            return Ok(Flow::Refused);
                        }
                    };
                self.remote_portals.insert(
                    portal.to_owned(),
                    RemoteBoundPortal {
                        spec: RemoteBoundPortalSpec {
                            sql: source.sql,
                            requested_types: source.requested_types,
                            resolved_types,
                            raw_bind_bytes,
                            params,
                            result_formats,
                        },
                        cursor: None,
                    },
                );
                wire::message(out, b'2', |_| {})?;
                Ok(Flow::Done)
            }
            Message::Execute { portal, max_rows } => {
                if let Some(bound) = self.remote_portals.get_mut(portal) {
                    if let Some(cursor) = bound.cursor.as_mut() {
                        if self.block == Block::Failed {
                            let err = aborted();
                            wire::error_response(out, &err)?;
                            return Ok(Flow::Refused);
                        }
                        let finished = cursor.emit_chunk(max_rows, out)?;
                        if finished {
                            bound.cursor = None;
                        }
                        self.pipelining = true;
                        return Ok(Flow::Done);
                    }
                    let spec = bound.spec.clone();
                    return self.execute_remote_bound_portal(portal, &spec, max_rows, out);
                }
                // Pre-split portal already bound in `self.portals` before `range_epoch` moved:
                // execute through normal `extended_immediate` so `portal.rs::recheck_portal_route`
                // re-evaluates and enforces routing immediately (preserving W49-1 Scenarios B-D).
                self.extended_immediate(Message::Execute { portal, max_rows }, out)
            }
        }
    }

    fn resolve_remote_param_types(
        &self,
        source: &RemotePreparedSource,
    ) -> Result<Vec<u32>, PgError> {
        let (tree, stmts) = gram::parse(source.sql.as_bytes()).map_err(unparsed)?;
        let Some(&raw_id) = stmts.first() else {
            return Ok(Vec::new());
        };
        let Node::RawStmt {
            stmt: Some(stmt_node),
            ..
        } = tree
            .get(raw_id)
            .map_err(|_| internal("parse tree node missing"))?
        else {
            return Ok(Vec::new());
        };
        if matches!(
            tree.get(*stmt_node),
            Ok(Node::TransactionStmt { .. }
                | Node::VariableShowStmt { .. }
                | Node::VariableSetStmt { .. }
                | Node::CreatedbStmt { .. }
                | Node::DropdbStmt { .. }
                | Node::CopyStmt { .. }
                | Node::VacuumStmt { .. })
        ) {
            return Ok(Vec::new());
        }
        if needs_gather_rewrite(&tree, *stmt_node) {
            return Ok(infer_gather_param_types(
                &tree,
                *stmt_node,
                &source.requested_types,
            ));
        }
        let session = self.analysis(Some(self.began));
        if utility(&tree, raw_id, &session)
            .map_err(|e| refusal(e, &source.sql))?
            .is_some()
        {
            return Ok(Vec::new());
        }
        let query = analyze(&tree, raw_id, &session, &source.requested_types)
            .map_err(|e| refusal(e, &source.sql))?;
        Ok(query.params)
    }

    fn describe_gather_prepared_statement(
        &mut self,
        source: &RemotePreparedSource,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let (tree, stmts) = match gram::parse(source.sql.as_bytes()) {
            Ok(p) => p,
            Err(e) => {
                let err = unparsed(e);
                self.record_routed_error(&err, out)?;
                return Ok(Flow::Refused);
            }
        };
        let Some(&raw_id) = stmts.first() else {
            wire::message(out, b't', |buf| buf.extend_from_slice(&0u16.to_be_bytes()))?;
            wire::message(out, b'n', |_| {})?;
            return Ok(Flow::Done);
        };
        let Ok(Node::RawStmt {
            stmt: Some(stmt_node),
            ..
        }) = tree.get(raw_id)
        else {
            wire::message(out, b't', |buf| buf.extend_from_slice(&0u16.to_be_bytes()))?;
            wire::message(out, b'n', |_| {})?;
            return Ok(Flow::Done);
        };
        let param_oids = infer_gather_param_types(&tree, *stmt_node, &source.requested_types);
        let count = u16::try_from(param_oids.len())
            .map_err(|_| internal("a statement has too many parameters"))?;
        wire::message(out, b't', |buf| {
            buf.extend_from_slice(&count.to_be_bytes());
            for oid in &param_oids {
                buf.extend_from_slice(&oid.to_be_bytes());
            }
        })?;
        let Some(target) = self.database_target.as_ref() else {
            wire::message(out, b'n', |_| {})?;
            return Ok(Flow::Done);
        };
        let live = target.live_ranges();
        let home = target.home_group();
        match describe_gather_select(GatherPlanRequest {
            tree: &tree,
            stmt_node: *stmt_node,
            catalog: &self.catalog,
            live: &live,
            home,
            routed_groups: None,
            params: &[],
            param_oids: &param_oids,
            requested_types: &source.requested_types,
            raw_bind_bytes: None,
        }) {
            Ok(cols) if !cols.is_empty() => {
                encode_wire_row_description(&cols, out)?;
                Ok(Flow::Done)
            }
            Ok(_) => {
                wire::message(out, b'n', |_| {})?;
                Ok(Flow::Done)
            }
            Err(err) => {
                self.record_routed_error(&err, out)?;
                Ok(Flow::Refused)
            }
        }
    }

    fn describe_remote_bound_portal(
        &mut self,
        spec: &RemoteBoundPortalSpec,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let (tree, stmts) = match gram::parse(spec.sql.as_bytes()) {
            Ok(p) => p,
            Err(e) => {
                let err = unparsed(e);
                self.record_routed_error(&err, out)?;
                return Ok(Flow::Refused);
            }
        };
        let Some(&raw_id) = stmts.first() else {
            wire::message(out, b'n', |_| {})?;
            return Ok(Flow::Done);
        };
        if let Ok(Node::RawStmt {
            stmt: Some(stmt_node),
            ..
        }) = tree.get(raw_id)
            && needs_gather_rewrite(&tree, *stmt_node)
        {
            let Some(target) = self.database_target.as_ref() else {
                wire::message(out, b'n', |_| {})?;
                return Ok(Flow::Done);
            };
            let live = target.live_ranges();
            let home = target.home_group();
            return match describe_gather_select(GatherPlanRequest {
                tree: &tree,
                stmt_node: *stmt_node,
                catalog: &self.catalog,
                live: &live,
                home,
                routed_groups: None,
                params: &spec.params,
                param_oids: &spec.resolved_types,
                requested_types: &spec.requested_types,
                raw_bind_bytes: Some(&spec.raw_bind_bytes),
            }) {
                Ok(cols) if !cols.is_empty() => {
                    encode_wire_row_description(&cols, out)?;
                    Ok(Flow::Done)
                }
                Ok(_) => {
                    wire::message(out, b'n', |_| {})?;
                    Ok(Flow::Done)
                }
                Err(err) => {
                    self.record_routed_error(&err, out)?;
                    Ok(Flow::Refused)
                }
            };
        }
        let session = self.analysis(Some(self.began));
        let query = match analyze(&tree, raw_id, &session, &spec.requested_types) {
            Ok(q) => q,
            Err(_) => {
                wire::message(out, b'n', |_| {})?;
                return Ok(Flow::Done);
            }
        };
        let cols = match fields(&query) {
            Ok(c) => c,
            Err(e) => {
                let err = refusal(e, &spec.sql);
                self.record_routed_error(&err, out)?;
                return Ok(Flow::Refused);
            }
        };
        if cols.is_empty() {
            wire::message(out, b'n', |_| {})?;
        } else {
            self.write_row_description(out, &cols, &spec.result_formats)?;
        }
        Ok(Flow::Done)
    }

    fn execute_remote_bound_portal(
        &mut self,
        portal: &str,
        spec: &RemoteBoundPortalSpec,
        max_rows: i32,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let (tree, stmts) = match gram::parse(spec.sql.as_bytes()) {
            Ok(p) => p,
            Err(e) => {
                let err = unparsed(e);
                self.record_routed_error(&err, out)?;
                return Ok(Flow::Refused);
            }
        };
        let Some(&raw_id) = stmts.first() else {
            wire::message(out, b'I', |_| {})?;
            self.pipelining = true;
            return Ok(Flow::Done);
        };
        let Ok(Node::RawStmt {
            stmt: Some(stmt_node),
            ..
        }) = tree.get(raw_id)
        else {
            wire::message(out, b'I', |_| {})?;
            self.pipelining = true;
            return Ok(Flow::Done);
        };
        let Ok(top) = tree.get(*stmt_node) else {
            let err = internal("parse tree node missing");
            self.record_routed_error(&err, out)?;
            return Ok(Flow::Refused);
        };
        if let Node::TransactionStmt {
            kind,
            options,
            chain,
            savepoint_name: None,
            gid: None,
            ..
        } = top
        {
            if *chain {
                let err = unsupported("this transaction command");
                self.record_routed_error(&err, out)?;
                return Ok(Flow::Refused);
            }
            let modes = match transaction_modes(&tree, options) {
                Ok(m) => m,
                Err(err) => {
                    self.record_routed_error(&err, out)?;
                    return Ok(Flow::Refused);
                }
            };
            return self.handle_routed_transaction_stmt(
                *kind,
                &modes,
                RemoteRpcOrigin::ExtendedExecute,
                out,
            );
        }
        if self.block == Block::Failed {
            let err = aborted();
            wire::error_response(out, &err)?;
            return Ok(Flow::Refused);
        }

        let Some(target) = self.database_target.as_ref() else {
            let err = internal("missing database target on routed extended execute");
            self.record_routed_error(&err, out)?;
            return Ok(Flow::Refused);
        };
        let live = target.live_ranges();
        let home = target.home_group();

        if matches!(top, Node::SelectStmt(_)) && needs_gather_rewrite(&tree, *stmt_node) {
            return match self.dispatch_multi_group_select(
                MultiGroupSelectCall {
                    tree: &tree,
                    stmt_node: *stmt_node,
                    routed_groups: None,
                    home,
                    live: &live,
                    params: &spec.params,
                    param_oids: &spec.resolved_types,
                    requested_types: &spec.requested_types,
                    raw_bind_bytes: Some(&spec.raw_bind_bytes),
                    include_row_description: false,
                    portal_name: Some(portal.to_owned()),
                    max_rows,
                    origin: RemoteRpcOrigin::ExtendedExecute,
                    retry_sql: None,
                    schema_retries: 0,
                },
                out,
            )? {
                RoutedStepOutcome::Done(flow) => Ok(flow),
                RoutedStepOutcome::RetrySchema { .. } => Ok(Flow::Refused),
            };
        }

        let now = if self.block == Block::None {
            (self.clock)()
        } else {
            self.began
        };
        let query = {
            let session = self.analysis(Some(now));
            match analyze(&tree, raw_id, &session, &spec.requested_types) {
                Ok(q) => q,
                Err(e) => {
                    let err = refusal(e, &spec.sql);
                    self.record_routed_error(&err, out)?;
                    return Ok(Flow::Refused);
                }
            }
        };
        if let Err(err) = self.may_run(&query) {
            self.record_routed_error(&err, out)?;
            return Ok(Flow::Refused);
        }
        let range_plan = StatementKeyExtractor::extract(&query, &self.catalog);

        let mut key_params = Vec::with_capacity(spec.params.len());
        let mut array_storage: Vec<Option<Vec<Option<KeyValue>>>> =
            Vec::with_capacity(spec.params.len());
        for (idx, param) in spec.params.iter().enumerate() {
            let oid = spec.resolved_types.get(idx).copied().unwrap_or(0);
            match param {
                None => {
                    key_params.push(None);
                    array_storage.push(None);
                }
                Some(PgValue::Array(arr)) => {
                    key_params.push(None);
                    let mut elems = Vec::with_capacity(arr.elements.len());
                    for elem in &arr.elements {
                        elems.push(
                            elem.as_ref()
                                .and_then(|v| KeyValue::from_analysis(arr.element, v)),
                        );
                    }
                    array_storage.push(Some(elems));
                }
                Some(val) => {
                    key_params.push(KeyValue::from_analysis(oid, val));
                    array_storage.push(None);
                }
            }
        }
        let array_slices: Vec<Option<&[Option<KeyValue>]>> =
            array_storage.iter().map(|opt| opt.as_deref()).collect();
        let decision = route_statement_with_inputs(
            &live.ranges,
            &live.local_holders,
            home,
            &range_plan,
            &RouteInputs {
                txn_group: self.group_txn.group(),
                params: &key_params,
                array_params: &array_slices,
                tz: &self.time_zone,
            },
        );
        self.record_live_route(live.epoch, &decision);

        let stmt = RemoteStmt::Extended {
            sql: spec.sql.clone(),
            param_oids: spec.requested_types.clone(),
            raw_bind_bytes: spec.raw_bind_bytes.clone(),
            max_rows,
        };
        match decision {
            RouteDecision::UnsupportedSplit { reason } => {
                let err = PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    format!("{reason} is not supported yet"),
                );
                self.record_routed_error(&err, out)?;
                Ok(Flow::Refused)
            }
            RouteDecision::Empty => {
                self.emit_empty_route_result(&query, &spec.sql, false, out)?;
                self.pipelining = true;
                Ok(Flow::Done)
            }
            RouteDecision::Home(group) | RouteDecision::SingleGroup { group, .. } => {
                if query.command == Command::Select
                    && query.locking.is_none()
                    && max_rows > 0
                    && validate_gather_supported(&tree, *stmt_node).is_ok()
                {
                    let one = [group];
                    return match self.dispatch_multi_group_select(
                        MultiGroupSelectCall {
                            tree: &tree,
                            stmt_node: *stmt_node,
                            routed_groups: Some(&one),
                            home,
                            live: &live,
                            params: &spec.params,
                            param_oids: &spec.resolved_types,
                            requested_types: &spec.requested_types,
                            raw_bind_bytes: Some(&spec.raw_bind_bytes),
                            include_row_description: false,
                            portal_name: Some(portal.to_owned()),
                            max_rows,
                            origin: RemoteRpcOrigin::ExtendedExecute,
                            retry_sql: None,
                            schema_retries: 0,
                        },
                        out,
                    )? {
                        RoutedStepOutcome::Done(flow) => Ok(flow),
                        RoutedStepOutcome::RetrySchema { .. } => Ok(Flow::Refused),
                    };
                }
                let fences = route_fences_for_plan(&live, &range_plan, group);
                let local_write = is_local_table_write(&range_plan, &live);
                match self.dispatch_single_group_stmt(
                    SingleGroupCall {
                        group,
                        home,
                        live: &live,
                        fences,
                        local_write,
                        stmt,
                        origin: RemoteRpcOrigin::ExtendedExecute,
                        retry_sql: None,
                        schema_retries: 0,
                    },
                    out,
                )? {
                    RoutedStepOutcome::Done(flow) => Ok(flow),
                    RoutedStepOutcome::RetrySchema { .. } => Ok(Flow::Refused),
                }
            }
            RouteDecision::MultiGroup { groups }
            | RouteDecision::SpanScan { groups, .. }
            | RouteDecision::FullScan { groups } => {
                if query.command != Command::Select || query.locking.is_some() {
                    let ids: Vec<u64> = groups.iter().map(|g| g.0).collect();
                    let err = PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        format!(
                            "cross-group write across range groups {ids:?} requires Parallel Commits"
                        ),
                    );
                    self.record_routed_error(&err, out)?;
                    return Ok(Flow::Refused);
                }
                match self.dispatch_multi_group_select(
                    MultiGroupSelectCall {
                        tree: &tree,
                        stmt_node: *stmt_node,
                        routed_groups: Some(&groups),
                        home,
                        live: &live,
                        params: &spec.params,
                        param_oids: &spec.resolved_types,
                        requested_types: &spec.requested_types,
                        raw_bind_bytes: Some(&spec.raw_bind_bytes),
                        include_row_description: false,
                        portal_name: Some(portal.to_owned()),
                        max_rows,
                        origin: RemoteRpcOrigin::ExtendedExecute,
                        retry_sql: None,
                        schema_retries: 0,
                    },
                    out,
                )? {
                    RoutedStepOutcome::Done(flow) => Ok(flow),
                    RoutedStepOutcome::RetrySchema { .. } => Ok(Flow::Refused),
                }
            }
        }
    }
}

struct OpenTxnGatherArgs<'a> {
    group: GroupId,
    stmt: &'a RemoteStmt,
    hub_opt: Option<&'a Arc<RemotePgHub>>,
    expected_schema_version: Option<u64>,
    lease_expiry_hlc: Option<u64>,
    until: Instant,
    tz: &'a str,
}

struct SyncShardExecArgs<'a> {
    databases: &'a Arc<PgDatabases>,
    hub_opt: Option<&'a Arc<RemotePgHub>>,
    live: &'a LiveRanges,
    home: GroupId,
    group: GroupId,
    stmt: &'a RemoteStmt,
    read_ts: Option<u64>,
    expected_schema_version: Option<u64>,
    lease_expiry_hlc: Option<u64>,
    until: Instant,
    budget: &'a Arc<Budget>,
    tz: &'a str,
}

struct FinishGatherArgs {
    result: GatheredResult,
    include_row_description: bool,
    portal_name: Option<String>,
    max_rows: i32,
    is_extended: bool,
}

/// Iteratively infers parameter type OIDs for a gather-rewritten prepared statement (`AVG`/`OFFSET`).
fn infer_gather_param_types(tree: &Tree, root: NodeId, requested_types: &[u32]) -> Vec<u32> {
    let mut max_param: usize = requested_types.len();
    let step_limit = tree
        .bytes()
        .checked_div(std::mem::size_of::<Node>().max(1))
        .unwrap_or(1)
        .saturating_mul(4)
        .max(16);
    let mut stack = vec![root];
    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > step_limit {
            break;
        }
        let Ok(node) = tree.get(id) else {
            continue;
        };
        match node {
            Node::ParamRef { number, .. } => {
                if let Ok(n) = usize::try_from(*number)
                    && n > max_param
                {
                    max_param = n;
                }
            }
            Node::SelectStmt(s) => {
                stack.extend(s.distinct_clause.iter().copied());
                stack.extend(s.target_list.iter().copied());
                stack.extend(s.from_clause.iter().copied());
                if let Some(w) = s.where_clause {
                    stack.push(w);
                }
                stack.extend(s.group_clause.iter().copied());
                if let Some(h) = s.having_clause {
                    stack.push(h);
                }
                stack.extend(s.sort_clause.iter().copied());
                if let Some(l) = s.limit_count {
                    stack.push(l);
                }
                if let Some(o) = s.limit_offset {
                    stack.push(o);
                }
            }
            Node::ResTarget { val: Some(v), .. } => {
                stack.push(*v);
            }
            Node::AExpr { lexpr, rexpr, .. } => {
                if let Some(l) = lexpr {
                    stack.push(*l);
                }
                if let Some(r) = rexpr {
                    stack.push(*r);
                }
            }
            Node::BoolExpr { args, .. } | Node::AArrayExpr { elements: args, .. } => {
                stack.extend(args.iter().copied());
            }
            Node::List(items) => {
                for item in items.iter().flatten() {
                    stack.push(*item);
                }
            }
            Node::FuncCall(fc) => {
                stack.extend(fc.args.iter().copied());
                if let Some(f) = fc.agg_filter {
                    stack.push(f);
                }
            }
            Node::TypeCast { arg: Some(a), .. } | Node::NullTest { arg: Some(a), .. } => {
                stack.push(*a);
            }
            Node::SortBy { node: Some(n), .. } => stack.push(*n),
            Node::JoinExpr {
                larg, rarg, quals, ..
            } => {
                if let Some(l) = larg {
                    stack.push(*l);
                }
                if let Some(r) = rarg {
                    stack.push(*r);
                }
                if let Some(q) = quals {
                    stack.push(*q);
                }
            }
            Node::CaseExpr {
                arg,
                args,
                defresult,
                ..
            } => {
                if let Some(a) = arg {
                    stack.push(*a);
                }
                stack.extend(args.iter().copied());
                if let Some(d) = defresult {
                    stack.push(*d);
                }
            }
            Node::CaseWhen { expr, result, .. } => {
                if let Some(e) = expr {
                    stack.push(*e);
                }
                if let Some(r) = result {
                    stack.push(*r);
                }
            }
            Node::CoalesceExpr { args, .. } => stack.extend(args.iter().copied()),
            _ => {}
        }
    }
    let mut out = Vec::with_capacity(max_param);
    for idx in 0..max_param {
        let oid = requested_types.get(idx).copied().unwrap_or(0);
        out.push(if oid == 0 {
            amphora_pg_catalog::data::type_oid::TEXT
        } else {
            oid
        });
    }
    out
}

fn rewrite_create_index_sql(sql: &str) -> Cow<'_, str> {
    const PREFIXES: [&str; 4] = [
        "CREATE UNIQUE INDEX IF NOT EXISTS ",
        "CREATE UNIQUE INDEX ",
        "CREATE INDEX IF NOT EXISTS ",
        "CREATE INDEX ",
    ];
    for prefix in PREFIXES {
        if let Some(after_prefix) = sql.strip_prefix(prefix)
            && let Some((pg_name, rest)) = parse_leading_quoted_ident(after_prefix)
            && rest.starts_with(" ON ")
        {
            let storage_name = engine_index_name(&pg_name);
            if storage_name == pg_name {
                return Cow::Borrowed(sql);
            }
            return Cow::Owned(format!("{prefix}\"{storage_name}\"{rest}"));
        }
    }
    Cow::Borrowed(sql)
}

fn map_utility_error(error: PgError, keyed_index: Option<&str>) -> PgError {
    match keyed_index {
        Some(index) if error.code == SqlState::new("23505") => PgError::error(
            SqlState::new("23505"),
            format!("could not create unique index \"{index}\""),
        ),
        _ => error,
    }
}

/// A transaction's number as a message names it: the engine's, without the bit that tells it from a
/// commit's timestamp.
fn transaction_number(id: u64) -> u64 {
    id & (u64::MAX >> 1)
}

/// `bpchar`'s trailing spaces, stripped in storage, put back to `char(n)`'s n characters.
fn pad(text: &mut String, typmod: i32) {
    let Some(width) = usize::try_from(typmod).ok().and_then(|t| t.checked_sub(4)) else {
        return;
    };
    let missing = width.saturating_sub(text.chars().count());
    text.extend(std::iter::repeat_n(' ', missing));
}

/// How the engine runs a transaction at `level` (`docs/CONCURRENCY_DESIGN.md` Item 2.1); READ
/// UNCOMMITTED runs as READ COMMITTED, as 19's does.
fn policy(level: Level) -> TxnPolicy {
    match level {
        Level::ReadUncommitted | Level::ReadCommitted => TxnPolicy::pg_read_committed(),
        Level::RepeatableRead => TxnPolicy::pg_repeatable_read(),
        Level::Serializable => TxnPolicy::pg_serializable(),
    }
}

/// A `transaction_mode_item` (REL_19_0 src/backend/parser/gram.y): the DefElem its action makes,
/// as `ExecSetVariableStmt` and `BeginTransactionBlock`'s caller set it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Mode {
    /// `ISOLATION LEVEL`: `transaction_isolation`.
    Level(Level),
    /// `READ ONLY` or `READ WRITE`: `transaction_read_only`.
    ReadOnly(bool),
    /// `[NOT] DEFERRABLE`: `transaction_deferrable`.
    Deferrable(bool),
}

/// A transaction statement's modes, in the order written.
fn transaction_modes(tree: &Tree, modes: &[NodeId]) -> Result<Vec<Mode>, PgError> {
    let mut named = Vec::with_capacity(modes.len());
    for mode in modes {
        let Ok(Node::DefElem {
            defname,
            arg: Some(arg),
            ..
        }) = tree.get(*mode)
        else {
            return Err(unsupported("this transaction mode"));
        };
        let value = tree
            .get(*arg)
            .map_err(|_| internal("a parse tree node is missing"))?;
        named.push(match (defname.as_str(), value) {
            (
                "transaction_isolation",
                Node::AConst {
                    val: Val::String(name),
                    ..
                },
            ) => Mode::Level(level_named(name).ok_or_else(|| unsupported("this isolation level"))?),
            (
                "transaction_read_only",
                Node::AConst {
                    val: Val::Integer(on),
                    ..
                },
            ) => Mode::ReadOnly(*on != 0),
            (
                "transaction_deferrable",
                Node::AConst {
                    val: Val::Integer(on),
                    ..
                },
            ) => Mode::Deferrable(*on != 0),
            _ => return Err(unsupported("this transaction mode")),
        });
    }
    Ok(named)
}

/// The row of `relation` a NOWAIT lock found another open transaction holding
/// (`heap_lock_tuple`'s `LockWaitError`, REL_19_0 src/backend/access/heap/heapam_handler.c).
fn not_locked(relation: &str) -> PgError {
    PgError::error(
        SqlState::new("55P03"),
        format!("could not obtain lock on row in relation \"{relation}\""),
    )
}

/// Steps a locking SELECT's candidate statement to the next row and returns its trailing `rowid`
/// without buffering candidate rows.
fn next_locked_rowid(statement: &mut Statement) -> Result<Option<i64>, LimboError> {
    loop {
        match statement.step() {
            Ok(StepResult::Done) => return Ok(None),
            Ok(StepResult::Row) => {
                let row = statement
                    .row()
                    .ok_or_else(|| LimboError::InternalError("a row is missing".to_owned()))?;
                let rowid = row
                    .get_values()
                    .last()
                    .and_then(Value::as_int)
                    .ok_or_else(|| {
                        LimboError::InternalError("a row to lock has no rowid".to_owned())
                    })?;
                return Ok(Some(rowid));
            }
            Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
                statement.get_pager().io.step()?;
            }
            Ok(StepResult::Interrupt) => return Err(LimboError::Interrupt),
            Ok(StepResult::Busy) => return Err(LimboError::Busy),
            Err(error) => return Err(error),
        }
    }
}

/// Rows locked by [`Executor::locked`], paired with their `Use::Sessions` memory charges so the
/// budget stays charged until the rows are written to the wire and dropped.
struct LockedRows {
    rows: Vec<Vec<Value>>,
    held: HeldBytes,
}

/// What a row's lock came to.
enum Took {
    /// The row, as the SELECT's columns of the version locked.
    Row(Vec<Value>),
    /// None: a later commit removed it, or left a version the WHERE doesn't match.
    Passed,
    /// Another open transaction holds it: that one.
    Held(u64),
    /// A concurrent commit superseded the snapshot under READ COMMITTED; drop open cursors, renew
    /// the statement's snapshot, and re-run from the start.
    Renew,
}

/// The parser's refusal, at its cursor.
pub(super) fn unparsed(refused: gram::Refusal) -> PgError {
    let position = match refused.cursor {
        0 => None,
        at => Some(at),
    };
    PgError::error(SqlState::new(refused.sqlstate), refused.message).with_position(position)
}

fn internal(message: &str) -> PgError {
    PgError::error(SqlState::INTERNAL_ERROR, message)
}

/// A statement of a block that a refusal ended.
pub(super) fn aborted() -> PgError {
    PgError::error(
        SqlState::new("25P02"),
        "current transaction is aborted, commands ignored until end of transaction block",
    )
}

/// The warning COMMIT and ROLLBACK give outside the client's block.
fn no_transaction(out: &mut Vec<u8>) -> Result<(), PgError> {
    let text = "there is no transaction in progress";
    wire::notice_response(out, "WARNING", "25P01", text)
}

const _: fn() = || {
    fn assert_send<T: Send>() {}
    assert_send::<Executor>();
};

fn unsupported(what: &str) -> PgError {
    refusal(Error::unsupported(what), "")
}

/// Analysis's refusal of a statement of `sql`: its place there as `parser_errposition` counts it
/// (REL_19_0 src/backend/parser/parse_node.c), in characters from 1.
pub(super) fn refusal(error: Error, sql: &str) -> PgError {
    let position = usize::try_from(error.location)
        .ok()
        .and_then(|at| sql.get(..at))
        .map(|before| before.chars().count().saturating_add(1));
    PgError::error(SqlState::new(error.sqlstate), error.message).with_position(position)
}

/// What the engine refused.
pub(super) fn engine(error: LimboError) -> PgError {
    match error {
        LimboError::Postgres { sqlstate, message } => {
            PgError::error(SqlState::new(sqlstate), message)
        }
        LimboError::Constraint(message) => constraint(message),
        LimboError::ForeignKeyConstraint(message) => {
            PgError::error(SqlState::new("23503"), message)
        }
        LimboError::Busy
        | LimboError::BusySnapshot
        | LimboError::WriteWriteConflict
        | LimboError::RowTaken(_)
        | LimboError::SerializationFailure => PgError::error(
            SqlState::new("40001"),
            "could not serialize access due to concurrent update",
        ),
        // A commit or bridged reprepare whose schema another session's or connection's DDL changed:
        // a serialization failure to retry, as 19 answers a transaction a concurrent change cannot
        // be serialized with (REV-PG-W1B-R3 P1).
        LimboError::SchemaConflict | LimboError::SchemaUpdated => PgError::error(
            SqlState::new("40001"),
            "could not serialize access due to a concurrent schema change",
        ),
        LimboError::OutOfMemory => PgError::error(SqlState::OUT_OF_MEMORY, "out of memory"),
        LimboError::CompletionError(ref failed) if device_failed(failed) => {
            PgError::error(SqlState::IO_ERROR, failed.to_string())
        }
        LimboError::ParseError(ref message)
            if message.contains(
                "ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint",
            ) =>
        {
            PgError::error(
                SqlState::new("42P10"),
                "there is no unique or exclusion constraint matching the ON CONFLICT specification",
            )
        }
        LimboError::ParseError(ref message) if message.contains("Expression tree is too large") => {
            PgError::error(
                SqlState::new(amphora_pg_analysis::sqlstate::PROGRAM_LIMIT_EXCEEDED),
                message.clone(),
            )
        }
        error => PgError::error(SqlState::INTERNAL_ERROR, error.to_string()),
    }
}

/// A read, write or sync the storage device failed or cut short, which PostgreSQL 19 refuses
/// 58030 (`io_error`: `errcode_for_file_access` on `EIO`, src/backend/utils/error/elog.c).
fn device_failed(failed: &CompletionError) -> bool {
    #[cfg(target_family = "unix")]
    if matches!(failed, CompletionError::RustixIOError(_)) {
        return true;
    }
    matches!(
        failed,
        CompletionError::IOError(..)
            | CompletionError::UringIOError(_)
            | CompletionError::ShortWrite
            | CompletionError::ShortRead { .. }
            | CompletionError::ShortReadWalFrame { .. }
    )
}

/// A constraint the engine refused: a key's is 19's of the table's `<table>_pkey` (its only index), and a NOT NULL's is
/// 19's own (`_bt_check_unique`, src/backend/access/nbtree/nbtinsert.c; `ReportNotNullViolationError`,
/// src/backend/executor/execMain.c).
fn constraint(message: String) -> PgError {
    let column = |prefix: &str| {
        let (table, column) = message.strip_prefix(prefix)?.split_once('.')?;
        Some((table.to_owned(), column.to_owned()))
    };
    if let Some((table, _)) = column("UNIQUE constraint failed: ") {
        return PgError::error(
            SqlState::new("23505"),
            format!("duplicate key value violates unique constraint \"{table}_pkey\""),
        );
    }
    if let Some((table, column)) = column("NOT NULL constraint failed: ") {
        return PgError::error(
            SqlState::new("23502"),
            format!(
                "null value in column \"{column}\" of relation \"{table}\" violates not-null constraint"
            ),
        );
    }
    if let Some(expr) = message.strip_prefix("CHECK constraint failed: ") {
        return PgError::error(
            SqlState::new("23514"),
            format!("new row violates check constraint \"{expr}\""),
        );
    }
    PgError::error(SqlState::new("23000"), message)
}

/// `pg_type.typlen`.
fn typlen(oid: u32) -> i16 {
    let (Some(at), Some(len)) = (PG_TYPE.column("oid"), PG_TYPE.column("typlen")) else {
        return -1;
    };
    PG_TYPE
        .rows
        .iter()
        .find(|row| row.get(at) == Some(&Datum::Oid(oid)))
        .and_then(|row| match row.get(len) {
            Some(Datum::Int2(len)) => Some(*len),
            _ => None,
        })
        .unwrap_or(-1)
}

impl Executor {
    /// Encodes a `RowDescription` message directly from `fields` and `formats`, bumping the
    /// diagnostic `row_desc_encodes` counter so tests can prove cached `WireResultMeta` avoids
    /// per-`Execute` re-encoding.
    pub(super) fn write_row_description(
        &self,
        out: &mut Vec<u8>,
        fields: &[Field],
        formats: &FormatSpec,
    ) -> Result<(), PgError> {
        self.row_desc_encodes
            .set(self.row_desc_encodes.get().saturating_add(1));
        row_description(out, fields, formats)
    }
}

pub(super) fn row_description(
    out: &mut Vec<u8>,
    fields: &[Field],
    formats: &FormatSpec,
) -> Result<(), PgError> {
    let count =
        i16::try_from(fields.len()).map_err(|_| internal("a result has too many columns"))?;
    wire::message(out, b'T', |out| {
        out.extend_from_slice(&count.to_be_bytes());
        for (at, field) in fields.iter().enumerate() {
            wire::put_cstr(out, field.name.as_bytes());
            out.extend_from_slice(&field.table.to_be_bytes());
            let attnum = i16::try_from(field.attnum).unwrap_or(0);
            out.extend_from_slice(&attnum.to_be_bytes());
            out.extend_from_slice(&field.type_oid.to_be_bytes());
            out.extend_from_slice(&typlen(field.type_oid).to_be_bytes());
            out.extend_from_slice(&field.typmod.to_be_bytes());
            out.extend_from_slice(&formats.of(at).to_be_bytes());
        }
    })
}

/// CommandComplete.
pub(super) fn complete(out: &mut Vec<u8>, tag: &str) -> Result<(), PgError> {
    wire::message(out, b'C', |out| wire::put_cstr(out, tag.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    fn test_conn() -> (tempfile::TempDir, Arc<Connection>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("committer.db");
        let db = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let conn = db.connect().unwrap();
        (dir, conn)
    }

    #[test]
    fn committer_bounds_queue_spawns_lazily_and_cleans_up_abandoned_commits() {
        let (_dir, conn) = test_conn();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let entered = Mutex::new(Some(entered_tx));
        let release = Mutex::new(Some(release_rx));
        // `max_connections = 1`: capacity = 1, max_workers = 1.
        let committer = Committer::with_runner(1, move |c| {
            if let Some(tx) = entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(5));
            }
            c.execute("COMMIT")
        });

        // Lazy spawning: zero worker threads exist before the first commit.
        assert_eq!(committer.0.shared.state.lock().unwrap().spawned, 0);

        // Job 1 occupies the single worker thread.
        conn.execute("BEGIN").unwrap();
        let p1 = committer.submit(Arc::clone(&conn)).unwrap();
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert_eq!(committer.0.shared.state.lock().unwrap().spawned, 1);

        // Job 2 fills the 1-slot bounded queue while the worker is busy.
        let p2 = committer.submit(Arc::clone(&conn)).unwrap();
        // Job 3 past capacity=1 must be refused cleanly with 53300, never grow unbounded.
        let refused = committer.submit(Arc::clone(&conn)).err().unwrap();
        assert_eq!(refused.code, SqlState::TOO_MANY_CONNECTIONS);

        // Dropping p2 before it starts marks its slot Abandoned; worker cleans up without panic.
        drop(p2);
        // Dropping p1 while in-flight marks its slot Abandoned; dropping committer joins cleanly.
        drop(p1);
        release_tx.send(()).unwrap();
        drop(committer);
    }

    /// AC-MB.1.2 (what a session holds is let go when it ends) and `launch_commit`'s contract (a
    /// commit worker owns the session's connection until its commit ends): a session dropped while
    /// its commit runs on a worker lets go of the programs its prepared statements keep only once
    /// that commit has ended, on the worker, never beside it. Do: run a prepared UPDATE to its
    /// commit, so its program is kept; run it again and Sync with the worker holding its commit, and
    /// drop the session. Expect: the kept program still charged. Do: let the commit end. Expect:
    /// nothing charged, and the second UPDATE committed.
    #[test]
    fn a_session_dropped_mid_commit_lets_go_of_its_programs_once_the_commit_ends() {
        use super::super::session::Statements;
        use crate::memory::Use;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
        let (_dir, conn) = test_conn();
        conn.execute("CREATE TABLE t (k int4 primary key, v int4)")
            .unwrap();
        conn.execute("INSERT INTO t (k, v) VALUES (1, 10)").unwrap();
        let hold = Arc::new(AtomicBool::new(false));
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel::<()>();
        let entered_tx = Mutex::new(entered_tx);
        let release_rx = Mutex::new(release_rx);
        let holding = Arc::clone(&hold);
        let committer = Committer::with_runner(1, move |c| {
            if holding.swap(false, SeqCst) {
                let _ = entered_tx.lock().unwrap().send(());
                let _ = release_rx
                    .lock()
                    .unwrap()
                    .recv_timeout(Duration::from_secs(30));
            }
            c.execute("COMMIT")
        });
        let budget = Budget::new(Box::new(Limit(Arc::new(AtomicU64::new(1 << 30)))));
        let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let mut executor = Executor::new(Arc::clone(&conn), "ada", zone, Box::new(system_clock))
            .charged_to(Arc::clone(&budget))
            .with_committer(committer.clone());
        let mut out = Vec::new();
        executor
            .extended(
                Message::read(
                    b'P',
                    b"u\0UPDATE t SET v = $1 WHERE k = 1\0\0\x01\0\0\0\x17",
                )
                .unwrap(),
                &mut out,
            )
            .unwrap();
        let run = |executor: &mut Executor, value: &[u8], out: &mut Vec<u8>| {
            let mut bind = b"\0u\0\0\0\0\x01".to_vec();
            bind.extend_from_slice(&i32::try_from(value.len()).unwrap().to_be_bytes());
            bind.extend_from_slice(value);
            bind.extend_from_slice(b"\0\0");
            executor
                .extended(Message::read(b'B', &bind).unwrap(), out)
                .unwrap();
            executor
                .extended(Message::read(b'E', b"\0\0\0\0\0").unwrap(), out)
                .unwrap();
            executor.sync(out).unwrap()
        };
        assert_eq!(run(&mut executor, b"20", &mut out), Flow::Committing);
        let (woken_tx, woken_rx) = mpsc::channel();
        let waker: std::task::Waker = Arc::new(NotifyWaker(woken_tx)).into();
        let mut cx = Context::from_waker(&waker);
        while executor.poll_commit(&mut cx).is_pending() {
            woken_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        }
        executor.finish_commit(&mut out).unwrap();
        assert_eq!(sqlstates(&out), Vec::<String>::new());

        hold.store(true, SeqCst);
        assert_eq!(run(&mut executor, b"30", &mut out), Flow::Committing);
        entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();
        drop(executor);
        assert!(
            budget.held(Use::Sessions) > 0,
            "the kept program goes with the commit the worker still runs"
        );
        release_tx.send(()).unwrap();
        drop(committer);
        assert_eq!(
            budget.held(Use::Sessions),
            0,
            "let go once the commit ended"
        );
        assert_eq!(
            conn.prepare("SELECT v FROM t WHERE k = 1")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![Value::from_i64(30)]]
        );
    }

    /// T-PG.10.1, AC-MB.1.2: a program kept on a prepared statement only an open portal still
    /// holds goes with the commit a dropped session leaves in flight, as its statements' own do.
    /// Do: keep an UPDATE's program, bind the statement into portal p2, and let go of the
    /// statement, by a Close (A) or by an unnamed Parse of the COMMIT in place of it (B); drop the
    /// session with the worker holding the commit. Expect: the kept program still charged. Do: let
    /// the commit end. Expect: nothing charged.
    #[test]
    fn a_session_dropped_mid_commit_lets_go_of_what_its_portals_hold_once_the_commit_ends() {
        use super::super::session::Statements;
        use crate::memory::Use;
        use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
        fn send(executor: &mut Executor, tag: u8, body: &[u8], out: &mut Vec<u8>) -> Flow {
            executor
                .extended(Message::read(tag, body).unwrap(), out)
                .unwrap()
        }
        fn bind(portal: &str, statement: &str, value: Option<&[u8]>) -> Vec<u8> {
            let mut body = [portal.as_bytes(), b"\0", statement.as_bytes(), b"\0\0\0"].concat();
            match value {
                Some(value) => {
                    body.extend_from_slice(b"\0\x01");
                    body.extend_from_slice(&i32::try_from(value.len()).unwrap().to_be_bytes());
                    body.extend_from_slice(value);
                }
                None => body.extend_from_slice(b"\0\0"),
            }
            body.extend_from_slice(b"\0\0");
            body
        }
        let variant = |overwritten: bool| {
            let (_dir, conn) = test_conn();
            conn.execute("CREATE TABLE t (k int4 primary key, v int4)")
                .unwrap();
            conn.execute("INSERT INTO t (k, v) VALUES (1, 10)").unwrap();
            let hold = Arc::new(AtomicBool::new(false));
            let (entered_tx, entered_rx) = mpsc::channel();
            let (release_tx, release_rx) = mpsc::channel::<()>();
            let entered_tx = Mutex::new(entered_tx);
            let release_rx = Mutex::new(release_rx);
            let holding = Arc::clone(&hold);
            let committer = Committer::with_runner(1, move |c| {
                if holding.swap(false, SeqCst) {
                    let _ = entered_tx.lock().unwrap().send(());
                    let _ = release_rx
                        .lock()
                        .unwrap()
                        .recv_timeout(Duration::from_secs(30));
                }
                c.execute("COMMIT")
            });
            let budget = Budget::new(Box::new(Limit(Arc::new(AtomicU64::new(1 << 30)))));
            let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
            let mut executor =
                Executor::new(Arc::clone(&conn), "ada", zone, Box::new(system_clock))
                    .charged_to(Arc::clone(&budget))
                    .with_committer(committer.clone());
            let mut out = Vec::new();
            let update = b"UPDATE t SET v = $1 WHERE k = 1\0\0\x01\0\0\0\x17";
            let flow = if overwritten {
                executor.simple_query("BEGIN", &mut out).unwrap();
                send(
                    &mut executor,
                    b'P',
                    &[b"\0", &update[..]].concat(),
                    &mut out,
                );
                send(&mut executor, b'B', &bind("", "", Some(b"20")), &mut out);
                send(&mut executor, b'E', b"\0\0\0\0\0", &mut out);
                send(&mut executor, b'B', &bind("p2", "", Some(b"30")), &mut out);
                send(&mut executor, b'P', b"\0COMMIT\0\0\0", &mut out);
                send(&mut executor, b'B', &bind("", "", None), &mut out);
                hold.store(true, SeqCst);
                send(&mut executor, b'E', b"\0\0\0\0\0", &mut out)
            } else {
                send(
                    &mut executor,
                    b'P',
                    &[b"u\0", &update[..]].concat(),
                    &mut out,
                );
                send(&mut executor, b'B', &bind("", "u", Some(b"20")), &mut out);
                send(&mut executor, b'E', b"\0\0\0\0\0", &mut out);
                assert_eq!(executor.sync(&mut out).unwrap(), Flow::Committing);
                let (woken_tx, woken_rx) = mpsc::channel();
                let waker: std::task::Waker = Arc::new(NotifyWaker(woken_tx)).into();
                let mut cx = Context::from_waker(&waker);
                while executor.poll_commit(&mut cx).is_pending() {
                    woken_rx.recv_timeout(Duration::from_secs(30)).unwrap();
                }
                executor.finish_commit(&mut out).unwrap();
                send(&mut executor, b'B', &bind("p1", "u", Some(b"30")), &mut out);
                send(&mut executor, b'E', b"p1\0\0\0\0\0", &mut out);
                send(&mut executor, b'B', &bind("p2", "u", Some(b"40")), &mut out);
                send(&mut executor, b'C', b"Su\0", &mut out);
                hold.store(true, SeqCst);
                executor.sync(&mut out).unwrap()
            };
            assert_eq!(flow, Flow::Committing);
            assert_eq!(sqlstates(&out), Vec::<String>::new());
            entered_rx.recv_timeout(Duration::from_secs(30)).unwrap();
            drop(executor);
            assert!(
                budget.held(Use::Sessions) > 0,
                "the program only portal p2 holds goes with the commit the worker still runs \
                 (overwritten: {overwritten})"
            );
            release_tx.send(()).unwrap();
            drop(committer);
            assert_eq!(
                budget.held(Use::Sessions),
                0,
                "let go once the commit ended (overwritten: {overwritten})"
            );
        };
        variant(false);
        variant(true);
    }

    struct NotifyWaker(mpsc::Sender<()>);

    impl std::task::Wake for NotifyWaker {
        fn wake(self: Arc<Self>) {
            let _ = self.0.send(());
        }
    }

    #[test]
    fn committer_replaces_unwound_worker_for_already_queued_commit_and_bounds_handles() {
        let (_dir, conn1) = test_conn();
        let (_dir2, conn2) = test_conn();
        let (entered_tx, entered_rx) = mpsc::channel();
        let (release_tx, release_rx) = mpsc::channel();
        let entered = Mutex::new(Some(entered_tx));
        let release = Mutex::new(Some(release_rx));
        let panic_once = std::sync::atomic::AtomicBool::new(true);

        // `max_connections = 1`: 1 worker, 1 queue slot.
        let committer = Committer::with_runner(1, move |c| {
            if let Some(tx) = entered.lock().unwrap().take() {
                let _ = tx.send(());
            }
            if let Some(rx) = release.lock().unwrap().take() {
                let _ = rx.recv_timeout(Duration::from_secs(5));
            }
            if panic_once.swap(false, std::sync::atomic::Ordering::SeqCst) {
                panic!("simulated worker unwind with queued peer");
            }
            c.execute("COMMIT")
        });

        conn1.execute("BEGIN").unwrap();
        let mut p1 = committer.submit(Arc::clone(&conn1)).unwrap();
        entered_rx.recv_timeout(Duration::from_secs(5)).unwrap();

        // Queue Job 2 while Worker 1 is still blocked inside Job 1.
        conn2.execute("BEGIN").unwrap();
        let mut p2 = committer.submit(Arc::clone(&conn2)).unwrap();

        let (w1_tx, w1_rx) = mpsc::channel();
        let w1: Waker = Arc::new(NotifyWaker(w1_tx)).into();
        let mut cx1 = Context::from_waker(&w1);
        assert_eq!(p1.poll(&mut cx1), Poll::Pending);

        let (w2_tx, w2_rx) = mpsc::channel();
        let w2: Waker = Arc::new(NotifyWaker(w2_tx)).into();
        let mut cx2 = Context::from_waker(&w2);
        assert_eq!(p2.poll(&mut cx2), Poll::Pending);

        // Release Job 1 so Worker 1 unwinds. Job 1 must wake with WorkerUnwound AND WorkerGuard
        // must spawn a replacement worker that drains already-queued Job 2 with zero new submits.
        release_tx.send(()).unwrap();
        w1_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(matches!(
            p1.try_take(),
            Poll::Ready(Ok(CommitOutcome::WorkerUnwound))
        ));

        w2_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        assert!(matches!(
            p2.try_take(),
            Poll::Ready(Ok(CommitOutcome::Completed(Ok(()))))
        ));
        assert!(
            committer.0.shared.handles.lock().unwrap().len() <= 2,
            "finished worker handles must be reaped rather than growing unbounded"
        );
        drop(committer);
    }

    /// The tags and bodies of the backend messages in `out`.
    fn messages(out: &[u8]) -> Vec<(u8, Vec<u8>)> {
        let mut found = Vec::new();
        let mut at = 0;
        while at + 5 <= out.len() {
            let tag = out[at];
            let len = usize::try_from(i32::from_be_bytes(out[at + 1..at + 5].try_into().unwrap()))
                .unwrap();
            found.push((tag, out[at + 5..at + 1 + len].to_vec()));
            at += 1 + len;
        }
        found
    }

    /// The text of each DataRow's first column in `out`.
    fn first_columns(out: &[u8]) -> Vec<Option<String>> {
        messages(out)
            .into_iter()
            .filter(|(tag, _)| *tag == b'D')
            .map(|(_, body)| {
                let len = i32::from_be_bytes(body[2..6].try_into().unwrap());
                (len >= 0).then(|| {
                    String::from_utf8(body[6..6 + usize::try_from(len).unwrap()].to_vec()).unwrap()
                })
            })
            .collect()
    }

    /// The SQLSTATE of each ErrorResponse in `out`.
    fn sqlstates(out: &[u8]) -> Vec<String> {
        messages(out)
            .into_iter()
            .filter(|(tag, _)| *tag == b'E')
            .filter_map(|(_, body)| {
                body.split(|b| *b == 0)
                    .find_map(|field| field.strip_prefix(b"C"))
                    .map(|code| String::from_utf8(code.to_vec()).unwrap())
            })
            .collect()
    }

    /// Wall S1 (`pg_wire_100x_roofline.md`; `relcache.c`'s relcache, invalidated by DDL): a
    /// session's analysis reads each relation's catalog rows once per schema. Do: run one SELECT
    /// four times. Expect: the last three read no catalog and answer the row. Do: SELECT from a
    /// table not made yet, twice. Expect: `42P01` both times, the second reading no catalog. Do:
    /// CREATE that table, fill it, SELECT it. Expect: its row, the catalog read again.
    #[test]
    fn catalog_answers_hold_until_the_schema_changes() {
        use super::super::session::Statements;
        let (_dir, conn) = test_conn();
        let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let mut executor = Executor::new(conn, "ada", zone, Box::new(system_clock));
        let mut out = Vec::new();
        let mut run = |executor: &mut Executor, sql: &str| {
            out.clear();
            executor.simple_query(sql, &mut out).unwrap();
            (first_columns(&out), sqlstates(&out))
        };
        for sql in [
            "CREATE TABLE t (a int4, b int4)",
            "INSERT INTO t (a, b) VALUES (1, 10)",
        ] {
            assert_eq!(run(&mut executor, sql).1, Vec::<String>::new(), "{sql}");
        }
        let first = run(&mut executor, "SELECT b FROM t WHERE a = 1");
        assert_eq!(first, (vec![Some("10".to_owned())], Vec::new()));
        let warm = executor.catalog_reads();
        assert!(warm > 0, "the first lookups read the catalog");
        for _ in 0..3 {
            let again = run(&mut executor, "SELECT b FROM t WHERE a = 1");
            assert_eq!(again, (vec![Some("10".to_owned())], Vec::new()));
        }
        assert_eq!(
            executor.catalog_reads(),
            warm,
            "a query run again reads no catalog"
        );

        let missing = run(&mut executor, "SELECT x FROM u");
        assert_eq!(missing.1, vec!["42P01".to_owned()]);
        let looked = executor.catalog_reads();
        assert!(looked > warm, "a relation not looked up yet is read");
        let again = run(&mut executor, "SELECT x FROM u");
        assert_eq!(again.1, vec!["42P01".to_owned()]);
        assert_eq!(executor.catalog_reads(), looked, "its absence is kept too");

        for sql in ["CREATE TABLE u (x int4)", "INSERT INTO u (x) VALUES (7)"] {
            assert_eq!(run(&mut executor, sql).1, Vec::<String>::new(), "{sql}");
        }
        let made = run(&mut executor, "SELECT x FROM u");
        assert_eq!(made, (vec![Some("7".to_owned())], Vec::new()));
        assert!(
            executor.catalog_reads() > looked,
            "a changed schema's relations are read again"
        );
    }

    /// Readings whose limit the test sets: read again at every ask (AC-MB.1.1).
    struct Limit(Arc<std::sync::atomic::AtomicU64>);

    impl crate::memory::Readings for Limit {
        fn read(&self) -> crate::memory::Reading {
            crate::memory::Reading {
                limit: Some(self.0.load(std::sync::atomic::Ordering::Relaxed)),
                resident: None,
            }
        }
    }

    /// AC-MB.1.2 (what a session holds is charged while it holds it) and AC-MB.1.1 (each ask reads
    /// the platform's limit again): a portal's rows are charged only while the portal lives. Do:
    /// run a prepared SELECT of four 64 KiB rows to its end. Expect: the sessions' charge is what it
    /// was before its Bind. Do: lower the limit to what is charged now and half a row more, and
    /// Bind the statement again. Expect: the Bind refused `53200`, nothing more charged.
    #[test]
    fn a_finished_portal_holds_no_charge_and_the_next_bind_reads_the_limit_again() {
        use super::super::session::Statements;
        use crate::memory::Use;
        use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
        const ROW: usize = 64 * 1024;
        let (_dir, conn) = test_conn();
        let limit = Arc::new(AtomicU64::new(1 << 30));
        let budget = Budget::new(Box::new(Limit(Arc::clone(&limit))));
        let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let mut executor = Executor::new(conn, "ada", zone, Box::new(system_clock))
            .charged_to(Arc::clone(&budget));
        let mut out = Vec::new();
        executor
            .simple_query("CREATE TABLE t (a int4, b text)", &mut out)
            .unwrap();
        for a in 0..4 {
            let sql = format!("INSERT INTO t (a, b) VALUES ({a}, '{}')", "x".repeat(ROW));
            executor.simple_query(&sql, &mut out).unwrap();
        }
        assert_eq!(sqlstates(&out), Vec::<String>::new());
        out.clear();
        executor
            .extended(
                Message::read(b'P', b"s\0SELECT b FROM t\0\0\0").unwrap(),
                &mut out,
            )
            .unwrap();
        executor.sync(&mut out).unwrap();
        assert_eq!(sqlstates(&out), Vec::<String>::new());
        out.clear();
        let bind = b"\0s\0\0\0\0\0\0\0";
        // The statement's first run compiles the program it keeps, charged while it is kept.
        for message in [&b"B\0s\0\0\0\0\0\0\0"[..], &b"E\0\0\0\0\0"[..]] {
            let (tag, body) = message.split_first().unwrap();
            executor
                .extended(Message::read(*tag, body).unwrap(), &mut out)
                .unwrap();
        }
        executor.sync(&mut out).unwrap();
        assert_eq!(sqlstates(&out), Vec::<String>::new());
        out.clear();
        let before = budget.held(Use::Sessions);
        executor
            .extended(Message::read(b'B', bind).unwrap(), &mut out)
            .unwrap();
        executor
            .extended(Message::read(b'E', b"\0\0\0\0\0").unwrap(), &mut out)
            .unwrap();
        executor.sync(&mut out).unwrap();
        assert_eq!(sqlstates(&out), Vec::<String>::new());
        assert_eq!(first_columns(&out).len(), 4);
        out.clear();
        assert_eq!(
            budget.held(Use::Sessions),
            before,
            "a finished portal's rows are given back"
        );

        let charged = [
            Use::Queues,
            Use::Images,
            Use::Caches,
            Use::Chunks,
            Use::Sessions,
        ]
        .iter()
        .map(|used| budget.held(*used))
        .sum::<u64>();
        limit.store(charged + u64::try_from(ROW / 2).unwrap(), Relaxed);
        executor
            .extended(Message::read(b'B', bind).unwrap(), &mut out)
            .unwrap();
        assert_eq!(sqlstates(&out), vec!["53200".to_owned()]);
        executor.sync(&mut out).unwrap();
        assert_eq!(budget.held(Use::Sessions), before);

        // AC-MB.1.2: `shrink_empty_scratch()` covers only `ScratchCharge`-backed buffers
        // (preserving zero lease churn on `Block::Explicit` `Sync`), while idle `park()`
        // reclaims empty `stored_scratch` capacity.
        executor.stored_scratch.borrow_mut().reserve_exact(64);
        assert!(executor.stored_scratch.borrow().capacity() >= 64);
        assert!(!executor.shrink_empty_scratch());
        assert!(executor.stored_scratch.borrow().capacity() >= 64);
        executor.park();
        assert_eq!(executor.stored_scratch.borrow().capacity(), 0);
    }

    /// CLAUDE.md section 2 (every cache has a bound) and AC-MB.1.2: what a session keeps of the
    /// catalog is bounded by its schema, whatever names it looks up, so it never takes a budget
    /// another session needs. Do: under a 2 MiB budget, SELECT from 50,000 distinct tables that
    /// are not there. Expect: each `42P01`, the caches' charge after the last no more than after
    /// the first thousand, and another session's SELECT answers its row.
    #[test]
    fn lookups_of_missing_tables_keep_a_bounded_catalog_and_starve_no_session() {
        use super::super::session::Statements;
        use crate::memory::Use;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("missing.db");
        let database = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let role = SessionRole {
            name: "ada",
            superuser: true,
        };
        let limit = Arc::new(std::sync::atomic::AtomicU64::new(2 << 20));
        let budget = Budget::new(Box::new(Limit(limit)));
        let mut a = database
            .session(role, "UTC", 1)
            .unwrap()
            .charged_to(Arc::clone(&budget));
        let mut b = database
            .session(role, "UTC", 2)
            .unwrap()
            .charged_to(Arc::clone(&budget));
        let mut out = Vec::new();
        for sql in ["CREATE TABLE t (a int4)", "INSERT INTO t (a) VALUES (1)"] {
            b.simple_query(sql, &mut out).unwrap();
        }
        assert_eq!(sqlstates(&out), Vec::<String>::new());
        let mut after_first = None;
        for n in 0..50_000 {
            out.clear();
            a.simple_query(&format!("SELECT a FROM missing_{n}"), &mut out)
                .unwrap();
            assert_eq!(sqlstates(&out), vec!["42P01".to_owned()], "missing_{n}");
            if n == 999 {
                after_first = Some(budget.held(Use::Caches));
            }
        }
        let after_first = after_first.unwrap();
        assert!(
            budget.held(Use::Caches) <= after_first,
            "{} after 50,000 lookups, {after_first} after 1,000",
            budget.held(Use::Caches)
        );
        out.clear();
        b.simple_query("SELECT a FROM t", &mut out).unwrap();
        assert_eq!(sqlstates(&out), Vec::<String>::new());
        assert_eq!(first_columns(&out), vec![Some("1".to_owned())]);
    }

    /// AC-PG.1.4 (READ COMMITTED: each statement sees what committed before it began, 19's
    /// catalog snapshot taken again per statement, `GetCatalogSnapshot` in
    /// src/backend/utils/time/snapmgr.c): a transaction's statements see the DDL another session
    /// committed beside it, whatever the session kept of the catalog. Do: A looks up `u`, not made
    /// yet (`42P01`), reads `v` and `w`, then BEGINs and reads `t`; B makes `u`, replaces `w` with a
    /// table of two columns and drops `v` (none of them locked by A's transaction, so none waits in
    /// 19). Expect: A's next statements see `u`, `w`'s second column, `t` still, and `v` gone
    /// (`42P01`). Do: A BEGINs and reads `t`; B makes `y`; A adds a row to `u` and commits
    /// (REV-PG-W1B-R2 #2: a transaction that had written nothing writes against the schema it
    /// took again). Expect: both succeed and B reads A's row. Do: A BEGINs, makes `x` and fills it
    /// while B commits a row. Expect: A reads its own `x`, then, rolled back, `x` is gone
    /// (`42P01`).
    #[test]
    fn a_read_committed_transaction_sees_ddl_committed_beside_it() {
        use super::super::session::Statements;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("ddl.db");
        let database = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let role = SessionRole {
            name: "ada",
            superuser: true,
        };
        let mut a = database.session(role, "UTC", 1).unwrap();
        let mut b = database.session(role, "UTC", 2).unwrap();
        let run = |executor: &mut Executor, sql: &str| {
            let mut out = Vec::new();
            executor.simple_query(sql, &mut out).unwrap();
            (first_columns(&out), sqlstates(&out))
        };
        let ok = |sql: &str, answer: (Vec<Option<String>>, Vec<String>)| {
            assert_eq!(answer.1, Vec::<String>::new(), "{sql}");
        };
        for sql in [
            "CREATE TABLE t (a int4)",
            "INSERT INTO t (a) VALUES (1)",
            "CREATE TABLE v (a int4)",
            "CREATE TABLE w (a int4)",
            "INSERT INTO w (a) VALUES (1)",
        ] {
            ok(sql, run(&mut b, sql));
        }
        assert_eq!(run(&mut a, "SELECT a FROM u").1, vec!["42P01".to_owned()]);
        ok("SELECT a FROM v", run(&mut a, "SELECT a FROM v"));
        ok("SELECT a FROM w", run(&mut a, "SELECT a FROM w"));
        ok("BEGIN", run(&mut a, "BEGIN"));
        let one = (vec![Some("1".to_owned())], Vec::new());
        assert_eq!(run(&mut a, "SELECT a FROM t"), one);
        for sql in [
            "CREATE TABLE u (a int4)",
            "INSERT INTO u (a) VALUES (2)",
            "DROP TABLE IF EXISTS w",
            "CREATE TABLE w (a int4, b int4)",
            "INSERT INTO w (a, b) VALUES (1, 3)",
            "DROP TABLE IF EXISTS v",
        ] {
            ok(sql, run(&mut b, sql));
        }
        assert_eq!(
            run(&mut a, "SELECT a FROM u"),
            (vec![Some("2".to_owned())], Vec::new()),
            "a table made beside the transaction"
        );
        assert_eq!(
            run(&mut a, "SELECT b FROM w"),
            (vec![Some("3".to_owned())], Vec::new()),
            "a table replaced beside the transaction"
        );
        assert_eq!(run(&mut a, "SELECT a FROM t"), one);
        assert_eq!(
            run(&mut a, "SELECT a FROM v").1,
            vec!["42P01".to_owned()],
            "a table dropped beside the transaction"
        );
        ok("ROLLBACK", run(&mut a, "ROLLBACK"));

        ok("BEGIN", run(&mut a, "BEGIN"));
        assert_eq!(run(&mut a, "SELECT a FROM t"), one);
        ok(
            "CREATE TABLE y (a int4)",
            run(&mut b, "CREATE TABLE y (a int4)"),
        );
        for sql in ["INSERT INTO u (a) VALUES (4)", "COMMIT"] {
            ok(sql, run(&mut a, sql));
        }
        assert_eq!(
            run(&mut b, "SELECT a FROM u ORDER BY a"),
            (vec![Some("2".to_owned()), Some("4".to_owned())], Vec::new()),
            "a row written after DDL beside its transaction, committed"
        );

        ok("BEGIN", run(&mut a, "BEGIN"));
        for sql in ["CREATE TABLE x (a int4)", "INSERT INTO x (a) VALUES (5)"] {
            ok(sql, run(&mut a, sql));
        }
        let commit = "INSERT INTO t (a) VALUES (9)";
        ok(commit, run(&mut b, commit));
        assert_eq!(
            run(&mut a, "SELECT a FROM x"),
            (vec![Some("5".to_owned())], Vec::new()),
            "the transaction's own table, beside another's commit"
        );
        ok("ROLLBACK", run(&mut a, "ROLLBACK"));
        assert_eq!(
            run(&mut a, "SELECT a FROM x").1,
            vec!["42P01".to_owned()],
            "a table its rolled-back transaction made"
        );
    }

    /// AC-PG.1.4 (REV-PG-W1B-R2 #3): READ COMMITTED transactions beside a session that makes and
    /// drops a table over and over never fail `XX000` and never keep the table's absence once it is
    /// made. Do: C makes `u`, fills it and drops it, round after round, while A runs transactions
    /// that read `t` and then `u` twice. Expect: every read of `u` answers its row, no row (made, not
    /// yet filled) or `42P01` (dropped), nothing else, and `t` answers its row. Do: A BEGINs and
    /// reads `t`; B makes `u` and fills it once more. Expect: A's next statement reads `u`'s row, and
    /// A's own row in `u` commits.
    #[test]
    fn read_committed_transactions_beside_ddl_never_fail_or_keep_a_stale_absence() {
        use super::super::session::Statements;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("churn.db");
        let database = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let role = SessionRole {
            name: "ada",
            superuser: true,
        };
        let run = |executor: &mut Executor, sql: &str| {
            let mut out = Vec::new();
            executor.simple_query(sql, &mut out).unwrap();
            (first_columns(&out), sqlstates(&out))
        };
        let none = Vec::<String>::new();
        let one = (vec![Some("1".to_owned())], none.clone());
        let mut a = database.session(role, "UTC", 1).unwrap();
        let mut b = database.session(role, "UTC", 2).unwrap();
        for sql in ["CREATE TABLE t (a int4)", "INSERT INTO t (a) VALUES (1)"] {
            assert_eq!(run(&mut b, sql).1, none, "{sql}");
        }
        let rounds = 64;
        let started = std::sync::Barrier::new(2);
        std::thread::scope(|scope| {
            let churn = scope.spawn(|| {
                let mut c = database.session(role, "UTC", 3).unwrap();
                started.wait();
                for _ in 0..rounds {
                    for sql in [
                        "CREATE TABLE u (a int4)",
                        "INSERT INTO u (a) VALUES (1)",
                        "DROP TABLE IF EXISTS u",
                    ] {
                        assert_eq!(run(&mut c, sql).1, Vec::<String>::new(), "{sql}");
                    }
                }
            });
            let mut first = true;
            while first || !churn.is_finished() {
                assert_eq!(run(&mut a, "BEGIN").1, none);
                assert_eq!(run(&mut a, "SELECT a FROM t"), one);
                if first {
                    started.wait();
                    first = false;
                }
                for _ in 0..2 {
                    let (rows, states) = run(&mut a, "SELECT a FROM u");
                    match states.as_slice() {
                        [] => assert!(
                            rows.is_empty() || rows == one.0,
                            "a read of u beside its DDL answered {rows:?}"
                        ),
                        [state] if state == "42P01" => break,
                        _ => panic!("a read of u beside its DDL failed {states:?}"),
                    }
                }
                assert_eq!(run(&mut a, "ROLLBACK").1, none);
            }
            churn.join().unwrap();
        });
        assert_eq!(run(&mut a, "BEGIN").1, none);
        assert_eq!(run(&mut a, "SELECT a FROM t"), one);
        for sql in ["CREATE TABLE u (a int4)", "INSERT INTO u (a) VALUES (1)"] {
            assert_eq!(run(&mut b, sql).1, none, "{sql}");
        }
        assert_eq!(
            run(&mut a, "SELECT a FROM u"),
            one,
            "u made beside the transaction once more"
        );
        for sql in ["INSERT INTO u (a) VALUES (2)", "COMMIT"] {
            assert_eq!(run(&mut a, sql).1, none, "{sql}");
        }
        assert_eq!(
            run(&mut b, "SELECT a FROM u ORDER BY a").0,
            vec![Some("1".to_owned()), Some("2".to_owned())]
        );
    }

    /// AC-PG.1.4, AC-NS.2.5 (REV-PG-W1B-R7): a transaction reads a table another session drops
    /// after its snapshot began as that snapshot saw it, never `XX000`. Do: A begins REPEATABLE
    /// READ and reads `u`; B drops `u`; A reads `u` again. Expect: `u`'s row. Do: A commits; C and
    /// then A read `u`. Expect: `42P01` for both.
    #[test]
    fn a_snapshot_older_than_a_drop_reads_the_dropped_table() {
        use super::super::session::Statements;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("dropped.db");
        let database = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let role = SessionRole {
            name: "ada",
            superuser: true,
        };
        let run = |executor: &mut Executor, sql: &str| {
            let mut out = Vec::new();
            executor.simple_query(sql, &mut out).unwrap();
            (first_columns(&out), sqlstates(&out))
        };
        let none = Vec::<String>::new();
        let one = (vec![Some("1".to_owned())], none.clone());
        let mut a = database.session(role, "UTC", 1).unwrap();
        let mut b = database.session(role, "UTC", 2).unwrap();
        for sql in ["CREATE TABLE u (a int4)", "INSERT INTO u (a) VALUES (1)"] {
            assert_eq!(run(&mut b, sql).1, none, "{sql}");
        }
        assert_eq!(run(&mut a, "BEGIN ISOLATION LEVEL REPEATABLE READ").1, none);
        assert_eq!(run(&mut a, "SELECT a FROM u"), one);
        assert_eq!(run(&mut b, "DROP TABLE IF EXISTS u").1, none);
        assert_eq!(
            run(&mut a, "SELECT a FROM u"),
            one,
            "u as A's snapshot saw it, after B dropped it"
        );
        assert_eq!(run(&mut a, "COMMIT").1, none);
        let mut c = database.session(role, "UTC", 3).unwrap();
        let undefined = (Vec::<Option<String>>::new(), vec!["42P01".to_owned()]);
        assert_eq!(run(&mut c, "SELECT a FROM u"), undefined);
        assert_eq!(run(&mut a, "SELECT a FROM u"), undefined);
    }

    /// AC-PG.1.4 (REV-PG-W1B-R4A P1): Do: in A, read `t` once, BEGIN (READ COMMITTED), and run a
    /// first statement that opens no table of the versioned storage: the catalog's
    /// `pg_namespace`, or `SELECT a FROM t LIMIT 0` planned from A's warm relation cache; in B,
    /// make table `u` and add row 2; in A, read `u`, add a row of `t`, COMMIT. Expect: A reads
    /// row 2, and its row and COMMIT hold (no `XX000`, no `40001`): each READ COMMITTED statement
    /// takes the schema committed before it, whatever the first one opened.
    #[test]
    fn a_read_committed_statement_after_one_that_opened_no_table_sees_ddl_committed_beside_it() {
        use super::super::session::Statements;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("renewed.db");
        let database = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let role = SessionRole {
            name: "ada",
            superuser: true,
        };
        let run = |executor: &mut Executor, sql: &str| {
            let mut out = Vec::new();
            executor.simple_query(sql, &mut out).unwrap();
            (first_columns(&out), sqlstates(&out))
        };
        let none = Vec::<String>::new();
        let mut b = database.session(role, "UTC", 1).unwrap();
        assert_eq!(run(&mut b, "CREATE TABLE t (a int4)").1, none);
        let firsts = [
            "SELECT nspname FROM pg_catalog.pg_namespace",
            "SELECT a FROM t LIMIT 0",
        ];
        for (i, first) in (2..).zip(firsts) {
            let u = format!("u{i}");
            let mut a = database.session(role, "UTC", i).unwrap();
            assert_eq!(run(&mut a, "SELECT a FROM t LIMIT 0").1, none, "{first}");
            assert_eq!(run(&mut a, "BEGIN").1, none, "{first}");
            assert_eq!(run(&mut a, first).1, none, "{first}");
            for sql in [
                format!("CREATE TABLE {u} (a int4)"),
                format!("INSERT INTO {u} (a) VALUES (2)"),
            ] {
                assert_eq!(run(&mut b, &sql).1, none, "{first}: {sql}");
            }
            assert_eq!(
                run(&mut a, &format!("SELECT a FROM {u}")),
                (vec![Some("2".to_owned())], none.clone()),
                "{first}"
            );
            assert_eq!(
                run(&mut a, "INSERT INTO t (a) VALUES (4)").1,
                none,
                "{first}"
            );
            assert_eq!(run(&mut a, "COMMIT").1, none, "{first}");
        }
    }

    /// AC-PG.1.4 (REV-PG-W1B-R4B P1 #3, REV-PG-W1B-R5): Do: in A, BEGIN SERIALIZABLE, read `u`
    /// and add a row of `t`; in B, add a row of `u`, then drop `u`; in A, read `u` again and
    /// COMMIT; read `t`. Expect: A's reads are its snapshot's row 1; its COMMIT is refused
    /// `40001`, never `XX000`, and its row of `t` is gone: a writer whose catalog changed since
    /// its start is refused at commit (`SchemaConflict`) before its reads are validated. SSI's
    /// validation finding the order of a tree dropped since its read is the engine's
    /// `ns2_5_ssi_validation_finds_the_order_of_a_tree_dropped_since_its_read`.
    #[test]
    fn a_serializable_writer_beside_a_dropped_table_it_read_is_refused_40001() {
        use super::super::session::Statements;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("validated.db");
        let database = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let role = SessionRole {
            name: "ada",
            superuser: true,
        };
        let run = |executor: &mut Executor, sql: &str| {
            let mut out = Vec::new();
            executor.simple_query(sql, &mut out).unwrap();
            (first_columns(&out), sqlstates(&out))
        };
        let none = Vec::<String>::new();
        let one = (vec![Some("1".to_owned())], none.clone());
        let mut a = database.session(role, "UTC", 1).unwrap();
        let mut b = database.session(role, "UTC", 2).unwrap();
        for sql in [
            "CREATE TABLE u (a int4)",
            "INSERT INTO u (a) VALUES (1)",
            "CREATE TABLE t (a int4)",
        ] {
            assert_eq!(run(&mut b, sql).1, none, "{sql}");
        }
        assert_eq!(run(&mut a, "BEGIN ISOLATION LEVEL SERIALIZABLE").1, none);
        assert_eq!(run(&mut a, "SELECT a FROM u"), one);
        assert_eq!(run(&mut a, "INSERT INTO t (a) VALUES (1)").1, none);
        for sql in ["INSERT INTO u (a) VALUES (2)", "DROP TABLE IF EXISTS u"] {
            assert_eq!(run(&mut b, sql).1, none, "{sql}");
        }
        assert_eq!(run(&mut a, "SELECT a FROM u"), one);
        assert_eq!(run(&mut a, "COMMIT").1, vec!["40001".to_owned()]);
        assert_eq!(
            run(&mut b, "SELECT a FROM t"),
            (Vec::<Option<String>>::new(), none)
        );
    }

    /// AC-PG.9.3 (PG-W3A integration): a session's foreign keys are enforced from its start, as 19's
    /// always are (`RI_FKey_check`, src/backend/utils/adt/ri_triggers.c), each refusal
    /// `foreign_key_violation` (`23503`, src/backend/utils/errcodes.txt). The keys are made on the
    /// engine's own connection, before the session starts. Do: make `p` and `c` referencing it; in
    /// a session, add a row of `c` naming no
    /// row of `p`. Expect: `23503`, nothing added. Do: add the row of `p`, then the row of `c`.
    /// Expect: both added.
    #[test]
    fn a_sessions_foreign_keys_are_enforced_23503() {
        use super::super::session::Statements;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fk.db");
        let database = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let role = SessionRole {
            name: "ada",
            superuser: true,
        };
        let keys = database.connect().unwrap();
        for sql in [
            "CREATE TABLE p (id int4 PRIMARY KEY)",
            "CREATE TABLE c (pid int4 REFERENCES p (id))",
        ] {
            keys.execute(sql).unwrap();
        }
        let mut a = database.session(role, "UTC", 1).unwrap();
        let mut run = |sql: &str| {
            let mut out = Vec::new();
            a.simple_query(sql, &mut out).unwrap();
            (first_columns(&out), sqlstates(&out))
        };
        let none = Vec::<String>::new();
        let fk = vec!["23503".to_owned()];
        assert_eq!(run("INSERT INTO c (pid) VALUES (1)").1, fk, "an orphan row");
        assert_eq!(run("SELECT count(*) FROM c").0, vec![Some("0".to_owned())]);
        for sql in [
            "INSERT INTO p (id) VALUES (1)",
            "INSERT INTO c (pid) VALUES (1)",
        ] {
            assert_eq!(run(sql).1, none, "{sql}");
        }
        assert_eq!(run("SELECT pid FROM c").0, vec![Some("1".to_owned())]);
    }

    /// Item 2.2 (`docs/CONCURRENCY_DESIGN.md`): a row lock's refusals and the engine's write
    /// conflicts reach the client as 19's SQLSTATEs (`src/backend/utils/errcodes.txt`): a lock
    /// timeout `55P03`, a deadlock `40P01`, a serialization failure `40001`.
    #[test]
    fn item_2_2_lock_refusals_answer_19s_sqlstates() {
        use amphora_engine::storage::versioned::row_locks::LockError;
        let code = |error: LimboError| engine(error).code.code();
        assert_eq!(code(LockError::TimedOut.postgres_error()), "55P03");
        assert_eq!(code(LockError::Deadlock.postgres_error()), "40P01");
        assert_eq!(code(LimboError::SerializationFailure), "40001");
        assert_eq!(code(LimboError::RowTaken(None)), "40001");
        assert_eq!(code(LimboError::SchemaConflict), "40001");
        assert_eq!(code(LimboError::SchemaUpdated), "40001");
        assert_eq!(code(LimboError::OutOfMemory), "53200");
        assert_eq!(
            code(LimboError::ParseError(
                "Expression tree is too large (maximum depth 100)".to_owned()
            )),
            "54000"
        );
        assert_eq!(
            code(LockError::Poisoned.postgres_error()),
            SqlState::INTERNAL_ERROR.code()
        );
    }

    /// T-T1.3.1 (REV-W2-0-PREP-R4 P2 #3): at deferred sync, an autocommit UPDATE waits for a row
    /// another session's block holds; a third session then commits at deferred sync, unsynced.
    /// Do: time the wait out. Expect: `55P03`, and the refused session's dependency at least that
    /// commit, so its refusal is sent only once the commit is durable.
    #[test]
    fn a_lock_timeout_refusal_depends_on_the_newest_commit() {
        use super::super::session::Statements;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("lock_timeout.db");
        let db = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let session = |conn: &Arc<Connection>| {
            conn.set_versioned_deferred_sync(true);
            let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
            Executor::new(Arc::clone(conn), "ada", zone, Box::new(system_clock))
        };
        let (h, w, c) = (
            db.connect().unwrap(),
            db.connect().unwrap(),
            db.connect().unwrap(),
        );
        let (mut holder, mut waiter, mut other) = (session(&h), session(&w), session(&c));
        let mut out = Vec::new();
        for sql in [
            "CREATE TABLE t (a int4, b int4)",
            "INSERT INTO t (a, b) VALUES (1, 10)",
            "BEGIN",
            "UPDATE t SET b = 11 WHERE a = 1",
        ] {
            holder.simple_query(sql, &mut out).unwrap();
        }
        assert_eq!(sqlstates(&out), Vec::<String>::new());
        out.clear();
        let waits = waiter
            .simple_query("UPDATE t SET b = 12 WHERE a = 1", &mut out)
            .unwrap();
        assert_eq!(waits, Flow::Waiting);
        other
            .simple_query("INSERT INTO t (a, b) VALUES (2, 20)", &mut out)
            .unwrap();
        let commit = c.last_versioned_commit_ts();
        assert!(
            w.last_dependency_ts() < commit,
            "non-vacuity: the waiting statement's snapshot is older than the commit"
        );
        waiter.lock_timed_out();
        out.clear();
        waiter.resume(&mut out).unwrap();
        assert_eq!(sqlstates(&out), vec!["55P03".to_owned()]);
        assert!(
            w.versioned_storage().unwrap().durable_published() < commit,
            "non-vacuity: the commit is unsynced when the refusal is made"
        );
        assert!(
            w.last_dependency_ts() >= commit,
            "dependency {} below the newest commit {commit}",
            w.last_dependency_ts()
        );
        holder.simple_query("ROLLBACK", &mut out).unwrap();
    }

    /// W4-B4a2-R7 (`T-PG.9.3`): PG 19 `case_index` quoted-index case sensitivity across tables,
    /// same-table unique enforcement, unquoted lowercase folding, exact-case collision, and reopen.
    #[test]
    fn t_pg_9_3_w4_b4a2_r7_quoted_index_case_sensitivity() {
        use super::super::session::Statements;
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("case_index.db");
        let run = |exec: &mut Executor, sql: &str| -> (Vec<String>, Vec<String>) {
            let mut out = Vec::new();
            exec.simple_query(sql, &mut out).unwrap();
            let codes = sqlstates(&out);
            let mut rows = Vec::new();
            let mut i = 0usize;
            while i + 5 <= out.len() {
                let kind = out[i];
                let len = usize::try_from(i32::from_be_bytes([
                    out[i + 1],
                    out[i + 2],
                    out[i + 3],
                    out[i + 4],
                ]))
                .unwrap();
                let body = &out[i + 5..i + 1 + len];
                if kind == b'D' {
                    let count = i16::from_be_bytes([body[0], body[1]]);
                    let mut pos = 2usize;
                    let mut cols = Vec::new();
                    for _ in 0..count {
                        let flen = i32::from_be_bytes([
                            body[pos],
                            body[pos + 1],
                            body[pos + 2],
                            body[pos + 3],
                        ]);
                        pos += 4;
                        if flen < 0 {
                            cols.push("NULL".to_owned());
                        } else {
                            let flen = usize::try_from(flen).unwrap();
                            cols.push(String::from_utf8_lossy(&body[pos..pos + flen]).into_owned());
                            pos += flen;
                        }
                    }
                    rows.push(cols.join(","));
                }
                i += 1 + len;
            }
            (codes, rows)
        };
        {
            let db = Database::open(
                path.to_str().unwrap(),
                amphora_engine::storage::versioned::memory::machine(),
            )
            .unwrap();
            let conn = db.connect().unwrap();
            let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
            let mut exec = Executor::new(conn, "ada", zone, Box::new(system_clock));

            // 1. PG 19 `case_index` (cross-table quoted "Tag" vs unquoted IF NOT EXISTS tag).
            for sql in [
                "CREATE TABLE first_items(a int)",
                "CREATE TABLE second_items(b int)",
                "CREATE INDEX \"Tag\" ON first_items(a)",
                "CREATE UNIQUE INDEX IF NOT EXISTS tag ON second_items(b)",
            ] {
                assert_eq!(run(&mut exec, sql).0, Vec::<String>::new(), "{sql}");
            }
            assert_eq!(
                run(&mut exec, "INSERT INTO second_items VALUES(7),(7)").0,
                vec!["23505".to_owned()]
            );
            assert_eq!(
                run(&mut exec, "SELECT b FROM second_items ORDER BY b"),
                (Vec::<String>::new(), Vec::<String>::new())
            );

            // 2. Same-table quoted "MixedCaseIdx" vs unquoted mixedcaseidx / MIXEDCASEIDX vs "MIXEDCASEIDX".
            assert_eq!(
                run(&mut exec, "CREATE TABLE codes(a int, b int)").0,
                Vec::<String>::new()
            );
            assert_eq!(
                run(&mut exec, "CREATE INDEX \"MixedCaseIdx\" ON codes(a)").0,
                Vec::<String>::new()
            );
            assert_eq!(
                run(&mut exec, "CREATE INDEX \"MixedCaseIdx\" ON codes(b)").0,
                vec!["42P07".to_owned()]
            );
            assert_eq!(
                run(&mut exec, "CREATE UNIQUE INDEX mixedcaseidx ON codes(b)").0,
                Vec::<String>::new()
            );
            assert_eq!(
                run(&mut exec, "CREATE INDEX MIXEDCASEIDX ON codes(a)").0,
                vec!["42P07".to_owned()]
            );
            assert_eq!(
                run(&mut exec, "CREATE INDEX \"MIXEDCASEIDX\" ON codes(a)").0,
                Vec::<String>::new()
            );
            assert_eq!(
                run(&mut exec, "INSERT INTO codes VALUES(1, 7), (2, 7)").0,
                vec!["23505".to_owned()]
            );
            assert_eq!(
                run(&mut exec, "SELECT a, b FROM codes ORDER BY a"),
                (Vec::<String>::new(), Vec::<String>::new())
            );

            // 3. Embedded double-quote and internal prefix string remain collision-free.
            assert_eq!(
                run(&mut exec, "CREATE INDEX \"A\"\"b\" ON codes(a)").0,
                Vec::<String>::new()
            );
            assert_eq!(
                run(&mut exec, "CREATE INDEX \"a\"\"b\" ON codes(a)").0,
                Vec::<String>::new()
            );
            assert_eq!(
                run(&mut exec, "CREATE INDEX \"A\"\"b\" ON codes(a)").0,
                vec!["42P07".to_owned()]
            );
            assert_eq!(
                run(&mut exec, "CREATE INDEX \"__pg_ci_546167\" ON codes(a)").0,
                Vec::<String>::new()
            );
            assert_eq!(
                run(&mut exec, "CREATE INDEX \"__pg_ci_546167\" ON codes(a)").0,
                vec!["42P07".to_owned()]
            );
        }

        // 4. Reopen persistence: exact case collisions and distinctness survive restart.
        {
            let db = Database::open(
                path.to_str().unwrap(),
                amphora_engine::storage::versioned::memory::machine(),
            )
            .unwrap();
            let conn = db.connect().unwrap();
            let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
            let mut exec = Executor::new(conn, "ada", zone, Box::new(system_clock));
            assert_eq!(
                run(&mut exec, "CREATE INDEX \"Tag\" ON second_items(b)").0,
                vec!["42P07".to_owned()]
            );
            assert_eq!(
                run(&mut exec, "CREATE INDEX \"TAG\" ON second_items(b)").0,
                Vec::<String>::new()
            );
            assert_eq!(
                run(
                    &mut exec,
                    "CREATE INDEX \"MixedCaseIdx\" ON second_items(b)"
                )
                .0,
                vec!["42P07".to_owned()]
            );
        }
    }

    /// CP-T1.8 (E2, replication.md "Decision (W16A-2)"): a replicated postgres group never adopts a
    /// standalone database it has no claim on. Do: a standalone postgres database
    /// (`PgRuntime::open`); open a replicated group of one voter at the same path, with no
    /// replication log beside it and no first image declared. Expect: refused, and its folder
    /// holds just the names it held before: no replication log made.
    #[test]
    fn a_replicated_group_refuses_a_standalone_database_and_leaves_its_folder_as_it_was() {
        use super::super::runtime::{PgRuntime, ReplicatedPgOpen};
        use amphora_api::replication::{Durability, QuorumPolicy, ReplicaConfig};

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("postgres.db");
        let log_path = dir.path().join("postgres-raft.log");
        let budget = crate::memory::process();
        drop(PgRuntime::open(&db_path, &budget, 4, false).unwrap());
        let names = || {
            let mut names: Vec<_> = std::fs::read_dir(dir.path())
                .unwrap()
                .map(|entry| entry.unwrap().file_name())
                .collect();
            names.sort();
            names
        };
        let before = names();
        let opened = PgRuntime::open_replicated(ReplicatedPgOpen {
            path: &db_path,
            log_path: &log_path,
            config: ReplicaConfig {
                node_id: 1,
                voters: vec![1],
                learners: Vec::new(),
                bootstrap: None,
            },
            durability: Durability::Persisted,
            policy: QuorumPolicy::default(),
            budget: &budget,
            require_tls: false,
            deadline: Duration::from_secs(10),
            until: Instant::now() + Duration::from_secs(15),
        });
        assert!(opened.is_err(), "a standalone database was adopted");
        assert_eq!(names(), before);
    }

    /// Runs `sql` on `exec`, its commits waited for, and expects no SQLSTATE.
    fn ran(exec: &mut Executor, sql: &str) -> Vec<u8> {
        use std::task::{Context, Poll, Wake, Waker};

        struct ThreadWaker(std::thread::Thread);
        impl Wake for ThreadWaker {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.unpark();
            }
        }

        let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
        let deadline = Instant::now() + Duration::from_secs(10);
        let mut out = Vec::new();
        let mut flow = exec.simple_query(sql, &mut out).unwrap();
        while flow == Flow::Committing {
            let mut cx = Context::from_waker(&waker);
            while exec.poll_commit(&mut cx) == Poll::Pending {
                assert!(
                    Instant::now() < deadline,
                    "{sql}: waited past the hang guard"
                );
                std::thread::park_timeout(Duration::from_millis(50));
            }
            flow = exec.finish_commit(&mut out).unwrap();
        }
        assert_eq!(flow, Flow::Done, "{sql}");
        assert_eq!(
            sqlstates(&out),
            Vec::<String>::new(),
            "{sql} -> {}",
            String::from_utf8_lossy(&out)
        );
        out
    }

    /// A replicated group of one voter under `dir`, leading, and two sessions on it.
    fn replicated_pair(dir: &std::path::Path) -> (Arc<PgDatabases>, [Executor; 2]) {
        use super::super::runtime::ReplicatedPgOpen;
        use amphora_api::replication::{Durability, QuorumPolicy, ReplicaConfig};

        let until = Instant::now() + Duration::from_secs(15);
        let dbs = PgDatabases::open_replicated(ReplicatedPgOpen {
            path: &dir.join("postgres.db"),
            log_path: &dir.join("postgres-raft.log"),
            config: ReplicaConfig {
                node_id: 1,
                voters: vec![1],
                learners: Vec::new(),
                bootstrap: None,
            },
            durability: Durability::Persisted,
            policy: QuorumPolicy::default(),
            budget: &crate::memory::process(),
            require_tls: false,
            deadline: Duration::from_secs(10),
            until,
        })
        .unwrap();
        let runtime = dbs.control().home();
        let replica = runtime.replica.as_ref().unwrap();
        replica.wait_leader(0, until).unwrap();
        let sessions = [1, 2].map(|pid| {
            let role = SessionRole {
                name: "alice",
                superuser: true,
            };
            runtime
                .db
                .session(role, "UTC", pid)
                .unwrap()
                .with_database(dbs.control().bind(), Arc::clone(&dbs))
        });
        (dbs, sessions)
    }

    /// CP-T1.8 (AC-T1.8.5; replication.md, "Decision (W38A)"): a transaction standing at an older
    /// point than the newest commit takes no snapshot slot for good, however many rows it changes
    /// by `n = n + x`. Do: a REPEATABLE READ transaction takes its snapshot with one such UPDATE,
    /// another session commits, the first runs one more than the storage has slots, each behind that
    /// commit, the other commits again, and the first rolls back. Expect: no statement refused, the
    /// replica unfenced and leading, and the other's additions alone counted.
    #[test]
    fn a_transaction_behind_the_newest_commit_leaves_no_snapshot_slot_taken() {
        use amphora_engine::storage::versioned::undo_slab::VersionHandle;

        let dir = tempfile::tempdir().unwrap();
        let (runtime, [mut behind, mut other]) = replicated_pair(dir.path());
        ran(
            &mut behind,
            "CREATE TABLE counted (id bigint NOT NULL, n bigint); ALTER TABLE counted ADD PRIMARY KEY (id)",
        );
        ran(&mut behind, "INSERT INTO counted VALUES (1, 0), (2, 0)");

        let add = "UPDATE counted SET n = n + 1 WHERE id = 1";
        ran(&mut behind, "BEGIN ISOLATION LEVEL REPEATABLE READ");
        ran(&mut behind, add);
        ran(&mut other, "UPDATE counted SET n = n + 1 WHERE id = 2");
        let spec = behind.replicated_spec.as_ref().unwrap();
        let stands_at = spec.active_overlay.lock().as_ref().unwrap().base_ts();
        let newest = behind.storage.as_ref().unwrap().newest();
        assert!(stands_at < newest, "{stands_at} is not behind {newest}");
        let changes = usize::from(VersionHandle::MAX_WORKERS) + 1;
        for _ in 0..changes {
            ran(&mut behind, add);
        }
        ran(&mut other, "UPDATE counted SET n = n + 1 WHERE id = 2");
        ran(&mut behind, "ROLLBACK");

        let status = runtime
            .control()
            .home()
            .replica
            .as_ref()
            .unwrap()
            .status()
            .unwrap();
        assert_eq!((status.leader, status.fenced), (1, None));
        let rows = ran(&mut other, "SELECT n FROM counted ORDER BY id");
        assert_eq!(
            first_columns(&rows),
            vec![Some("0".to_owned()), Some("2".to_owned())]
        );
    }

    /// CP-T1.8 (replication.md, "Metrics"): a PostgreSQL group's commits are scraped under its own
    /// `db`, by the quorum that committed them. Do: commit on a group of one voter, which holds no
    /// commit in another's memory, and scrape. Expect: classic commits counted, held ones at 0.
    #[test]
    fn a_postgres_groups_commits_are_scraped_under_its_own_db() {
        use crate::metrics_http::{DaemonMetrics, MetricsContext, render_metrics};

        let dir = tempfile::tempdir().unwrap();
        let (runtime, [mut writer, _]) = replicated_pair(dir.path());
        ran(&mut writer, "CREATE TABLE kept (id bigint)");
        let scraped = render_metrics(&MetricsContext {
            lifecycle: Arc::new(crate::lifecycle::Lifecycle::new()),
            metrics: Arc::new(DaemonMetrics::new()),
            budget: crate::memory::process(),
            replica: Some(vec![(
                "postgres",
                runtime.control().home().replica.clone().unwrap(),
            )]),
        });
        let commits = |quorum: &str| -> u64 {
            let series =
                format!("amphora_replica_commits_total{{db=\"postgres\",quorum=\"{quorum}\"}} ");
            let count = scraped.lines().find_map(|l| l.strip_prefix(&series));
            count.unwrap().parse().unwrap()
        };
        assert!(commits("classic") > 0, "{scraped}");
        assert_eq!(commits("held"), 0);
    }

    /// AC-T1.8.6 (CP-T1.8, replication.md "Decision (W17A)"): a write transaction begun while the
    /// replica has applied a commit to storage and not yet published its read point (one an
    /// apply batch holds back until its last entry) starts and commits: nothing serializes it
    /// against a commit it never raced. Do: publish the point before the other session's commit
    /// again, so storage is ahead of it, then update a different row. Expect: no SQLSTATE, and
    /// both commits read back.
    #[test]
    fn a_write_begun_while_storage_is_ahead_of_the_published_point_commits() {
        let dir = tempfile::tempdir().unwrap();
        let (_runtime, [mut writer, mut other]) = replicated_pair(dir.path());
        ran(
            &mut writer,
            "CREATE TABLE seen (id bigint NOT NULL, v bigint); ALTER TABLE seen ADD PRIMARY KEY (id)",
        );
        ran(
            &mut writer,
            "INSERT INTO seen VALUES (1, 10), (2, 20), (3, 30)",
        );

        let published = &writer.replica.as_ref().unwrap().published;
        let (before, has_closed) = published.load();
        ran(&mut other, "UPDATE seen SET v = 21 WHERE id = 2");
        let (after, _) = published.load();
        assert!(
            after.mvcc_ts > before.mvcc_ts,
            "the other session's commit published a newer point"
        );
        published.publish(before, has_closed);

        ran(&mut writer, "BEGIN");
        ran(&mut writer, "UPDATE seen SET v = 31 WHERE id = 3");
        ran(&mut writer, "COMMIT");
        let rows = ran(&mut writer, "SELECT v FROM seen ORDER BY id");
        assert_eq!(
            first_columns(&rows),
            vec![
                Some("10".to_owned()),
                Some("21".to_owned()),
                Some("31".to_owned())
            ]
        );
    }

    /// T-PG.10.1 / AC-T1.1.1: a READ COMMITTED explicit transaction on a replica that has already
    /// written must never leak `replicated_rp` across `SimpleQuery`, `Sync`, `Flush`, or errors;
    /// every subsequent renewing `Bind` (`SELECT`) or `Execute` (DML) must acquire a fresh Raft
    /// `ReadIndex` barrier (`Flow::Committing`) and observe concurrent commits, while
    /// `REPEATABLE READ` and `SERIALIZABLE` keep their first snapshot pinned throughout.
    #[test]
    fn replicated_read_committed_never_leaks_read_point_across_simple_sync_flush_or_repeated_bind()
    {
        use super::super::runtime::{PgRuntime, ReplicatedPgOpen};
        use super::super::session::Statements;
        use amphora_api::replication::{Durability, QuorumPolicy, ReplicaConfig};
        use std::task::{Context, Poll, Wake, Waker};

        struct ThreadWaker(std::thread::Thread);
        impl Wake for ThreadWaker {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
            fn wake_by_ref(self: &Arc<Self>) {
                self.0.unpark();
            }
        }

        fn settle(exec: &mut Executor, mut flow: Flow, out: &mut Vec<u8>) -> Flow {
            let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
            let deadline = Instant::now() + Duration::from_secs(10);
            while flow == Flow::Committing {
                let mut cx = Context::from_waker(&waker);
                while exec.poll_commit(&mut cx) == Poll::Pending {
                    assert!(
                        Instant::now() < deadline,
                        "replicated PG operation timed out waiting on Raft"
                    );
                    std::thread::park_timeout(Duration::from_millis(50));
                }
                flow = exec.finish_commit(out).unwrap();
            }
            flow
        }

        fn parse_body(name: &str, sql: &str) -> Vec<u8> {
            [name.as_bytes(), b"\0", sql.as_bytes(), b"\0\0\0"].concat()
        }

        fn bind_body(portal: &str, statement: &str) -> Vec<u8> {
            [
                portal.as_bytes(),
                b"\0",
                statement.as_bytes(),
                b"\0\0\0\0\0\0\0",
            ]
            .concat()
        }

        fn exec_body(portal: &str) -> Vec<u8> {
            [portal.as_bytes(), b"\0\0\0\0\0"].concat()
        }

        let dir = tempfile::tempdir().unwrap();
        let db_path = dir.path().join("postgres.db");
        let log_path = dir.path().join("postgres-raft.log");
        let budget = crate::memory::process();
        let until = Instant::now() + Duration::from_secs(15);
        let (runtime, _shared_log) = PgRuntime::open_replicated(ReplicatedPgOpen {
            path: &db_path,
            log_path: &log_path,
            config: ReplicaConfig {
                node_id: 1,
                voters: vec![1],
                learners: Vec::new(),
                bootstrap: None,
            },
            durability: Durability::Persisted,
            policy: QuorumPolicy::default(),
            budget: &budget,
            require_tls: false,
            deadline: Duration::from_secs(10),
            until,
        })
        .unwrap();
        runtime
            .replica
            .as_ref()
            .unwrap()
            .wait_leader(0, until)
            .unwrap();

        let role = SessionRole {
            name: "alice",
            superuser: true,
        };
        let mut block = runtime.db.session(role, "UTC", 1).unwrap();
        let mut other = runtime.db.session(role, "UTC", 2).unwrap();

        let run_simple = |exec: &mut Executor, sql: &str| -> (Flow, Vec<u8>) {
            let mut out = Vec::new();
            let first = exec.simple_query(sql, &mut out).unwrap();
            let final_flow = settle(exec, first, &mut out);
            assert_eq!(final_flow, Flow::Done, "{sql}");
            assert_eq!(
                sqlstates(&out),
                Vec::<String>::new(),
                "{sql} -> {}",
                String::from_utf8_lossy(&out)
            );
            (first, out)
        };
        let run_extended = |exec: &mut Executor, tag: u8, body: &[u8]| -> (Flow, Vec<u8>) {
            let mut out = Vec::new();
            let first = exec
                .extended(Message::read(tag, body).unwrap(), &mut out)
                .unwrap();
            let final_flow = settle(exec, first, &mut out);
            assert_eq!(final_flow, Flow::Done);
            assert_eq!(sqlstates(&out), Vec::<String>::new());
            (first, out)
        };
        let run_sync = |exec: &mut Executor| {
            let mut out = Vec::new();
            let flow = exec.sync(&mut out).unwrap();
            assert_eq!(settle(exec, flow, &mut out), Flow::Done);
            assert_eq!(sqlstates(&out), Vec::<String>::new());
        };
        let run_flush = |exec: &mut Executor| {
            let mut out = Vec::new();
            let flow = exec.flush(&mut out).unwrap();
            assert_eq!(settle(exec, flow, &mut out), Flow::Done);
            assert_eq!(sqlstates(&out), Vec::<String>::new());
        };

        run_simple(
            &mut block,
            "CREATE TABLE seen (id bigint NOT NULL, v bigint); ALTER TABLE seen ADD PRIMARY KEY (id)",
        );
        run_simple(
            &mut block,
            "INSERT INTO seen VALUES (1, 10), (2, 20), (3, 30)",
        );

        // 1. Exact Landing #91 P1 sequence: SimpleQuery BEGIN -> UPDATE -> SELECT -> Parse+Sync -> Bind.
        run_simple(&mut block, "BEGIN");
        run_simple(&mut block, "UPDATE seen SET v = 11 WHERE id = 1");
        let (_, simple_out) = run_simple(&mut block, "SELECT v FROM seen WHERE id = 1");
        assert_eq!(first_columns(&simple_out), vec![Some("11".to_owned())]);
        run_simple(&mut other, "UPDATE seen SET v = 21 WHERE id = 2");

        run_extended(
            &mut block,
            b'P',
            &parse_body("by_id", "SELECT v FROM seen WHERE id = 2"),
        );
        run_sync(&mut block);

        let (bind_flow, _) = run_extended(&mut block, b'B', &bind_body("", "by_id"));
        assert_eq!(
            bind_flow,
            Flow::Committing,
            "Bind after SimpleQuery + Parse + Sync in READ COMMITTED block must acquire ReadIndex"
        );
        let (_, exec_out) = run_extended(&mut block, b'E', &exec_body(""));
        assert_eq!(first_columns(&exec_out), vec![Some("21".to_owned())]);
        run_sync(&mut block);

        // 2. SimpleQuery -> Flush -> repeated Bind on the same prepared SELECT.
        run_simple(&mut other, "UPDATE seen SET v = 22 WHERE id = 2");
        run_simple(&mut block, "SELECT v FROM seen WHERE id = 1");
        run_flush(&mut block);
        let (bind_after_flush, _) = run_extended(&mut block, b'B', &bind_body("", "by_id"));
        assert_eq!(
            bind_after_flush,
            Flow::Committing,
            "Bind after SimpleQuery + Flush in READ COMMITTED block must acquire ReadIndex"
        );
        let (_, exec_out) = run_extended(&mut block, b'E', &exec_body(""));
        assert_eq!(first_columns(&exec_out), vec![Some("22".to_owned())]);
        run_sync(&mut block);

        // 3. Repeated Bind+Execute+Sync on the same prepared SELECT across another remote commit.
        run_simple(&mut other, "UPDATE seen SET v = 23 WHERE id = 2");
        let (bind_again, _) = run_extended(&mut block, b'B', &bind_body("", "by_id"));
        assert_eq!(
            bind_again,
            Flow::Committing,
            "repeated Bind on prepared SELECT in READ COMMITTED block must acquire ReadIndex"
        );
        let (_, exec_out) = run_extended(&mut block, b'E', &exec_body(""));
        assert_eq!(first_columns(&exec_out), vec![Some("23".to_owned())]);
        run_sync(&mut block);

        // 4. Prepared DML Execute after SimpleQuery must also acquire ReadIndex.
        run_extended(
            &mut block,
            b'P',
            &parse_body("bump", "UPDATE seen SET v = v + 1 WHERE id = 2"),
        );
        run_sync(&mut block);
        run_simple(&mut block, "SELECT v FROM seen WHERE id = 2");
        run_extended(&mut block, b'B', &bind_body("", "bump"));
        let (dml_flow, _) = run_extended(&mut block, b'E', &exec_body(""));
        assert_eq!(
            dml_flow,
            Flow::Committing,
            "Execute of prepared DML after SimpleQuery in READ COMMITTED block must acquire ReadIndex"
        );
        run_sync(&mut block);

        // 5. Multi-statement SimpleQuery inside READ COMMITTED block sees remote commit and clears rp.
        run_simple(&mut other, "UPDATE seen SET v = 31 WHERE id = 3");
        let (multi_flow, multi_out) = run_simple(
            &mut block,
            "SELECT v FROM seen WHERE id = 3; UPDATE seen SET v = v + 1 WHERE id = 1",
        );
        assert_eq!(multi_flow, Flow::Committing);
        assert_eq!(first_columns(&multi_out), vec![Some("31".to_owned())]);
        let (bind_after_multi, _) = run_extended(&mut block, b'B', &bind_body("", "by_id"));
        assert_eq!(
            bind_after_multi,
            Flow::Committing,
            "Bind after multi-statement SimpleQuery in READ COMMITTED block must acquire ReadIndex"
        );
        let (_, exec_out) = run_extended(&mut block, b'E', &exec_body(""));
        assert_eq!(first_columns(&exec_out), vec![Some("24".to_owned())]);
        run_sync(&mut block);
        run_simple(&mut block, "COMMIT");

        let (_, committed) = run_simple(&mut other, "SELECT v FROM seen ORDER BY id");
        assert_eq!(
            first_columns(&committed),
            vec![
                Some("12".to_owned()),
                Some("24".to_owned()),
                Some("31".to_owned()),
            ]
        );

        // 6. Refusal inside a READ COMMITTED explicit block clears replicated_rp.
        run_simple(&mut block, "BEGIN");
        run_simple(&mut block, "UPDATE seen SET v = 99 WHERE id = 1");
        let mut err_out = Vec::new();
        let err_flow = block
            .simple_query("INSERT INTO seen VALUES (1, 100)", &mut err_out)
            .unwrap();
        assert_eq!(settle(&mut block, err_flow, &mut err_out), Flow::Done);
        assert_eq!(sqlstates(&err_out), vec!["23505".to_owned()]);
        assert!(block.replicated_rp.is_none());
        run_simple(&mut block, "ROLLBACK");

        // 7. REPEATABLE READ and SERIALIZABLE keep their first snapshot pinned without extra ReadIndex.
        run_extended(
            &mut block,
            b'P',
            &parse_body("cnt", "SELECT count(*) FROM seen"),
        );
        run_sync(&mut block);
        for (iso, new_id) in [("REPEATABLE READ", 4), ("SERIALIZABLE", 5)] {
            run_simple(&mut block, &format!("BEGIN ISOLATION LEVEL {iso}"));
            run_simple(&mut block, "UPDATE seen SET v = 0 WHERE id = 1");
            run_simple(
                &mut other,
                &format!("INSERT INTO seen VALUES ({new_id}, 99)"),
            );
            let expected = (new_id - 1).to_string();
            let (sq_flow, sq_out) = run_simple(&mut block, "SELECT count(*) FROM seen");
            assert_eq!(
                sq_flow,
                Flow::Done,
                "{iso} SimpleQuery after own write must keep pinned snapshot without ReadIndex"
            );
            assert_eq!(first_columns(&sq_out), vec![Some(expected.clone())]);

            let (ext_flow, _) = run_extended(&mut block, b'B', &bind_body("", "cnt"));
            assert_eq!(
                ext_flow,
                Flow::Done,
                "{iso} extended Bind after own write must keep pinned snapshot without ReadIndex"
            );
            let (_, ext_out) = run_extended(&mut block, b'E', &exec_body(""));
            assert_eq!(first_columns(&ext_out), vec![Some(expected)]);
            run_sync(&mut block);
            run_simple(&mut block, "ROLLBACK");
        }
    }

    /// CP-T1.8 / AC-T1.8.2 (replication.md, "Decision (W19A)"): describing a bound portal on a
    /// replica takes no read barrier, its description having been fixed at Bind, while a statement
    /// that reads still takes its own. Do: over the extended protocol as `pgbench -M prepared`
    /// sends it, `BEGIN` and then an `UPDATE` each as Bind, Describe(portal), Execute, Sync, then
    /// `COMMIT`. Expect: `BEGIN`'s messages and the `UPDATE`'s Describe answer at once
    /// (`Flow::Done`), the `UPDATE`'s Execute waits on its barrier (`Flow::Committing`), and
    /// another session reads the committed row.
    #[test]
    fn w19a_describing_a_portal_takes_no_read_barrier_and_a_statement_that_reads_still_does() {
        use super::super::runtime::{PgRuntime, ReplicatedPgOpen};
        use amphora_api::replication::{Durability, QuorumPolicy, ReplicaConfig};
        use std::task::{Context, Poll, Wake, Waker};

        struct ThreadWaker(std::thread::Thread);
        impl Wake for ThreadWaker {
            fn wake(self: Arc<Self>) {
                self.0.unpark();
            }
        }

        fn settle(exec: &mut Executor, mut flow: Flow, out: &mut Vec<u8>) -> Flow {
            let waker = Waker::from(Arc::new(ThreadWaker(std::thread::current())));
            let deadline = Instant::now() + Duration::from_secs(10);
            while flow == Flow::Committing {
                let mut cx = Context::from_waker(&waker);
                while exec.poll_commit(&mut cx) == Poll::Pending {
                    assert!(
                        Instant::now() < deadline,
                        "a replicated PG message waited out 10 s"
                    );
                    std::thread::park_timeout(Duration::from_millis(50));
                }
                flow = exec.finish_commit(out).unwrap();
            }
            flow
        }

        let dir = tempfile::tempdir().unwrap();
        let budget = crate::memory::process();
        let until = Instant::now() + Duration::from_secs(15);
        let (runtime, _shared_log) = PgRuntime::open_replicated(ReplicatedPgOpen {
            path: &dir.path().join("postgres.db"),
            log_path: &dir.path().join("postgres-raft.log"),
            config: ReplicaConfig {
                node_id: 1,
                voters: vec![1],
                learners: Vec::new(),
                bootstrap: None,
            },
            durability: Durability::Persisted,
            policy: QuorumPolicy::default(),
            budget: &budget,
            require_tls: false,
            deadline: Duration::from_secs(10),
            until,
        })
        .unwrap();
        runtime
            .replica
            .as_ref()
            .unwrap()
            .wait_leader(0, until)
            .unwrap();
        let role = SessionRole {
            name: "alice",
            superuser: true,
        };
        let mut writer = runtime.db.session(role, "UTC", 1).unwrap();
        let mut reader = runtime.db.session(role, "UTC", 2).unwrap();

        let simple = |exec: &mut Executor, sql: &str| -> Vec<u8> {
            let mut out = Vec::new();
            let flow = exec.simple_query(sql, &mut out).unwrap();
            assert_eq!(settle(exec, flow, &mut out), Flow::Done, "{sql}");
            assert_eq!(
                sqlstates(&out),
                Vec::<String>::new(),
                "{sql} -> {}",
                String::from_utf8_lossy(&out)
            );
            out
        };
        let extended = |exec: &mut Executor, tag: u8, body: &[u8]| -> Flow {
            let mut out = Vec::new();
            let first = exec
                .extended(Message::read(tag, body).unwrap(), &mut out)
                .unwrap();
            assert_eq!(settle(exec, first, &mut out), Flow::Done);
            assert_eq!(sqlstates(&out), Vec::<String>::new());
            first
        };
        let sync = |exec: &mut Executor| {
            let mut out = Vec::new();
            let flow = exec.sync(&mut out).unwrap();
            assert_eq!(settle(exec, flow, &mut out), Flow::Done);
            assert_eq!(sqlstates(&out), Vec::<String>::new());
        };
        let parse =
            |name: &str, sql: &str| [name.as_bytes(), b"\0", sql.as_bytes(), b"\0\0\0"].concat();
        let bind = |statement: &str| [&[0u8][..], statement.as_bytes(), &[0u8; 7]].concat();
        let describe_portal = b"P\0".to_vec();
        let execute = b"\0\0\0\0\0".to_vec();

        simple(
            &mut writer,
            "CREATE TABLE seen (id bigint NOT NULL, v bigint); ALTER TABLE seen ADD PRIMARY KEY (id)",
        );
        simple(&mut writer, "INSERT INTO seen VALUES (1, 10)");
        for (name, sql) in [
            ("begin", "BEGIN"),
            ("upd", "UPDATE seen SET v = 11 WHERE id = 1"),
            ("commit", "COMMIT"),
        ] {
            extended(&mut writer, b'P', &parse(name, sql));
            sync(&mut writer);
        }

        let begin = [
            extended(&mut writer, b'B', &bind("begin")),
            extended(&mut writer, b'D', &describe_portal),
            extended(&mut writer, b'E', &execute),
        ];
        assert_eq!(
            begin,
            [Flow::Done; 3],
            "BEGIN reads nothing a barrier orders"
        );
        sync(&mut writer);
        assert_eq!(extended(&mut writer, b'B', &bind("upd")), Flow::Done);
        assert_eq!(
            extended(&mut writer, b'D', &describe_portal),
            Flow::Done,
            "describing the UPDATE's portal reads nothing a barrier orders"
        );
        assert_eq!(
            extended(&mut writer, b'E', &execute),
            Flow::Committing,
            "the block's first statement reads at a point its barrier confirms"
        );
        sync(&mut writer);
        extended(&mut writer, b'B', &bind("commit"));
        extended(&mut writer, b'E', &execute);
        sync(&mut writer);

        let seen = simple(&mut reader, "SELECT v FROM seen WHERE id = 1");
        assert_eq!(first_columns(&seen), vec![Some("11".to_owned())]);
    }

    /// W48A-1 Step 3 (`R48 §4.6`): `current_database()`, `pg_catalog.pg_database` (qualified and
    /// unqualified), dynamic `PgCatalog` updates, `SELECT *`, `psql` 16/19 `\l` queries, and
    /// extended protocol `Parse`/`Describe`/`Bind`/`Execute` all return exact PG 19 types and rows.
    #[test]
    fn w48a_1_current_database_and_pg_database_dynamic_catalog_and_psql_l() {
        use super::super::catalog::{DatabaseRow, DatabaseState, PG_DATABASE_COLUMNS, RangeMap};
        use super::super::databases::PgDatabase;
        use super::super::runtime::PgRuntime;
        use crate::reshard::{GroupId, NodeId};

        fn parse_row_desc(wire: &[u8]) -> Vec<(String, u32)> {
            let mut cols = Vec::new();
            let mut pos = 0usize;
            while pos + 5 <= wire.len() {
                let tag = wire[pos];
                let len = u32::from_be_bytes(wire[pos + 1..pos + 5].try_into().unwrap()) as usize;
                let body = &wire[pos + 5..pos + 1 + len];
                pos += 1 + len;
                if tag == b'T' {
                    let count = u16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
                    let mut p = 2usize;
                    for _ in 0..count {
                        let nul = body[p..].iter().position(|&b| b == 0).unwrap();
                        let name = String::from_utf8(body[p..p + nul].to_vec()).unwrap();
                        p += nul + 1;
                        // rel_oid (4) + attnum (2) + type_oid (4) + type_size (2) + typmod (4) + fmt (2)
                        let type_oid = u32::from_be_bytes(body[p + 6..p + 10].try_into().unwrap());
                        p += 18;
                        cols.push((name, type_oid));
                    }
                }
            }
            cols
        }

        fn parse_data_rows(wire: &[u8]) -> Vec<Vec<Option<String>>> {
            let mut rows = Vec::new();
            let mut pos = 0usize;
            while pos + 5 <= wire.len() {
                let tag = wire[pos];
                let len = u32::from_be_bytes(wire[pos + 1..pos + 5].try_into().unwrap()) as usize;
                let body = &wire[pos + 5..pos + 1 + len];
                pos += 1 + len;
                assert_ne!(
                    tag,
                    b'E',
                    "unexpected ErrorResponse: {}",
                    String::from_utf8_lossy(body)
                );
                if tag == b'D' {
                    let count = u16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
                    let mut p = 2usize;
                    let mut row = Vec::with_capacity(count);
                    for _ in 0..count {
                        let flen = i32::from_be_bytes(body[p..p + 4].try_into().unwrap());
                        p += 4;
                        if flen < 0 {
                            row.push(None);
                        } else {
                            let n = usize::try_from(flen).unwrap();
                            row.push(Some(String::from_utf8(body[p..p + n].to_vec()).unwrap()));
                            p += n;
                        }
                    }
                    rows.push(row);
                }
            }
            rows
        }

        let dir = tempfile::tempdir().unwrap();
        let budget = crate::memory::process();
        let rt = PgRuntime::open(&dir.path().join("postgres.db"), &budget, 4, false).unwrap();
        let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
        let role = SessionRole {
            name: "postgres",
            superuser: true,
        };
        let target = dbs.bind_login("postgres", "postgres").unwrap();
        let mut exec = dbs
            .control()
            .home()
            .db
            .session(role, "UTC", 1)
            .unwrap()
            .with_database(target, Arc::clone(&dbs));

        // 1. current_database() — bare, schema-qualified, aliased, exact `name` OID 19.
        let out = ran(&mut exec, "SELECT current_database()");
        assert_eq!(
            parse_row_desc(&out),
            vec![("current_database".to_owned(), 19)]
        );
        assert_eq!(
            parse_data_rows(&out),
            vec![vec![Some("postgres".to_owned())]]
        );

        let out = ran(&mut exec, "SELECT pg_catalog.current_database() AS db");
        assert_eq!(parse_row_desc(&out), vec![("db".to_owned(), 19)]);
        assert_eq!(
            parse_data_rows(&out),
            vec![vec![Some("postgres".to_owned())]]
        );

        // 2. pg_database — qualified, unqualified, and SELECT * (all 18 PG 19 columns).
        let out = ran(&mut exec, "SELECT oid, datname FROM pg_database");
        assert_eq!(
            parse_data_rows(&out),
            vec![vec![Some("5".to_owned()), Some("postgres".to_owned())]]
        );

        let out = ran(&mut exec, "SELECT * FROM pg_catalog.pg_database");
        let desc = parse_row_desc(&out);
        let col_names: Vec<&str> = desc.iter().map(|(n, _)| n.as_str()).collect();
        let expected_names: Vec<&str> = PG_DATABASE_COLUMNS.iter().map(|c| c.name).collect();
        assert_eq!(col_names, expected_names);
        assert_eq!(parse_data_rows(&out).len(), 1);

        // 3. Dynamic PgCatalog update: adding `app` (Ready) and `old` (Dropping) shows immediately.
        let mut next = (*dbs.catalog()).clone();
        next.epoch = 1;
        let app_row = Arc::new(DatabaseRow {
            oid: 16384,
            name: "app".to_owned(),
            owner: "alice".to_owned(),
            state: DatabaseState::Ready,
            home: GroupId(2),
            lead: NodeId(1),
            ranges: RangeMap::default(),
            local_holders: BTreeSet::new(),
        });
        next.databases
            .insert("app".to_owned(), Arc::clone(&app_row));
        next.databases.insert(
            "old".to_owned(),
            Arc::new(DatabaseRow {
                oid: 16385,
                name: "old".to_owned(),
                owner: "postgres".to_owned(),
                state: DatabaseState::Dropping {
                    op: 9,
                    force: false,
                },
                home: GroupId(3),
                lead: NodeId(1),
                ranges: RangeMap::default(),
                local_holders: BTreeSet::new(),
            }),
        );
        dbs.set_catalog(Arc::new(next));

        let out = ran(
            &mut exec,
            "SELECT oid, datname, datallowconn, datconnlimit FROM pg_catalog.pg_database ORDER BY oid",
        );
        assert_eq!(
            parse_data_rows(&out),
            vec![
                vec![
                    Some("5".to_owned()),
                    Some("postgres".to_owned()),
                    Some("t".to_owned()),
                    Some("-1".to_owned()),
                ],
                vec![
                    Some("16384".to_owned()),
                    Some("app".to_owned()),
                    Some("t".to_owned()),
                    Some("-1".to_owned()),
                ],
                vec![
                    Some("16385".to_owned()),
                    Some("old".to_owned()),
                    Some("f".to_owned()),
                    Some("-2".to_owned()),
                ],
            ]
        );

        // 4. Session bound to `app` reports `app` from `current_database()`.
        let app_rt = PgRuntime::open(&dir.path().join("app.db"), &budget, 4, false).unwrap();
        dbs.register_open(PgDatabase::new(app_row, app_rt));
        let app_target = dbs.bind_login("app", "alice").unwrap();
        let mut app_exec = app_target
            .home()
            .db
            .session(role, "UTC", 2)
            .unwrap()
            .with_database(app_target, Arc::clone(&dbs));
        let out = ran(
            &mut app_exec,
            "SELECT current_database(), oid FROM pg_database WHERE datname = current_database()",
        );
        assert_eq!(
            parse_data_rows(&out),
            vec![vec![Some("app".to_owned()), Some("16384".to_owned())]]
        );

        // 5. Exact psql 16.14 `\l` query (with daticulocale) AND psql 19 `\l` query (with datlocale).
        let psql16_l = "\
SELECT
  d.datname as \"Name\",
  pg_catalog.pg_get_userbyid(d.datdba) as \"Owner\",
  pg_catalog.pg_encoding_to_char(d.encoding) as \"Encoding\",
  CASE d.datlocprovider WHEN 'c' THEN 'libc' WHEN 'i' THEN 'icu' END AS \"Locale Provider\",
  d.datcollate as \"Collate\",
  d.datctype as \"Ctype\",
  d.daticulocale as \"ICU Locale\",
  d.daticurules as \"ICU Rules\",
  pg_catalog.array_to_string(d.datacl, E'\\n') AS \"Access privileges\"
FROM pg_catalog.pg_database d
ORDER BY 1";
        let rows16 = parse_data_rows(&ran(&mut exec, psql16_l));
        assert_eq!(rows16.len(), 3);
        assert_eq!(rows16[0][0].as_deref(), Some("app"));
        assert_eq!(rows16[0][1].as_deref(), Some("alice"));
        assert_eq!(rows16[0][2].as_deref(), Some("UTF8"));
        assert_eq!(rows16[0][3].as_deref(), Some("libc"));
        assert_eq!(rows16[2][0].as_deref(), Some("postgres"));
        assert_eq!(rows16[2][1].as_deref(), Some("postgres"));

        let psql19_l = psql16_l.replace(
            "d.daticulocale as \"ICU Locale\"",
            "d.datlocale as \"Locale\"",
        );
        let rows19 = parse_data_rows(&ran(&mut exec, &psql19_l));
        assert_eq!(rows19, rows16);

        // 6. Extended protocol Parse/Describe/Bind/Execute on `current_database()`.
        let mut ext_out = Vec::new();
        let parse_body = [b"".as_slice(), b"\0SELECT current_database()\0\0\0"].concat();
        let msg = super::super::extended::Message::read(b'P', &parse_body).unwrap();
        assert_eq!(exec.extended(msg, &mut ext_out).unwrap(), Flow::Done);
        let msg = super::super::extended::Message::read(b'D', b"S\0").unwrap();
        assert_eq!(exec.extended(msg, &mut ext_out).unwrap(), Flow::Done);
        let msg = super::super::extended::Message::read(b'B', b"\0\0\0\0\0\0\0\0").unwrap();
        assert_eq!(exec.extended(msg, &mut ext_out).unwrap(), Flow::Done);
        let msg = super::super::extended::Message::read(b'E', b"\0\0\0\0\0").unwrap();
        assert_eq!(exec.extended(msg, &mut ext_out).unwrap(), Flow::Done);
        assert_eq!(exec.sync(&mut ext_out).unwrap(), Flow::Done);
        assert_eq!(
            parse_row_desc(&ext_out),
            vec![("current_database".to_owned(), 19)]
        );
        assert_eq!(
            parse_data_rows(&ext_out),
            vec![vec![Some("postgres".to_owned())]]
        );
    }

    /// REV-MAIN-L149-L151 (`P1 #1`, `P1 #2`, `P2 #3`, `P4 #8`): zero pre-parse SQL mutation,
    /// native bare table/subquery aliases, CTE shadowing, reserved `__amphora_pg_database` CTE,
    /// alias-scoped `daticulocale`/`datacl` rewrites, PG 19 `STRICT` NULL / unknown-encoding
    /// catalog helpers, and exact `PG_DATABASE_COLUMNS` wire OIDs.
    #[test]
    fn w48a_2b_audit_catalog_rewriter_aliases_scoping_and_strict_helpers() {
        use super::super::catalog::PG_DATABASE_COLUMNS;
        use super::super::runtime::PgRuntime;

        fn parse_wire_rows(wire: &[u8]) -> Result<Vec<Vec<Option<String>>>, String> {
            let mut rows = Vec::new();
            let mut pos = 0usize;
            while pos + 5 <= wire.len() {
                let tag = wire[pos];
                let len = u32::from_be_bytes(wire[pos + 1..pos + 5].try_into().unwrap()) as usize;
                let body = &wire[pos + 5..pos + 1 + len];
                pos += 1 + len;
                if tag == b'E' {
                    return Err(String::from_utf8_lossy(body).into_owned());
                }
                if tag == b'D' {
                    let count = u16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
                    let mut p = 2usize;
                    let mut row = Vec::with_capacity(count);
                    for _ in 0..count {
                        let flen = i32::from_be_bytes(body[p..p + 4].try_into().unwrap());
                        p += 4;
                        if flen < 0 {
                            row.push(None);
                        } else {
                            let n = usize::try_from(flen).unwrap();
                            row.push(Some(String::from_utf8(body[p..p + n].to_vec()).unwrap()));
                            p += n;
                        }
                    }
                    rows.push(row);
                }
            }
            Ok(rows)
        }

        fn parse_wire_desc(wire: &[u8]) -> Vec<(String, u32)> {
            let mut cols = Vec::new();
            let mut pos = 0usize;
            while pos + 5 <= wire.len() {
                let tag = wire[pos];
                let len = u32::from_be_bytes(wire[pos + 1..pos + 5].try_into().unwrap()) as usize;
                let body = &wire[pos + 5..pos + 1 + len];
                pos += 1 + len;
                if tag == b'T' {
                    let count = u16::from_be_bytes(body[0..2].try_into().unwrap()) as usize;
                    let mut p = 2usize;
                    for _ in 0..count {
                        let nul = body[p..].iter().position(|&b| b == 0).unwrap();
                        let name = String::from_utf8(body[p..p + nul].to_vec()).unwrap();
                        p += nul + 1;
                        let type_oid = u32::from_be_bytes(body[p + 6..p + 10].try_into().unwrap());
                        p += 18;
                        cols.push((name, type_oid));
                    }
                }
            }
            cols
        }

        let dir = tempfile::tempdir().unwrap();
        let budget = crate::memory::process();
        let rt = PgRuntime::open(&dir.path().join("postgres.db"), &budget, 4, false).unwrap();
        let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
        let role = SessionRole {
            name: "postgres",
            superuser: true,
        };
        let target = dbs.bind_login("postgres", "postgres").unwrap();
        let mut exec = dbs
            .control()
            .home()
            .db
            .session(role, "UTC", 1)
            .unwrap()
            .with_database(target, Arc::clone(&dbs));

        // 1. No literal/comment corruption & native bare/quoted aliases (P1 #1).
        parse_wire_rows(&ran(
            &mut exec,
            "CREATE TABLE notes (id integer NOT NULL, body text); \
             ALTER TABLE notes ADD PRIMARY KEY (id); \
             INSERT INTO notes VALUES (1, $$ pg_database backup$$); \
             /* user's note */ INSERT INTO notes VALUES (2, ' pg_database status');",
        ))
        .unwrap();
        assert_eq!(
            parse_wire_rows(&ran(&mut exec, "SELECT id, body FROM notes ORDER BY id")).unwrap(),
            vec![
                vec![Some("1".to_owned()), Some(" pg_database backup".to_owned())],
                vec![Some("2".to_owned()), Some(" pg_database status".to_owned())],
            ]
        );
        assert_eq!(
            parse_wire_rows(&ran(&mut exec, "-- pg_database\nSELECT 1")).unwrap(),
            vec![vec![Some("1".to_owned())]]
        );
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "SELECT 1 AS pg_database FROM (SELECT 1) AS t"
            ))
            .unwrap(),
            vec![vec![Some("1".to_owned())]]
        );
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "SELECT d.datname FROM pg_catalog.\"pg_database\" d"
            ))
            .unwrap(),
            vec![vec![Some("postgres".to_owned())]]
        );
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "CREATE TABLE has_col (id integer NOT NULL, pg_database text); \
                 ALTER TABLE has_col ADD PRIMARY KEY (id); \
                 INSERT INTO has_col VALUES (1, 'ok'); \
                 SELECT pg_database FROM has_col WHERE pg_database IS NOT NULL;"
            ))
            .unwrap(),
            vec![vec![Some("ok".to_owned())]]
        );

        // 2. CTE shadowing, reserved `__amphora_pg_database` CTE, and scoped rewrites (P1 #2).
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "WITH pg_database AS (SELECT 'my_cte' AS datname) SELECT datname FROM pg_database"
            ))
            .unwrap(),
            vec![vec![Some("my_cte".to_owned())]]
        );
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "WITH pg_database AS (SELECT 'my_cte' AS datname) \
                 SELECT datname FROM pg_catalog.pg_database"
            ))
            .unwrap(),
            vec![vec![Some("postgres".to_owned())]]
        );
        let mut reserved_out = Vec::new();
        assert_eq!(
            exec.simple_query(
                "WITH __amphora_pg_database AS (SELECT 1 AS x) SELECT datname FROM pg_catalog.pg_database",
                &mut reserved_out,
            )
            .unwrap(),
            Flow::Done
        );
        let reserved_cte = parse_wire_rows(&reserved_out).unwrap_err();
        assert!(reserved_cte.contains("42939"), "{reserved_cte}");

        parse_wire_rows(&ran(
            &mut exec,
            "CREATE TABLE __pg_cat_database (id integer NOT NULL, datname text); \
             ALTER TABLE __pg_cat_database ADD PRIMARY KEY (id); \
             INSERT INTO __pg_cat_database VALUES (1, 'USER_TABLE_ROW');",
        ))
        .unwrap();
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "SELECT u.datname AS user_val, d.datname AS sys_val \
                 FROM __pg_cat_database AS u, pg_catalog.pg_database AS d"
            ))
            .unwrap(),
            vec![vec![
                Some("USER_TABLE_ROW".to_owned()),
                Some("postgres".to_owned())
            ]]
        );
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "WITH __pg_cat_database AS (SELECT 'user_cte' AS x) \
                 SELECT x, datname FROM __pg_cat_database, pg_catalog.pg_database"
            ))
            .unwrap(),
            vec![vec![
                Some("user_cte".to_owned()),
                Some("postgres".to_owned())
            ]]
        );

        parse_wire_rows(&ran(
            &mut exec,
            "CREATE TABLE t_loc (id integer NOT NULL, datlocale text, daticulocale text); \
             ALTER TABLE t_loc ADD PRIMARY KEY (id); \
             INSERT INTO t_loc VALUES (1, 'WRONG_COL', 'RIGHT_COL');",
        ))
        .unwrap();
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "SELECT 'pg_database' AS tag, daticulocale FROM t_loc"
            ))
            .unwrap(),
            vec![vec![
                Some("pg_database".to_owned()),
                Some("RIGHT_COL".to_owned())
            ]]
        );
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "SELECT daticulocale FROM t_loc; SELECT datname FROM pg_catalog.pg_database;"
            ))
            .unwrap(),
            vec![
                vec![Some("RIGHT_COL".to_owned())],
                vec![Some("postgres".to_owned())]
            ]
        );
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "SELECT d.daticulocale, t.daticulocale \
                 FROM pg_catalog.pg_database d, t_loc t"
            ))
            .unwrap(),
            vec![vec![None, Some("RIGHT_COL".to_owned())]]
        );

        // 3. PG 19 STRICT NULL & unknown-encoding helper semantics (P2 #3).
        for (sql, want) in [
            ("SELECT pg_encoding_to_char(NULL::integer) IS NULL", "t"),
            ("SELECT pg_encoding_to_char(NULL) IS NULL", "t"),
            ("SELECT pg_encoding_to_char(999) = ''", "t"),
            ("SELECT pg_encoding_to_char(6) = 'UTF8'", "t"),
            ("SELECT pg_encoding_to_char(0) = 'SQL_ASCII'", "t"),
            ("SELECT pg_get_userbyid(NULL::oid) IS NULL", "t"),
            ("SELECT pg_get_userbyid(NULL) IS NULL", "t"),
            ("SELECT pg_get_userbyid(10::oid) = 'postgres'", "t"),
            ("SELECT pg_get_userbyid(99999::oid) = 'unknown'", "t"),
        ] {
            assert_eq!(
                parse_wire_rows(&ran(&mut exec, sql)).unwrap(),
                vec![vec![Some(want.to_owned())]],
                "{sql}"
            );
        }

        // 4. PG_DATABASE_COLUMNS wire metadata matches live RowDescription 18/18 (P4 #8).
        let desc = parse_wire_desc(&ran(&mut exec, "SELECT * FROM pg_catalog.pg_database"));
        let expected: Vec<(String, u32)> = PG_DATABASE_COLUMNS
            .iter()
            .map(|c| (c.name.to_owned(), c.type_oid))
            .collect();
        assert_eq!(desc, expected);

        // 5. Creating & altering a user table named `pg_database` works without syntax breakage;
        // `public.pg_database` selects the user table while default search_path still resolves
        // unqualified `pg_database` to `pg_catalog.pg_database` unless `public` precedes it.
        parse_wire_rows(&ran(
            &mut exec,
            "CREATE TABLE pg_database (id integer NOT NULL, val text); \
             ALTER TABLE pg_database ADD PRIMARY KEY (id); \
             INSERT INTO pg_database VALUES (1, 'user_row');",
        ))
        .unwrap();
        assert_eq!(
            parse_wire_rows(&ran(&mut exec, "SELECT val FROM public.pg_database")).unwrap(),
            vec![vec![Some("user_row".to_owned())]]
        );
        assert_eq!(
            parse_wire_rows(&ran(&mut exec, "SELECT datname FROM pg_database")).unwrap(),
            vec![vec![Some("postgres".to_owned())]]
        );
    }

    #[test]
    fn w48a_4b_createdb_options_strict_boundary_three_part_prepared_and_single_eval() {
        use super::super::catalog::{DatabaseRow, DatabaseState, RangeMap};
        use super::super::databases::PgDatabases;
        use super::super::extended::Values;
        use super::super::runtime::PgRuntime;
        use super::super::session::Statements;
        use crate::reshard::{GroupId, NodeId};

        fn parse_wire_rows(buf: &[u8]) -> Result<Vec<Vec<Option<String>>>, String> {
            let mut rows = Vec::new();
            let mut off = 0usize;
            while off + 5 <= buf.len() {
                let tag = buf[off];
                let len =
                    u32::from_be_bytes([buf[off + 1], buf[off + 2], buf[off + 3], buf[off + 4]])
                        as usize;
                let body = &buf[off + 5..off + 1 + len];
                off += 1 + len;
                match tag {
                    b'E' => {
                        let code = body
                            .split(|&b| b == 0)
                            .find_map(|f| f.strip_prefix(b"C"))
                            .map(|c| String::from_utf8_lossy(c).into_owned())
                            .unwrap_or_default();
                        return Err(code);
                    }
                    b'D' => {
                        let ncols = u16::from_be_bytes([body[0], body[1]]) as usize;
                        let mut p = 2usize;
                        let mut row = Vec::with_capacity(ncols);
                        for _ in 0..ncols {
                            let flen = i32::from_be_bytes([
                                body[p],
                                body[p + 1],
                                body[p + 2],
                                body[p + 3],
                            ]);
                            p += 4;
                            if flen < 0 {
                                row.push(None);
                            } else {
                                let n = usize::try_from(flen).unwrap();
                                row.push(Some(String::from_utf8(body[p..p + n].to_vec()).unwrap()));
                                p += n;
                            }
                        }
                        rows.push(row);
                    }
                    _ => {}
                }
            }
            Ok(rows)
        }

        // 1. Strict CREATE DATABASE option validation at boundary (P2 #6).
        let catalog = PgCatalog::initial(NodeId(1));
        for (sql, want_state) in [
            (
                "CREATE DATABASE db_bad WITH ALLOW_CONNECTIONS = 'not_a_bool'",
                "22023",
            ),
            ("CREATE DATABASE db_bad WITH IS_TEMPLATE = 99999", "22023"),
            ("CREATE DATABASE db_bad WITH STRATEGY = 'bogus'", "22023"),
            (
                "CREATE DATABASE db_nc WITH ALLOW_CONNECTIONS = false",
                "0A000",
            ),
            ("CREATE DATABASE db_lim WITH CONNECTION LIMIT = 0", "0A000"),
            ("CREATE DATABASE db_tpl WITH IS_TEMPLATE = true", "0A000"),
            (
                "CREATE DATABASE db_asc WITH ENCODING = 'SQL_ASCII'",
                "0A000",
            ),
            ("CREATE DATABASE db_pg WITH TEMPLATE = postgres", "0A000"),
            (
                "CREATE DATABASE db_loc WITH LOCALE = 'en_US.UTF-8'",
                "0A000",
            ),
            (
                "CREATE DATABASE db_icu WITH LOCALE_PROVIDER = 'icu'",
                "0A000",
            ),
            ("CREATE DATABASE db_ir WITH ICU_LOCALE = 'en-US'", "0A000"),
        ] {
            let (tree, stmts) = amphora_pg_parser::gram::parse(sql.as_bytes()).unwrap();
            let raw_id = stmts[0];
            let Node::RawStmt { stmt: Some(s), .. } = tree.get(raw_id).unwrap() else {
                panic!("expected RawStmt");
            };
            let Node::CreatedbStmt { options, .. } = tree.get(*s).unwrap() else {
                panic!("expected CreatedbStmt");
            };
            let err = parse_createdb_options(&tree, options, "postgres", &catalog).expect_err(sql);
            assert_eq!(err.code.code(), want_state, "{sql}");
        }
        let ok_sql = "CREATE DATABASE db_ok WITH OWNER = alice ENCODING = 'UTF8' \
                      TEMPLATE = template0 TABLESPACE = pg_default CONNECTION LIMIT = -1 \
                      ALLOW_CONNECTIONS = true IS_TEMPLATE = false LC_COLLATE = 'C' \
                      LC_CTYPE = 'C' LOCALE_PROVIDER = 'libc' STRATEGY = 'wal_log'";
        let (ok_tree, ok_stmts) = amphora_pg_parser::gram::parse(ok_sql.as_bytes()).unwrap();
        let Node::RawStmt { stmt: Some(s), .. } = ok_tree.get(ok_stmts[0]).unwrap() else {
            panic!("expected RawStmt");
        };
        let Node::CreatedbStmt { options, .. } = ok_tree.get(*s).unwrap() else {
            panic!("expected CreatedbStmt");
        };
        assert_eq!(
            parse_createdb_options(&ok_tree, options, "postgres", &catalog).unwrap(),
            "alice"
        );

        // 2. Prepared `SELECT ... FROM pg_database` invalidates on live `PgCatalog::epoch` (P2 #5),
        //    3-part `pg_catalog.pg_database.<col>` succeeds (P2 #7), and helpers evaluate volatile
        //    arguments strictly once (P3 #12).
        let dir = tempfile::tempdir().unwrap();
        let budget = crate::memory::process();
        let rt = PgRuntime::open(&dir.path().join("postgres.db"), &budget, 4, false).unwrap();
        let dbs = PgDatabases::standalone(rt, Duration::from_secs(10));
        let role = SessionRole {
            name: "postgres",
            superuser: true,
        };
        let target = dbs.bind_login("postgres", "postgres").unwrap();
        let mut exec = dbs
            .control()
            .home()
            .db
            .session(role, "UTC", 1)
            .unwrap()
            .with_database(target, Arc::clone(&dbs));

        // 3-part qualified columns.
        assert_eq!(
            parse_wire_rows(&ran(
                &mut exec,
                "SELECT pg_catalog.pg_database.datname, pg_catalog.pg_database.daticulocale FROM pg_catalog.pg_database"
            ))
            .unwrap(),
            vec![vec![Some("postgres".to_owned()), None]]
        );

        // Prepared statement tracks live catalog epoch across CREATE and DROP.
        let empty_values = [0u8, 0, 0, 0, 0, 0];
        let mut out = Vec::new();
        exec.parse(
            "s_pgdb",
            "SELECT datname FROM pg_database ORDER BY datname",
            &[],
            &mut out,
        )
        .unwrap();
        exec.bind("", "s_pgdb", Values::from_bytes(&empty_values), &mut out)
            .unwrap();
        assert!(exec.execute("", 0, &mut out).is_ok());
        exec.sync(&mut out).unwrap();
        assert_eq!(
            parse_wire_rows(&out).unwrap(),
            vec![vec![Some("postgres".to_owned())]]
        );

        let mut next = (*dbs.catalog()).clone();
        next.epoch = next.epoch.saturating_add(1);
        next.databases.insert(
            "fresh_db".to_owned(),
            Arc::new(DatabaseRow {
                oid: 16384,
                name: "fresh_db".to_owned(),
                owner: "postgres".to_owned(),
                state: DatabaseState::Ready,
                home: GroupId(2),
                lead: NodeId(1),
                ranges: RangeMap::default(),
                local_holders: BTreeSet::new(),
            }),
        );
        dbs.set_catalog(Arc::new(next));

        out.clear();
        exec.bind("", "s_pgdb", Values::from_bytes(&empty_values), &mut out)
            .unwrap();
        assert!(exec.execute("", 0, &mut out).is_ok());
        exec.sync(&mut out).unwrap();
        assert_eq!(
            parse_wire_rows(&out).unwrap(),
            vec![
                vec![Some("fresh_db".to_owned())],
                vec![Some("postgres".to_owned())],
            ]
        );

        // Boundary & STRICT semantics of single-eval `pg_encoding_to_char` and `pg_get_userbyid`
        // across full `int4` (`-2147483648..=2147483647`) and `oid` (`0..=4294967295`) ranges.
        for (sql, want) in [
            ("SELECT pg_encoding_to_char(NULL::int4)", None),
            ("SELECT pg_encoding_to_char(-2147483648)", Some("")),
            ("SELECT pg_encoding_to_char(-1)", Some("")),
            ("SELECT pg_encoding_to_char(0)", Some("SQL_ASCII")),
            ("SELECT pg_encoding_to_char(6)", Some("UTF8")),
            ("SELECT pg_encoding_to_char(2147483647)", Some("")),
            ("SELECT pg_get_userbyid(NULL::oid)", None),
            ("SELECT pg_get_userbyid(0::oid)", Some("unknown")),
            ("SELECT pg_get_userbyid(10::oid)", Some("postgres")),
            ("SELECT pg_get_userbyid(4294967295::oid)", Some("unknown")),
        ] {
            assert_eq!(
                parse_wire_rows(&ran(&mut exec, sql)).unwrap(),
                vec![vec![want.map(str::to_owned)]],
                "{sql}"
            );
        }

        // Read-only transaction / session enforcement (`25006`) on CREATE/DROP DATABASE (P3 #14).
        exec.read_only = true;
        let mut ro_out = Vec::new();
        assert_eq!(
            exec.simple_query("CREATE DATABASE ro_db", &mut ro_out)
                .unwrap(),
            Flow::Done
        );
        assert_eq!(parse_wire_rows(&ro_out).unwrap_err(), "25006");
        exec.read_only = true;
        ro_out.clear();
        assert_eq!(
            exec.simple_query("DROP DATABASE ro_db", &mut ro_out)
                .unwrap(),
            Flow::Done
        );
        assert_eq!(parse_wire_rows(&ro_out).unwrap_err(), "25006");
        exec.read_only = false;
    }

    #[test]
    fn w48a_5b_createdb_builtin_locale_and_oid_return_0a000() {
        let catalog = PgCatalog::initial(crate::reshard::NodeId(1));
        for (sql, want_state) in [
            (
                "CREATE DATABASE d1 WITH BUILTIN_LOCALE = 'C.UTF-8'",
                "0A000",
            ),
            ("CREATE DATABASE d2 WITH OID = 20000", "0A000"),
            ("CREATE DATABASE d3 WITH OID = 3000000000", "0A000"),
            ("CREATE DATABASE d4 WITH OID = 0", "22023"),
            ("CREATE DATABASE d5 WITH OID = -1", "22023"),
            ("CREATE DATABASE d6 WITH OID = 'abc'", "22023"),
            ("CREATE DATABASE d7 WITH BUILTIN_LOCALE = 42", "22023"),
            ("CREATE DATABASE d8 WITH TOTALLY_UNKNOWN = 'x'", "42601"),
        ] {
            let (tree, stmts) = amphora_pg_parser::gram::parse(sql.as_bytes()).unwrap();
            let Node::RawStmt { stmt: Some(s), .. } = tree.get(stmts[0]).unwrap() else {
                panic!("expected RawStmt for {sql}");
            };
            let Node::CreatedbStmt { options, .. } = tree.get(*s).unwrap() else {
                panic!("expected CreatedbStmt for {sql}");
            };
            let err = parse_createdb_options(&tree, options, "postgres", &catalog).expect_err(sql);
            assert_eq!(err.code.code(), want_state, "{sql}");
        }
        for ok_sql in [
            "CREATE DATABASE d_ok1 WITH BUILTIN_LOCALE = DEFAULT",
            "CREATE DATABASE d_ok2 WITH OID = DEFAULT",
        ] {
            let (tree, stmts) = amphora_pg_parser::gram::parse(ok_sql.as_bytes()).unwrap();
            let Node::RawStmt { stmt: Some(s), .. } = tree.get(stmts[0]).unwrap() else {
                panic!("expected RawStmt for {ok_sql}");
            };
            let Node::CreatedbStmt { options, .. } = tree.get(*s).unwrap() else {
                panic!("expected CreatedbStmt for {ok_sql}");
            };
            assert_eq!(
                parse_createdb_options(&tree, options, "postgres", &catalog).unwrap(),
                "postgres",
                "{ok_sql}"
            );
        }
    }
}
