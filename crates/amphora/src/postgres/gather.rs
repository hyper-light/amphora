//! Unified distributed PostgreSQL read planner, merge engine, and bounded portal cursor
//! (`R48 §5.6`, `AC-T1.14.5`, `CLAUDE.md §1, §2, §3, §9, §11`).
//!
//! Pure sans-IO core: plans, rewrites, merges, joins, aggregates, orders, and paginates
//! multi-group `SELECT` queries without performing socket I/O or holding locks. All intermediate
//! buffers, hash tables, aggregate groups, and suspended Extended-protocol portal cursors are
//! charged to the caller's [`Budget`] (`Use::Sessions`), failing closed with `53200` on memory
//! exhaustion and `0A000` on unsupported multi-group shapes.

use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use amphora_pg_analysis::{Column, Relations, Value as PgValue};
use amphora_pg_catalog::data::type_oid;
use amphora_pg_parser::gram;
use amphora_pg_parser::tree::{AExprKind, BoolOp, FuncCall, Node, NodeId, SelectStmt, Tree, Val};

use crate::memory::{Budget, Charge, Use};
use crate::postgres::catalog::{KeyMap, KeyType, RangeMap, TableRanges};
use crate::postgres::databases::LiveRanges;
use crate::postgres::extended::Values;
use crate::postgres::ranges::{
    KeyValue, encode_key_pos, normalize_bpchar, normalize_float8, normalize_numeric,
};
use crate::postgres::remote::{
    RemoteStmt, WireColumnDesc, decode_wire_select_result, encode_wire_portal_chunk,
};
use crate::postgres::wire::{PgError, SqlState};
use crate::replication::COMMAND_BYTES;
use crate::reshard::GroupId;

/// `NUMERIC_MIN_DISPLAY_SCALE` (`REL_19_0 src/backend/utils/adt/numeric.c:66`): minimum fractional
/// scale PostgreSQL 19 uses when formatting integer `AVG(...)` division as `NUMERIC`.
const PG_NUMERIC_MIN_DISPLAY_SCALE: usize = 16;

/// `NUMERIC_MIN_SIG_DIGITS` (`REL_19_0 src/backend/utils/adt/numeric.c:67`).
const PG_NUMERIC_MIN_SIG_DIGITS: usize = 16;

/// Estimated heap overhead of one empty `Option<String>` cell inside a row vector.
const CELL_OVERHEAD_BYTES: usize = std::mem::size_of::<Option<String>>();

/// Estimated heap overhead of one `Vec<Option<String>>` row header.
const ROW_OVERHEAD_BYTES: usize = std::mem::size_of::<Vec<Option<String>>>();

/// Bounded node step limit derived strictly from `Tree::bytes()` (`CLAUDE.md §2, §11`).
fn tree_step_limit(tree: &Tree) -> usize {
    let node_size = std::mem::size_of::<Node>().max(1);
    tree.bytes()
        .checked_div(node_size)
        .unwrap_or(1)
        .saturating_mul(4)
        .max(16)
}

fn feature_not_supported(reason: impl Into<String>) -> PgError {
    PgError::error(SqlState::FEATURE_NOT_SUPPORTED, reason.into())
}

fn internal_err(msg: impl Into<String>) -> PgError {
    PgError::error(SqlState::INTERNAL_ERROR, msg.into())
}

fn oom_err(detail: impl Into<String>) -> PgError {
    PgError::error(SqlState::OUT_OF_MEMORY, detail.into())
}

fn charge_rows(budget: &Arc<Budget>, rows: &[Vec<Option<String>>]) -> Result<Charge, PgError> {
    let mut bytes: u64 = 0;
    for row in rows {
        bytes = bytes.saturating_add(row_mem_bytes(row));
    }
    budget
        .take(Use::Sessions, bytes.max(1))
        .map_err(|_| oom_err("distributed read exceeded session memory budget"))
}

fn row_mem_bytes(row: &[Option<String>]) -> u64 {
    let mut total =
        ROW_OVERHEAD_BYTES.saturating_add(row.len().saturating_mul(CELL_OVERHEAD_BYTES));
    for s in row.iter().flatten() {
        total = total.saturating_add(s.len());
    }
    u64::try_from(total).unwrap_or(u64::MAX)
}

type CellRow = Vec<Option<String>>;
type RawGroupMap = BTreeMap<Vec<u8>, (CellRow, Vec<RawAggState>)>;
type SortedRowPair = (CellRow, CellRow);

fn charge_add(budget: &Arc<Budget>, existing: &mut Vec<Charge>, bytes: u64) -> Result<(), PgError> {
    if bytes == 0 {
        return Ok(());
    }
    let c = budget
        .take(Use::Sessions, bytes)
        .map_err(|_| oom_err("distributed read exceeded session memory budget"))?;
    existing.push(c);
    Ok(())
}

/// Checks iteratively whether a `SelectStmt` uses `AVG(...)` or `OFFSET` (constructs that require
/// `gather.rs` planning/rewriting on split databases because `pg-analysis` does not yet lower them
/// directly onto the single-shard engine).
#[must_use]
pub fn needs_gather_rewrite(tree: &Tree, stmt_node: NodeId) -> bool {
    let Ok(Node::SelectStmt(select)) = tree.get(stmt_node) else {
        return false;
    };
    if select.limit_offset.is_some() {
        return true;
    }
    let limit = tree_step_limit(tree);
    let mut stack = Vec::new();
    stack.extend(select.target_list.iter().copied());
    if let Some(h) = select.having_clause {
        stack.push(h);
    }
    stack.extend(select.sort_clause.iter().copied());
    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            return false;
        }
        let Ok(node) = tree.get(id) else {
            continue;
        };
        if let Node::FuncCall(fc) = node
            && func_call_name(tree, fc).is_some_and(|n| n.eq_ignore_ascii_case("avg"))
        {
            return true;
        }
        push_node_children(node, &mut stack);
    }
    false
}

/// Convenience helper over raw SQL text for Extended `Parse` routing on split databases.
#[must_use]
pub fn needs_gather_rewrite_sql(sql: &str) -> bool {
    let Ok((tree, stmts)) = gram::parse(sql.as_bytes()) else {
        return false;
    };
    let Some(&raw_id) = stmts.first() else {
        return false;
    };
    let Ok(Node::RawStmt {
        stmt: Some(stmt_node),
        ..
    }) = tree.get(raw_id)
    else {
        return false;
    };
    needs_gather_rewrite(&tree, *stmt_node)
}

/// Validates upfront that `stmt_node` is a gather-supported `SelectStmt`, failing closed with
/// PostgreSQL SQLSTATE `0A000` (`FEATURE_NOT_SUPPORTED`) on any unsupported multi-group shape
/// (window functions, `FOR UPDATE`/locking, set operations, CTEs, subqueries, `DISTINCT ON`,
/// `GROUP BY DISTINCT`, `FILTER`/`WITHIN GROUP` aggregates).
pub fn validate_gather_supported(tree: &Tree, stmt_node: NodeId) -> Result<&SelectStmt, PgError> {
    let Node::SelectStmt(select) = tree
        .get(stmt_node)
        .map_err(|_| internal_err("missing SelectStmt node"))?
    else {
        return Err(feature_not_supported(
            "non-SELECT statement cannot run through distributed gather",
        ));
    };
    if !select.locking_clause.is_empty() {
        return Err(feature_not_supported(
            "SELECT ... FOR UPDATE/SHARE across multiple range groups is not supported",
        ));
    }
    if !select.window_clause.is_empty() {
        return Err(feature_not_supported(
            "window functions across multiple range groups are not supported",
        ));
    }
    if select.larg.is_some() || select.rarg.is_some() || select.op != 0 {
        return Err(feature_not_supported(
            "set operations (UNION/INTERSECT/EXCEPT) across multiple range groups are not supported",
        ));
    }
    if select.with_clause.is_some() {
        return Err(feature_not_supported(
            "WITH / CTE queries across multiple range groups are not supported",
        ));
    }
    if select.into_clause.is_some() {
        return Err(feature_not_supported(
            "SELECT INTO across multiple range groups is not supported",
        ));
    }
    if select.group_distinct {
        return Err(feature_not_supported(
            "GROUP BY DISTINCT across multiple range groups is not supported",
        ));
    }
    if !select.values_lists.is_empty() {
        return Err(feature_not_supported(
            "VALUES query across multiple range groups is not supported",
        ));
    }
    match select.distinct_clause.as_slice() {
        [] => {}
        [only] => match tree.get(*only) {
            Ok(Node::List(items)) if items.is_empty() => {}
            _ => {
                return Err(feature_not_supported(
                    "SELECT DISTINCT ON across multiple range groups is not supported",
                ));
            }
        },
        _ => {
            return Err(feature_not_supported(
                "SELECT DISTINCT ON across multiple range groups is not supported",
            ));
        }
    }

    // Iterative walk over all child AST nodes to reject window FuncCalls, SubLinks,
    // RangeSubselect, RangeFunction, and unsupported aggregate modifiers (`CLAUDE.md §11`).
    let limit = tree_step_limit(tree);
    let mut stack = Vec::new();
    stack.extend(select.target_list.iter().copied());
    stack.extend(select.from_clause.iter().copied());
    if let Some(w) = select.where_clause {
        stack.push(w);
    }
    stack.extend(select.group_clause.iter().copied());
    if let Some(h) = select.having_clause {
        stack.push(h);
    }
    stack.extend(select.sort_clause.iter().copied());
    if let Some(l) = select.limit_count {
        stack.push(l);
    }
    if let Some(o) = select.limit_offset {
        stack.push(o);
    }

    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            return Err(feature_not_supported(
                "query expression tree exceeds distributed gather bound",
            ));
        }
        let node = tree
            .get(id)
            .map_err(|_| internal_err("missing parse tree node"))?;
        match node {
            Node::SubLink { .. } | Node::RangeSubselect { .. } => {
                return Err(feature_not_supported(
                    "subqueries spanning multiple range groups are not supported",
                ));
            }
            Node::RangeFunction { .. } => {
                return Err(feature_not_supported(
                    "set-returning functions in FROM across multiple range groups are not supported",
                ));
            }
            Node::WindowDef { .. } => {
                return Err(feature_not_supported(
                    "window functions across multiple range groups are not supported",
                ));
            }
            Node::FuncCall(fc) => {
                if fc.over.is_some() {
                    return Err(feature_not_supported(
                        "window functions across multiple range groups are not supported",
                    ));
                }
                if fc.agg_filter.is_some() || !fc.agg_order.is_empty() || fc.agg_within_group {
                    return Err(feature_not_supported(
                        "ordered-set or FILTER aggregates across multiple range groups are not supported",
                    ));
                }
            }
            Node::JoinExpr {
                jointype,
                is_natural,
                using_clause,
                ..
            } if *is_natural || !using_clause.is_empty() || !matches!(*jointype, 0 | 1) => {
                return Err(feature_not_supported(
                    "only INNER JOIN and LEFT JOIN with ON clauses are supported across range groups",
                ));
            }
            _ => {}
        }
        push_node_children(node, &mut stack);
    }

    Ok(select)
}

fn push_node_children(node: &Node, stack: &mut Vec<NodeId>) {
    match node {
        Node::ResTarget {
            val, indirection, ..
        } => {
            if let Some(v) = val {
                stack.push(*v);
            }
            stack.extend(indirection.iter().copied());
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
        | Node::RowExpr { args, .. } => {
            stack.extend(args.iter().copied());
        }
        Node::AArrayExpr { elements, .. } => {
            stack.extend(elements.iter().copied());
        }
        Node::NullTest { arg, .. } | Node::BooleanTest { arg, .. } | Node::TypeCast { arg, .. } => {
            if let Some(a) = arg {
                stack.push(*a);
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
        Node::FuncCall(fc) => {
            stack.extend(fc.args.iter().copied());
            stack.extend(fc.agg_order.iter().copied());
            if let Some(f) = fc.agg_filter {
                stack.push(f);
            }
            if let Some(o) = fc.over {
                stack.push(o);
            }
        }
        Node::SortBy { node: Some(n), .. } => {
            stack.push(*n);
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
        Node::List(items) => {
            for item in items.iter().flatten() {
                stack.push(*item);
            }
        }
        _ => {}
    }
}

fn func_call_name<'a>(tree: &'a Tree, fc: &FuncCall) -> Option<&'a str> {
    let last = *fc.funcname.last()?;
    match tree.get(last).ok()? {
        Node::String(s) => Some(s.as_str()),
        _ => None,
    }
}

fn is_supported_agg_name(name: &str) -> bool {
    name.eq_ignore_ascii_case("count")
        || name.eq_ignore_ascii_case("sum")
        || name.eq_ignore_ascii_case("min")
        || name.eq_ignore_ascii_case("max")
        || name.eq_ignore_ascii_case("avg")
}

/// Supported aggregate function kind in distributed gather (`no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatherAggOp {
    CountStar,
    Count,
    Sum,
    Min,
    Max,
    Avg,
}

/// One extracted aggregate call inside a distributed `SELECT` (`SELECT` list, `HAVING`, or
/// `ORDER BY`).
#[derive(Debug, Clone)]
pub struct AggSpec {
    pub op: GatherAggOp,
    pub distinct: bool,
    pub arg_node: Option<NodeId>,
    pub arg_sql: Option<String>,
    pub arg_type_oid: u32,
    pub result_type_oid: u32,
    /// Canonical AST signature used to deduplicate identical aggregates across `SELECT`/`HAVING`/
    /// `ORDER BY`.
    pub canonical_key: String,
}

/// Resolved table reference in a `FROM` / `JOIN` clause.
#[derive(Debug, Clone)]
pub struct ResolvedTable {
    pub oid: u32,
    pub schema_name: String,
    pub rel_name: String,
    /// Effective SQL qualifier (`alias` if given, else `rel_name`).
    pub alias: String,
    pub columns: Vec<Column>,
    /// Primary key 1-based `attnum`s in PK order.
    pub pk_attnums: Vec<usize>,
    pub key_map: KeyMap,
}

impl ResolvedTable {
    fn find_col(&self, name: &str) -> Option<(usize, &Column)> {
        self.columns
            .iter()
            .enumerate()
            .find(|(_, c)| c.name.eq_ignore_ascii_case(name))
    }

    fn quoted_from_sql(&self) -> String {
        let base = if self.schema_name.is_empty() || self.schema_name == "public" {
            quote_ident(&self.rel_name)
        } else {
            format!(
                "{}.{}",
                quote_ident(&self.schema_name),
                quote_ident(&self.rel_name)
            )
        };
        if self.alias == self.rel_name {
            base
        } else {
            format!("{base} AS {}", quote_ident(&self.alias))
        }
    }
}

/// Join kind supported by distributed gather (`no-implicit-states`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum GatherJoinKind {
    Inner,
    Left,
}

/// One join edge in a multi-table `FROM` clause.
#[derive(Debug, Clone)]
pub struct JoinEdgeSpec {
    pub kind: GatherJoinKind,
    pub right_table_idx: usize,
    /// Equi-join `(left_table_idx, left_col_idx, right_col_idx, compare_type_oid)` pairs extracted
    /// from `ON`.
    pub equi_keys: Vec<(usize, usize, usize, u32)>,
    /// Residual non-equi `ON` predicate nodes evaluated iteratively at the coordinator.
    pub residual_on: Vec<NodeId>,
}

/// One sort specification for deterministic PG ordering (`ORDER BY`).
#[derive(Debug, Clone)]
pub struct SortKeySpec {
    /// Column index inside the pre-projection row or evaluated sort expression.
    pub source: SortSource,
    pub type_oid: u32,
    pub descending: bool,
    pub nulls_first: bool,
}

#[derive(Debug, Clone)]
pub enum SortSource {
    /// Index into the row's columns (visible or appended hidden sort column).
    Column(usize),
    /// Evaluated iteratively over the final group/joined row (for `ORDER BY` over aggregates).
    Expr(NodeId),
}

/// Strategy for merging shard replies in a single-table or colocated-join fan-out.
#[derive(Debug, Clone)]
pub enum MergePlan {
    /// Row-level union with optional global `DISTINCT`, deterministic `ORDER BY`, `OFFSET`, and
    /// `LIMIT`.
    Rows {
        distinct: bool,
        visible_cols: usize,
        col_type_oids: Vec<u32>,
        sort_keys: Vec<SortKeySpec>,
        limit: Option<usize>,
        offset: usize,
    },
    /// Algebraic partial/final aggregate merge (`COUNT`/`SUM`/`MIN`/`MAX`/`AVG` via `(SUM, COUNT)`
    /// pairs), ungrouped or `GROUP BY` + `HAVING` + `ORDER BY` + `LIMIT` + `OFFSET`.
    PartialAggregates {
        is_grouped: bool,
        group_key_count: usize,
        group_type_oids: Vec<u32>,
        partial_slots: Vec<PartialAggSlot>,
        agg_specs: Vec<AggSpec>,
        tree: Tree,
        output_nodes: Vec<NodeId>,
        having_node: Option<NodeId>,
        sort_keys: Vec<SortKeySpec>,
        limit: Option<usize>,
        offset: usize,
        params: Vec<Option<PgValue>>,
        param_oids: Vec<u32>,
        group_col_bindings: Vec<GroupBinding>,
    },
    /// Raw-value / distinct-value gather aggregate merge (`COUNT(DISTINCT ...)`, mixed `DISTINCT`
    /// + non-`DISTINCT`, `int8` `SUM`/`AVG`), ungrouped or `GROUP BY` + `HAVING` + `ORDER BY` +
    ///   `LIMIT` + `OFFSET`.
    RawAggregates {
        is_grouped: bool,
        group_key_count: usize,
        group_type_oids: Vec<u32>,
        /// For each `AggSpec`, the shard row column index holding its evaluated argument (`None`
        /// for `COUNT(*)`).
        agg_arg_col: Vec<Option<usize>>,
        agg_specs: Vec<AggSpec>,
        tree: Tree,
        output_nodes: Vec<NodeId>,
        having_node: Option<NodeId>,
        sort_keys: Vec<SortKeySpec>,
        limit: Option<usize>,
        offset: usize,
        params: Vec<Option<PgValue>>,
        param_oids: Vec<u32>,
        group_col_bindings: Vec<GroupBinding>,
    },
}

/// Maps a group-by column reference (`table_idx`/`col_name` or canonical rendered SQL) to its
/// 0-based index in the group key tuple.
#[derive(Debug, Clone)]
pub struct GroupBinding {
    pub col_name: String,
    pub table_alias: Option<String>,
    pub canonical_sql: String,
    pub group_idx: usize,
    pub type_oid: u32,
}

/// Mapping from a logical `AggSpec` to its shard output column index(es).
#[derive(Debug, Clone)]
pub enum PartialAggSlot {
    Single {
        agg_idx: usize,
        shard_col: usize,
    },
    /// `AVG(expr)` rewritten to `(SUM(expr), COUNT(expr))` on every shard (`AC-T1.14.5`).
    AvgPair {
        agg_idx: usize,
        sum_col: usize,
        count_col: usize,
    },
}

/// Single-wave parallel shard fan-out plan (single table, `KeyMap::Local`, or colocated join).
#[derive(Debug, Clone)]
pub struct ShardFanoutPlan {
    pub groups: Vec<GroupId>,
    pub shard_stmt: RemoteStmt,
    pub output_columns: Vec<WireColumnDesc>,
    pub merge: MergePlan,
    pub is_colocated_join: bool,
    /// Uniform F1 schema version stamped onto every shard request in this fan-out
    /// (`None` when `schema_version == 0`; `AC-T1.14.5`).
    pub expected_schema_version: Option<u64>,
}

/// One table fetch inside a [`CoordinatorJoinPlan`].
#[derive(Debug, Clone)]
pub struct JoinTableFetch {
    pub table: ResolvedTable,
    pub groups: Vec<GroupId>,
    pub pushed_where_sql: Option<String>,
    /// Structural flag tracking whether any pushed predicate actually references a `$n` bind
    /// parameter (avoids false positives on string literals like `'$100'`, `B11`).
    pub pushed_where_has_params: bool,
    /// Columns projected from this table (all table columns in `attnum` order for exact column
    /// resolution in `ON`/`WHERE`/`SELECT`/`GROUP BY`/`ORDER BY`).
    pub col_names: Vec<String>,
    pub col_type_oids: Vec<u32>,
    /// Table range descriptor if this table is split across multiple groups (enables batched PK
    /// lookup pruning when joining on the table's full PK!).
    pub split_ranges: Option<TableRanges>,
}

/// Multi-table distributed join executed at the gather coordinator (`INNER JOIN` / `LEFT JOIN`).
#[derive(Debug, Clone)]
pub struct CoordinatorJoinPlan {
    pub tables: Vec<JoinTableFetch>,
    pub edges: Vec<JoinEdgeSpec>,
    pub post_where: Vec<NodeId>,
    pub distinct: bool,
    pub has_aggregates: bool,
    pub group_nodes: Vec<NodeId>,
    pub group_type_oids: Vec<u32>,
    pub agg_specs: Vec<AggSpec>,
    pub output_nodes: Vec<NodeId>,
    pub output_columns: Vec<WireColumnDesc>,
    pub having_node: Option<NodeId>,
    pub sort_keys: Vec<SortKeySpec>,
    pub limit: Option<usize>,
    pub offset: usize,
    pub tree: Tree,
    pub params: Vec<Option<PgValue>>,
    pub param_oids: Vec<u32>,
    pub raw_bind_bytes: Option<Vec<u8>>,
    pub requested_types: Vec<u32>,
    /// Uniform F1 schema version stamped onto every shard fetch in this join (`AC-T1.14.5`).
    pub expected_schema_version: Option<u64>,
    /// Optional Doppel local escrow deltas `(table_oid, pk_key, col_name_lower) -> delta` folded
    /// onto fetched base rows BEFORE `post_where`, joins, aggregates, and `ORDER BY` (`AC-T1.14.7`).
    pub escrow_deltas: BTreeMap<(u32, String, String), i128>,
}

/// One shard-level fetch request emitted by [`execute_coordinator_join`].
#[derive(Debug, Clone)]
pub struct JoinShardFetch {
    pub groups: Vec<GroupId>,
    pub stmt: RemoteStmt,
}

/// Top-level plan returned by [`plan_gather_select`] (`no-implicit-states`).
#[derive(Debug, Clone)]
pub enum GatherPlan {
    ShardFanout(Box<ShardFanoutPlan>),
    CoordinatorJoin(Box<CoordinatorJoinPlan>),
}

impl GatherPlan {
    #[must_use]
    pub fn output_columns(&self) -> &[WireColumnDesc] {
        match self {
            Self::ShardFanout(p) => &p.output_columns,
            Self::CoordinatorJoin(p) => &p.output_columns,
        }
    }

    /// Uniform F1 schema version expected across every shard in this plan (`None` when `0`).
    #[must_use]
    pub const fn expected_schema_version(&self) -> Option<u64> {
        match self {
            Self::ShardFanout(p) => p.expected_schema_version,
            Self::CoordinatorJoin(p) => p.expected_schema_version,
        }
    }
}

/// Bundled input parameters for [`plan_gather_select`] (avoids long argument lists).
pub struct GatherPlanRequest<'a> {
    pub tree: &'a Tree,
    pub stmt_node: NodeId,
    pub catalog: &'a dyn Relations,
    pub live: &'a LiveRanges,
    pub home: GroupId,
    pub routed_groups: Option<&'a [GroupId]>,
    pub params: &'a [Option<PgValue>],
    pub param_oids: &'a [u32],
    pub requested_types: &'a [u32],
    pub raw_bind_bytes: Option<&'a [u8]>,
}

/// Materialized merged output of a distributed read, charged to the session [`Budget`].
pub struct GatheredResult {
    pub columns: Vec<WireColumnDesc>,
    pub rows: Vec<Vec<Option<String>>>,
    pub charge: Charge,
}

/// Bounded Extended-protocol portal cursor for streaming `Execute(portal, max_rows = k)` chunks
/// with `PortalSuspended` (`b's'`) and clean drop-time budget release (`AC-T1.14.5`, `CLAUDE.md §2`).
pub struct GatherPortalCursor {
    pub columns: Vec<WireColumnDesc>,
    rows: Vec<Vec<Option<String>>>,
    next_idx: usize,
    _charge: Charge,
}

impl GatherPortalCursor {
    #[must_use]
    pub fn from_result(result: GatheredResult) -> Self {
        Self {
            columns: result.columns,
            rows: result.rows,
            next_idx: 0,
            _charge: result.charge,
        }
    }

    /// Emits up to `max_rows` (or all remaining rows when `max_rows <= 0`) onto `out`, returning
    /// `Ok(true)` on EOF (`CommandComplete`) and `Ok(false)` when suspended (`PortalSuspended`).
    pub fn emit_chunk(&mut self, max_rows: i32, out: &mut Vec<u8>) -> Result<bool, PgError> {
        let remaining = self.rows.get(self.next_idx..).unwrap_or_default();
        let take = match usize::try_from(max_rows).ok().filter(|n| *n > 0) {
            Some(limit) => remaining.len().min(limit),
            None => remaining.len(),
        };
        let slice = remaining.get(..take).unwrap_or_default();
        let finished = encode_wire_portal_chunk(slice, max_rows, out)?;
        self.next_idx = self.next_idx.saturating_add(take);
        Ok(finished)
    }
}

/// Computes the `RowDescription` column metadata for a gather-rewritten query (used by Extended
/// `Describe(Statement/Portal)` when `AVG` or `OFFSET` bypasses `pg-analysis`).
pub fn describe_gather_select(req: GatherPlanRequest<'_>) -> Result<Vec<WireColumnDesc>, PgError> {
    let plan = plan_gather_select(req)?;
    Ok(plan.output_columns().to_vec())
}

/// Plans a distributed `SELECT` into either a single-wave [`GatherPlan::ShardFanout`] (covering
/// single-table queries, `KeyMap::Local` scans, secondary-index scatter-gather, `IN`/`ANY` pruning,
/// partial/final aggregates including `AVG` & `COUNT(DISTINCT)`, `GROUP BY`/`HAVING`, `ORDER BY`/
/// `LIMIT`/`OFFSET`, AND colocated equi-joins!) or a [`GatherPlan::CoordinatorJoin`] (`INNER JOIN`
/// / `LEFT JOIN` with batched PK lookup or broadcast hash join).
/// Extracts all base table OIDs referenced in a `SelectStmt` iteratively (`CLAUDE.md §11`).
/// Used on the escrow-active path (`escrow_active_count > 0`) to detect whether a `SELECT` touches
/// any escrowed table without allocating on non-escrow DBs.
#[must_use]
pub fn select_referenced_table_oids(
    tree: &Tree,
    stmt_node: NodeId,
    catalog: &dyn Relations,
) -> Vec<u32> {
    let Some(public_ns) = catalog.namespace("public") else {
        return Vec::new();
    };
    let limit = tree_step_limit(tree);
    let mut stack = vec![stmt_node];
    let mut oids = BTreeSet::new();
    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            break;
        }
        let Ok(node) = tree.get(id) else {
            continue;
        };
        match node {
            Node::RangeVar {
                schemaname,
                relname,
                ..
            } => {
                let is_public = schemaname
                    .as_deref()
                    .is_none_or(|s| s.eq_ignore_ascii_case("public"));
                if is_public && let Some(oid) = catalog.relation(public_ns, relname) {
                    oids.insert(oid);
                }
            }
            Node::SelectStmt(select) => push_select_children(select, &mut stack),
            Node::RangeSubselect { subquery, .. } => stack.extend(*subquery),
            Node::SubLink {
                testexpr,
                subselect,
                ..
            } => {
                stack.extend(*testexpr);
                stack.extend(*subselect);
            }
            Node::WithClause { ctes, .. } => stack.extend(ctes.iter().copied()),
            Node::CommonTableExpr { ctequery, .. } => stack.extend(*ctequery),
            other => push_node_children(other, &mut stack),
        }
    }
    oids.into_iter().collect()
}

/// Extracts `(table_oid, canonical_pk_text)` when `stmt_node` is a single-table `SELECT`
/// constrained by a top-level conjunction `pk_col = literal/$n` on its single-column primary key
/// (`AC-T1.14.7`). Returns `None` for joins, set ops, CTEs, multi-column PKs, or scans.
#[must_use]
pub fn select_point_pk_filter(
    tree: &Tree,
    stmt_node: NodeId,
    catalog: &dyn Relations,
    params: &[Option<PgValue>],
) -> Option<(u32, String)> {
    let Ok(Node::SelectStmt(select)) = tree.get(stmt_node) else {
        return None;
    };
    if select.from_clause.len() != 1
        || select.larg.is_some()
        || select.rarg.is_some()
        || select.with_clause.is_some()
    {
        return None;
    }
    let where_node = select.where_clause?;
    let (tables, edges) = extract_from_tables_and_joins(tree, &select.from_clause, catalog).ok()?;
    if tables.len() != 1 || !edges.is_empty() {
        return None;
    }
    let table = tables.first()?;
    let &[pk_attnum] = table.pk_attnums.as_slice() else {
        return None;
    };
    let pk_col = table.columns.get(pk_attnum.checked_sub(1)?)?;
    for conj in split_and_conjuncts(tree, where_node) {
        let Ok(Node::AExprOp {
            name,
            lexpr: Some(l),
            rexpr: Some(r),
            ..
        }) = tree.get(conj)
        else {
            continue;
        };
        if !op_name_eq(tree, name, "=") {
            continue;
        }
        let kv_opt = if is_table_pk_col(tree, *l, table, &pk_col.name) {
            extract_ast_key_value(tree, *r, pk_col.type_oid, params)
        } else if is_table_pk_col(tree, *r, table, &pk_col.name) {
            extract_ast_key_value(tree, *l, pk_col.type_oid, params)
        } else {
            None
        };
        if let Some(kv) = kv_opt {
            let pk_text = match kv {
                KeyValue::Int2(v) => v.to_string(),
                KeyValue::Int4(v) => v.to_string(),
                KeyValue::Int8(v) => v.to_string(),
                KeyValue::Oid(v) => v.to_string(),
                KeyValue::Text(s) | KeyValue::Varchar(s) | KeyValue::Bpchar(s) => s,
                _ => continue,
            };
            return Some((table.oid, pk_text));
        }
    }
    None
}

/// Every clause of a `SELECT` that can name a relation: its `FROM` list, its expressions'
/// sublinks, its CTEs and both arms of a set operation.
fn push_select_children(select: &SelectStmt, stack: &mut Vec<NodeId>) {
    stack.extend(select.distinct_clause.iter().copied());
    stack.extend(select.target_list.iter().copied());
    stack.extend(select.from_clause.iter().copied());
    stack.extend(select.where_clause);
    stack.extend(select.group_clause.iter().copied());
    stack.extend(select.having_clause);
    stack.extend(select.values_lists.iter().copied());
    stack.extend(select.sort_clause.iter().copied());
    stack.extend(select.limit_offset);
    stack.extend(select.limit_count);
    stack.extend(select.with_clause);
    stack.extend(select.larg);
    stack.extend(select.rarg);
}

pub fn plan_gather_select(req: GatherPlanRequest<'_>) -> Result<GatherPlan, PgError> {
    plan_gather_select_with_escrow(req, BTreeMap::new(), &BTreeSet::new())
}

/// Plans a distributed `SELECT` with live Doppel local escrow delta folding (`AC-T1.14.7`):
/// keeps predicates referencing any column in `escrowed_columns` `(table_oid, col_name_lower)` in
/// `post_where` so they evaluate AFTER folding `(base_value + sum_g(delta_sum_g) + own_delta)`,
/// while still pushing non-escrowed PK predicates (such as `WHERE bid = 1`) down to the owner!
pub fn plan_escrow_gather_select(
    req: GatherPlanRequest<'_>,
    escrow_deltas: BTreeMap<(u32, String, String), i128>,
    escrowed_columns: &BTreeSet<(u32, String)>,
) -> Result<GatherPlan, PgError> {
    plan_gather_select_with_escrow(req, escrow_deltas, escrowed_columns)
}

fn plan_gather_select_with_escrow(
    req: GatherPlanRequest<'_>,
    escrow_deltas: BTreeMap<(u32, String, String), i128>,
    escrowed_columns: &BTreeSet<(u32, String)>,
) -> Result<GatherPlan, PgError> {
    let select = validate_gather_supported(req.tree, req.stmt_node)?;
    if select.from_clause.is_empty() {
        return Err(feature_not_supported(
            "FROM-less SELECT does not require distributed gather",
        ));
    }

    // 1. Parse FROM / JOIN tree into resolved tables and join edges.
    let (tables, edges) =
        extract_from_tables_and_joins(req.tree, &select.from_clause, req.catalog)?;
    if tables.is_empty() {
        return Err(feature_not_supported(
            "SELECT without base tables cannot run distributed gather",
        ));
    }

    // 2. Parse LIMIT / OFFSET values (literal or bound `$n`).
    let limit = eval_limit_or_offset(req.tree, select.limit_count, req.params, "LIMIT", "2201W")?;
    let offset =
        eval_limit_or_offset(req.tree, select.limit_offset, req.params, "OFFSET", "2201X")?
            .unwrap_or(0);
    let distinct = !select.distinct_clause.is_empty();

    // 3. Expand `*` / `t.*` targets and resolve output columns + aggregates.
    let expanded_targets = expand_select_targets(req.tree, &select.target_list, &tables)?;
    if expanded_targets.is_empty() {
        return Err(feature_not_supported("empty SELECT target list"));
    }

    let expected_schema_version = if req.live.ranges.schema_version > 0 {
        Some(req.live.ranges.schema_version)
    } else {
        None
    };

    let touches_escrow = !escrowed_columns.is_empty()
        && tables
            .iter()
            .any(|t| escrowed_columns.iter().any(|(oid, _)| *oid == t.oid));
    if touches_escrow {
        let join_plan = build_coordinator_join_plan(BuildCoordJoinArgs {
            tree: req.tree,
            select,
            tables,
            edges,
            expanded_targets,
            distinct,
            limit,
            offset,
            live: req.live,
            home: req.home,
            params: req.params,
            param_oids: req.param_oids,
            requested_types: req.requested_types,
            raw_bind_bytes: req.raw_bind_bytes,
            expected_schema_version,
            escrow_deltas,
            escrowed_columns,
        })?;
        return Ok(GatherPlan::CoordinatorJoin(Box::new(join_plan)));
    }

    // Check multi-table join: colocated vs coordinator join!
    if tables.len() > 1 {
        if let Some(colocated_groups) = detect_colocated_join(
            &tables,
            &edges,
            select.where_clause,
            req.tree,
            req.live,
            req.params,
        ) {
            let from_sql = render_from_clause(req.tree, &select.from_clause)?;
            let plan = build_shard_fanout_plan(BuildFanoutArgs {
                tree: req.tree,
                select,
                tables: &tables,
                from_sql,
                groups: colocated_groups,
                expanded_targets,
                distinct,
                limit,
                offset,
                params: req.params,
                param_oids: req.param_oids,
                requested_types: req.requested_types,
                raw_bind_bytes: req.raw_bind_bytes,
                is_colocated_join: true,
                expected_schema_version,
            })?;
            return Ok(GatherPlan::ShardFanout(Box::new(plan)));
        }

        let join_plan = build_coordinator_join_plan(BuildCoordJoinArgs {
            tree: req.tree,
            select,
            tables,
            edges,
            expanded_targets,
            distinct,
            limit,
            offset,
            live: req.live,
            home: req.home,
            params: req.params,
            param_oids: req.param_oids,
            requested_types: req.requested_types,
            raw_bind_bytes: req.raw_bind_bytes,
            expected_schema_version,
            escrow_deltas: BTreeMap::new(),
            escrowed_columns,
        })?;
        return Ok(GatherPlan::CoordinatorJoin(Box::new(join_plan)));
    }

    // Single-table distributed read: determine exact pruned groups!
    let table = tables
        .first()
        .ok_or_else(|| internal_err("missing single table"))?;
    let groups = resolve_single_table_groups(
        table,
        select.where_clause,
        req.tree,
        req.live,
        req.home,
        req.routed_groups,
        req.params,
    );
    let from_sql = table.quoted_from_sql();
    let plan = build_shard_fanout_plan(BuildFanoutArgs {
        tree: req.tree,
        select,
        tables: &tables,
        from_sql,
        groups,
        expanded_targets,
        distinct,
        limit,
        offset,
        params: req.params,
        param_oids: req.param_oids,
        requested_types: req.requested_types,
        raw_bind_bytes: req.raw_bind_bytes,
        is_colocated_join: false,
        expected_schema_version,
    })?;
    Ok(GatherPlan::ShardFanout(Box::new(plan)))
}

struct ExpandedTarget {
    alias: String,
    node: NodeId,
    /// When expanded from `*`, stores the direct `(table_idx, col_idx)` so we don't need a new
    /// synthetic AST node.
    star_col: Option<(usize, usize)>,
}

struct BuildFanoutArgs<'a> {
    tree: &'a Tree,
    select: &'a SelectStmt,
    tables: &'a [ResolvedTable],
    from_sql: String,
    groups: Vec<GroupId>,
    expanded_targets: Vec<ExpandedTarget>,
    distinct: bool,
    limit: Option<usize>,
    offset: usize,
    params: &'a [Option<PgValue>],
    param_oids: &'a [u32],
    requested_types: &'a [u32],
    raw_bind_bytes: Option<&'a [u8]>,
    is_colocated_join: bool,
    expected_schema_version: Option<u64>,
}

fn build_shard_fanout_plan(args: BuildFanoutArgs<'_>) -> Result<ShardFanoutPlan, PgError> {
    let BuildFanoutArgs {
        tree,
        select,
        tables,
        from_sql,
        groups,
        expanded_targets,
        distinct,
        limit,
        offset,
        params,
        param_oids,
        requested_types,
        raw_bind_bytes,
        is_colocated_join,
        expected_schema_version,
    } = args;

    // Collect all aggregate calls across SELECT targets, HAVING, and ORDER BY.
    let mut agg_specs: Vec<AggSpec> = Vec::new();
    for t in &expanded_targets {
        if t.star_col.is_none() {
            collect_aggs(tree, t.node, tables, param_oids, &mut agg_specs)?;
        }
    }
    if let Some(having) = select.having_clause {
        collect_aggs(tree, having, tables, param_oids, &mut agg_specs)?;
    }
    for &sort_id in &select.sort_clause {
        if let Ok(Node::SortBy {
            node: Some(expr), ..
        }) = tree.get(sort_id)
        {
            collect_aggs(tree, *expr, tables, param_oids, &mut agg_specs)?;
        }
    }

    let is_grouped = !select.group_clause.is_empty();
    let has_aggregates = !agg_specs.is_empty() || is_grouped || select.having_clause.is_some();

    let where_sql = match select.where_clause {
        Some(w) => Some(render_expr(tree, w)?),
        None => None,
    };

    // Output column descriptors.
    let mut output_columns = Vec::with_capacity(expanded_targets.len());
    for t in &expanded_targets {
        let (table_oid, attnum, type_oid, type_mod) = if let Some((ti, ci)) = t.star_col {
            let tbl = tables
                .get(ti)
                .ok_or_else(|| internal_err("missing star table"))?;
            let col = tbl
                .columns
                .get(ci)
                .ok_or_else(|| internal_err("missing star column"))?;
            (
                tbl.oid,
                i16::try_from(ci.saturating_add(1)).unwrap_or(0),
                col.type_oid,
                col.typmod,
            )
        } else {
            let (oid, tmod) = infer_expr_type(tree, t.node, tables, param_oids)?;
            let (toid, att) = resolve_direct_column_origin(tree, t.node, tables).unwrap_or((0, 0));
            (toid, att, oid, tmod)
        };
        output_columns.push(make_wire_col(
            t.alias.clone(),
            table_oid,
            attnum,
            type_oid,
            type_mod,
        ));
    }

    if !has_aggregates {
        // Row-level gather plan (`SELECT [DISTINCT] ... FROM ... [WHERE ...] [ORDER BY ...] [LIMIT ...] [OFFSET ...]`).
        let mut shard_select_items = Vec::with_capacity(expanded_targets.len());
        let mut col_type_oids = Vec::with_capacity(output_columns.len());
        for (idx, t) in expanded_targets.iter().enumerate() {
            let sql_item = if let Some((ti, ci)) = t.star_col {
                let tbl = tables
                    .get(ti)
                    .ok_or_else(|| internal_err("missing star table"))?;
                let col = tbl
                    .columns
                    .get(ci)
                    .ok_or_else(|| internal_err("missing star column"))?;
                if tables.len() > 1 {
                    format!("{}.{}", quote_ident(&tbl.alias), quote_ident(&col.name))
                } else {
                    quote_ident(&col.name)
                }
            } else {
                render_expr(tree, t.node)?
            };
            shard_select_items.push(sql_item);
            col_type_oids.push(
                output_columns
                    .get(idx)
                    .map_or(type_oid::TEXT, |c| c.type_oid),
            );
        }

        let visible_cols = shard_select_items.len();
        let mut sort_keys = Vec::with_capacity(select.sort_clause.len());
        let mut shard_order_items = Vec::with_capacity(select.sort_clause.len());
        for &sort_id in &select.sort_clause {
            let Node::SortBy {
                node: Some(expr),
                sortby_dir,
                sortby_nulls,
                use_op,
                ..
            } = tree
                .get(sort_id)
                .map_err(|_| internal_err("missing SortBy node"))?
            else {
                return Err(feature_not_supported("unsupported ORDER BY clause"));
            };
            if !use_op.is_empty() {
                return Err(feature_not_supported(
                    "ORDER BY USING is not supported across range groups",
                ));
            }
            let descending = *sortby_dir == 2;
            let nulls_first = match *sortby_nulls {
                1 => true,
                2 => false,
                _ => descending,
            };
            let (col_idx, col_oid) = resolve_row_sort_target(
                ResolveSortTargetArgs {
                    tree,
                    expr: *expr,
                    tables,
                    targets: &expanded_targets,
                    output_columns: &output_columns,
                    param_oids,
                    distinct,
                },
                &mut shard_select_items,
                &mut col_type_oids,
            )?;
            let dir = if descending { "DESC" } else { "ASC" };
            shard_order_items.push(format!("{} {dir}", col_idx.saturating_add(1)));
            sort_keys.push(SortKeySpec {
                source: SortSource::Column(col_idx),
                type_oid: col_oid,
                descending,
                nulls_first,
            });
        }

        let mut shard_sql = String::from("SELECT ");
        if distinct {
            shard_sql.push_str("DISTINCT ");
        }
        shard_sql.push_str(&shard_select_items.join(", "));
        shard_sql.push_str(" FROM ");
        shard_sql.push_str(&from_sql);
        if let Some(ref w) = where_sql {
            shard_sql.push_str(" WHERE ");
            shard_sql.push_str(w);
        }
        if !shard_order_items.is_empty() {
            shard_sql.push_str(" ORDER BY ");
            shard_sql.push_str(&shard_order_items.join(", "));
        }
        // Push bounded LIMIT (limit + offset) down to shards ONLY when NOT DISTINCT and every
        // sort key uses PG's default NULL ordering (`ASC -> NULLS LAST`, `DESC -> NULLS FIRST`).
        let all_default_nulls = sort_keys.iter().all(|sk| sk.nulls_first == sk.descending);
        if !distinct
            && all_default_nulls
            && let Some(lim) = limit
            && let Some(pushed_lim) = lim.checked_add(offset)
        {
            shard_sql.push_str(&format!(" LIMIT {pushed_lim}"));
        }

        let shard_stmt = build_shard_remote_stmt(shard_sql, requested_types, raw_bind_bytes)?;
        return Ok(ShardFanoutPlan {
            groups,
            shard_stmt,
            output_columns,
            merge: MergePlan::Rows {
                distinct,
                visible_cols,
                col_type_oids,
                sort_keys,
                limit,
                offset,
            },
            is_colocated_join,
            expected_schema_version,
        });
    }

    // Aggregate / GROUP BY / HAVING query!
    // Resolve GROUP BY expressions (handling positional `GROUP BY 1` and aliases).
    let mut group_expr_sqls: Vec<String> = Vec::with_capacity(select.group_clause.len());
    let mut group_type_oids: Vec<u32> = Vec::with_capacity(select.group_clause.len());
    let mut group_col_bindings: Vec<GroupBinding> = Vec::with_capacity(select.group_clause.len());
    for (g_idx, &g_node) in select.group_clause.iter().enumerate() {
        let resolved_node = resolve_positional_or_alias_node(tree, g_node, &expanded_targets)?;
        let g_sql = render_expr(tree, resolved_node)?;
        let (g_oid, _) = infer_expr_type(tree, resolved_node, tables, param_oids)?;
        let (tbl_alias, col_name) =
            extract_col_ref_names(tree, resolved_node).unwrap_or((None, g_sql.clone()));
        group_expr_sqls.push(g_sql.clone());
        group_type_oids.push(g_oid);
        group_col_bindings.push(GroupBinding {
            col_name,
            table_alias: tbl_alias,
            canonical_sql: g_sql,
            group_idx: g_idx,
            type_oid: g_oid,
        });
    }

    // Resolve output expression nodes (resolving star_col isn't expected in GROUP BY unless grouped,
    // handle cleanly via original target_list NodeIds).
    let mut output_nodes = Vec::with_capacity(expanded_targets.len());
    for t in &expanded_targets {
        output_nodes.push(t.node);
    }

    // Resolve ORDER BY over aggregated output.
    let mut sort_keys = Vec::with_capacity(select.sort_clause.len());
    for &sort_id in &select.sort_clause {
        let Node::SortBy {
            node: Some(expr),
            sortby_dir,
            sortby_nulls,
            use_op,
            ..
        } = tree
            .get(sort_id)
            .map_err(|_| internal_err("missing SortBy node"))?
        else {
            return Err(feature_not_supported("unsupported ORDER BY clause"));
        };
        if !use_op.is_empty() {
            return Err(feature_not_supported(
                "ORDER BY USING is not supported across range groups",
            ));
        }
        let descending = *sortby_dir == 2;
        let nulls_first = match *sortby_nulls {
            1 => true,
            2 => false,
            _ => descending,
        };
        if let Some(pos_idx) = extract_positional_sort_index(tree, *expr, output_columns.len())? {
            let oid = output_columns
                .get(pos_idx)
                .map_or(type_oid::TEXT, |c| c.type_oid);
            sort_keys.push(SortKeySpec {
                source: SortSource::Column(pos_idx),
                type_oid: oid,
                descending,
                nulls_first,
            });
        } else if let Some(alias_idx) = match_output_alias(tree, *expr, &expanded_targets) {
            let oid = output_columns
                .get(alias_idx)
                .map_or(type_oid::TEXT, |c| c.type_oid);
            sort_keys.push(SortKeySpec {
                source: SortSource::Column(alias_idx),
                type_oid: oid,
                descending,
                nulls_first,
            });
        } else {
            let (oid, _) = infer_expr_type(tree, *expr, tables, param_oids)?;
            sort_keys.push(SortKeySpec {
                source: SortSource::Expr(*expr),
                type_oid: oid,
                descending,
                nulls_first,
            });
        }
    }

    // Decide fast partial-aggregate pushdown vs raw/distinct gather-aggregate!
    // Partial pushdown works whenever:
    // - No aggregate has `DISTINCT`, AND
    // - Every `SUM` / `AVG` input is `int2` or `int4` (which `pg-analysis` supports natively in
    //   `SUM(expr)` on every shard!), AND
    // - Every `MIN` / `MAX` input is supported by `pg-analysis` (`int4`/`int8`/`text`/`oid`/
    //   `timestamp`/`timestamptz`).
    let can_push_partial = !distinct
        && agg_specs.iter().all(|a| {
            if a.distinct {
                return false;
            }
            match a.op {
                GatherAggOp::CountStar | GatherAggOp::Count => true,
                GatherAggOp::Sum | GatherAggOp::Avg => {
                    matches!(a.arg_type_oid, type_oid::INT2 | type_oid::INT4)
                }
                GatherAggOp::Min | GatherAggOp::Max => matches!(
                    a.arg_type_oid,
                    type_oid::INT4
                        | type_oid::INT8
                        | type_oid::TEXT
                        | type_oid::OID
                        | type_oid::TIMESTAMP
                        | type_oid::TIMESTAMPTZ
                ),
            }
        });

    if can_push_partial {
        let mut shard_cols: Vec<String> = group_expr_sqls.clone();
        let mut partial_slots = Vec::with_capacity(agg_specs.len());
        for (agg_idx, spec) in agg_specs.iter().enumerate() {
            match spec.op {
                GatherAggOp::CountStar => {
                    let col = shard_cols.len();
                    shard_cols.push("COUNT(*)".to_owned());
                    partial_slots.push(PartialAggSlot::Single {
                        agg_idx,
                        shard_col: col,
                    });
                }
                GatherAggOp::Count => {
                    let arg = spec
                        .arg_sql
                        .as_deref()
                        .ok_or_else(|| internal_err("COUNT missing arg"))?;
                    let col = shard_cols.len();
                    shard_cols.push(format!("COUNT({arg})"));
                    partial_slots.push(PartialAggSlot::Single {
                        agg_idx,
                        shard_col: col,
                    });
                }
                GatherAggOp::Sum => {
                    let arg = spec
                        .arg_sql
                        .as_deref()
                        .ok_or_else(|| internal_err("SUM missing arg"))?;
                    let col = shard_cols.len();
                    shard_cols.push(format!("SUM({arg})"));
                    partial_slots.push(PartialAggSlot::Single {
                        agg_idx,
                        shard_col: col,
                    });
                }
                GatherAggOp::Min => {
                    let arg = spec
                        .arg_sql
                        .as_deref()
                        .ok_or_else(|| internal_err("MIN missing arg"))?;
                    let col = shard_cols.len();
                    shard_cols.push(format!("MIN({arg})"));
                    partial_slots.push(PartialAggSlot::Single {
                        agg_idx,
                        shard_col: col,
                    });
                }
                GatherAggOp::Max => {
                    let arg = spec
                        .arg_sql
                        .as_deref()
                        .ok_or_else(|| internal_err("MAX missing arg"))?;
                    let col = shard_cols.len();
                    shard_cols.push(format!("MAX({arg})"));
                    partial_slots.push(PartialAggSlot::Single {
                        agg_idx,
                        shard_col: col,
                    });
                }
                GatherAggOp::Avg => {
                    // Rewrite `AVG(expr)` into `(SUM(expr), COUNT(expr))` on every shard so the
                    // coordinator computes exact `total_sum / total_count` (NEVER averaging
                    // per-shard averages!).
                    let arg = spec
                        .arg_sql
                        .as_deref()
                        .ok_or_else(|| internal_err("AVG missing arg"))?;
                    let sum_col = shard_cols.len();
                    shard_cols.push(format!("SUM({arg})"));
                    let count_col = shard_cols.len();
                    shard_cols.push(format!("COUNT({arg})"));
                    partial_slots.push(PartialAggSlot::AvgPair {
                        agg_idx,
                        sum_col,
                        count_col,
                    });
                }
            }
        }
        if shard_cols.is_empty() {
            // e.g. `SELECT 1 FROM t HAVING true`
            shard_cols.push("COUNT(*)".to_owned());
        }
        let mut shard_sql = format!("SELECT {} FROM {from_sql}", shard_cols.join(", "));
        if let Some(ref w) = where_sql {
            shard_sql.push_str(" WHERE ");
            shard_sql.push_str(w);
        }
        if !group_expr_sqls.is_empty() {
            let group_nums: Vec<String> =
                (1..=group_expr_sqls.len()).map(|i| i.to_string()).collect();
            shard_sql.push_str(" GROUP BY ");
            shard_sql.push_str(&group_nums.join(", "));
        }
        let shard_stmt = build_shard_remote_stmt(shard_sql, requested_types, raw_bind_bytes)?;
        return Ok(ShardFanoutPlan {
            groups,
            shard_stmt,
            output_columns,
            merge: MergePlan::PartialAggregates {
                is_grouped,
                group_key_count: group_expr_sqls.len(),
                group_type_oids,
                partial_slots,
                agg_specs,
                tree: tree.clone(),
                output_nodes,
                having_node: select.having_clause,
                sort_keys,
                limit,
                offset,
                params: params.to_vec(),
                param_oids: param_oids.to_vec(),
                group_col_bindings,
            },
            is_colocated_join,
            expected_schema_version,
        });
    }

    // Raw / DISTINCT aggregate pushdown!
    // Optimization: if ALL aggregates are `DISTINCT` on the exact same single expression (e.g.
    // `SELECT COUNT(DISTINCT abalance) FROM t` or `SELECT bid, COUNT(DISTINCT abalance) ... GROUP BY bid`),
    // push `SELECT DISTINCT <group_keys...>, <arg>` to each shard so local shard duplicates are
    // collapsed before hitting the wire!
    let single_distinct_expr: Option<&str> =
        if !agg_specs.is_empty() && agg_specs.iter().all(|a| a.distinct && a.arg_sql.is_some()) {
            let first = agg_specs.first().and_then(|a| a.arg_sql.as_deref());
            if first.is_some() && agg_specs.iter().all(|a| a.arg_sql.as_deref() == first) {
                first
            } else {
                None
            }
        } else {
            None
        };

    let mut shard_cols = group_expr_sqls.clone();
    let mut agg_arg_col: Vec<Option<usize>> = Vec::with_capacity(agg_specs.len());
    let use_shard_distinct = single_distinct_expr.is_some();

    if let Some(arg_sql) = single_distinct_expr {
        let col_idx = shard_cols.len();
        shard_cols.push(arg_sql.to_owned());
        for _ in &agg_specs {
            agg_arg_col.push(Some(col_idx));
        }
    } else {
        let mut arg_sql_to_col: BTreeMap<String, usize> = BTreeMap::new();
        for spec in &agg_specs {
            match spec.arg_sql.as_ref() {
                None => agg_arg_col.push(None),
                Some(arg_sql) => {
                    if let Some(&existing) = arg_sql_to_col.get(arg_sql) {
                        agg_arg_col.push(Some(existing));
                    } else {
                        let col_idx = shard_cols.len();
                        shard_cols.push(arg_sql.clone());
                        arg_sql_to_col.insert(arg_sql.clone(), col_idx);
                        agg_arg_col.push(Some(col_idx));
                    }
                }
            }
        }
    }
    if shard_cols.is_empty() {
        shard_cols.push("1".to_owned());
    }

    let mut shard_sql = String::from("SELECT ");
    if use_shard_distinct {
        shard_sql.push_str("DISTINCT ");
    }
    shard_sql.push_str(&shard_cols.join(", "));
    shard_sql.push_str(" FROM ");
    shard_sql.push_str(&from_sql);
    if let Some(ref w) = where_sql {
        shard_sql.push_str(" WHERE ");
        shard_sql.push_str(w);
    }

    let shard_stmt = build_shard_remote_stmt(shard_sql, requested_types, raw_bind_bytes)?;
    Ok(ShardFanoutPlan {
        groups,
        shard_stmt,
        output_columns,
        merge: MergePlan::RawAggregates {
            is_grouped,
            group_key_count: group_expr_sqls.len(),
            group_type_oids,
            agg_arg_col,
            agg_specs,
            tree: tree.clone(),
            output_nodes,
            having_node: select.having_clause,
            sort_keys,
            limit,
            offset,
            params: params.to_vec(),
            param_oids: param_oids.to_vec(),
            group_col_bindings,
        },
        is_colocated_join,
        expected_schema_version,
    })
}

struct BuildCoordJoinArgs<'a> {
    tree: &'a Tree,
    select: &'a SelectStmt,
    tables: Vec<ResolvedTable>,
    edges: Vec<JoinEdgeSpec>,
    expanded_targets: Vec<ExpandedTarget>,
    distinct: bool,
    limit: Option<usize>,
    offset: usize,
    live: &'a LiveRanges,
    home: GroupId,
    params: &'a [Option<PgValue>],
    param_oids: &'a [u32],
    requested_types: &'a [u32],
    raw_bind_bytes: Option<&'a [u8]>,
    expected_schema_version: Option<u64>,
    escrow_deltas: BTreeMap<(u32, String, String), i128>,
    escrowed_columns: &'a BTreeSet<(u32, String)>,
}

fn conjunct_references_escrowed_column(
    tree: &Tree,
    conj: NodeId,
    tbl: &ResolvedTable,
    escrowed_columns: &BTreeSet<(u32, String)>,
) -> bool {
    if escrowed_columns.is_empty() {
        return false;
    }
    let limit = tree_step_limit(tree);
    let mut stack = vec![conj];
    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            return true;
        }
        let Ok(node) = tree.get(id) else {
            continue;
        };
        if let Node::ColumnRef { fields, .. } = node {
            let col_opt = match fields.as_slice() {
                [only] => match tree.get(*only) {
                    Ok(Node::String(s)) => Some(s.as_str()),
                    _ => None,
                },
                [_, col] => match tree.get(*col) {
                    Ok(Node::String(s)) => Some(s.as_str()),
                    _ => None,
                },
                _ => None,
            };
            if let Some(col_name) = col_opt
                && escrowed_columns.contains(&(tbl.oid, col_name.to_ascii_lowercase()))
            {
                return true;
            }
        }
        push_node_children(node, &mut stack);
    }
    false
}

fn expr_contains_param_ref(tree: &Tree, root: NodeId) -> bool {
    let limit = tree_step_limit(tree);
    let mut stack = vec![root];
    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            return true;
        }
        let Ok(node) = tree.get(id) else {
            continue;
        };
        if matches!(node, Node::ParamRef { .. }) {
            return true;
        }
        push_node_children(node, &mut stack);
    }
    false
}

fn build_coordinator_join_plan(
    args: BuildCoordJoinArgs<'_>,
) -> Result<CoordinatorJoinPlan, PgError> {
    let BuildCoordJoinArgs {
        tree,
        select,
        tables,
        edges,
        expanded_targets,
        distinct,
        limit,
        offset,
        live,
        home,
        params,
        param_oids,
        requested_types,
        raw_bind_bytes,
        expected_schema_version,
        escrow_deltas,
        escrowed_columns,
    } = args;

    // Split top-level WHERE conjunctions into single-table pushdowns (safe on table 0 always,
    // and on INNER-joined right tables, excluding predicates referencing escrowed columns!) vs
    // post-fold predicates!
    let mut nullable_tables = BTreeSet::new();
    for edge in &edges {
        if edge.kind == GatherJoinKind::Left {
            nullable_tables.insert(edge.right_table_idx);
        }
    }
    let mut per_table_preds: Vec<Vec<NodeId>> = vec![Vec::new(); tables.len()];
    let mut post_where: Vec<NodeId> = Vec::new();
    if let Some(w) = select.where_clause {
        for conj in split_and_conjuncts(tree, w) {
            let referenced = collect_referenced_tables(tree, conj, &tables)?;
            if referenced.len() == 1
                && let Some(&t_idx) = referenced.iter().next()
                && !nullable_tables.contains(&t_idx)
                && let Some(tbl) = tables.get(t_idx)
                && !conjunct_references_escrowed_column(tree, conj, tbl, escrowed_columns)
            {
                if let Some(slot) = per_table_preds.get_mut(t_idx) {
                    slot.push(conj);
                }
            } else {
                post_where.push(conj);
            }
        }
    }

    let mut table_fetches = Vec::with_capacity(tables.len());
    for (idx, tbl) in tables.iter().enumerate() {
        let preds = per_table_preds.get(idx).map_or(&[][..], Vec::as_slice);
        let pushed_where_has_params = preds.iter().any(|&p| expr_contains_param_ref(tree, p));
        let pushed_where_sql = if preds.is_empty() {
            None
        } else {
            let mut parts = Vec::with_capacity(preds.len());
            for &p in preds {
                parts.push(render_expr_for_single_table(tree, p, tbl)?);
            }
            Some(parts.join(" AND "))
        };
        let groups = resolve_join_table_groups(tbl, preds, tree, live, home, params);
        let split_ranges = live.ranges.tables.get(&tbl.oid).cloned();
        let col_names = tbl.columns.iter().map(|c| c.name.clone()).collect();
        let col_type_oids = tbl.columns.iter().map(|c| c.type_oid).collect();
        table_fetches.push(JoinTableFetch {
            table: tbl.clone(),
            groups,
            pushed_where_sql,
            pushed_where_has_params,
            col_names,
            col_type_oids,
            split_ranges,
        });
    }

    let mut agg_specs = Vec::new();
    for t in &expanded_targets {
        if t.star_col.is_none() {
            collect_aggs(tree, t.node, &tables, param_oids, &mut agg_specs)?;
        }
    }
    if let Some(having) = select.having_clause {
        collect_aggs(tree, having, &tables, param_oids, &mut agg_specs)?;
    }
    for &sort_id in &select.sort_clause {
        if let Ok(Node::SortBy {
            node: Some(expr), ..
        }) = tree.get(sort_id)
        {
            collect_aggs(tree, *expr, &tables, param_oids, &mut agg_specs)?;
        }
    }

    let has_aggregates =
        !agg_specs.is_empty() || !select.group_clause.is_empty() || select.having_clause.is_some();

    let mut output_columns = Vec::with_capacity(expanded_targets.len());
    let mut output_nodes = Vec::with_capacity(expanded_targets.len());
    let mut owned_tree = tree.clone();
    for t in &expanded_targets {
        let (table_oid, attnum, type_oid, type_mod, expr_node) = if let Some((ti, ci)) = t.star_col
        {
            let tbl = tables
                .get(ti)
                .ok_or_else(|| internal_err("missing star table"))?;
            let col = tbl
                .columns
                .get(ci)
                .ok_or_else(|| internal_err("missing star column"))?;
            let s_tbl = owned_tree
                .push(Node::String(tbl.alias.clone()))
                .map_err(|_| internal_err("tree overflow"))?;
            let s_col = owned_tree
                .push(Node::String(col.name.clone()))
                .map_err(|_| internal_err("tree overflow"))?;
            let cref = owned_tree
                .push(Node::ColumnRef {
                    fields: vec![s_tbl, s_col],
                    location: 0,
                })
                .map_err(|_| internal_err("tree overflow"))?;
            (
                tbl.oid,
                i16::try_from(ci.saturating_add(1)).unwrap_or(0),
                col.type_oid,
                col.typmod,
                cref,
            )
        } else {
            let (oid, tmod) = infer_expr_type(tree, t.node, &tables, param_oids)?;
            let (toid, att) = resolve_direct_column_origin(tree, t.node, &tables).unwrap_or((0, 0));
            (toid, att, oid, tmod, t.node)
        };
        output_nodes.push(expr_node);
        output_columns.push(make_wire_col(
            t.alias.clone(),
            table_oid,
            attnum,
            type_oid,
            type_mod,
        ));
    }

    let mut group_nodes = Vec::with_capacity(select.group_clause.len());
    let mut group_type_oids = Vec::with_capacity(select.group_clause.len());
    for &g_node in &select.group_clause {
        let resolved = resolve_positional_or_alias_node(tree, g_node, &expanded_targets)?;
        let (g_oid, _) = infer_expr_type(tree, resolved, &tables, param_oids)?;
        group_nodes.push(resolved);
        group_type_oids.push(g_oid);
    }

    let mut sort_keys = Vec::with_capacity(select.sort_clause.len());
    for &sort_id in &select.sort_clause {
        let Node::SortBy {
            node: Some(expr),
            sortby_dir,
            sortby_nulls,
            use_op,
            ..
        } = tree
            .get(sort_id)
            .map_err(|_| internal_err("missing SortBy node"))?
        else {
            return Err(feature_not_supported("unsupported ORDER BY clause"));
        };
        if !use_op.is_empty() {
            return Err(feature_not_supported("ORDER BY USING is not supported"));
        }
        let descending = *sortby_dir == 2;
        let nulls_first = match *sortby_nulls {
            1 => true,
            2 => false,
            _ => descending,
        };
        if let Some(pos_idx) = extract_positional_sort_index(tree, *expr, output_columns.len())? {
            let oid = output_columns
                .get(pos_idx)
                .map_or(type_oid::TEXT, |c| c.type_oid);
            sort_keys.push(SortKeySpec {
                source: SortSource::Column(pos_idx),
                type_oid: oid,
                descending,
                nulls_first,
            });
        } else if let Some(alias_idx) = match_output_alias(tree, *expr, &expanded_targets) {
            let oid = output_columns
                .get(alias_idx)
                .map_or(type_oid::TEXT, |c| c.type_oid);
            sort_keys.push(SortKeySpec {
                source: SortSource::Column(alias_idx),
                type_oid: oid,
                descending,
                nulls_first,
            });
        } else {
            let (oid, _) = infer_expr_type(tree, *expr, &tables, param_oids)?;
            sort_keys.push(SortKeySpec {
                source: SortSource::Expr(*expr),
                type_oid: oid,
                descending,
                nulls_first,
            });
        }
    }

    Ok(CoordinatorJoinPlan {
        tables: table_fetches,
        edges,
        post_where,
        distinct,
        has_aggregates,
        group_nodes,
        group_type_oids,
        agg_specs,
        output_nodes,
        output_columns,
        having_node: select.having_clause,
        sort_keys,
        limit,
        offset,
        tree: owned_tree,
        params: params.to_vec(),
        param_oids: param_oids.to_vec(),
        raw_bind_bytes: raw_bind_bytes.map(<[u8]>::to_vec),
        requested_types: requested_types.to_vec(),
        expected_schema_version,
        escrow_deltas,
    })
}

/// Detects whether a multi-table join is colocated: all tables are split in `live.ranges` with
/// identical `Directory` span boundaries and compatible `KeyMap`s, AND every join edge equates the
/// aligned partition key columns (`AC-T1.14.5`).
fn detect_colocated_join(
    tables: &[ResolvedTable],
    edges: &[JoinEdgeSpec],
    where_clause: Option<NodeId>,
    tree: &Tree,
    live: &LiveRanges,
    params: &[Option<PgValue>],
) -> Option<Vec<GroupId>> {
    if tables.len() < 2 || edges.len().saturating_add(1) != tables.len() {
        return None;
    }
    let first = tables.first()?;
    let first_tr = live.ranges.tables.get(&first.oid)?;
    if matches!(first_tr.key, KeyMap::Local) {
        return None;
    }
    let first_spans = first_tr.directory.spans();
    if first_spans.len() <= 1 {
        return None;
    }

    // Verify every table shares exact `(Span, GroupId)` layout and key type family.
    for tbl in tables.iter().skip(1) {
        let tr = live.ranges.tables.get(&tbl.oid)?;
        if tr.directory.spans() != first_spans {
            return None;
        }
        if !key_maps_aligned(&first_tr.key, &tr.key) {
            return None;
        }
    }

    // Verify every join edge equates every PK column of `right_table` with the matching PK column
    // of a left-side table!
    for edge in edges {
        let right = tables.get(edge.right_table_idx)?;
        let right_tr = live.ranges.tables.get(&right.oid)?;
        let right_pk_attnums = pk_attnums_of_keymap(&right_tr.key);
        if right_pk_attnums.is_empty() {
            return None;
        }
        for (pk_pos, &r_att) in right_pk_attnums.iter().enumerate() {
            let r_col_idx = usize::from(r_att).checked_sub(1)?;
            let matched = edge.equi_keys.iter().any(|&(l_tidx, l_cidx, r_cidx, _)| {
                if r_cidx != r_col_idx {
                    return false;
                }
                let Some(l_tbl) = tables.get(l_tidx) else {
                    return false;
                };
                let Some(l_tr) = live.ranges.tables.get(&l_tbl.oid) else {
                    return false;
                };
                let l_pks = pk_attnums_of_keymap(&l_tr.key);
                l_pks
                    .get(pk_pos)
                    .and_then(|&a| usize::from(a).checked_sub(1))
                    == Some(l_cidx)
            });
            if !matched {
                return None;
            }
        }
    }

    // Prune groups further if `WHERE` has an `IN` / `=` / `ANY` predicate on any colocated table's PK!
    if let Some(w) = where_clause {
        for tbl in tables {
            if let Some(pruned) = prune_table_groups_from_ast(tbl, w, tree, first_tr, params) {
                return Some(pruned);
            }
        }
    }

    let mut groups = Vec::new();
    for &(_, g) in first_spans {
        if !groups.contains(&g) {
            groups.push(g);
        }
    }
    Some(groups)
}

fn key_maps_aligned(a: &KeyMap, b: &KeyMap) -> bool {
    match (a, b) {
        (KeyMap::Ordered { ty: ta, .. }, KeyMap::Ordered { ty: tb, .. }) => ta == tb,
        (KeyMap::Hashed { columns: ca }, KeyMap::Hashed { columns: cb }) => {
            ca.len() == cb.len()
                && ca
                    .iter()
                    .zip(cb.iter())
                    .all(|(x, y)| x.type_oid == y.type_oid)
        }
        _ => false,
    }
}

fn pk_attnums_of_keymap(km: &KeyMap) -> Vec<u16> {
    match km {
        KeyMap::Local => Vec::new(),
        KeyMap::Ordered { column, .. } => vec![*column],
        KeyMap::Hashed { columns } => columns.iter().map(|c| c.attnum).collect(),
    }
}

/// Resolves exact target groups for a single table (pruning `IN`/`= ANY(...)`/`=` when possible,
/// and including `{home} ∪ active_ranges ∪ local_holders` for `KeyMap::Local`).
fn resolve_single_table_groups(
    table: &ResolvedTable,
    where_clause: Option<NodeId>,
    tree: &Tree,
    live: &LiveRanges,
    home: GroupId,
    routed_groups: Option<&[GroupId]>,
    params: &[Option<PgValue>],
) -> Vec<GroupId> {
    if let Some(groups) = routed_groups
        && !groups.is_empty()
    {
        return groups.to_vec();
    }
    let tr = live.ranges.tables.get(&table.oid);
    let is_local = matches!(table.key_map, KeyMap::Local)
        || tr.is_some_and(|t| matches!(t.key, KeyMap::Local));
    if is_local {
        let mut set = BTreeSet::new();
        set.insert(home);
        set.extend(live.ranges.active_span_groups());
        set.extend(live.local_holders.iter().copied());
        return set.into_iter().collect();
    }
    let Some(tr) = tr else {
        return vec![home];
    };
    if let Some(w) = where_clause
        && let Some(pruned) = prune_table_groups_from_ast(table, w, tree, tr, params)
    {
        return pruned;
    }
    let mut out = Vec::new();
    for &(_, g) in tr.directory.spans() {
        if !out.contains(&g) {
            out.push(g);
        }
    }
    if out.is_empty() {
        out.push(home);
    }
    out
}

fn resolve_join_table_groups(
    table: &ResolvedTable,
    preds: &[NodeId],
    tree: &Tree,
    live: &LiveRanges,
    home: GroupId,
    params: &[Option<PgValue>],
) -> Vec<GroupId> {
    let tr = live.ranges.tables.get(&table.oid);
    let is_local = matches!(table.key_map, KeyMap::Local)
        || tr.is_some_and(|t| matches!(t.key, KeyMap::Local));
    if is_local {
        let mut set = BTreeSet::new();
        set.insert(home);
        set.extend(live.ranges.active_span_groups());
        set.extend(live.local_holders.iter().copied());
        return set.into_iter().collect();
    }
    let Some(tr) = tr else {
        return vec![home];
    };
    for &p in preds {
        if let Some(pruned) = prune_table_groups_from_ast(table, p, tree, tr, params) {
            return pruned;
        }
    }
    let mut out = Vec::new();
    for &(_, g) in tr.directory.spans() {
        if !out.contains(&g) {
            out.push(g);
        }
    }
    if out.is_empty() {
        out.push(home);
    }
    out
}

/// AST-level PK `=` / `IN (...)` / `= ANY(ARRAY[...])` / `= ANY($n)` pruner used when a query
/// bypasses `pg-analysis` (e.g., `AVG` or `OFFSET` or colocated join).
fn prune_table_groups_from_ast(
    table: &ResolvedTable,
    where_root: NodeId,
    tree: &Tree,
    tr: &TableRanges,
    params: &[Option<PgValue>],
) -> Option<Vec<GroupId>> {
    let KeyMap::Ordered { column, ty } = tr.key else {
        return None;
    };
    let pk_col = table.columns.get(usize::from(column).checked_sub(1)?)?;
    let key_oid = key_type_to_oid(ty);
    let conjuncts = split_and_conjuncts(tree, where_root);
    let mut best_groups: Option<BTreeSet<GroupId>> = None;

    for conj in conjuncts {
        let Ok(node) = tree.get(conj) else {
            continue;
        };
        let mut positions: Vec<u64> = Vec::new();
        let matched = match node {
            Node::AExprOp {
                name,
                lexpr: Some(l),
                rexpr: Some(r),
                ..
            } if op_name_eq(tree, name, "=") => {
                let rhs = if is_table_pk_col(tree, *l, table, &pk_col.name) {
                    Some(*r)
                } else if is_table_pk_col(tree, *r, table, &pk_col.name) {
                    Some(*l)
                } else {
                    None
                };
                if let Some(val_node) = rhs
                    && let Some(kv) = extract_ast_key_value(tree, val_node, key_oid, params)
                {
                    if let Ok(pos) = encode_key_pos(&tr.key, &[kv]) {
                        positions.push(pos);
                    }
                    true
                } else {
                    false
                }
            }
            Node::AExpr {
                kind: AExprKind::In,
                name,
                lexpr: Some(l),
                rexpr: Some(r),
                ..
            } if op_name_eq(tree, name, "=") && is_table_pk_col(tree, *l, table, &pk_col.name) => {
                if let Ok(Node::List(items)) = tree.get(*r) {
                    let mut all_ok = true;
                    for item in items.iter().flatten() {
                        if let Some(kv) = extract_ast_key_value(tree, *item, key_oid, params) {
                            if let Ok(pos) = encode_key_pos(&tr.key, &[kv]) {
                                positions.push(pos);
                            }
                        } else if !matches!(tree.get(*item), Ok(Node::NullConst { .. })) {
                            all_ok = false;
                            break;
                        }
                    }
                    all_ok
                } else {
                    false
                }
            }
            Node::AExpr {
                kind: AExprKind::OpAny,
                name,
                lexpr: Some(l),
                rexpr: Some(r),
                ..
            } if op_name_eq(tree, name, "=") && is_table_pk_col(tree, *l, table, &pk_col.name) => {
                extract_ast_array_positions(tree, *r, key_oid, &tr.key, params, &mut positions)
            }
            _ => false,
        };
        if matched {
            let mut gset = BTreeSet::new();
            for pos in positions {
                if let Some(owner) = tr.directory.owner(pos) {
                    gset.insert(owner);
                }
            }
            best_groups = Some(match best_groups {
                None => gset,
                Some(prev) => prev.intersection(&gset).copied().collect(),
            });
        }
    }
    best_groups.map(|s| s.into_iter().collect())
}

fn extract_ast_array_positions(
    tree: &Tree,
    mut node_id: NodeId,
    key_oid: u32,
    key_map: &KeyMap,
    params: &[Option<PgValue>],
    out: &mut Vec<u64>,
) -> bool {
    let limit = tree_step_limit(tree);
    let mut steps = 0usize;
    while let Ok(Node::TypeCast { arg: Some(a), .. }) = tree.get(node_id) {
        steps = steps.saturating_add(1);
        if steps > limit {
            return false;
        }
        node_id = *a;
    }
    match tree.get(node_id) {
        Ok(Node::AArrayExpr { elements, .. }) => {
            for &elem in elements {
                if matches!(tree.get(elem), Ok(Node::NullConst { .. })) {
                    continue;
                }
                let Some(kv) = extract_ast_key_value(tree, elem, key_oid, params) else {
                    return false;
                };
                if let Ok(pos) = encode_key_pos(key_map, &[kv]) {
                    out.push(pos);
                }
            }
            true
        }
        Ok(Node::ParamRef { number, .. }) => {
            let Some(idx) = usize::try_from(*number).ok().and_then(|n| n.checked_sub(1)) else {
                return false;
            };
            let Some(Some(PgValue::Array(arr))) = params.get(idx) else {
                return false;
            };
            for elem in &arr.elements {
                let Some(v) = elem else {
                    continue;
                };
                let Some(kv) = KeyValue::from_analysis(key_oid, v) else {
                    return false;
                };
                if let Ok(pos) = encode_key_pos(key_map, &[kv]) {
                    out.push(pos);
                }
            }
            true
        }
        _ => false,
    }
}

fn extract_ast_key_value(
    tree: &Tree,
    node_id: NodeId,
    key_oid: u32,
    params: &[Option<PgValue>],
) -> Option<KeyValue> {
    let node = tree.get(node_id).ok()?;
    match node {
        Node::AConst { val, .. } => match val {
            Val::Integer(v) => match key_oid {
                type_oid::INT2 => i16::try_from(*v).ok().map(KeyValue::Int2),
                type_oid::INT4 => Some(KeyValue::Int4(*v)),
                type_oid::INT8 => Some(KeyValue::Int8(i64::from(*v))),
                type_oid::OID => u32::try_from(*v).ok().map(KeyValue::Oid),
                _ => None,
            },
            Val::Float(s) => {
                let v = s.parse::<i64>().ok()?;
                match key_oid {
                    type_oid::INT2 => i16::try_from(v).ok().map(KeyValue::Int2),
                    type_oid::INT4 => i32::try_from(v).ok().map(KeyValue::Int4),
                    type_oid::INT8 => Some(KeyValue::Int8(v)),
                    type_oid::OID => u32::try_from(v).ok().map(KeyValue::Oid),
                    _ => None,
                }
            }
            Val::String(s) => match key_oid {
                type_oid::TEXT => Some(KeyValue::Text(s.clone())),
                type_oid::VARCHAR => Some(KeyValue::Varchar(s.clone())),
                type_oid::BPCHAR => Some(KeyValue::Bpchar(s.clone())),
                _ => None,
            },
            Val::Boolean(b) if key_oid == type_oid::BOOL => Some(KeyValue::Bool(*b)),
            _ => None,
        },
        Node::AExprOp {
            name,
            lexpr: None,
            rexpr: Some(r),
            ..
        } if op_name_eq(tree, name, "-") => match tree.get(*r).ok()? {
            Node::AConst {
                val: Val::Integer(v),
                ..
            } => {
                let neg = i64::from(*v).checked_neg()?;
                match key_oid {
                    type_oid::INT2 => i16::try_from(neg).ok().map(KeyValue::Int2),
                    type_oid::INT4 => i32::try_from(neg).ok().map(KeyValue::Int4),
                    type_oid::INT8 => Some(KeyValue::Int8(neg)),
                    _ => None,
                }
            }
            _ => None,
        },
        Node::ParamRef { number, .. } => {
            let idx = usize::try_from(*number).ok()?.checked_sub(1)?;
            let val = params.get(idx)?.as_ref()?;
            KeyValue::from_analysis(key_oid, val)
        }
        Node::TypeCast { arg: Some(a), .. } => {
            // Single unwrap (no recursion).
            let inner = tree.get(*a).ok()?;
            match inner {
                Node::AConst {
                    val: Val::Integer(v),
                    ..
                } => match key_oid {
                    type_oid::INT2 => i16::try_from(*v).ok().map(KeyValue::Int2),
                    type_oid::INT4 => Some(KeyValue::Int4(*v)),
                    type_oid::INT8 => Some(KeyValue::Int8(i64::from(*v))),
                    _ => None,
                },
                Node::ParamRef { number, .. } => {
                    let idx = usize::try_from(*number).ok()?.checked_sub(1)?;
                    let val = params.get(idx)?.as_ref()?;
                    KeyValue::from_analysis(key_oid, val)
                }
                _ => None,
            }
        }
        _ => None,
    }
}

fn is_table_pk_col(tree: &Tree, id: NodeId, table: &ResolvedTable, pk_name: &str) -> bool {
    let Some((qual, col)) = extract_col_ref_names(tree, id) else {
        return false;
    };
    if !col.eq_ignore_ascii_case(pk_name) {
        return false;
    }
    match qual {
        None => true,
        Some(q) => q.eq_ignore_ascii_case(&table.alias) || q.eq_ignore_ascii_case(&table.rel_name),
    }
}

fn op_name_eq(tree: &Tree, names: &[NodeId], expected: &str) -> bool {
    names
        .last()
        .and_then(|&id| tree.get(id).ok())
        .is_some_and(|n| matches!(n, Node::String(s) if s == expected))
}

fn key_type_to_oid(ty: KeyType) -> u32 {
    match ty {
        KeyType::Int2 => type_oid::INT2,
        KeyType::Int4 => type_oid::INT4,
        KeyType::Int8 => type_oid::INT8,
        KeyType::Oid => type_oid::OID,
        KeyType::Date => type_oid::DATE,
        KeyType::Timestamp => type_oid::TIMESTAMP,
        KeyType::Timestamptz => type_oid::TIMESTAMPTZ,
    }
}

/// Rewrites Extended `Bind` bytes so the trailing result-format section requests text format (`0`)
/// for all columns when sending internal shard queries (`check-your-boundaries`).
fn rewrite_bind_bytes_for_text_result(raw_bind_bytes: &[u8]) -> Result<Vec<u8>, PgError> {
    let mut values = Values::from_bytes(raw_bind_bytes);
    let _param_formats = values.formats()?;
    let param_count = values.count()?;
    for _ in 0..param_count {
        let _ = values.value()?;
    }
    // `values.into_bytes()` now starts right at the result-format count!
    let result_fmt_tail = values.into_bytes();
    let prefix_len = raw_bind_bytes
        .len()
        .checked_sub(result_fmt_tail.len())
        .ok_or_else(|| internal_err("bind parameter prefix underflow"))?;
    let prefix = raw_bind_bytes
        .get(..prefix_len)
        .ok_or_else(|| internal_err("bind parameter prefix out of bounds"))?;
    let mut out = Vec::with_capacity(prefix.len().saturating_add(2));
    out.extend_from_slice(prefix);
    // Result format code count = 0 (all columns text format).
    out.extend_from_slice(&0i16.to_be_bytes());
    Ok(out)
}

fn build_shard_remote_stmt(
    sql: String,
    requested_types: &[u32],
    raw_bind_bytes: Option<&[u8]>,
) -> Result<RemoteStmt, PgError> {
    if let Some(bind_bytes) = raw_bind_bytes {
        let text_bind = rewrite_bind_bytes_for_text_result(bind_bytes)?;
        Ok(RemoteStmt::Extended {
            sql,
            param_oids: requested_types.to_vec(),
            raw_bind_bytes: text_bind,
            max_rows: 0,
        })
    } else {
        Ok(RemoteStmt::Simple { sql })
    }
}

// ---------------------------------------------------------------------------
// Merge engine for ShardFanoutPlan
// ---------------------------------------------------------------------------

/// Merges decoded wire replies from all participating shards according to `plan.merge`, charging
/// intermediate and output memory to `budget` (`AC-T1.14.5`, `CLAUDE.md §2`).
pub fn merge_shard_fanout(
    plan: &ShardFanoutPlan,
    shard_wires: &[Vec<u8>],
    budget: &Arc<Budget>,
) -> Result<GatheredResult, PgError> {
    let mut charges: Vec<Charge> = Vec::new();
    let mut all_shard_rows: Vec<Vec<Vec<Option<String>>>> = Vec::with_capacity(shard_wires.len());
    let mut first_shard_cols: Vec<WireColumnDesc> = Vec::new();
    for wire in shard_wires {
        let dec = decode_wire_select_result(wire)?;
        if first_shard_cols.is_empty() && !dec.columns.is_empty() {
            first_shard_cols = dec.columns;
        }
        let mut batch_bytes: u64 = 0;
        for row in &dec.rows {
            batch_bytes = batch_bytes.saturating_add(row_mem_bytes(row));
        }
        charge_add(budget, &mut charges, batch_bytes)?;
        all_shard_rows.push(dec.rows);
    }

    let final_rows = match &plan.merge {
        MergePlan::Rows {
            distinct,
            visible_cols,
            col_type_oids,
            sort_keys,
            limit,
            offset,
        } => {
            let mut merged = Vec::new();
            for shard_rows in all_shard_rows {
                merged.extend(shard_rows);
            }
            if *distinct {
                let mut seen = BTreeSet::new();
                let mut deduped = Vec::with_capacity(merged.len());
                for row in merged {
                    let key = canonical_row_key(
                        row.get(..*visible_cols).unwrap_or(&row),
                        col_type_oids.get(..*visible_cols).unwrap_or(col_type_oids),
                    );
                    if seen.insert(key) {
                        deduped.push(row);
                    }
                }
                merged = deduped;
            }
            if !sort_keys.is_empty() {
                merged.sort_by(|a, b| compare_rows_by_sort_keys(a, b, sort_keys));
            }
            apply_offset_limit(&mut merged, *offset, *limit);
            for row in &mut merged {
                row.truncate(*visible_cols);
            }
            merged
        }
        MergePlan::PartialAggregates {
            is_grouped,
            group_key_count,
            group_type_oids,
            partial_slots,
            agg_specs,
            tree,
            output_nodes,
            having_node,
            sort_keys,
            limit,
            offset,
            params,
            param_oids,
            group_col_bindings,
        } => merge_partial_aggregates(PartialMergeArgs {
            all_shard_rows: &all_shard_rows,
            is_grouped: *is_grouped,
            group_key_count: *group_key_count,
            group_type_oids,
            partial_slots,
            agg_specs,
            tree,
            output_nodes,
            having_node: *having_node,
            sort_keys,
            limit: *limit,
            offset: *offset,
            params,
            param_oids,
            group_col_bindings,
        })?,
        MergePlan::RawAggregates {
            is_grouped,
            group_key_count,
            group_type_oids,
            agg_arg_col,
            agg_specs,
            tree,
            output_nodes,
            having_node,
            sort_keys,
            limit,
            offset,
            params,
            param_oids,
            group_col_bindings,
        } => merge_raw_aggregates(RawMergeArgs {
            all_shard_rows: &all_shard_rows,
            is_grouped: *is_grouped,
            group_key_count: *group_key_count,
            group_type_oids,
            agg_arg_col,
            agg_specs,
            tree,
            output_nodes,
            having_node: *having_node,
            sort_keys,
            limit: *limit,
            offset: *offset,
            params,
            param_oids,
            group_col_bindings,
        })?,
    };

    // Release temporary shard decode charges and hold exact charge for final materialized result.
    drop(charges);
    let charge = charge_rows(budget, &final_rows)?;
    Ok(GatheredResult {
        columns: plan.output_columns.clone(),
        rows: final_rows,
        charge,
    })
}

fn apply_offset_limit(rows: &mut Vec<Vec<Option<String>>>, offset: usize, limit: Option<usize>) {
    if offset >= rows.len() {
        rows.clear();
        return;
    }
    if offset > 0 {
        rows.drain(..offset);
    }
    if let Some(lim) = limit {
        rows.truncate(lim);
    }
}

struct PartialMergeArgs<'a> {
    all_shard_rows: &'a [Vec<Vec<Option<String>>>],
    is_grouped: bool,
    group_key_count: usize,
    group_type_oids: &'a [u32],
    partial_slots: &'a [PartialAggSlot],
    agg_specs: &'a [AggSpec],
    tree: &'a Tree,
    output_nodes: &'a [NodeId],
    having_node: Option<NodeId>,
    sort_keys: &'a [SortKeySpec],
    limit: Option<usize>,
    offset: usize,
    params: &'a [Option<PgValue>],
    param_oids: &'a [u32],
    group_col_bindings: &'a [GroupBinding],
}

#[derive(Debug, Clone)]
enum PartialState {
    Count(i128),
    SumInt(Option<i128>),
    SumDec(Option<PgDecimal>),
    SumFloat(Option<f64>),
    Min { type_oid: u32, best: Option<String> },
    Max { type_oid: u32, best: Option<String> },
    AvgInt { sum: i128, count: i128 },
    AvgFloat { sum: f64, count: i128 },
}

impl PartialState {
    fn new(spec: &AggSpec) -> Self {
        match spec.op {
            GatherAggOp::CountStar | GatherAggOp::Count => Self::Count(0),
            GatherAggOp::Sum => match spec.result_type_oid {
                type_oid::FLOAT4 | type_oid::FLOAT8 => Self::SumFloat(None),
                type_oid::NUMERIC => Self::SumDec(None),
                _ => Self::SumInt(None),
            },
            GatherAggOp::Min => Self::Min {
                type_oid: spec.result_type_oid,
                best: None,
            },
            GatherAggOp::Max => Self::Max {
                type_oid: spec.result_type_oid,
                best: None,
            },
            GatherAggOp::Avg => match spec.result_type_oid {
                type_oid::FLOAT4 | type_oid::FLOAT8 => Self::AvgFloat { sum: 0.0, count: 0 },
                _ => Self::AvgInt { sum: 0, count: 0 },
            },
        }
    }

    fn merge_single(&mut self, cell: Option<&str>) -> Result<(), PgError> {
        let Some(text) = cell else {
            return Ok(());
        };
        match self {
            Self::Count(total) => {
                let n = text
                    .trim()
                    .parse::<i128>()
                    .map_err(|_| internal_err(format!("invalid partial COUNT value '{text}'")))?;
                *total = total
                    .checked_add(n)
                    .ok_or_else(|| PgError::error(SqlState::new("22003"), "COUNT overflow"))?;
            }
            Self::SumInt(total) => {
                let n = text.trim().parse::<i128>().map_err(|_| {
                    internal_err(format!("invalid partial SUM integer value '{text}'"))
                })?;
                *total = Some(match *total {
                    None => n,
                    Some(prev) => prev
                        .checked_add(n)
                        .ok_or_else(|| PgError::error(SqlState::new("22003"), "SUM overflow"))?,
                });
            }
            Self::SumDec(total) => {
                let d = PgDecimal::parse(text)?;
                *total = Some(match total.take() {
                    None => d,
                    Some(prev) => prev.add(&d)?,
                });
            }
            Self::SumFloat(total) => {
                let f = text.trim().parse::<f64>().map_err(|_| {
                    internal_err(format!("invalid partial SUM float value '{text}'"))
                })?;
                *total = Some(match *total {
                    None => f,
                    Some(prev) => prev + f,
                });
            }
            Self::Min { type_oid, best } => {
                let replace = match best.as_deref() {
                    None => true,
                    Some(cur) => compare_non_null_cells(text, cur, *type_oid) == Ordering::Less,
                };
                if replace {
                    *best = Some(text.to_owned());
                }
            }
            Self::Max { type_oid, best } => {
                let replace = match best.as_deref() {
                    None => true,
                    Some(cur) => compare_non_null_cells(text, cur, *type_oid) == Ordering::Greater,
                };
                if replace {
                    *best = Some(text.to_owned());
                }
            }
            Self::AvgInt { .. } | Self::AvgFloat { .. } => {}
        }
        Ok(())
    }

    fn merge_avg_pair(
        &mut self,
        sum_cell: Option<&str>,
        count_cell: Option<&str>,
    ) -> Result<(), PgError> {
        let count_val = match count_cell {
            None => 0i128,
            Some(s) => s
                .trim()
                .parse::<i128>()
                .map_err(|_| internal_err(format!("invalid partial AVG count value '{s}'")))?,
        };
        if count_val == 0 {
            return Ok(());
        }
        let Some(sum_str) = sum_cell else {
            return Ok(());
        };
        match self {
            Self::AvgInt { sum, count } => {
                let s = sum_str.trim().parse::<i128>().map_err(|_| {
                    internal_err(format!("invalid partial AVG sum value '{sum_str}'"))
                })?;
                *sum = sum
                    .checked_add(s)
                    .ok_or_else(|| PgError::error(SqlState::new("22003"), "AVG sum overflow"))?;
                *count = count
                    .checked_add(count_val)
                    .ok_or_else(|| PgError::error(SqlState::new("22003"), "AVG count overflow"))?;
            }
            Self::AvgFloat { sum, count } => {
                let s = sum_str.trim().parse::<f64>().map_err(|_| {
                    internal_err(format!("invalid partial AVG float sum '{sum_str}'"))
                })?;
                *sum += s;
                *count = count
                    .checked_add(count_val)
                    .ok_or_else(|| PgError::error(SqlState::new("22003"), "AVG count overflow"))?;
            }
            _ => {}
        }
        Ok(())
    }

    fn finalize(&self) -> Result<PgScalar, PgError> {
        Ok(match self {
            Self::Count(n) => PgScalar::Int(*n),
            Self::SumInt(None) | Self::SumDec(None) | Self::SumFloat(None) => PgScalar::Null,
            Self::SumInt(Some(n)) => PgScalar::Int(*n),
            Self::SumDec(Some(d)) => PgScalar::Numeric(d.clone()),
            Self::SumFloat(Some(f)) => PgScalar::Float(*f),
            Self::Min { type_oid, best } | Self::Max { type_oid, best } => match best.as_deref() {
                None => PgScalar::Null,
                Some(s) => PgScalar::from_text(s, *type_oid),
            },
            Self::AvgInt { sum, count } => {
                if *count == 0 {
                    PgScalar::Null
                } else {
                    let dec_str = div_i128_pg_numeric(*sum, *count)?;
                    PgScalar::Numeric(PgDecimal::parse(&dec_str)?)
                }
            }
            Self::AvgFloat { sum, count } => {
                if *count == 0 {
                    PgScalar::Null
                } else {
                    let denom = i128_to_f64_lossless_or_approx(*count);
                    PgScalar::Float(*sum / denom)
                }
            }
        })
    }
}

struct GroupAccum {
    group_vals: Vec<Option<String>>,
    states: Vec<PartialState>,
}

fn merge_partial_aggregates(
    args: PartialMergeArgs<'_>,
) -> Result<Vec<Vec<Option<String>>>, PgError> {
    let PartialMergeArgs {
        all_shard_rows,
        is_grouped,
        group_key_count,
        group_type_oids,
        partial_slots,
        agg_specs,
        tree,
        output_nodes,
        having_node,
        sort_keys,
        limit,
        offset,
        params,
        param_oids,
        group_col_bindings,
    } = args;

    let mut groups_map: BTreeMap<Vec<u8>, GroupAccum> = BTreeMap::new();
    let empty_key = Vec::new();
    if !is_grouped {
        groups_map.insert(
            empty_key.clone(),
            GroupAccum {
                group_vals: Vec::new(),
                states: agg_specs.iter().map(PartialState::new).collect(),
            },
        );
    }

    for shard_rows in all_shard_rows {
        for row in shard_rows {
            let (g_key, g_vals) = if is_grouped {
                let slice = row.get(..group_key_count).unwrap_or_default();
                (canonical_row_key(slice, group_type_oids), slice.to_vec())
            } else {
                (empty_key.clone(), Vec::new())
            };
            let entry = groups_map.entry(g_key).or_insert_with(|| GroupAccum {
                group_vals: g_vals,
                states: agg_specs.iter().map(PartialState::new).collect(),
            });
            for slot in partial_slots {
                match *slot {
                    PartialAggSlot::Single { agg_idx, shard_col } => {
                        if let Some(st) = entry.states.get_mut(agg_idx) {
                            let cell = row.get(shard_col).and_then(Option::as_deref);
                            st.merge_single(cell)?;
                        }
                    }
                    PartialAggSlot::AvgPair {
                        agg_idx,
                        sum_col,
                        count_col,
                    } => {
                        if let Some(st) = entry.states.get_mut(agg_idx) {
                            let sum_cell = row.get(sum_col).and_then(Option::as_deref);
                            let cnt_cell = row.get(count_col).and_then(Option::as_deref);
                            st.merge_avg_pair(sum_cell, cnt_cell)?;
                        }
                    }
                }
            }
        }
    }

    finalize_grouped_output(FinalizeGroupsArgs {
        groups: groups_map
            .into_values()
            .map(|g| {
                let aggs = g
                    .states
                    .iter()
                    .map(PartialState::finalize)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((g.group_vals, aggs))
            })
            .collect::<Result<Vec<_>, PgError>>()?,
        agg_specs,
        tree,
        output_nodes,
        having_node,
        sort_keys,
        limit,
        offset,
        params,
        param_oids,
        group_col_bindings,
    })
}

struct RawMergeArgs<'a> {
    all_shard_rows: &'a [Vec<Vec<Option<String>>>],
    is_grouped: bool,
    group_key_count: usize,
    group_type_oids: &'a [u32],
    agg_arg_col: &'a [Option<usize>],
    agg_specs: &'a [AggSpec],
    tree: &'a Tree,
    output_nodes: &'a [NodeId],
    having_node: Option<NodeId>,
    sort_keys: &'a [SortKeySpec],
    limit: Option<usize>,
    offset: usize,
    params: &'a [Option<PgValue>],
    param_oids: &'a [u32],
    group_col_bindings: &'a [GroupBinding],
}

#[derive(Debug, Clone)]
struct RawAggState {
    spec_op: GatherAggOp,
    distinct: bool,
    arg_oid: u32,
    result_oid: u32,
    seen: BTreeSet<Vec<u8>>,
    count: i128,
    sum_int: Option<i128>,
    sum_dec: Option<PgDecimal>,
    sum_float: Option<f64>,
    best_str: Option<String>,
}

impl RawAggState {
    fn new(spec: &AggSpec) -> Self {
        Self {
            spec_op: spec.op,
            distinct: spec.distinct,
            arg_oid: spec.arg_type_oid,
            result_oid: spec.result_type_oid,
            seen: BTreeSet::new(),
            count: 0,
            sum_int: None,
            sum_dec: None,
            sum_float: None,
            best_str: None,
        }
    }

    fn ingest(&mut self, cell: Option<&str>) -> Result<(), PgError> {
        if self.spec_op == GatherAggOp::CountStar {
            self.count = self
                .count
                .checked_add(1)
                .ok_or_else(|| PgError::error(SqlState::new("22003"), "COUNT overflow"))?;
            return Ok(());
        }
        let Some(text) = cell else {
            return Ok(());
        };
        if self.distinct {
            let key = canonical_cell_key(Some(text), self.arg_oid);
            if !self.seen.insert(key) {
                return Ok(());
            }
        }
        match self.spec_op {
            GatherAggOp::CountStar | GatherAggOp::Count => {
                self.count = self
                    .count
                    .checked_add(1)
                    .ok_or_else(|| PgError::error(SqlState::new("22003"), "COUNT overflow"))?;
            }
            GatherAggOp::Sum | GatherAggOp::Avg => {
                self.count = self
                    .count
                    .checked_add(1)
                    .ok_or_else(|| PgError::error(SqlState::new("22003"), "count overflow"))?;
                match self.arg_oid {
                    type_oid::INT2 | type_oid::INT4 | type_oid::INT8 | type_oid::OID => {
                        let n = text
                            .trim()
                            .parse::<i128>()
                            .map_err(|_| internal_err(format!("invalid integer value '{text}'")))?;
                        self.sum_int = Some(match self.sum_int {
                            None => n,
                            Some(prev) => prev.checked_add(n).ok_or_else(|| {
                                PgError::error(SqlState::new("22003"), "SUM overflow")
                            })?,
                        });
                    }
                    type_oid::FLOAT4 | type_oid::FLOAT8 => {
                        let f = text
                            .trim()
                            .parse::<f64>()
                            .map_err(|_| internal_err(format!("invalid float value '{text}'")))?;
                        self.sum_float = Some(match self.sum_float {
                            None => f,
                            Some(prev) => prev + f,
                        });
                    }
                    _ => {
                        let d = PgDecimal::parse(text)?;
                        self.sum_dec = Some(match self.sum_dec.take() {
                            None => d,
                            Some(prev) => prev.add(&d)?,
                        });
                    }
                }
            }
            GatherAggOp::Min => {
                let replace = match self.best_str.as_deref() {
                    None => true,
                    Some(cur) => compare_non_null_cells(text, cur, self.arg_oid) == Ordering::Less,
                };
                if replace {
                    self.best_str = Some(text.to_owned());
                }
            }
            GatherAggOp::Max => {
                let replace = match self.best_str.as_deref() {
                    None => true,
                    Some(cur) => {
                        compare_non_null_cells(text, cur, self.arg_oid) == Ordering::Greater
                    }
                };
                if replace {
                    self.best_str = Some(text.to_owned());
                }
            }
        }
        Ok(())
    }

    fn finalize(&self) -> Result<PgScalar, PgError> {
        Ok(match self.spec_op {
            GatherAggOp::CountStar | GatherAggOp::Count => PgScalar::Int(self.count),
            GatherAggOp::Sum => {
                if let Some(n) = self.sum_int {
                    PgScalar::Int(n)
                } else if let Some(ref d) = self.sum_dec {
                    PgScalar::Numeric(d.clone())
                } else if let Some(f) = self.sum_float {
                    PgScalar::Float(f)
                } else {
                    PgScalar::Null
                }
            }
            GatherAggOp::Avg => {
                if self.count == 0 {
                    PgScalar::Null
                } else if let Some(n) = self.sum_int {
                    let dec = div_i128_pg_numeric(n, self.count)?;
                    PgScalar::Numeric(PgDecimal::parse(&dec)?)
                } else if let Some(ref d) = self.sum_dec {
                    let dec = div_decimal_by_i128_pg_numeric(d, self.count)?;
                    PgScalar::Numeric(PgDecimal::parse(&dec)?)
                } else if let Some(f) = self.sum_float {
                    let denom = i128_to_f64_lossless_or_approx(self.count);
                    PgScalar::Float(f / denom)
                } else {
                    PgScalar::Null
                }
            }
            GatherAggOp::Min | GatherAggOp::Max => match self.best_str.as_deref() {
                None => PgScalar::Null,
                Some(s) => PgScalar::from_text(s, self.result_oid),
            },
        })
    }
}

fn i128_to_f64_lossless_or_approx(v: i128) -> f64 {
    v.to_string().parse::<f64>().unwrap_or(0.0)
}

fn merge_raw_aggregates(args: RawMergeArgs<'_>) -> Result<Vec<Vec<Option<String>>>, PgError> {
    let RawMergeArgs {
        all_shard_rows,
        is_grouped,
        group_key_count,
        group_type_oids,
        agg_arg_col,
        agg_specs,
        tree,
        output_nodes,
        having_node,
        sort_keys,
        limit,
        offset,
        params,
        param_oids,
        group_col_bindings,
    } = args;

    let mut groups_map: RawGroupMap = BTreeMap::new();
    let empty_key = Vec::new();
    if !is_grouped {
        groups_map.insert(
            empty_key.clone(),
            (Vec::new(), agg_specs.iter().map(RawAggState::new).collect()),
        );
    }

    for shard_rows in all_shard_rows {
        for row in shard_rows {
            let (g_key, g_vals) = if is_grouped {
                let slice = row.get(..group_key_count).unwrap_or_default();
                (canonical_row_key(slice, group_type_oids), slice.to_vec())
            } else {
                (empty_key.clone(), Vec::new())
            };
            let entry = groups_map
                .entry(g_key)
                .or_insert_with(|| (g_vals, agg_specs.iter().map(RawAggState::new).collect()));
            for (agg_idx, col_opt) in agg_arg_col.iter().enumerate() {
                if let Some(st) = entry.1.get_mut(agg_idx) {
                    let cell = col_opt.and_then(|c| row.get(c)).and_then(Option::as_deref);
                    st.ingest(cell)?;
                }
            }
        }
    }

    finalize_grouped_output(FinalizeGroupsArgs {
        groups: groups_map
            .into_values()
            .map(|(gv, states)| {
                let aggs = states
                    .iter()
                    .map(RawAggState::finalize)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((gv, aggs))
            })
            .collect::<Result<Vec<_>, PgError>>()?,
        agg_specs,
        tree,
        output_nodes,
        having_node,
        sort_keys,
        limit,
        offset,
        params,
        param_oids,
        group_col_bindings,
    })
}

struct FinalizeGroupsArgs<'a> {
    groups: Vec<(Vec<Option<String>>, Vec<PgScalar>)>,
    agg_specs: &'a [AggSpec],
    tree: &'a Tree,
    output_nodes: &'a [NodeId],
    having_node: Option<NodeId>,
    sort_keys: &'a [SortKeySpec],
    limit: Option<usize>,
    offset: usize,
    params: &'a [Option<PgValue>],
    param_oids: &'a [u32],
    group_col_bindings: &'a [GroupBinding],
}

fn finalize_grouped_output(
    args: FinalizeGroupsArgs<'_>,
) -> Result<Vec<Vec<Option<String>>>, PgError> {
    let FinalizeGroupsArgs {
        groups,
        agg_specs,
        tree,
        output_nodes,
        having_node,
        sort_keys,
        limit,
        offset,
        params,
        param_oids,
        group_col_bindings,
    } = args;

    // Pairs `(projected_output_row, evaluated_sort_cells)`.
    let mut rows_with_sort: Vec<SortedRowPair> = Vec::new();

    for (group_vals, agg_vals) in groups {
        let env = EvalEnv::Grouped {
            group_vals: &group_vals,
            group_bindings: group_col_bindings,
            agg_specs,
            agg_vals: &agg_vals,
            params,
            param_oids,
        };
        if let Some(having) = having_node {
            let keep = eval_ast_expr(tree, having, &env)?.is_truthy();
            if !keep {
                continue;
            }
        }
        let mut out_row = Vec::with_capacity(output_nodes.len());
        for &node in output_nodes {
            let val = eval_ast_expr(tree, node, &env)?;
            out_row.push(val.into_pg_text());
        }
        let mut sort_cells = Vec::with_capacity(sort_keys.len());
        for sk in sort_keys {
            let cell = match sk.source {
                SortSource::Column(idx) => out_row.get(idx).cloned().flatten(),
                SortSource::Expr(expr_id) => eval_ast_expr(tree, expr_id, &env)?.into_pg_text(),
            };
            sort_cells.push(cell);
        }
        rows_with_sort.push((out_row, sort_cells));
    }

    if !sort_keys.is_empty() {
        rows_with_sort.sort_by(|(_, sa), (_, sb)| {
            for (idx, sk) in sort_keys.iter().enumerate() {
                let ca = sa.get(idx).and_then(Option::as_deref);
                let cb = sb.get(idx).and_then(Option::as_deref);
                let ord = compare_pg_cells(ca, cb, sk.type_oid, sk.descending, sk.nulls_first);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        });
    }

    let mut out: Vec<Vec<Option<String>>> = rows_with_sort.into_iter().map(|(r, _)| r).collect();
    apply_offset_limit(&mut out, offset, limit);
    Ok(out)
}

// ---------------------------------------------------------------------------
// Coordinator Join Engine (Broadcast-Small + Batched PK Lookup + Hash Join)
// ---------------------------------------------------------------------------

fn apply_escrow_deltas_to_table_rows(
    rows: &mut [Vec<Option<String>>],
    fetch: &JoinTableFetch,
    escrow_deltas: &BTreeMap<(u32, String, String), i128>,
) -> Result<(), PgError> {
    if escrow_deltas.is_empty() {
        return Ok(());
    }
    let &[pk_attnum] = fetch.table.pk_attnums.as_slice() else {
        return Ok(());
    };
    let Some(pk_idx) = pk_attnum.checked_sub(1) else {
        return Ok(());
    };
    let escrowed_cols: Vec<(usize, String)> = fetch
        .col_names
        .iter()
        .enumerate()
        .filter_map(|(idx, name)| {
            let lower = name.to_ascii_lowercase();
            if escrow_deltas
                .keys()
                .any(|(oid, _, col)| *oid == fetch.table.oid && *col == lower)
            {
                Some((idx, lower))
            } else {
                None
            }
        })
        .collect();
    if escrowed_cols.is_empty() {
        return Ok(());
    }
    for row in rows {
        let Some(pk_val) = row
            .get(pk_idx)
            .and_then(Option::as_deref)
            .map(str::to_owned)
        else {
            continue;
        };
        for (col_idx, col_lower) in &escrowed_cols {
            let Some(&delta) =
                escrow_deltas.get(&(fetch.table.oid, pk_val.clone(), col_lower.clone()))
            else {
                continue;
            };
            if delta == 0 {
                continue;
            }
            if let Some(Some(raw)) = row.get(*col_idx) {
                let base = raw.trim().parse::<i128>().map_err(|_| {
                    internal_err(format!("non-integer base value in escrowed column: {raw}"))
                })?;
                let folded = base.checked_add(delta).ok_or_else(|| {
                    PgError::error(SqlState::new("22003"), "escrow folded value out of range")
                })?;
                if let Some(slot) = row.get_mut(*col_idx) {
                    *slot = Some(folded.to_string());
                }
            }
        }
    }
    Ok(())
}

/// Executes a [`CoordinatorJoinPlan`] (`INNER JOIN` / `LEFT JOIN`) using bounded batched PK
/// lookups when joining into a split table's PK and budget-charged hash joins otherwise
/// (`AC-T1.14.5`, `CLAUDE.md §2, §9`).
pub fn execute_coordinator_join<F>(
    plan: &CoordinatorJoinPlan,
    budget: &Arc<Budget>,
    mut fetch_shards: F,
) -> Result<GatheredResult, PgError>
where
    F: FnMut(&JoinShardFetch) -> Result<Vec<Vec<Option<String>>>, PgError>,
{
    let mut charges: Vec<Charge> = Vec::new();

    // 1. Fetch base (leftmost) table `tables[0]`.
    let first = plan
        .tables
        .first()
        .ok_or_else(|| internal_err("CoordinatorJoinPlan missing base table"))?;
    let base_sql = build_table_scan_sql(
        &first.table,
        &first.col_names,
        first.pushed_where_sql.as_deref(),
    );
    let base_bind = if first.pushed_where_has_params {
        plan.raw_bind_bytes.as_deref()
    } else {
        None
    };
    let base_stmt = build_shard_remote_stmt(base_sql, &plan.requested_types, base_bind)?;
    let mut current_rows: Vec<Vec<Option<String>>> = fetch_shards(&JoinShardFetch {
        groups: first.groups.clone(),
        stmt: base_stmt,
    })?;
    apply_escrow_deltas_to_table_rows(&mut current_rows, first, &plan.escrow_deltas)?;
    for row in &current_rows {
        charge_add(budget, &mut charges, row_mem_bytes(row))?;
    }

    // Track column offset for each joined table in the flattened combined row.
    let mut table_col_offsets: Vec<usize> = vec![0];
    let mut total_width = first.col_names.len();

    // 2. Iteratively execute each join edge (`INNER` / `LEFT`).
    for edge in &plan.edges {
        let right_fetch = plan
            .tables
            .get(edge.right_table_idx)
            .ok_or_else(|| internal_err("join edge references missing table"))?;
        let right_width = right_fetch.col_names.len();
        table_col_offsets.push(total_width);

        // Fetch right-side rows: use bounded batched PK lookup when joining on right's single-col
        // PK and right is split across multiple groups!
        let mut right_rows = if let Some(batched) = try_batched_pk_lookup(
            &current_rows,
            &table_col_offsets,
            edge,
            right_fetch,
            &plan.requested_types,
            plan.raw_bind_bytes.as_deref(),
            &mut fetch_shards,
        )? {
            batched
        } else {
            let right_sql = build_table_scan_sql(
                &right_fetch.table,
                &right_fetch.col_names,
                right_fetch.pushed_where_sql.as_deref(),
            );
            let right_bind = if right_fetch.pushed_where_has_params {
                plan.raw_bind_bytes.as_deref()
            } else {
                None
            };
            let right_stmt = build_shard_remote_stmt(right_sql, &plan.requested_types, right_bind)?;
            fetch_shards(&JoinShardFetch {
                groups: right_fetch.groups.clone(),
                stmt: right_stmt,
            })?
        };
        apply_escrow_deltas_to_table_rows(&mut right_rows, right_fetch, &plan.escrow_deltas)?;
        for row in &right_rows {
            charge_add(budget, &mut charges, row_mem_bytes(row))?;
        }

        // Build hash index on right equi-join key(s) (skipping NULL join keys per SQL 3VL!).
        let mut right_index: BTreeMap<Vec<u8>, Vec<usize>> = BTreeMap::new();
        if !edge.equi_keys.is_empty() {
            for (r_idx, r_row) in right_rows.iter().enumerate() {
                if let Some(key) = build_right_join_key(r_row, &edge.equi_keys) {
                    charge_add(
                        budget,
                        &mut charges,
                        u64::try_from(key.len().saturating_add(std::mem::size_of::<usize>()))
                            .unwrap_or(1),
                    )?;
                    right_index.entry(key).or_default().push(r_idx);
                }
            }
        }

        // Probe outer rows against right index.
        let mut next_rows: Vec<Vec<Option<String>>> = Vec::new();
        let active_tables: Vec<&ResolvedTable> = plan
            .tables
            .iter()
            .take(edge.right_table_idx.saturating_add(1))
            .map(|tf| &tf.table)
            .collect();

        for outer_row in &current_rows {
            let mut matched_any = false;
            if edge.equi_keys.is_empty() {
                // Nested-loop join (e.g., non-equi ON predicate or CROSS JOIN) bounded by Budget.
                for r_row in &right_rows {
                    let mut combined = Vec::with_capacity(total_width.saturating_add(right_width));
                    combined.extend(outer_row.iter().cloned());
                    combined.extend(r_row.iter().cloned());
                    if eval_residual_predicates(
                        &plan.tree,
                        &edge.residual_on,
                        &combined,
                        &active_tables,
                        &table_col_offsets,
                        &plan.params,
                        &plan.param_oids,
                    )? {
                        charge_add(budget, &mut charges, row_mem_bytes(&combined))?;
                        next_rows.push(combined);
                        matched_any = true;
                    }
                }
            } else if let Some(probe_key) =
                build_left_join_key(outer_row, &table_col_offsets, &edge.equi_keys)
                && let Some(matches) = right_index.get(&probe_key)
            {
                for &r_idx in matches {
                    let Some(r_row) = right_rows.get(r_idx) else {
                        continue;
                    };
                    let mut combined = Vec::with_capacity(total_width.saturating_add(right_width));
                    combined.extend(outer_row.iter().cloned());
                    combined.extend(r_row.iter().cloned());
                    if eval_residual_predicates(
                        &plan.tree,
                        &edge.residual_on,
                        &combined,
                        &active_tables,
                        &table_col_offsets,
                        &plan.params,
                        &plan.param_oids,
                    )? {
                        charge_add(budget, &mut charges, row_mem_bytes(&combined))?;
                        next_rows.push(combined);
                        matched_any = true;
                    }
                }
            }
            if !matched_any && edge.kind == GatherJoinKind::Left {
                let mut padded = Vec::with_capacity(total_width.saturating_add(right_width));
                padded.extend(outer_row.iter().cloned());
                padded.resize(total_width.saturating_add(right_width), None);
                charge_add(budget, &mut charges, row_mem_bytes(&padded))?;
                next_rows.push(padded);
            }
        }
        current_rows = next_rows;
        total_width = total_width.saturating_add(right_width);
    }

    // 3. Apply post-join WHERE filters.
    let all_tables: Vec<&ResolvedTable> = plan.tables.iter().map(|tf| &tf.table).collect();
    if !plan.post_where.is_empty() {
        let mut filtered = Vec::with_capacity(current_rows.len());
        for row in current_rows {
            if eval_residual_predicates(
                &plan.tree,
                &plan.post_where,
                &row,
                &all_tables,
                &table_col_offsets,
                &plan.params,
                &plan.param_oids,
            )? {
                filtered.push(row);
            }
        }
        current_rows = filtered;
    }

    // 4. Final projection / DISTINCT / GROUP BY + aggregates + HAVING / ORDER BY / LIMIT / OFFSET.
    let final_rows = if plan.has_aggregates {
        finish_joined_aggregates(plan, &current_rows, &all_tables, &table_col_offsets)?
    } else {
        finish_joined_rows(plan, &current_rows, &all_tables, &table_col_offsets)?
    };

    drop(charges);
    let charge = charge_rows(budget, &final_rows)?;
    Ok(GatheredResult {
        columns: plan.output_columns.clone(),
        rows: final_rows,
        charge,
    })
}

/// Bounded batched-lookup join: when the inner table is split on an ordered PK and the edge joins
/// on that PK, extracts distinct non-NULL outer lookup keys, partitions them by the inner table's
/// `Directory`, and fetches ONLY the owning shards in `COMMAND_BYTES`-bounded `IN (...)` batches
/// (`no-picked-constants`).
fn try_batched_pk_lookup<F>(
    outer_rows: &[Vec<Option<String>>],
    table_col_offsets: &[usize],
    edge: &JoinEdgeSpec,
    right_fetch: &JoinTableFetch,
    requested_types: &[u32],
    raw_bind_bytes: Option<&[u8]>,
    fetch_shards: &mut F,
) -> Result<Option<Vec<Vec<Option<String>>>>, PgError>
where
    F: FnMut(&JoinShardFetch) -> Result<Vec<Vec<Option<String>>>, PgError>,
{
    let Some(tr) = right_fetch.split_ranges.as_ref() else {
        return Ok(None);
    };
    let KeyMap::Ordered { column, ty } = tr.key else {
        return Ok(None);
    };
    let Some(pk_col_idx) = usize::from(column).checked_sub(1) else {
        return Ok(None);
    };
    let Some(&(l_tidx, l_cidx, _, _)) = edge
        .equi_keys
        .iter()
        .find(|&&(_, _, r_cidx, _)| r_cidx == pk_col_idx)
    else {
        return Ok(None);
    };
    let Some(&l_offset) = table_col_offsets.get(l_tidx) else {
        return Ok(None);
    };
    let l_abs_col = l_offset.saturating_add(l_cidx);
    let pk_col_name = right_fetch
        .col_names
        .get(pk_col_idx)
        .ok_or_else(|| internal_err("missing PK column name"))?;
    let key_oid = key_type_to_oid(ty);

    // Partition distinct non-NULL lookup keys by owning range group.
    let mut per_group_keys: BTreeMap<GroupId, Vec<String>> = BTreeMap::new();
    let mut seen_keys: BTreeSet<String> = BTreeSet::new();
    for row in outer_rows {
        let Some(Some(text)) = row.get(l_abs_col) else {
            continue;
        };
        if !seen_keys.insert(text.clone()) {
            continue;
        }
        let Some(kv) = parse_text_key_value(text, key_oid) else {
            return Ok(None);
        };
        let Ok(pos) = encode_key_pos(&tr.key, &[kv]) else {
            continue;
        };
        let Some(owner) = tr.directory.owner(pos) else {
            continue;
        };
        if !right_fetch.groups.contains(&owner) {
            continue;
        }
        per_group_keys.entry(owner).or_default().push(text.clone());
    }

    if per_group_keys.is_empty() {
        return Ok(Some(Vec::new()));
    }

    // Batch byte budget derived strictly from `COMMAND_BYTES / 2` (`no-picked-constants`).
    let max_batch_sql_bytes = COMMAND_BYTES.checked_div(2).unwrap_or(1024).max(256);
    let mut all_rows = Vec::new();

    for (group, keys) in per_group_keys {
        let mut cursor = 0usize;
        while cursor < keys.len() {
            let mut in_list = String::new();
            let mut batch_count = 0usize;
            while let Some(k) = keys.get(cursor) {
                let lit = format_sql_literal(k, key_oid);
                let next_len = in_list.len().saturating_add(lit.len()).saturating_add(2);
                if batch_count > 0 && next_len > max_batch_sql_bytes {
                    break;
                }
                if batch_count > 0 {
                    in_list.push_str(", ");
                }
                in_list.push_str(&lit);
                cursor = cursor.saturating_add(1);
                batch_count = batch_count.saturating_add(1);
            }
            let pk_pred = format!("{} IN ({in_list})", quote_ident(pk_col_name));
            let combined_where = match right_fetch.pushed_where_sql.as_deref() {
                Some(existing) => format!("({existing}) AND ({pk_pred})"),
                None => pk_pred,
            };
            let sql = build_table_scan_sql(
                &right_fetch.table,
                &right_fetch.col_names,
                Some(&combined_where),
            );
            let stmt = build_shard_remote_stmt(sql, requested_types, raw_bind_bytes)?;
            let batch_rows = fetch_shards(&JoinShardFetch {
                groups: vec![group],
                stmt,
            })?;
            all_rows.extend(batch_rows);
        }
    }
    Ok(Some(all_rows))
}

fn build_table_scan_sql(
    table: &ResolvedTable,
    col_names: &[String],
    where_sql: Option<&str>,
) -> String {
    let cols: Vec<String> = col_names.iter().map(|c| quote_ident(c)).collect();
    let mut sql = format!(
        "SELECT {} FROM {}",
        cols.join(", "),
        table.quoted_from_sql()
    );
    if let Some(w) = where_sql {
        sql.push_str(" WHERE ");
        sql.push_str(w);
    }
    sql
}

fn build_right_join_key(
    row: &[Option<String>],
    equi_keys: &[(usize, usize, usize, u32)],
) -> Option<Vec<u8>> {
    let mut key = Vec::new();
    for &(_, _, r_cidx, cmp_oid) in equi_keys {
        let cell = row.get(r_cidx)?.as_deref()?;
        let enc = canonical_cell_key(Some(cell), cmp_oid);
        let len = u32::try_from(enc.len()).ok()?;
        key.extend_from_slice(&len.to_be_bytes());
        key.extend_from_slice(&enc);
    }
    Some(key)
}

fn build_left_join_key(
    row: &[Option<String>],
    table_col_offsets: &[usize],
    equi_keys: &[(usize, usize, usize, u32)],
) -> Option<Vec<u8>> {
    let mut key = Vec::new();
    for &(l_tidx, l_cidx, _, cmp_oid) in equi_keys {
        let &offset = table_col_offsets.get(l_tidx)?;
        let cell = row.get(offset.saturating_add(l_cidx))?.as_deref()?;
        let enc = canonical_cell_key(Some(cell), cmp_oid);
        let len = u32::try_from(enc.len()).ok()?;
        key.extend_from_slice(&len.to_be_bytes());
        key.extend_from_slice(&enc);
    }
    Some(key)
}

fn eval_residual_predicates(
    tree: &Tree,
    preds: &[NodeId],
    combined_row: &[Option<String>],
    tables: &[&ResolvedTable],
    table_col_offsets: &[usize],
    params: &[Option<PgValue>],
    param_oids: &[u32],
) -> Result<bool, PgError> {
    if preds.is_empty() {
        return Ok(true);
    }
    let env = EvalEnv::JoinedRow {
        row: combined_row,
        tables,
        table_col_offsets,
        params,
        param_oids,
    };
    for &pred in preds {
        if !eval_ast_expr(tree, pred, &env)?.is_truthy() {
            return Ok(false);
        }
    }
    Ok(true)
}

fn finish_joined_rows(
    plan: &CoordinatorJoinPlan,
    joined_rows: &[Vec<Option<String>>],
    tables: &[&ResolvedTable],
    table_col_offsets: &[usize],
) -> Result<Vec<Vec<Option<String>>>, PgError> {
    let mut rows_with_sort: Vec<SortedRowPair> = Vec::with_capacity(joined_rows.len());
    let mut seen_distinct = BTreeSet::new();
    let out_oids: Vec<u32> = plan.output_columns.iter().map(|c| c.type_oid).collect();

    for row in joined_rows {
        let env = EvalEnv::JoinedRow {
            row,
            tables,
            table_col_offsets,
            params: &plan.params,
            param_oids: &plan.param_oids,
        };
        let mut out_row = Vec::with_capacity(plan.output_nodes.len());
        for &node in &plan.output_nodes {
            out_row.push(eval_ast_expr(&plan.tree, node, &env)?.into_pg_text());
        }
        if plan.distinct {
            let key = canonical_row_key(&out_row, &out_oids);
            if !seen_distinct.insert(key) {
                continue;
            }
        }
        let mut sort_cells = Vec::with_capacity(plan.sort_keys.len());
        for sk in &plan.sort_keys {
            let cell = match sk.source {
                SortSource::Column(idx) => out_row.get(idx).cloned().flatten(),
                SortSource::Expr(expr_id) => {
                    eval_ast_expr(&plan.tree, expr_id, &env)?.into_pg_text()
                }
            };
            sort_cells.push(cell);
        }
        rows_with_sort.push((out_row, sort_cells));
    }

    if !plan.sort_keys.is_empty() {
        rows_with_sort.sort_by(|(_, sa), (_, sb)| {
            for (idx, sk) in plan.sort_keys.iter().enumerate() {
                let ca = sa.get(idx).and_then(Option::as_deref);
                let cb = sb.get(idx).and_then(Option::as_deref);
                let ord = compare_pg_cells(ca, cb, sk.type_oid, sk.descending, sk.nulls_first);
                if ord != Ordering::Equal {
                    return ord;
                }
            }
            Ordering::Equal
        });
    }

    let mut out: Vec<Vec<Option<String>>> = rows_with_sort.into_iter().map(|(r, _)| r).collect();
    apply_offset_limit(&mut out, plan.offset, plan.limit);
    Ok(out)
}

fn finish_joined_aggregates(
    plan: &CoordinatorJoinPlan,
    joined_rows: &[Vec<Option<String>>],
    tables: &[&ResolvedTable],
    table_col_offsets: &[usize],
) -> Result<Vec<Vec<Option<String>>>, PgError> {
    let is_grouped = !plan.group_nodes.is_empty();
    let mut group_bindings = Vec::with_capacity(plan.group_nodes.len());
    for (g_idx, &g_node) in plan.group_nodes.iter().enumerate() {
        let g_sql = render_expr(&plan.tree, g_node)?;
        let (tbl_alias, col_name) =
            extract_col_ref_names(&plan.tree, g_node).unwrap_or((None, g_sql.clone()));
        let g_oid = plan
            .group_type_oids
            .get(g_idx)
            .copied()
            .unwrap_or(type_oid::TEXT);
        group_bindings.push(GroupBinding {
            col_name,
            table_alias: tbl_alias,
            canonical_sql: g_sql,
            group_idx: g_idx,
            type_oid: g_oid,
        });
    }

    let mut groups_map: RawGroupMap = BTreeMap::new();
    let empty_key = Vec::new();
    if !is_grouped {
        groups_map.insert(
            empty_key.clone(),
            (
                Vec::new(),
                plan.agg_specs.iter().map(RawAggState::new).collect(),
            ),
        );
    }

    for row in joined_rows {
        let env = EvalEnv::JoinedRow {
            row,
            tables,
            table_col_offsets,
            params: &plan.params,
            param_oids: &plan.param_oids,
        };
        let (g_key, g_vals) = if is_grouped {
            let mut vals = Vec::with_capacity(plan.group_nodes.len());
            for &g_node in &plan.group_nodes {
                vals.push(eval_ast_expr(&plan.tree, g_node, &env)?.into_pg_text());
            }
            (canonical_row_key(&vals, &plan.group_type_oids), vals)
        } else {
            (empty_key.clone(), Vec::new())
        };
        let entry = groups_map.entry(g_key).or_insert_with(|| {
            (
                g_vals,
                plan.agg_specs.iter().map(RawAggState::new).collect(),
            )
        });
        for (agg_idx, spec) in plan.agg_specs.iter().enumerate() {
            if let Some(st) = entry.1.get_mut(agg_idx) {
                let arg_text = match spec.arg_node {
                    None => None,
                    Some(arg_id) => eval_ast_expr(&plan.tree, arg_id, &env)?.into_pg_text(),
                };
                st.ingest(arg_text.as_deref())?;
            }
        }
    }

    finalize_grouped_output(FinalizeGroupsArgs {
        groups: groups_map
            .into_values()
            .map(|(gv, states)| {
                let aggs = states
                    .iter()
                    .map(RawAggState::finalize)
                    .collect::<Result<Vec<_>, _>>()?;
                Ok((gv, aggs))
            })
            .collect::<Result<Vec<_>, PgError>>()?,
        agg_specs: &plan.agg_specs,
        tree: &plan.tree,
        output_nodes: &plan.output_nodes,
        having_node: plan.having_node,
        sort_keys: &plan.sort_keys,
        limit: plan.limit,
        offset: plan.offset,
        params: &plan.params,
        param_oids: &plan.param_oids,
        group_col_bindings: &group_bindings,
    })
}

// ---------------------------------------------------------------------------
// Exact PostgreSQL 19 Decimal & Type-Aware Ordering
// ---------------------------------------------------------------------------

/// Exact signed decimal (`digits * 10^(-scale)`) for lossless PG 19 `NUMERIC` arithmetic and
/// comparison (`data-structures-first`, zero `f64` rounding drift on integer/decimal `AVG`/`SUM`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PgDecimal {
    neg: bool,
    /// Unscaled non-negative integer value (e.g. `12345` with `scale = 2` means `123.45`).
    unscaled: i128,
    scale: u32,
}

impl PgDecimal {
    pub fn parse(input: &str) -> Result<Self, PgError> {
        let s = input.trim();
        if s.is_empty() {
            return Err(PgError::error(
                SqlState::new("22P02"),
                format!("invalid numeric value: \"{input}\""),
            ));
        }
        let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
            (true, r)
        } else if let Some(r) = s.strip_prefix('+') {
            (false, r)
        } else {
            (false, s)
        };
        let (int_part, frac_part) = match rest.find('.') {
            Some(dot) => (
                rest.get(..dot).unwrap_or_default(),
                rest.get(dot.saturating_add(1)..).unwrap_or_default(),
            ),
            None => (rest, ""),
        };
        let mut unscaled: i128 = 0;
        let mut scale: u32 = 0;
        let mut saw_digit = false;
        for b in int_part.bytes() {
            if !b.is_ascii_digit() {
                return Err(PgError::error(
                    SqlState::new("22P02"),
                    format!("invalid numeric value: \"{input}\""),
                ));
            }
            saw_digit = true;
            let d = i128::from(b.wrapping_sub(b'0'));
            unscaled = unscaled
                .checked_mul(10)
                .and_then(|v| v.checked_add(d))
                .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric overflow"))?;
        }
        for b in frac_part.bytes() {
            if !b.is_ascii_digit() {
                return Err(PgError::error(
                    SqlState::new("22P02"),
                    format!("invalid numeric value: \"{input}\""),
                ));
            }
            saw_digit = true;
            let d = i128::from(b.wrapping_sub(b'0'));
            unscaled = unscaled
                .checked_mul(10)
                .and_then(|v| v.checked_add(d))
                .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric overflow"))?;
            scale = scale
                .checked_add(1)
                .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric scale overflow"))?;
        }
        if !saw_digit {
            return Err(PgError::error(
                SqlState::new("22P02"),
                format!("invalid numeric value: \"{input}\""),
            ));
        }
        Ok(Self {
            neg: neg && unscaled != 0,
            unscaled,
            scale,
        })
    }

    pub fn from_i128(v: i128) -> Self {
        Self {
            neg: v < 0,
            unscaled: v.unsigned_abs().try_into().unwrap_or(i128::MAX),
            scale: 0,
        }
    }

    fn signed_at_scale(&self, target_scale: u32) -> Result<i128, PgError> {
        let mut val = self.unscaled;
        let diff = target_scale.saturating_sub(self.scale);
        for _ in 0..diff {
            val = val
                .checked_mul(10)
                .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric overflow"))?;
        }
        if self.neg {
            val.checked_neg()
                .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric overflow"))
        } else {
            Ok(val)
        }
    }

    pub fn add(&self, other: &Self) -> Result<Self, PgError> {
        let scale = self.scale.max(other.scale);
        let a = self.signed_at_scale(scale)?;
        let b = other.signed_at_scale(scale)?;
        let sum = a
            .checked_add(b)
            .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric overflow"))?;
        Ok(Self {
            neg: sum < 0,
            unscaled: i128::try_from(sum.unsigned_abs())
                .map_err(|_| PgError::error(SqlState::new("22003"), "numeric overflow"))?,
            scale,
        })
    }

    pub fn sub(&self, other: &Self) -> Result<Self, PgError> {
        let neg_other = Self {
            neg: !other.neg && other.unscaled != 0,
            unscaled: other.unscaled,
            scale: other.scale,
        };
        self.add(&neg_other)
    }

    pub fn mul(&self, other: &Self) -> Result<Self, PgError> {
        let prod = self
            .unscaled
            .checked_mul(other.unscaled)
            .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric overflow"))?;
        let scale = self
            .scale
            .checked_add(other.scale)
            .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric scale overflow"))?;
        Ok(Self {
            neg: (self.neg ^ other.neg) && prod != 0,
            unscaled: prod,
            scale,
        })
    }

    pub fn cmp_exact(&self, other: &Self) -> Ordering {
        if self.unscaled == 0 && other.unscaled == 0 {
            return Ordering::Equal;
        }
        if self.neg != other.neg {
            return if self.neg {
                Ordering::Less
            } else {
                Ordering::Greater
            };
        }
        let scale = self.scale.max(other.scale);
        if let (Ok(a), Ok(b)) = (self.signed_at_scale(scale), other.signed_at_scale(scale)) {
            return a.cmp(&b);
        }
        // Fallback if scaling overflows i128: compare string representations canonically.
        self.to_pg_string().cmp(&other.to_pg_string())
    }

    #[must_use]
    pub fn to_pg_string(&self) -> String {
        let raw = self.unscaled.to_string();
        let scale = usize::try_from(self.scale).unwrap_or(0);
        let prefix = if self.neg && self.unscaled != 0 {
            "-"
        } else {
            ""
        };
        if scale == 0 {
            return format!("{prefix}{raw}");
        }
        if raw.len() <= scale {
            let zeros = "0".repeat(scale.saturating_sub(raw.len()));
            format!("{prefix}0.{zeros}{raw}")
        } else {
            let split = raw.len().saturating_sub(scale);
            let int_s = raw.get(..split).unwrap_or("0");
            let frac_s = raw.get(split..).unwrap_or_default();
            format!("{prefix}{int_s}.{frac_s}")
        }
    }
}

/// Exact PostgreSQL 19 `NUMERIC` division of `sum / count` (`int8_avg` / `numeric_div`,
/// `REL_19_0 src/backend/utils/adt/numeric.c`) with half-away-from-zero rounding and PG's
/// `select_div_scale` display scale (minimum 16 fractional digits).
pub fn div_i128_pg_numeric(sum: i128, count: i128) -> Result<String, PgError> {
    if count == 0 {
        return Err(PgError::error(SqlState::new("22012"), "division by zero"));
    }
    let neg = (sum < 0) ^ (count < 0);
    let num: u128 = sum.unsigned_abs();
    let den: u128 = count.unsigned_abs();
    if num == 0 {
        let zeros = "0".repeat(PG_NUMERIC_MIN_DISPLAY_SCALE);
        return Ok(format!("0.{zeros}"));
    }

    let rscale = select_pg_div_scale(num, den, 0);
    format_u128_div_decimal(neg, num, den, rscale)
}

fn div_decimal_by_i128_pg_numeric(d: &PgDecimal, count: i128) -> Result<String, PgError> {
    if count == 0 {
        return Err(PgError::error(SqlState::new("22012"), "division by zero"));
    }
    let neg = d.neg ^ (count < 0);
    let num: u128 = d.unscaled.unsigned_abs();
    let mut den: u128 = count.unsigned_abs();
    for _ in 0..d.scale {
        den = den
            .checked_mul(10)
            .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric division overflow"))?;
    }
    let rscale = select_pg_div_scale(num, den, usize::try_from(d.scale).unwrap_or(0));
    format_u128_div_decimal(neg, num, den, rscale)
}

/// `select_div_scale` (`REL_19_0 src/backend/utils/adt/numeric.c`): ensures at least
/// `NUMERIC_MIN_SIG_DIGITS` (16) significant digits and at least `NUMERIC_MIN_DISPLAY_SCALE` (16)
/// fractional digits.
fn select_pg_div_scale(num: u128, den: u128, min_scale: usize) -> usize {
    let base = PG_NUMERIC_MIN_DISPLAY_SCALE.max(min_scale);
    if num >= den {
        return base;
    }
    // Count leading fractional zeros so result retains >= 16 significant digits.
    let mut scaled = num;
    let mut lead_zeros = 0usize;
    while scaled < den && lead_zeros < 64 {
        let Some(next) = scaled.checked_mul(10) else {
            break;
        };
        scaled = next;
        lead_zeros = lead_zeros.saturating_add(1);
    }
    base.max(PG_NUMERIC_MIN_SIG_DIGITS.saturating_add(lead_zeros))
}

fn format_u128_div_decimal(
    neg: bool,
    num: u128,
    den: u128,
    rscale: usize,
) -> Result<String, PgError> {
    let mut int_part = num.checked_div(den).unwrap_or(0);
    let mut rem = num.checked_rem(den).unwrap_or(0);
    let mut frac_digits: Vec<u8> = Vec::with_capacity(rscale);
    for _ in 0..rscale {
        let scaled = rem
            .checked_mul(10)
            .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric division overflow"))?;
        let digit = u8::try_from(scaled.checked_div(den).unwrap_or(0)).unwrap_or(0);
        rem = scaled.checked_rem(den).unwrap_or(0);
        frac_digits.push(digit);
    }
    // Round half away from zero (`2 * rem >= den`, matching PostgreSQL `div_var`).
    let round_up = rem
        .checked_mul(2)
        .map_or(rem >= den.checked_div(2).unwrap_or(0), |doubled| {
            doubled >= den
        });
    if round_up {
        let mut carry = true;
        for d in frac_digits.iter_mut().rev() {
            if !carry {
                break;
            }
            if *d < 9 {
                *d = d.saturating_add(1);
                carry = false;
            } else {
                *d = 0;
            }
        }
        if carry {
            int_part = int_part.saturating_add(1);
        }
    }
    let all_zero = int_part == 0 && frac_digits.iter().all(|&d| d == 0);
    let mut out = String::with_capacity(rscale.saturating_add(24));
    if neg && !all_zero {
        out.push('-');
    }
    out.push_str(&int_part.to_string());
    if !frac_digits.is_empty() {
        out.push('.');
        for d in frac_digits {
            out.push(char::from(b'0'.wrapping_add(d)));
        }
    }
    Ok(out)
}

/// Deterministic PG value ordering across types (`ORDER BY`, `MIN`, `MAX`).
#[must_use]
pub fn compare_pg_cells(
    a: Option<&str>,
    b: Option<&str>,
    type_oid: u32,
    descending: bool,
    nulls_first: bool,
) -> Ordering {
    match (a, b) {
        (None, None) => Ordering::Equal,
        (None, Some(_)) => {
            if nulls_first {
                Ordering::Less
            } else {
                Ordering::Greater
            }
        }
        (Some(_), None) => {
            if nulls_first {
                Ordering::Greater
            } else {
                Ordering::Less
            }
        }
        (Some(va), Some(vb)) => {
            let ord = compare_non_null_cells(va, vb, type_oid);
            if descending { ord.reverse() } else { ord }
        }
    }
}

#[must_use]
pub fn compare_non_null_cells(a: &str, b: &str, type_oid: u32) -> Ordering {
    match type_oid {
        type_oid::INT2 | type_oid::INT4 | type_oid::INT8 | type_oid::OID => {
            if let (Ok(ia), Ok(ib)) = (a.trim().parse::<i128>(), b.trim().parse::<i128>()) {
                return ia.cmp(&ib);
            }
            a.cmp(b)
        }
        type_oid::FLOAT4 | type_oid::FLOAT8 => {
            if let (Ok(fa), Ok(fb)) = (a.trim().parse::<f64>(), b.trim().parse::<f64>()) {
                return cmp_pg_f64(fa, fb);
            }
            a.cmp(b)
        }
        type_oid::NUMERIC => {
            if let (Ok(da), Ok(db)) = (PgDecimal::parse(a), PgDecimal::parse(b)) {
                return da.cmp_exact(&db);
            }
            a.cmp(b)
        }
        type_oid::BOOL => parse_pg_bool(a).cmp(&parse_pg_bool(b)),
        type_oid::BPCHAR => normalize_bpchar(a).cmp(normalize_bpchar(b)),
        _ => a.cmp(b),
    }
}

fn cmp_pg_f64(a: f64, b: f64) -> Ordering {
    match (a.is_nan(), b.is_nan()) {
        (true, true) => Ordering::Equal,
        (true, false) => Ordering::Greater,
        (false, true) => Ordering::Less,
        (false, false) => {
            let na = if a == 0.0 { 0.0 } else { a };
            let nb = if b == 0.0 { 0.0 } else { b };
            na.total_cmp(&nb)
        }
    }
}

fn parse_pg_bool(s: &str) -> bool {
    let t = s.trim();
    t.eq_ignore_ascii_case("t") || t.eq_ignore_ascii_case("true") || t == "1"
}

fn compare_rows_by_sort_keys(
    a: &[Option<String>],
    b: &[Option<String>],
    sort_keys: &[SortKeySpec],
) -> Ordering {
    for sk in sort_keys {
        let SortSource::Column(col) = sk.source else {
            continue;
        };
        let ca = a.get(col).and_then(Option::as_deref);
        let cb = b.get(col).and_then(Option::as_deref);
        let ord = compare_pg_cells(ca, cb, sk.type_oid, sk.descending, sk.nulls_first);
        if ord != Ordering::Equal {
            return ord;
        }
    }
    Ordering::Equal
}

/// Canonical PG-equality key encoding for `DISTINCT`, `GROUP BY`, `COUNT(DISTINCT)`, and hash
/// `JOIN` (`a =_pg b => key(a) == key(b)`).
fn canonical_cell_key(cell: Option<&str>, type_oid: u32) -> Vec<u8> {
    let Some(s) = cell else {
        return vec![0u8];
    };
    let mut out = vec![1u8];
    match type_oid {
        type_oid::INT2 | type_oid::INT4 | type_oid::INT8 | type_oid::OID => {
            if let Ok(n) = s.trim().parse::<i128>() {
                out.extend_from_slice(&n.to_be_bytes());
                return out;
            }
        }
        type_oid::NUMERIC => {
            if let Ok(norm) = normalize_numeric(s) {
                out.extend_from_slice(&norm);
                return out;
            }
        }
        type_oid::FLOAT4 | type_oid::FLOAT8 => {
            if let Ok(f) = s.trim().parse::<f64>() {
                out.extend_from_slice(&normalize_float8(f).to_be_bytes());
                return out;
            }
        }
        type_oid::BPCHAR => {
            out.extend_from_slice(normalize_bpchar(s));
            return out;
        }
        type_oid::BOOL => {
            out.push(u8::from(parse_pg_bool(s)));
            return out;
        }
        _ => {}
    }
    out.extend_from_slice(s.as_bytes());
    out
}

fn canonical_row_key(row: &[Option<String>], type_oids: &[u32]) -> Vec<u8> {
    let mut key = Vec::new();
    for (idx, cell) in row.iter().enumerate() {
        let oid = type_oids.get(idx).copied().unwrap_or(type_oid::TEXT);
        let part = canonical_cell_key(cell.as_deref(), oid);
        let len = u32::try_from(part.len()).unwrap_or(u32::MAX);
        key.extend_from_slice(&len.to_be_bytes());
        key.extend_from_slice(&part);
    }
    key
}

// ---------------------------------------------------------------------------
// Strictly Iterative Expression Evaluator (HAVING, post-join WHERE, SELECT)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone)]
enum PgScalar {
    Null,
    Bool(bool),
    Int(i128),
    Numeric(PgDecimal),
    Float(f64),
    Text(String),
}

impl PgScalar {
    fn from_text(s: &str, oid: u32) -> Self {
        match oid {
            type_oid::BOOL => Self::Bool(parse_pg_bool(s)),
            type_oid::INT2 | type_oid::INT4 | type_oid::INT8 | type_oid::OID => s
                .trim()
                .parse::<i128>()
                .map_or_else(|_| Self::Text(s.to_owned()), Self::Int),
            type_oid::NUMERIC => {
                PgDecimal::parse(s).map_or_else(|_| Self::Text(s.to_owned()), Self::Numeric)
            }
            type_oid::FLOAT4 | type_oid::FLOAT8 => s
                .trim()
                .parse::<f64>()
                .map_or_else(|_| Self::Text(s.to_owned()), Self::Float),
            _ => Self::Text(s.to_owned()),
        }
    }

    fn from_pg_value(v: &PgValue, oid: u32) -> Self {
        match v {
            PgValue::Bool(b) => Self::Bool(*b),
            PgValue::Int4(n) => Self::Int(i128::from(*n)),
            PgValue::Int8(n) => Self::Int(i128::from(*n)),
            PgValue::Oid(n) => Self::Int(i128::from(*n)),
            PgValue::Numeric(s) => {
                PgDecimal::parse(s).map_or_else(|_| Self::Text(s.clone()), Self::Numeric)
            }
            PgValue::Text(s) => Self::from_text(s, oid),
            PgValue::Char(c) => Self::Text(char::from(*c).to_string()),
            PgValue::Timestamp(ts) => Self::Int(i128::from(*ts)),
            PgValue::Unknown(s) => Self::from_text(s, oid),
            PgValue::Array(_) => Self::Null,
        }
    }

    fn is_truthy(&self) -> bool {
        matches!(self, Self::Bool(true))
    }

    fn into_pg_text(self) -> Option<String> {
        match self {
            Self::Null => None,
            Self::Bool(b) => Some(if b { "t" } else { "f" }.to_owned()),
            Self::Int(n) => Some(n.to_string()),
            Self::Numeric(d) => Some(d.to_pg_string()),
            Self::Float(f) => Some(f.to_string()),
            Self::Text(s) => Some(s),
        }
    }

    fn as_decimal(&self) -> Option<PgDecimal> {
        match self {
            Self::Int(n) => Some(PgDecimal::from_i128(*n)),
            Self::Numeric(d) => Some(d.clone()),
            Self::Text(s) => PgDecimal::parse(s).ok(),
            _ => None,
        }
    }

    fn as_f64(&self) -> Option<f64> {
        match self {
            Self::Float(f) => Some(*f),
            Self::Int(n) => Some(i128_to_f64_lossless_or_approx(*n)),
            Self::Numeric(d) => d.to_pg_string().parse::<f64>().ok(),
            Self::Text(s) => s.trim().parse::<f64>().ok(),
            _ => None,
        }
    }
}

enum EvalEnv<'a> {
    Grouped {
        group_vals: &'a [Option<String>],
        group_bindings: &'a [GroupBinding],
        agg_specs: &'a [AggSpec],
        agg_vals: &'a [PgScalar],
        params: &'a [Option<PgValue>],
        param_oids: &'a [u32],
    },
    JoinedRow {
        row: &'a [Option<String>],
        tables: &'a [&'a ResolvedTable],
        table_col_offsets: &'a [usize],
        params: &'a [Option<PgValue>],
        param_oids: &'a [u32],
    },
}

enum EvalTask {
    Visit(NodeId),
    FinishUnaryOp(String),
    FinishBinaryOp(String),
    FinishBool {
        op: BoolOp,
        arity: usize,
    },
    FinishNullTest {
        is_not_null: bool,
    },
    FinishBoolTest {
        kind: i32,
    },
    FinishInList {
        negated: bool,
        arity: usize,
    },
    FinishBetween {
        kind: AExprKind,
    },
    FinishDistinct {
        negated: bool,
    },
    FinishCoalesce {
        arity: usize,
    },
    FinishCase {
        has_arg: bool,
        when_count: usize,
        has_default: bool,
    },
    FinishCast {
        target_oid: u32,
    },
    FinishScalarFunc {
        name: String,
        arity: usize,
    },
}

/// Strictly iterative stack-machine evaluator for PostgreSQL AST expressions (`CLAUDE.md §11`).
fn eval_ast_expr(tree: &Tree, root: NodeId, env: &EvalEnv<'_>) -> Result<PgScalar, PgError> {
    let step_limit = tree_step_limit(tree).saturating_mul(2);
    let mut tasks: Vec<EvalTask> = vec![EvalTask::Visit(root)];
    let mut values: Vec<PgScalar> = Vec::new();
    let mut steps = 0usize;

    while let Some(task) = tasks.pop() {
        steps = steps.saturating_add(1);
        if steps > step_limit {
            return Err(feature_not_supported(
                "expression evaluation exceeded step bound",
            ));
        }
        match task {
            EvalTask::Visit(id) => {
                // Fast check for aggregate match in Grouped env.
                if let EvalEnv::Grouped {
                    agg_specs,
                    agg_vals,
                    ..
                } = env
                    && let Ok(Node::FuncCall(fc)) = tree.get(id)
                    && func_call_name(tree, fc).is_some_and(is_supported_agg_name)
                {
                    let key = render_expr(tree, id)?;
                    if let Some(pos) = agg_specs.iter().position(|a| a.canonical_key == key)
                        && let Some(val) = agg_vals.get(pos)
                    {
                        values.push(val.clone());
                        continue;
                    }
                }
                let node = tree
                    .get(id)
                    .map_err(|_| internal_err("missing expression node"))?;
                match node {
                    Node::NullConst { .. } => values.push(PgScalar::Null),
                    Node::AConst { val, .. } => values.push(match val {
                        Val::Integer(n) => PgScalar::Int(i128::from(*n)),
                        Val::Float(s) => {
                            if let Ok(n) = s.parse::<i128>() {
                                PgScalar::Int(n)
                            } else if let Ok(d) = PgDecimal::parse(s) {
                                PgScalar::Numeric(d)
                            } else if let Ok(f) = s.parse::<f64>() {
                                PgScalar::Float(f)
                            } else {
                                PgScalar::Text(s.clone())
                            }
                        }
                        Val::Boolean(b) => PgScalar::Bool(*b),
                        Val::String(s) => PgScalar::Text(s.clone()),
                    }),
                    Node::ParamRef { number, .. } => {
                        let idx = usize::try_from(*number)
                            .ok()
                            .and_then(|n| n.checked_sub(1))
                            .ok_or_else(|| internal_err("invalid parameter number"))?;
                        let (params, oids) = match env {
                            EvalEnv::Grouped {
                                params, param_oids, ..
                            }
                            | EvalEnv::JoinedRow {
                                params, param_oids, ..
                            } => (*params, *param_oids),
                        };
                        let oid = oids.get(idx).copied().unwrap_or(type_oid::TEXT);
                        let scalar = match params.get(idx).and_then(Option::as_ref) {
                            None => PgScalar::Null,
                            Some(v) => PgScalar::from_pg_value(v, oid),
                        };
                        values.push(scalar);
                    }
                    Node::ColumnRef { .. } => {
                        let scalar = resolve_col_value(tree, id, env)?;
                        values.push(scalar);
                    }
                    Node::AExprOp {
                        name,
                        lexpr: None,
                        rexpr: Some(r),
                        ..
                    } => {
                        let op = op_name_string(tree, name)?;
                        tasks.push(EvalTask::FinishUnaryOp(op));
                        tasks.push(EvalTask::Visit(*r));
                    }
                    Node::AExprOp {
                        name,
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        let op = op_name_string(tree, name)?;
                        tasks.push(EvalTask::FinishBinaryOp(op));
                        tasks.push(EvalTask::Visit(*r));
                        tasks.push(EvalTask::Visit(*l));
                    }
                    Node::AExpr {
                        kind: AExprKind::In,
                        name,
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        let negated = op_name_eq(tree, name, "<>");
                        let Node::List(items) = tree
                            .get(*r)
                            .map_err(|_| internal_err("IN rhs is not List"))?
                        else {
                            return Err(feature_not_supported("unsupported IN expression"));
                        };
                        let rhs_nodes: Vec<NodeId> = items.iter().flatten().copied().collect();
                        tasks.push(EvalTask::FinishInList {
                            negated,
                            arity: rhs_nodes.len(),
                        });
                        for &item in rhs_nodes.iter().rev() {
                            tasks.push(EvalTask::Visit(item));
                        }
                        tasks.push(EvalTask::Visit(*l));
                    }
                    Node::AExpr {
                        kind:
                            kind @ (AExprKind::Between
                            | AExprKind::NotBetween
                            | AExprKind::BetweenSym
                            | AExprKind::NotBetweenSym),
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        let Node::List(items) = tree
                            .get(*r)
                            .map_err(|_| internal_err("BETWEEN rhs is not List"))?
                        else {
                            return Err(feature_not_supported("unsupported BETWEEN expression"));
                        };
                        let (Some(&Some(lo)), Some(&Some(hi))) = (items.first(), items.get(1))
                        else {
                            return Err(feature_not_supported("malformed BETWEEN bounds"));
                        };
                        tasks.push(EvalTask::FinishBetween { kind: *kind });
                        tasks.push(EvalTask::Visit(hi));
                        tasks.push(EvalTask::Visit(lo));
                        tasks.push(EvalTask::Visit(*l));
                    }
                    Node::AExpr {
                        kind: AExprKind::Distinct | AExprKind::NotDistinct,
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        tasks.push(EvalTask::FinishDistinct {
                            negated: matches!(
                                node,
                                Node::AExpr {
                                    kind: AExprKind::NotDistinct,
                                    ..
                                }
                            ),
                        });
                        tasks.push(EvalTask::Visit(*r));
                        tasks.push(EvalTask::Visit(*l));
                    }
                    Node::AExpr {
                        kind: AExprKind::Like | AExprKind::ILike,
                        name,
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        let is_ilike = matches!(
                            node,
                            Node::AExpr {
                                kind: AExprKind::ILike,
                                ..
                            }
                        );
                        let negated =
                            op_name_eq(tree, name, "!~~") || op_name_eq(tree, name, "!~~*");
                        let tag = match (is_ilike, negated) {
                            (false, false) => "__like",
                            (false, true) => "__not_like",
                            (true, false) => "__ilike",
                            (true, true) => "__not_ilike",
                        };
                        tasks.push(EvalTask::FinishBinaryOp(tag.to_owned()));
                        tasks.push(EvalTask::Visit(*r));
                        tasks.push(EvalTask::Visit(*l));
                    }
                    Node::BoolExpr { boolop, args, .. } => {
                        tasks.push(EvalTask::FinishBool {
                            op: *boolop,
                            arity: args.len(),
                        });
                        for &arg in args.iter().rev() {
                            tasks.push(EvalTask::Visit(arg));
                        }
                    }
                    Node::NullTest {
                        arg: Some(a),
                        nulltesttype,
                        ..
                    } => {
                        tasks.push(EvalTask::FinishNullTest {
                            is_not_null: *nulltesttype == 1,
                        });
                        tasks.push(EvalTask::Visit(*a));
                    }
                    Node::BooleanTest {
                        arg: Some(a),
                        booltesttype,
                        ..
                    } => {
                        tasks.push(EvalTask::FinishBoolTest {
                            kind: *booltesttype,
                        });
                        tasks.push(EvalTask::Visit(*a));
                    }
                    Node::CoalesceExpr { args, .. } => {
                        tasks.push(EvalTask::FinishCoalesce { arity: args.len() });
                        for &arg in args.iter().rev() {
                            tasks.push(EvalTask::Visit(arg));
                        }
                    }
                    Node::CaseExpr {
                        arg,
                        args,
                        defresult,
                        ..
                    } => {
                        tasks.push(EvalTask::FinishCase {
                            has_arg: arg.is_some(),
                            when_count: args.len(),
                            has_default: defresult.is_some(),
                        });
                        if let Some(d) = defresult {
                            tasks.push(EvalTask::Visit(*d));
                        }
                        for &w_id in args.iter().rev() {
                            let Node::CaseWhen {
                                expr: Some(we),
                                result: Some(wr),
                                ..
                            } = tree
                                .get(w_id)
                                .map_err(|_| internal_err("missing CaseWhen"))?
                            else {
                                return Err(feature_not_supported("malformed CASE WHEN"));
                            };
                            tasks.push(EvalTask::Visit(*wr));
                            tasks.push(EvalTask::Visit(*we));
                        }
                        if let Some(a) = arg {
                            tasks.push(EvalTask::Visit(*a));
                        }
                    }
                    Node::TypeCast {
                        arg: Some(a),
                        type_name: Some(tn),
                        ..
                    } => {
                        let target_oid = resolve_type_name_oid(tree, *tn);
                        tasks.push(EvalTask::FinishCast { target_oid });
                        tasks.push(EvalTask::Visit(*a));
                    }
                    Node::FuncCall(fc) => {
                        let fname = func_call_name(tree, fc)
                            .ok_or_else(|| feature_not_supported("unnamed function call"))?
                            .to_ascii_lowercase();
                        tasks.push(EvalTask::FinishScalarFunc {
                            name: fname,
                            arity: fc.args.len(),
                        });
                        for &arg in fc.args.iter().rev() {
                            tasks.push(EvalTask::Visit(arg));
                        }
                    }
                    _ => {
                        return Err(feature_not_supported(
                            "unsupported expression inside distributed gather evaluation",
                        ));
                    }
                }
            }
            EvalTask::FinishUnaryOp(op) => {
                let v = values
                    .pop()
                    .ok_or_else(|| internal_err("eval stack underflow"))?;
                let res = match (op.as_str(), v) {
                    (_, PgScalar::Null) => PgScalar::Null,
                    ("-", PgScalar::Int(n)) => PgScalar::Int(n.checked_neg().ok_or_else(|| {
                        PgError::error(SqlState::new("22003"), "integer overflow")
                    })?),
                    ("-", PgScalar::Numeric(d)) => PgScalar::Numeric(PgDecimal {
                        neg: !d.neg && d.unscaled != 0,
                        unscaled: d.unscaled,
                        scale: d.scale,
                    }),
                    ("-", PgScalar::Float(f)) => PgScalar::Float(-f),
                    ("+", x) => x,
                    _ => {
                        return Err(feature_not_supported(format!(
                            "unsupported unary op '{op}'"
                        )));
                    }
                };
                values.push(res);
            }
            EvalTask::FinishBinaryOp(op) => {
                let rhs = values
                    .pop()
                    .ok_or_else(|| internal_err("eval stack underflow"))?;
                let lhs = values
                    .pop()
                    .ok_or_else(|| internal_err("eval stack underflow"))?;
                values.push(eval_binary_op(&op, lhs, rhs)?);
            }
            EvalTask::FinishBool { op, arity } => {
                let start = values
                    .len()
                    .checked_sub(arity)
                    .ok_or_else(|| internal_err("bool stack underflow"))?;
                let args: Vec<PgScalar> = values.drain(start..).collect();
                let res = match op {
                    BoolOp::Not => match args.first() {
                        Some(PgScalar::Bool(b)) => PgScalar::Bool(!b),
                        _ => PgScalar::Null,
                    },
                    BoolOp::And => {
                        let mut saw_null = false;
                        let mut saw_false = false;
                        for a in args {
                            match a {
                                PgScalar::Bool(false) => {
                                    saw_false = true;
                                    break;
                                }
                                PgScalar::Bool(true) => {}
                                _ => saw_null = true,
                            }
                        }
                        if saw_false {
                            PgScalar::Bool(false)
                        } else if saw_null {
                            PgScalar::Null
                        } else {
                            PgScalar::Bool(true)
                        }
                    }
                    BoolOp::Or => {
                        let mut saw_null = false;
                        let mut saw_true = false;
                        for a in args {
                            match a {
                                PgScalar::Bool(true) => {
                                    saw_true = true;
                                    break;
                                }
                                PgScalar::Bool(false) => {}
                                _ => saw_null = true,
                            }
                        }
                        if saw_true {
                            PgScalar::Bool(true)
                        } else if saw_null {
                            PgScalar::Null
                        } else {
                            PgScalar::Bool(false)
                        }
                    }
                };
                values.push(res);
            }
            EvalTask::FinishNullTest { is_not_null } => {
                let v = values
                    .pop()
                    .ok_or_else(|| internal_err("nulltest stack underflow"))?;
                let is_null = matches!(v, PgScalar::Null);
                values.push(PgScalar::Bool(if is_not_null { !is_null } else { is_null }));
            }
            EvalTask::FinishBoolTest { kind } => {
                let v = values
                    .pop()
                    .ok_or_else(|| internal_err("booltest stack underflow"))?;
                let res = match kind {
                    0 => matches!(v, PgScalar::Bool(true)),
                    1 => !matches!(v, PgScalar::Bool(true)),
                    2 => matches!(v, PgScalar::Bool(false)),
                    3 => !matches!(v, PgScalar::Bool(false)),
                    4 => matches!(v, PgScalar::Null),
                    5 => !matches!(v, PgScalar::Null),
                    _ => return Err(feature_not_supported("unsupported boolean test")),
                };
                values.push(PgScalar::Bool(res));
            }
            EvalTask::FinishInList { negated, arity } => {
                let start = values
                    .len()
                    .checked_sub(arity)
                    .ok_or_else(|| internal_err("IN stack underflow"))?;
                let items: Vec<PgScalar> = values.drain(start..).collect();
                let lhs = values
                    .pop()
                    .ok_or_else(|| internal_err("IN lhs stack underflow"))?;
                if matches!(lhs, PgScalar::Null) {
                    values.push(PgScalar::Null);
                    continue;
                }
                let mut matched = false;
                let mut saw_null = false;
                for item in items {
                    if matches!(item, PgScalar::Null) {
                        saw_null = true;
                        continue;
                    }
                    if cmp_scalars(&lhs, &item) == Ordering::Equal {
                        matched = true;
                        break;
                    }
                }
                let out = if matched {
                    PgScalar::Bool(!negated)
                } else if saw_null {
                    PgScalar::Null
                } else {
                    PgScalar::Bool(negated)
                };
                values.push(out);
            }
            EvalTask::FinishBetween { kind } => {
                let hi = values
                    .pop()
                    .ok_or_else(|| internal_err("BETWEEN stack underflow"))?;
                let lo = values
                    .pop()
                    .ok_or_else(|| internal_err("BETWEEN stack underflow"))?;
                let val = values
                    .pop()
                    .ok_or_else(|| internal_err("BETWEEN stack underflow"))?;
                let (a, b) = if matches!(kind, AExprKind::BetweenSym | AExprKind::NotBetweenSym)
                    && !matches!(lo, PgScalar::Null)
                    && !matches!(hi, PgScalar::Null)
                    && cmp_scalars(&lo, &hi) == Ordering::Greater
                {
                    (hi, lo)
                } else {
                    (lo, hi)
                };
                let ge = eval_binary_op(">=", val.clone(), a)?;
                let le = eval_binary_op("<=", val, b)?;
                let inside = match (ge, le) {
                    (PgScalar::Bool(false), _) | (_, PgScalar::Bool(false)) => {
                        PgScalar::Bool(false)
                    }
                    (PgScalar::Bool(true), PgScalar::Bool(true)) => PgScalar::Bool(true),
                    _ => PgScalar::Null,
                };
                let final_val = if matches!(kind, AExprKind::NotBetween | AExprKind::NotBetweenSym)
                {
                    match inside {
                        PgScalar::Bool(flag) => PgScalar::Bool(!flag),
                        _ => PgScalar::Null,
                    }
                } else {
                    inside
                };
                values.push(final_val);
            }
            EvalTask::FinishDistinct { negated } => {
                let rhs = values
                    .pop()
                    .ok_or_else(|| internal_err("DISTINCT stack underflow"))?;
                let lhs = values
                    .pop()
                    .ok_or_else(|| internal_err("DISTINCT stack underflow"))?;
                let eq = match (&lhs, &rhs) {
                    (PgScalar::Null, PgScalar::Null) => true,
                    (PgScalar::Null, _) | (_, PgScalar::Null) => false,
                    _ => cmp_scalars(&lhs, &rhs) == Ordering::Equal,
                };
                values.push(PgScalar::Bool(if negated { eq } else { !eq }));
            }
            EvalTask::FinishCoalesce { arity } => {
                let start = values
                    .len()
                    .checked_sub(arity)
                    .ok_or_else(|| internal_err("COALESCE stack underflow"))?;
                let args: Vec<PgScalar> = values.drain(start..).collect();
                let picked = args
                    .into_iter()
                    .find(|v| !matches!(v, PgScalar::Null))
                    .unwrap_or(PgScalar::Null);
                values.push(picked);
            }
            EvalTask::FinishCase {
                has_arg,
                when_count,
                has_default,
            } => {
                let total = usize::from(has_arg)
                    .saturating_add(when_count.saturating_mul(2))
                    .saturating_add(usize::from(has_default));
                let start = values
                    .len()
                    .checked_sub(total)
                    .ok_or_else(|| internal_err("CASE stack underflow"))?;
                let mut slice: Vec<PgScalar> = values.drain(start..).collect();
                let default_val = if has_default {
                    slice.pop().unwrap_or(PgScalar::Null)
                } else {
                    PgScalar::Null
                };
                let mut iter = slice.into_iter();
                let base_arg = if has_arg { iter.next() } else { None };
                let mut chosen = None;
                for _ in 0..when_count {
                    let w_cond = iter.next().unwrap_or(PgScalar::Null);
                    let w_res = iter.next().unwrap_or(PgScalar::Null);
                    let matched = match &base_arg {
                        Some(b) => {
                            !matches!(b, PgScalar::Null)
                                && !matches!(w_cond, PgScalar::Null)
                                && cmp_scalars(b, &w_cond) == Ordering::Equal
                        }
                        None => w_cond.is_truthy(),
                    };
                    if matched {
                        chosen = Some(w_res);
                        break;
                    }
                }
                values.push(chosen.unwrap_or(default_val));
            }
            EvalTask::FinishCast { target_oid } => {
                let v = values
                    .pop()
                    .ok_or_else(|| internal_err("CAST stack underflow"))?;
                let out = match v {
                    PgScalar::Null => PgScalar::Null,
                    other => match other.into_pg_text() {
                        None => PgScalar::Null,
                        Some(s) => PgScalar::from_text(&s, target_oid),
                    },
                };
                values.push(out);
            }
            EvalTask::FinishScalarFunc { name, arity } => {
                let start = values
                    .len()
                    .checked_sub(arity)
                    .ok_or_else(|| internal_err("func stack underflow"))?;
                let args: Vec<PgScalar> = values.drain(start..).collect();
                let out = match (name.as_str(), args.as_slice()) {
                    ("abs", [PgScalar::Null]) => PgScalar::Null,
                    ("abs", [PgScalar::Int(n)]) => PgScalar::Int(n.abs()),
                    ("abs", [PgScalar::Float(f)]) => PgScalar::Float(f.abs()),
                    ("abs", [PgScalar::Numeric(d)]) => PgScalar::Numeric(PgDecimal {
                        neg: false,
                        unscaled: d.unscaled,
                        scale: d.scale,
                    }),
                    ("lower", [PgScalar::Text(s)]) => PgScalar::Text(s.to_lowercase()),
                    ("upper", [PgScalar::Text(s)]) => PgScalar::Text(s.to_uppercase()),
                    ("length" | "char_length", [PgScalar::Text(s)]) => {
                        PgScalar::Int(i128::try_from(s.chars().count()).unwrap_or(0))
                    }
                    ("round", [PgScalar::Numeric(d)]) => {
                        let rounded = round_decimal(d, 0)?;
                        PgScalar::Numeric(rounded)
                    }
                    ("round", [PgScalar::Numeric(d), PgScalar::Int(places)]) => {
                        let p = usize::try_from(*places).unwrap_or(0);
                        let rounded = round_decimal(d, p)?;
                        PgScalar::Numeric(rounded)
                    }
                    ("round", [PgScalar::Null, ..]) => PgScalar::Null,
                    _ => {
                        return Err(feature_not_supported(format!(
                            "scalar function '{name}' is not supported inside distributed gather coordinator evaluation"
                        )));
                    }
                };
                values.push(out);
            }
        }
    }
    values
        .pop()
        .ok_or_else(|| internal_err("expression evaluation yielded no value"))
}

fn round_decimal(d: &PgDecimal, places: usize) -> Result<PgDecimal, PgError> {
    let cur_scale = usize::try_from(d.scale).unwrap_or(0);
    if cur_scale <= places {
        return Ok(d.clone());
    }
    let drop = cur_scale.saturating_sub(places);
    let mut div: u128 = 1;
    for _ in 0..drop {
        div = div
            .checked_mul(10)
            .ok_or_else(|| PgError::error(SqlState::new("22003"), "numeric round overflow"))?;
    }
    let raw = d.unscaled.unsigned_abs();
    let mut q = raw.checked_div(div).unwrap_or(0);
    let rem = raw.checked_rem(div).unwrap_or(0);
    if rem.saturating_mul(2) >= div {
        q = q.saturating_add(1);
    }
    let unscaled = i128::try_from(q)
        .map_err(|_| PgError::error(SqlState::new("22003"), "numeric round overflow"))?;
    Ok(PgDecimal {
        neg: d.neg && unscaled != 0,
        unscaled,
        scale: u32::try_from(places).unwrap_or(0),
    })
}

fn resolve_col_value(tree: &Tree, id: NodeId, env: &EvalEnv<'_>) -> Result<PgScalar, PgError> {
    let (qual, col_name) = extract_col_ref_names(tree, id)
        .ok_or_else(|| feature_not_supported("unsupported column reference in gather"))?;
    match env {
        EvalEnv::Grouped {
            group_vals,
            group_bindings,
            ..
        } => {
            for b in *group_bindings {
                let col_match = b.col_name.eq_ignore_ascii_case(&col_name);
                let qual_match = match (&qual, &b.table_alias) {
                    (Some(q), Some(ba)) => q.eq_ignore_ascii_case(ba),
                    (None, _) => true,
                    (Some(_), None) => true,
                };
                if col_match && qual_match {
                    let cell = group_vals.get(b.group_idx).and_then(Option::as_deref);
                    return Ok(match cell {
                        None => PgScalar::Null,
                        Some(s) => PgScalar::from_text(s, b.type_oid),
                    });
                }
            }
            Err(PgError::error(
                SqlState::new("42803"),
                format!(
                    "column \"{col_name}\" must appear in the GROUP BY clause or be used in an aggregate function"
                ),
            ))
        }
        EvalEnv::JoinedRow {
            row,
            tables,
            table_col_offsets,
            ..
        } => {
            for (t_idx, tbl) in tables.iter().enumerate() {
                if let Some(ref q) = qual
                    && !q.eq_ignore_ascii_case(&tbl.alias)
                    && !q.eq_ignore_ascii_case(&tbl.rel_name)
                {
                    continue;
                }
                if let Some((c_idx, col)) = tbl.find_col(&col_name) {
                    let offset = table_col_offsets.get(t_idx).copied().unwrap_or(0);
                    let cell = row
                        .get(offset.saturating_add(c_idx))
                        .and_then(Option::as_deref);
                    return Ok(match cell {
                        None => PgScalar::Null,
                        Some(s) => PgScalar::from_text(s, col.type_oid),
                    });
                }
            }
            Err(PgError::error(
                SqlState::new("42703"),
                format!("column \"{col_name}\" does not exist"),
            ))
        }
    }
}

fn eval_binary_op(op: &str, lhs: PgScalar, rhs: PgScalar) -> Result<PgScalar, PgError> {
    if matches!(lhs, PgScalar::Null) || matches!(rhs, PgScalar::Null) {
        return Ok(PgScalar::Null);
    }
    match op {
        "=" => Ok(PgScalar::Bool(cmp_scalars(&lhs, &rhs) == Ordering::Equal)),
        "<>" | "!=" => Ok(PgScalar::Bool(cmp_scalars(&lhs, &rhs) != Ordering::Equal)),
        "<" => Ok(PgScalar::Bool(cmp_scalars(&lhs, &rhs) == Ordering::Less)),
        "<=" => Ok(PgScalar::Bool(cmp_scalars(&lhs, &rhs) != Ordering::Greater)),
        ">" => Ok(PgScalar::Bool(cmp_scalars(&lhs, &rhs) == Ordering::Greater)),
        ">=" => Ok(PgScalar::Bool(cmp_scalars(&lhs, &rhs) != Ordering::Less)),
        "+" => eval_arith_add(lhs, rhs),
        "-" => eval_arith_sub(lhs, rhs),
        "*" => eval_arith_mul(lhs, rhs),
        "/" => eval_arith_div(lhs, rhs),
        "%" => match (lhs, rhs) {
            (PgScalar::Int(a), PgScalar::Int(b)) => {
                if b == 0 {
                    return Err(PgError::error(SqlState::new("22012"), "division by zero"));
                }
                Ok(PgScalar::Int(a.checked_rem(b).unwrap_or(0)))
            }
            _ => Err(feature_not_supported("modulo on non-integers in gather")),
        },
        "||" => Ok(PgScalar::Text(format!(
            "{}{}",
            lhs.into_pg_text().unwrap_or_default(),
            rhs.into_pg_text().unwrap_or_default()
        ))),
        "__like" | "__not_like" | "__ilike" | "__not_ilike" => {
            let text = lhs.into_pg_text().unwrap_or_default();
            let pat = rhs.into_pg_text().unwrap_or_default();
            let ci = op == "__ilike" || op == "__not_ilike";
            let neg = op == "__not_like" || op == "__not_ilike";
            let matched = pg_like_match(&text, &pat, ci);
            Ok(PgScalar::Bool(if neg { !matched } else { matched }))
        }
        _ => Err(feature_not_supported(format!(
            "operator '{op}' is not supported inside distributed gather coordinator evaluation"
        ))),
    }
}

fn eval_arith_add(lhs: PgScalar, rhs: PgScalar) -> Result<PgScalar, PgError> {
    match (&lhs, &rhs) {
        (PgScalar::Int(a), PgScalar::Int(b)) => {
            Ok(PgScalar::Int(a.checked_add(*b).ok_or_else(|| {
                PgError::error(SqlState::new("22003"), "integer overflow")
            })?))
        }
        (PgScalar::Float(_), _) | (_, PgScalar::Float(_)) => {
            let a = lhs.as_f64().ok_or_else(|| internal_err("non-numeric +"))?;
            let b = rhs.as_f64().ok_or_else(|| internal_err("non-numeric +"))?;
            Ok(PgScalar::Float(a + b))
        }
        _ => {
            let a = lhs
                .as_decimal()
                .ok_or_else(|| internal_err("non-numeric +"))?;
            let b = rhs
                .as_decimal()
                .ok_or_else(|| internal_err("non-numeric +"))?;
            Ok(PgScalar::Numeric(a.add(&b)?))
        }
    }
}

fn eval_arith_sub(lhs: PgScalar, rhs: PgScalar) -> Result<PgScalar, PgError> {
    match (&lhs, &rhs) {
        (PgScalar::Int(a), PgScalar::Int(b)) => {
            Ok(PgScalar::Int(a.checked_sub(*b).ok_or_else(|| {
                PgError::error(SqlState::new("22003"), "integer overflow")
            })?))
        }
        (PgScalar::Float(_), _) | (_, PgScalar::Float(_)) => {
            let a = lhs.as_f64().ok_or_else(|| internal_err("non-numeric -"))?;
            let b = rhs.as_f64().ok_or_else(|| internal_err("non-numeric -"))?;
            Ok(PgScalar::Float(a - b))
        }
        _ => {
            let a = lhs
                .as_decimal()
                .ok_or_else(|| internal_err("non-numeric -"))?;
            let b = rhs
                .as_decimal()
                .ok_or_else(|| internal_err("non-numeric -"))?;
            Ok(PgScalar::Numeric(a.sub(&b)?))
        }
    }
}

fn eval_arith_mul(lhs: PgScalar, rhs: PgScalar) -> Result<PgScalar, PgError> {
    match (&lhs, &rhs) {
        (PgScalar::Int(a), PgScalar::Int(b)) => {
            Ok(PgScalar::Int(a.checked_mul(*b).ok_or_else(|| {
                PgError::error(SqlState::new("22003"), "integer overflow")
            })?))
        }
        (PgScalar::Float(_), _) | (_, PgScalar::Float(_)) => {
            let a = lhs.as_f64().ok_or_else(|| internal_err("non-numeric *"))?;
            let b = rhs.as_f64().ok_or_else(|| internal_err("non-numeric *"))?;
            Ok(PgScalar::Float(a * b))
        }
        _ => {
            let a = lhs
                .as_decimal()
                .ok_or_else(|| internal_err("non-numeric *"))?;
            let b = rhs
                .as_decimal()
                .ok_or_else(|| internal_err("non-numeric *"))?;
            Ok(PgScalar::Numeric(a.mul(&b)?))
        }
    }
}

fn eval_arith_div(lhs: PgScalar, rhs: PgScalar) -> Result<PgScalar, PgError> {
    match (&lhs, &rhs) {
        (PgScalar::Int(a), PgScalar::Int(b)) => {
            if *b == 0 {
                return Err(PgError::error(SqlState::new("22012"), "division by zero"));
            }
            Ok(PgScalar::Int(a.checked_div(*b).ok_or_else(|| {
                PgError::error(SqlState::new("22003"), "integer division overflow")
            })?))
        }
        (PgScalar::Float(_), _) | (_, PgScalar::Float(_)) => {
            let a = lhs.as_f64().ok_or_else(|| internal_err("non-numeric /"))?;
            let b = rhs.as_f64().ok_or_else(|| internal_err("non-numeric /"))?;
            if b == 0.0 {
                return Err(PgError::error(SqlState::new("22012"), "division by zero"));
            }
            Ok(PgScalar::Float(a / b))
        }
        _ => {
            let a = lhs
                .as_decimal()
                .ok_or_else(|| internal_err("non-numeric /"))?;
            let b = rhs
                .as_decimal()
                .ok_or_else(|| internal_err("non-numeric /"))?;
            if b.unscaled == 0 {
                return Err(PgError::error(SqlState::new("22012"), "division by zero"));
            }
            let scale = a.scale.max(b.scale);
            let na = a.signed_at_scale(scale)?;
            let nb = b.signed_at_scale(scale)?;
            let s = div_i128_pg_numeric(na, nb)?;
            Ok(PgScalar::Numeric(PgDecimal::parse(&s)?))
        }
    }
}

fn cmp_scalars(a: &PgScalar, b: &PgScalar) -> Ordering {
    match (a, b) {
        (PgScalar::Int(x), PgScalar::Int(y)) => x.cmp(y),
        (PgScalar::Bool(x), PgScalar::Bool(y)) => x.cmp(y),
        (PgScalar::Numeric(x), PgScalar::Numeric(y)) => x.cmp_exact(y),
        (PgScalar::Int(x), PgScalar::Numeric(y)) => PgDecimal::from_i128(*x).cmp_exact(y),
        (PgScalar::Numeric(x), PgScalar::Int(y)) => x.cmp_exact(&PgDecimal::from_i128(*y)),
        (PgScalar::Float(x), PgScalar::Float(y)) => cmp_pg_f64(*x, *y),
        (PgScalar::Float(x), other) => other
            .as_f64()
            .map_or(Ordering::Equal, |y| cmp_pg_f64(*x, y)),
        (other, PgScalar::Float(y)) => other
            .as_f64()
            .map_or(Ordering::Equal, |x| cmp_pg_f64(x, *y)),
        (PgScalar::Text(x), PgScalar::Text(y)) => x.cmp(y),
        _ => {
            let sa = a.clone().into_pg_text().unwrap_or_default();
            let sb = b.clone().into_pg_text().unwrap_or_default();
            sa.cmp(&sb)
        }
    }
}

/// Iterative two-pointer SQL `LIKE` / `ILIKE` matcher (`CLAUDE.md §11`, zero recursion).
fn pg_like_match(text: &str, pattern: &str, case_insensitive: bool) -> bool {
    let t: Vec<char> = if case_insensitive {
        text.chars().map(|c| c.to_ascii_lowercase()).collect()
    } else {
        text.chars().collect()
    };
    let p: Vec<char> = if case_insensitive {
        pattern.chars().map(|c| c.to_ascii_lowercase()).collect()
    } else {
        pattern.chars().collect()
    };
    let (mut ti, mut pi) = (0usize, 0usize);
    let mut star_pi: Option<usize> = None;
    let mut star_ti: usize = 0;

    while ti < t.len() {
        let p_ch = p.get(pi).copied();
        if p_ch == Some('%') {
            star_pi = Some(pi);
            pi = pi.saturating_add(1);
            star_ti = ti;
        } else if p_ch == Some('_') || p_ch == t.get(ti).copied() {
            ti = ti.saturating_add(1);
            pi = pi.saturating_add(1);
        } else if let Some(sp) = star_pi {
            pi = sp.saturating_add(1);
            star_ti = star_ti.saturating_add(1);
            ti = star_ti;
        } else {
            return false;
        }
    }
    while p.get(pi).copied() == Some('%') {
        pi = pi.saturating_add(1);
    }
    pi == p.len()
}

// ---------------------------------------------------------------------------
// AST Inspection, Table/Join Resolution, & Iterative SQL Rendering
// ---------------------------------------------------------------------------

fn extract_from_tables_and_joins(
    tree: &Tree,
    from_clause: &[NodeId],
    catalog: &dyn Relations,
) -> Result<(Vec<ResolvedTable>, Vec<JoinEdgeSpec>), PgError> {
    let mut tables = Vec::new();
    let mut edges = Vec::new();

    for (item_idx, &item_id) in from_clause.iter().enumerate() {
        let before_len = tables.len();
        walk_from_item(tree, item_id, catalog, &mut tables, &mut edges)?;
        if item_idx > 0 && tables.len() > before_len {
            // Comma-separated FROM item -> implicit INNER CROSS JOIN.
            edges.push(JoinEdgeSpec {
                kind: GatherJoinKind::Inner,
                right_table_idx: before_len,
                equi_keys: Vec::new(),
                residual_on: Vec::new(),
            });
        }
    }
    Ok((tables, edges))
}

fn walk_from_item(
    tree: &Tree,
    root: NodeId,
    catalog: &dyn Relations,
    tables: &mut Vec<ResolvedTable>,
    edges: &mut Vec<JoinEdgeSpec>,
) -> Result<(), PgError> {
    enum FromStep {
        Visit(NodeId),
        FinishJoin {
            kind: GatherJoinKind,
            quals: Option<NodeId>,
            right_idx: usize,
        },
    }
    let limit = tree_step_limit(tree);
    let mut steps = 0usize;
    let mut stack = vec![FromStep::Visit(root)];

    while let Some(step) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            return Err(feature_not_supported("FROM clause exceeded walk bound"));
        }
        match step {
            FromStep::Visit(id) => {
                let node = tree
                    .get(id)
                    .map_err(|_| internal_err("missing FROM node"))?;
                match node {
                    Node::RangeVar {
                        schemaname,
                        relname,
                        alias,
                        ..
                    } => {
                        let resolved = resolve_range_var(
                            tree,
                            schemaname.as_deref(),
                            relname,
                            *alias,
                            catalog,
                        )?;
                        tables.push(resolved);
                    }
                    Node::JoinExpr {
                        jointype,
                        larg: Some(l),
                        rarg: Some(r),
                        quals,
                        ..
                    } => {
                        let kind = match *jointype {
                            0 => GatherJoinKind::Inner,
                            1 => GatherJoinKind::Left,
                            _ => {
                                return Err(feature_not_supported(
                                    "only INNER JOIN and LEFT JOIN are supported across range groups",
                                ));
                            }
                        };
                        // Support left-deep join chains (`r` must be a RangeVar).
                        let right_idx = count_range_vars_iterative(tree, *l)?;
                        let right_abs = tables.len().saturating_add(right_idx);
                        stack.push(FromStep::FinishJoin {
                            kind,
                            quals: *quals,
                            right_idx: right_abs,
                        });
                        stack.push(FromStep::Visit(*r));
                        stack.push(FromStep::Visit(*l));
                    }
                    _ => {
                        return Err(feature_not_supported(
                            "unsupported FROM item in distributed read",
                        ));
                    }
                }
            }
            FromStep::FinishJoin {
                kind,
                quals,
                right_idx,
            } => {
                let mut equi_keys = Vec::new();
                let mut residual_on = Vec::new();
                if let Some(q) = quals {
                    for conj in split_and_conjuncts(tree, q) {
                        if let Some(eq) = extract_join_equi_pair(tree, conj, tables, right_idx)? {
                            equi_keys.push(eq);
                        } else {
                            residual_on.push(conj);
                        }
                    }
                }
                edges.push(JoinEdgeSpec {
                    kind,
                    right_table_idx: right_idx,
                    equi_keys,
                    residual_on,
                });
            }
        }
    }
    Ok(())
}

fn count_range_vars_iterative(tree: &Tree, root: NodeId) -> Result<usize, PgError> {
    let limit = tree_step_limit(tree);
    let mut stack = vec![root];
    let mut count = 0usize;
    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            return Err(feature_not_supported("FROM join tree too deep"));
        }
        match tree
            .get(id)
            .map_err(|_| internal_err("missing FROM node"))?
        {
            Node::RangeVar { .. } => count = count.saturating_add(1),
            Node::JoinExpr {
                larg: Some(l),
                rarg: Some(r),
                ..
            } => {
                stack.push(*r);
                stack.push(*l);
            }
            _ => return Err(feature_not_supported("unsupported FROM join operand")),
        }
    }
    Ok(count)
}

fn resolve_range_var(
    tree: &Tree,
    schema: Option<&str>,
    relname: &str,
    alias_node: Option<NodeId>,
    catalog: &dyn Relations,
) -> Result<ResolvedTable, PgError> {
    let ns_name = schema.unwrap_or("public");
    let ns_oid = catalog.namespace(ns_name).ok_or_else(|| {
        PgError::error(
            SqlState::new("3F000"),
            format!("schema \"{ns_name}\" does not exist"),
        )
    })?;
    let oid = catalog.relation(ns_oid, relname).ok_or_else(|| {
        PgError::error(
            SqlState::new("42P01"),
            format!("relation \"{relname}\" does not exist"),
        )
    })?;
    let columns = catalog.columns(oid);
    let pk_attnums = catalog.primary_key(oid);
    let mut pk_pairs = Vec::with_capacity(pk_attnums.len());
    for &att in &pk_attnums {
        if let Some(idx) = att.checked_sub(1)
            && let Some(col) = columns.get(idx)
            && let Ok(att16) = u16::try_from(att)
        {
            pk_pairs.push((att16, col.type_oid));
        }
    }
    let key_map = KeyMap::derive_for_pk(&pk_pairs).unwrap_or(KeyMap::Local);
    let alias = match alias_node {
        Some(aid) => match tree.get(aid) {
            Ok(Node::Alias { aliasname, .. }) => aliasname.clone(),
            _ => relname.to_owned(),
        },
        None => relname.to_owned(),
    };
    Ok(ResolvedTable {
        oid,
        schema_name: ns_name.to_owned(),
        rel_name: relname.to_owned(),
        alias,
        columns,
        pk_attnums,
        key_map,
    })
}

fn extract_join_equi_pair(
    tree: &Tree,
    expr_id: NodeId,
    tables: &[ResolvedTable],
    right_idx: usize,
) -> Result<Option<(usize, usize, usize, u32)>, PgError> {
    let Ok(Node::AExprOp {
        name,
        lexpr: Some(l),
        rexpr: Some(r),
        ..
    }) = tree.get(expr_id)
    else {
        return Ok(None);
    };
    if !op_name_eq(tree, name, "=") {
        return Ok(None);
    }
    let Some((lt, lc, l_oid)) =
        resolve_col_ref_in_tables(tree, *l, tables, right_idx.saturating_add(1))?
    else {
        return Ok(None);
    };
    let Some((rt, rc, r_oid)) =
        resolve_col_ref_in_tables(tree, *r, tables, right_idx.saturating_add(1))?
    else {
        return Ok(None);
    };
    let cmp_oid = common_compare_oid(l_oid, r_oid);
    if lt < right_idx && rt == right_idx {
        Ok(Some((lt, lc, rc, cmp_oid)))
    } else if rt < right_idx && lt == right_idx {
        Ok(Some((rt, rc, lc, cmp_oid)))
    } else {
        Ok(None)
    }
}

fn common_compare_oid(a: u32, b: u32) -> u32 {
    if a == b {
        return a;
    }
    if matches!(a, type_oid::INT2 | type_oid::INT4 | type_oid::INT8)
        && matches!(b, type_oid::INT2 | type_oid::INT4 | type_oid::INT8)
    {
        return type_oid::INT8;
    }
    if matches!(a, type_oid::FLOAT4 | type_oid::FLOAT8)
        || matches!(b, type_oid::FLOAT4 | type_oid::FLOAT8)
    {
        return type_oid::FLOAT8;
    }
    if a == type_oid::NUMERIC || b == type_oid::NUMERIC {
        return type_oid::NUMERIC;
    }
    a
}

fn resolve_col_ref_in_tables(
    tree: &Tree,
    expr_id: NodeId,
    tables: &[ResolvedTable],
    visible_len: usize,
) -> Result<Option<(usize, usize, u32)>, PgError> {
    let Some((qual, col_name)) = extract_col_ref_names(tree, expr_id) else {
        return Ok(None);
    };
    let mut found = None;
    for (t_idx, tbl) in tables.iter().take(visible_len).enumerate() {
        if let Some(ref q) = qual
            && !q.eq_ignore_ascii_case(&tbl.alias)
            && !q.eq_ignore_ascii_case(&tbl.rel_name)
        {
            continue;
        }
        if let Some((c_idx, col)) = tbl.find_col(&col_name) {
            if found.is_some() {
                return Err(PgError::error(
                    SqlState::new("42702"),
                    format!("column reference \"{col_name}\" is ambiguous"),
                ));
            }
            found = Some((t_idx, c_idx, col.type_oid));
        }
    }
    Ok(found)
}

fn split_and_conjuncts(tree: &Tree, root: NodeId) -> Vec<NodeId> {
    let limit = tree_step_limit(tree);
    let mut out = Vec::new();
    let mut stack = vec![root];
    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            out.push(id);
            break;
        }
        if let Ok(Node::BoolExpr {
            boolop: BoolOp::And,
            args,
            ..
        }) = tree.get(id)
        {
            for &arg in args.iter().rev() {
                stack.push(arg);
            }
        } else {
            out.push(id);
        }
    }
    out
}

fn collect_referenced_tables(
    tree: &Tree,
    root: NodeId,
    tables: &[ResolvedTable],
) -> Result<BTreeSet<usize>, PgError> {
    let limit = tree_step_limit(tree);
    let mut refs = BTreeSet::new();
    let mut stack = vec![root];
    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            break;
        }
        let Ok(node) = tree.get(id) else {
            continue;
        };
        if matches!(node, Node::ColumnRef { .. }) {
            if let Some((ti, _, _)) = resolve_col_ref_in_tables(tree, id, tables, tables.len())? {
                refs.insert(ti);
            }
        } else {
            push_node_children(node, &mut stack);
        }
    }
    Ok(refs)
}

fn expand_select_targets(
    tree: &Tree,
    target_list: &[NodeId],
    tables: &[ResolvedTable],
) -> Result<Vec<ExpandedTarget>, PgError> {
    let mut out = Vec::new();
    for &tid in target_list {
        let Node::ResTarget {
            name,
            indirection,
            val: Some(val_id),
            ..
        } = tree
            .get(tid)
            .map_err(|_| internal_err("missing ResTarget"))?
        else {
            return Err(feature_not_supported("unsupported SELECT target"));
        };
        if !indirection.is_empty() {
            return Err(feature_not_supported("target indirection not supported"));
        }
        if let Ok(Node::ColumnRef { fields, .. }) = tree.get(*val_id)
            && fields
                .last()
                .and_then(|&id| tree.get(id).ok())
                .is_some_and(|n| matches!(n, Node::AStar))
        {
            let qual = if fields.len() == 2 {
                fields.first().and_then(|&id| match tree.get(id).ok() {
                    Some(Node::String(s)) => Some(s.as_str()),
                    _ => None,
                })
            } else {
                None
            };
            for (ti, tbl) in tables.iter().enumerate() {
                if let Some(q) = qual
                    && !q.eq_ignore_ascii_case(&tbl.alias)
                    && !q.eq_ignore_ascii_case(&tbl.rel_name)
                {
                    continue;
                }
                for (ci, col) in tbl.columns.iter().enumerate() {
                    out.push(ExpandedTarget {
                        alias: col.name.clone(),
                        node: *val_id,
                        star_col: Some((ti, ci)),
                    });
                }
            }
            continue;
        }
        let alias = match name {
            Some(explicit) => explicit.clone(),
            None => figure_colname(tree, *val_id),
        };
        out.push(ExpandedTarget {
            alias,
            node: *val_id,
            star_col: None,
        });
    }
    Ok(out)
}

fn figure_colname(tree: &Tree, expr_id: NodeId) -> String {
    match tree.get(expr_id) {
        Ok(Node::ColumnRef { fields, .. }) => fields
            .last()
            .and_then(|&id| match tree.get(id).ok() {
                Some(Node::String(s)) => Some(s.clone()),
                _ => None,
            })
            .unwrap_or_else(|| "?column?".to_owned()),
        Ok(Node::FuncCall(fc)) => func_call_name(tree, fc)
            .unwrap_or("?column?")
            .to_ascii_lowercase(),
        Ok(Node::TypeCast { arg: Some(a), .. }) => match tree.get(*a) {
            Ok(Node::ColumnRef { fields, .. }) => fields
                .last()
                .and_then(|&id| match tree.get(id).ok() {
                    Some(Node::String(s)) => Some(s.clone()),
                    _ => None,
                })
                .unwrap_or_else(|| "?column?".to_owned()),
            Ok(Node::FuncCall(fc)) => func_call_name(tree, fc)
                .unwrap_or("?column?")
                .to_ascii_lowercase(),
            _ => "?column?".to_owned(),
        },
        _ => "?column?".to_owned(),
    }
}

fn collect_aggs(
    tree: &Tree,
    root: NodeId,
    tables: &[ResolvedTable],
    param_oids: &[u32],
    out: &mut Vec<AggSpec>,
) -> Result<(), PgError> {
    let limit = tree_step_limit(tree);
    let mut stack = vec![root];
    let mut steps = 0usize;
    while let Some(id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            return Err(feature_not_supported("aggregate walk exceeded bound"));
        }
        let Ok(node) = tree.get(id) else {
            continue;
        };
        if let Node::FuncCall(fc) = node
            && let Some(fname) = func_call_name(tree, fc)
            && is_supported_agg_name(fname)
        {
            let lower = fname.to_ascii_lowercase();
            let op = match lower.as_str() {
                "count" if fc.agg_star => GatherAggOp::CountStar,
                "count" => GatherAggOp::Count,
                "sum" => GatherAggOp::Sum,
                "min" => GatherAggOp::Min,
                "max" => GatherAggOp::Max,
                "avg" => GatherAggOp::Avg,
                _ => {
                    return Err(feature_not_supported(format!(
                        "aggregate '{fname}' is not supported across range groups"
                    )));
                }
            };
            let arg_node = fc.args.first().copied();
            let (arg_sql, arg_type_oid) = match arg_node {
                None => (None, type_oid::INT8),
                Some(a_id) => {
                    let sql = render_expr(tree, a_id)?;
                    let (oid, _) = infer_expr_type(tree, a_id, tables, param_oids)?;
                    (Some(sql), oid)
                }
            };
            let result_type_oid = match op {
                GatherAggOp::CountStar | GatherAggOp::Count => type_oid::INT8,
                GatherAggOp::Sum => match arg_type_oid {
                    type_oid::INT2 | type_oid::INT4 => type_oid::INT8,
                    type_oid::INT8 | type_oid::NUMERIC => type_oid::NUMERIC,
                    type_oid::FLOAT4 => type_oid::FLOAT4,
                    type_oid::FLOAT8 => type_oid::FLOAT8,
                    other => other,
                },
                GatherAggOp::Avg => match arg_type_oid {
                    type_oid::FLOAT4 | type_oid::FLOAT8 => type_oid::FLOAT8,
                    _ => type_oid::NUMERIC,
                },
                GatherAggOp::Min | GatherAggOp::Max => arg_type_oid,
            };
            let canonical_key = render_expr(tree, id)?;
            if !out.iter().any(|a| a.canonical_key == canonical_key) {
                out.push(AggSpec {
                    op,
                    distinct: fc.agg_distinct,
                    arg_node,
                    arg_sql,
                    arg_type_oid,
                    result_type_oid,
                    canonical_key,
                });
            }
            // Do not descend into aggregate arguments for nested aggregates (forbidden by SQL).
            continue;
        }
        push_node_children(node, &mut stack);
    }
    Ok(())
}

fn infer_expr_type(
    tree: &Tree,
    root: NodeId,
    tables: &[ResolvedTable],
    param_oids: &[u32],
) -> Result<(u32, i32), PgError> {
    let limit = tree_step_limit(tree);
    let mut cur = root;
    let mut steps = 0usize;
    loop {
        steps = steps.saturating_add(1);
        if steps > limit {
            return Ok((type_oid::TEXT, -1));
        }
        let node = tree
            .get(cur)
            .map_err(|_| internal_err("missing expr node for type inference"))?;
        match node {
            Node::ColumnRef { .. } => {
                if let Some((ti, ci, oid)) =
                    resolve_col_ref_in_tables(tree, cur, tables, tables.len())?
                {
                    let tmod = tables
                        .get(ti)
                        .and_then(|t| t.columns.get(ci))
                        .map_or(-1, |c| c.typmod);
                    return Ok((oid, tmod));
                }
                return Ok((type_oid::TEXT, -1));
            }
            Node::AConst { val, .. } => {
                return Ok(match val {
                    Val::Integer(_) => (type_oid::INT4, -1),
                    Val::Float(_) => (type_oid::NUMERIC, -1),
                    Val::Boolean(_) => (type_oid::BOOL, -1),
                    Val::String(_) => (type_oid::TEXT, -1),
                });
            }
            Node::NullConst { .. } => return Ok((type_oid::TEXT, -1)),
            Node::ParamRef { number, .. } => {
                let idx = usize::try_from(*number)
                    .ok()
                    .and_then(|n| n.checked_sub(1))
                    .unwrap_or(0);
                return Ok((param_oids.get(idx).copied().unwrap_or(type_oid::TEXT), -1));
            }
            Node::TypeCast {
                type_name: Some(tn),
                ..
            } => return Ok((resolve_type_name_oid(tree, *tn), -1)),
            Node::FuncCall(fc) => {
                let Some(name) = func_call_name(tree, fc) else {
                    return Ok((type_oid::TEXT, -1));
                };
                let lower = name.to_ascii_lowercase();
                match lower.as_str() {
                    "count" => return Ok((type_oid::INT8, -1)),
                    "sum" => {
                        if let Some(&arg) = fc.args.first() {
                            let (a_oid, _) = infer_leaf_type(tree, arg, tables, param_oids);
                            return Ok(match a_oid {
                                type_oid::INT2 | type_oid::INT4 => (type_oid::INT8, -1),
                                type_oid::INT8 | type_oid::NUMERIC => (type_oid::NUMERIC, -1),
                                type_oid::FLOAT4 => (type_oid::FLOAT4, -1),
                                type_oid::FLOAT8 => (type_oid::FLOAT8, -1),
                                other => (other, -1),
                            });
                        }
                        return Ok((type_oid::INT8, -1));
                    }
                    "avg" => {
                        if let Some(&arg) = fc.args.first() {
                            let (a_oid, _) = infer_leaf_type(tree, arg, tables, param_oids);
                            return Ok(if matches!(a_oid, type_oid::FLOAT4 | type_oid::FLOAT8) {
                                (type_oid::FLOAT8, -1)
                            } else {
                                (type_oid::NUMERIC, -1)
                            });
                        }
                        return Ok((type_oid::NUMERIC, -1));
                    }
                    "min" | "max" => {
                        if let Some(&arg) = fc.args.first() {
                            cur = arg;
                            continue;
                        }
                        return Ok((type_oid::TEXT, -1));
                    }
                    "length" | "char_length" => return Ok((type_oid::INT4, -1)),
                    "lower" | "upper" => return Ok((type_oid::TEXT, -1)),
                    _ => return Ok((type_oid::TEXT, -1)),
                }
            }
            Node::AExprOp {
                name,
                lexpr: Some(l),
                rexpr: Some(r),
                ..
            } => {
                if op_name_eq(tree, name, "=")
                    || op_name_eq(tree, name, "<>")
                    || op_name_eq(tree, name, "!=")
                    || op_name_eq(tree, name, "<")
                    || op_name_eq(tree, name, "<=")
                    || op_name_eq(tree, name, ">")
                    || op_name_eq(tree, name, ">=")
                {
                    return Ok((type_oid::BOOL, -1));
                }
                if op_name_eq(tree, name, "||") {
                    return Ok((type_oid::TEXT, -1));
                }
                let (lo, _) = infer_leaf_type(tree, *l, tables, param_oids);
                let (ro, _) = infer_leaf_type(tree, *r, tables, param_oids);
                return Ok((common_compare_oid(lo, ro), -1));
            }
            Node::BoolExpr { .. } | Node::NullTest { .. } | Node::BooleanTest { .. } => {
                return Ok((type_oid::BOOL, -1));
            }
            Node::CoalesceExpr { args, .. } => {
                if let Some(&first) = args.first() {
                    cur = first;
                    continue;
                }
                return Ok((type_oid::TEXT, -1));
            }
            Node::CaseExpr {
                args, defresult, ..
            } => {
                if let Some(d) = defresult {
                    cur = *d;
                    continue;
                }
                if let Some(&w) = args.first()
                    && let Ok(Node::CaseWhen {
                        result: Some(r), ..
                    }) = tree.get(w)
                {
                    cur = *r;
                    continue;
                }
                return Ok((type_oid::TEXT, -1));
            }
            _ => return Ok((type_oid::TEXT, -1)),
        }
    }
}

fn infer_leaf_type(
    tree: &Tree,
    id: NodeId,
    tables: &[ResolvedTable],
    param_oids: &[u32],
) -> (u32, i32) {
    match tree.get(id) {
        Ok(Node::ColumnRef { .. }) => {
            if let Ok(Some((ti, ci, oid))) =
                resolve_col_ref_in_tables(tree, id, tables, tables.len())
            {
                let tmod = tables
                    .get(ti)
                    .and_then(|t| t.columns.get(ci))
                    .map_or(-1, |c| c.typmod);
                (oid, tmod)
            } else {
                (type_oid::TEXT, -1)
            }
        }
        Ok(Node::AConst { val, .. }) => match val {
            Val::Integer(_) => (type_oid::INT4, -1),
            Val::Float(_) => (type_oid::NUMERIC, -1),
            Val::Boolean(_) => (type_oid::BOOL, -1),
            Val::String(_) => (type_oid::TEXT, -1),
        },
        Ok(Node::ParamRef { number, .. }) => {
            let idx = usize::try_from(*number)
                .ok()
                .and_then(|n| n.checked_sub(1))
                .unwrap_or(0);
            (param_oids.get(idx).copied().unwrap_or(type_oid::TEXT), -1)
        }
        Ok(Node::TypeCast {
            type_name: Some(tn),
            ..
        }) => (resolve_type_name_oid(tree, *tn), -1),
        Ok(Node::FuncCall(fc)) => match func_call_name(tree, fc)
            .map(str::to_ascii_lowercase)
            .as_deref()
        {
            Some("count") => (type_oid::INT8, -1),
            Some("avg") => (type_oid::NUMERIC, -1),
            Some("sum") => (type_oid::INT8, -1),
            _ => (type_oid::TEXT, -1),
        },
        _ => (type_oid::TEXT, -1),
    }
}

fn resolve_direct_column_origin(
    tree: &Tree,
    expr_id: NodeId,
    tables: &[ResolvedTable],
) -> Option<(u32, i16)> {
    let (ti, ci, _) = resolve_col_ref_in_tables(tree, expr_id, tables, tables.len()).ok()??;
    let tbl = tables.get(ti)?;
    let att = i16::try_from(ci.saturating_add(1)).ok()?;
    Some((tbl.oid, att))
}

fn make_wire_col(
    name: String,
    table_oid: u32,
    attnum: i16,
    type_oid: u32,
    type_mod: i32,
) -> WireColumnDesc {
    let type_len = match type_oid {
        type_oid::BOOL | type_oid::CHAR => 1,
        type_oid::INT2 => 2,
        type_oid::INT4 | type_oid::OID | type_oid::FLOAT4 | type_oid::DATE => 4,
        type_oid::INT8
        | type_oid::FLOAT8
        | type_oid::TIMESTAMP
        | type_oid::TIMESTAMPTZ
        | type_oid::TIME => 8,
        type_oid::UUID | type_oid::INTERVAL => 16,
        _ => -1,
    };
    WireColumnDesc {
        name,
        table_oid,
        attnum,
        type_oid,
        type_len,
        type_mod,
        format: 0,
    }
}

fn resolve_type_name_oid(tree: &Tree, tn_id: NodeId) -> u32 {
    let Ok(Node::TypeName {
        names,
        type_oid: oid,
        ..
    }) = tree.get(tn_id)
    else {
        return type_oid::TEXT;
    };
    if *oid != 0 {
        return *oid;
    }
    let last = names.last().and_then(|&id| match tree.get(id).ok() {
        Some(Node::String(s)) => Some(s.as_str()),
        _ => None,
    });
    match last.map(str::to_ascii_lowercase).as_deref() {
        Some("bool" | "boolean") => type_oid::BOOL,
        Some("int2" | "smallint") => type_oid::INT2,
        Some("int4" | "int" | "integer") => type_oid::INT4,
        Some("int8" | "bigint") => type_oid::INT8,
        Some("float4" | "real") => type_oid::FLOAT4,
        Some("float8" | "double precision") => type_oid::FLOAT8,
        Some("numeric" | "decimal") => type_oid::NUMERIC,
        Some("oid") => type_oid::OID,
        Some("varchar" | "character varying") => type_oid::VARCHAR,
        Some("bpchar" | "char" | "character") => type_oid::BPCHAR,
        Some("timestamp" | "timestamp without time zone") => type_oid::TIMESTAMP,
        Some("timestamptz" | "timestamp with time zone") => type_oid::TIMESTAMPTZ,
        _ => type_oid::TEXT,
    }
}

fn extract_col_ref_names(tree: &Tree, id: NodeId) -> Option<(Option<String>, String)> {
    let Node::ColumnRef { fields, .. } = tree.get(id).ok()? else {
        return None;
    };
    match fields.as_slice() {
        [only] => match tree.get(*only).ok()? {
            Node::String(c) => Some((None, c.clone())),
            _ => None,
        },
        [tbl, col] => match (tree.get(*tbl).ok()?, tree.get(*col).ok()?) {
            (Node::String(t), Node::String(c)) => Some((Some(t.clone()), c.clone())),
            _ => None,
        },
        _ => None,
    }
}

fn extract_positional_sort_index(
    tree: &Tree,
    expr: NodeId,
    output_len: usize,
) -> Result<Option<usize>, PgError> {
    if let Ok(Node::AConst {
        val: Val::Integer(n),
        ..
    }) = tree.get(expr)
    {
        let idx = usize::try_from(*n)
            .ok()
            .and_then(|v| v.checked_sub(1))
            .filter(|&i| i < output_len)
            .ok_or_else(|| {
                PgError::error(
                    SqlState::new("42P10"),
                    format!("ORDER BY position {n} is not in select list"),
                )
            })?;
        return Ok(Some(idx));
    }
    Ok(None)
}

fn match_output_alias(tree: &Tree, expr: NodeId, targets: &[ExpandedTarget]) -> Option<usize> {
    let (None, name) = extract_col_ref_names(tree, expr)? else {
        return None;
    };
    targets
        .iter()
        .position(|t| t.alias.eq_ignore_ascii_case(&name))
}

fn resolve_positional_or_alias_node(
    tree: &Tree,
    node: NodeId,
    targets: &[ExpandedTarget],
) -> Result<NodeId, PgError> {
    if let Ok(Node::AConst {
        val: Val::Integer(n),
        ..
    }) = tree.get(node)
    {
        let idx = usize::try_from(*n)
            .ok()
            .and_then(|v| v.checked_sub(1))
            .and_then(|i| targets.get(i))
            .ok_or_else(|| {
                PgError::error(
                    SqlState::new("42P10"),
                    format!("GROUP BY position {n} is not in select list"),
                )
            })?;
        return Ok(idx.node);
    }
    if let Some(idx) = match_output_alias(tree, node, targets)
        && let Some(t) = targets.get(idx)
    {
        return Ok(t.node);
    }
    Ok(node)
}

struct ResolveSortTargetArgs<'a> {
    tree: &'a Tree,
    expr: NodeId,
    tables: &'a [ResolvedTable],
    targets: &'a [ExpandedTarget],
    output_columns: &'a [WireColumnDesc],
    param_oids: &'a [u32],
    distinct: bool,
}

fn resolve_row_sort_target(
    args: ResolveSortTargetArgs<'_>,
    shard_select_items: &mut Vec<String>,
    col_type_oids: &mut Vec<u32>,
) -> Result<(usize, u32), PgError> {
    let ResolveSortTargetArgs {
        tree,
        expr,
        tables,
        targets,
        output_columns,
        param_oids,
        distinct,
    } = args;
    if let Some(pos_idx) = extract_positional_sort_index(tree, expr, output_columns.len())? {
        let oid = output_columns
            .get(pos_idx)
            .map_or(type_oid::TEXT, |c| c.type_oid);
        return Ok((pos_idx, oid));
    }
    if let Some(alias_idx) = match_output_alias(tree, expr, targets) {
        let oid = output_columns
            .get(alias_idx)
            .map_or(type_oid::TEXT, |c| c.type_oid);
        return Ok((alias_idx, oid));
    }
    let rendered = render_expr(tree, expr)?;
    if let Some(existing) = shard_select_items.iter().position(|s| s == &rendered) {
        let oid = col_type_oids
            .get(existing)
            .copied()
            .unwrap_or(type_oid::TEXT);
        return Ok((existing, oid));
    }
    if distinct {
        return Err(PgError::error(
            SqlState::new("42P10"),
            "for SELECT DISTINCT, ORDER BY expressions must appear in select list",
        ));
    }
    let (oid, _) = infer_expr_type(tree, expr, tables, param_oids)?;
    let hidden_idx = shard_select_items.len();
    shard_select_items.push(rendered);
    col_type_oids.push(oid);
    Ok((hidden_idx, oid))
}

fn eval_limit_or_offset(
    tree: &Tree,
    node_opt: Option<NodeId>,
    params: &[Option<PgValue>],
    clause: &str,
    neg_sqlstate: &'static str,
) -> Result<Option<usize>, PgError> {
    let Some(node_id) = node_opt else {
        return Ok(None);
    };
    let val_i64: Option<i64> = match tree
        .get(node_id)
        .map_err(|_| internal_err("missing LIMIT/OFFSET node"))?
    {
        Node::NullConst { .. } => None,
        Node::AConst {
            val: Val::Integer(n),
            ..
        } => Some(i64::from(*n)),
        Node::AConst {
            val: Val::Float(s), ..
        } => Some(s.parse::<i64>().map_err(|_| {
            PgError::error(
                SqlState::new("22003"),
                format!("{clause} value out of range"),
            )
        })?),
        Node::AExprOp {
            name,
            lexpr: None,
            rexpr: Some(r),
            ..
        } if op_name_eq(tree, name, "-") => match tree.get(*r) {
            Ok(Node::AConst {
                val: Val::Integer(n),
                ..
            }) => Some(i64::from(*n).saturating_neg()),
            _ => {
                return Err(feature_not_supported(format!(
                    "dynamic {clause} expression is not supported in distributed gather"
                )));
            }
        },
        Node::ParamRef { number, .. } => {
            let idx = usize::try_from(*number)
                .ok()
                .and_then(|n| n.checked_sub(1))
                .ok_or_else(|| internal_err("invalid LIMIT/OFFSET parameter index"))?;
            match params.get(idx).and_then(Option::as_ref) {
                None => None,
                Some(PgValue::Int4(n)) => Some(i64::from(*n)),
                Some(PgValue::Int8(n)) => Some(*n),
                _ => {
                    return Err(PgError::error(
                        SqlState::new("42804"),
                        format!("argument of {clause} must be type bigint"),
                    ));
                }
            }
        }
        _ => {
            return Err(feature_not_supported(format!(
                "non-constant {clause} expression is not supported in distributed gather"
            )));
        }
    };
    match val_i64 {
        None => Ok(None),
        Some(n) if n < 0 => Err(PgError::error(
            SqlState::new(neg_sqlstate),
            format!("{clause} must not be negative"),
        )),
        Some(n) => Ok(Some(usize::try_from(n).unwrap_or(usize::MAX))),
    }
}

fn quote_ident(name: &str) -> String {
    let escaped = name.replace('"', "\"\"");
    format!("\"{escaped}\"")
}

fn quote_str_lit(s: &str) -> String {
    let escaped = s.replace('\'', "''");
    format!("'{escaped}'")
}

fn format_sql_literal(text: &str, oid: u32) -> String {
    match oid {
        type_oid::INT2 | type_oid::INT4 | type_oid::INT8 | type_oid::OID => text.trim().to_owned(),
        type_oid::BOOL => {
            if parse_pg_bool(text) {
                "TRUE".to_owned()
            } else {
                "FALSE".to_owned()
            }
        }
        _ => quote_str_lit(text),
    }
}

fn parse_text_key_value(text: &str, oid: u32) -> Option<KeyValue> {
    let t = text.trim();
    match oid {
        type_oid::INT2 => t.parse::<i16>().ok().map(KeyValue::Int2),
        type_oid::INT4 => t.parse::<i32>().ok().map(KeyValue::Int4),
        type_oid::INT8 => t.parse::<i64>().ok().map(KeyValue::Int8),
        type_oid::OID => t.parse::<u32>().ok().map(KeyValue::Oid),
        type_oid::TEXT => Some(KeyValue::Text(text.to_owned())),
        type_oid::VARCHAR => Some(KeyValue::Varchar(text.to_owned())),
        type_oid::BPCHAR => Some(KeyValue::Bpchar(text.to_owned())),
        type_oid::NUMERIC => Some(KeyValue::Numeric(text.to_owned())),
        _ => None,
    }
}

fn op_name_string(tree: &Tree, names: &[NodeId]) -> Result<String, PgError> {
    let last = names
        .last()
        .ok_or_else(|| internal_err("empty operator name"))?;
    match tree
        .get(*last)
        .map_err(|_| internal_err("missing operator name node"))?
    {
        Node::String(s) => Ok(s.clone()),
        _ => Err(feature_not_supported("unsupported operator name")),
    }
}

/// Strictly iterative SQL renderer for `FROM` / `JOIN` clauses (`CLAUDE.md §11`).
fn render_from_clause(tree: &Tree, from_clause: &[NodeId]) -> Result<String, PgError> {
    let mut parts = Vec::with_capacity(from_clause.len());
    for &item in from_clause {
        parts.push(render_from_item(tree, item)?);
    }
    Ok(parts.join(", "))
}

fn render_from_item(tree: &Tree, root: NodeId) -> Result<String, PgError> {
    enum Step {
        Visit(NodeId),
        Join {
            kind: &'static str,
            quals: Option<NodeId>,
        },
    }
    let limit = tree_step_limit(tree);
    let mut stack = vec![Step::Visit(root)];
    let mut rendered: Vec<String> = Vec::new();
    let mut steps = 0usize;
    while let Some(step) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            return Err(feature_not_supported("FROM clause exceeded render bound"));
        }
        match step {
            Step::Visit(id) => match tree
                .get(id)
                .map_err(|_| internal_err("missing FROM node"))?
            {
                Node::RangeVar {
                    schemaname,
                    relname,
                    alias,
                    ..
                } => {
                    let base = match schemaname {
                        Some(s) if !s.is_empty() => {
                            format!("{}.{}", quote_ident(s), quote_ident(relname))
                        }
                        _ => quote_ident(relname),
                    };
                    let with_alias = match alias {
                        Some(aid) => match tree.get(*aid) {
                            Ok(Node::Alias { aliasname, .. }) => {
                                format!("{base} AS {}", quote_ident(aliasname))
                            }
                            _ => base,
                        },
                        None => base,
                    };
                    rendered.push(with_alias);
                }
                Node::JoinExpr {
                    jointype,
                    larg: Some(l),
                    rarg: Some(r),
                    quals,
                    ..
                } => {
                    let kind = match *jointype {
                        0 => "JOIN",
                        1 => "LEFT JOIN",
                        _ => return Err(feature_not_supported("unsupported JOIN type")),
                    };
                    stack.push(Step::Join {
                        kind,
                        quals: *quals,
                    });
                    stack.push(Step::Visit(*r));
                    stack.push(Step::Visit(*l));
                }
                _ => return Err(feature_not_supported("unsupported FROM item")),
            },
            Step::Join { kind, quals } => {
                let right = rendered
                    .pop()
                    .ok_or_else(|| internal_err("join render underflow"))?;
                let left = rendered
                    .pop()
                    .ok_or_else(|| internal_err("join render underflow"))?;
                let sql = match quals {
                    Some(q) => {
                        let q_sql = render_expr(tree, q)?;
                        format!("{left} {kind} {right} ON {q_sql}")
                    }
                    None => format!("{left} {kind} {right}"),
                };
                rendered.push(sql);
            }
        }
    }
    rendered
        .pop()
        .ok_or_else(|| internal_err("FROM render produced no SQL"))
}

/// Strictly iterative SQL renderer for a `pg-parser` expression AST (`CLAUDE.md §11`).
fn render_expr(tree: &Tree, root: NodeId) -> Result<String, PgError> {
    render_expr_inner(tree, root, None)
}

fn render_expr_for_single_table(
    tree: &Tree,
    root: NodeId,
    table: &ResolvedTable,
) -> Result<String, PgError> {
    render_expr_inner(tree, root, Some(table))
}

fn render_expr_inner(
    tree: &Tree,
    root: NodeId,
    strip_table_qual: Option<&ResolvedTable>,
) -> Result<String, PgError> {
    enum RStep {
        Visit(NodeId),
        Unary(String),
        Binary(String),
        Bool {
            op: BoolOp,
            arity: usize,
        },
        NullTest(bool),
        BoolTest(i32),
        In {
            negated: bool,
            arity: usize,
        },
        AnyAll {
            op: String,
            is_any: bool,
        },
        Between {
            kind: AExprKind,
        },
        Distinct {
            negated: bool,
        },
        Like {
            op_kw: &'static str,
        },
        Array {
            arity: usize,
        },
        Func {
            name: String,
            star: bool,
            distinct: bool,
            arity: usize,
        },
        Coalesce {
            arity: usize,
        },
        Case {
            has_arg: bool,
            when_count: usize,
            has_default: bool,
        },
        Cast {
            type_sql: String,
        },
    }
    let limit = tree_step_limit(tree).saturating_mul(2);
    let mut stack = vec![RStep::Visit(root)];
    let mut out: Vec<String> = Vec::new();
    let mut steps = 0usize;

    while let Some(step) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > limit {
            return Err(feature_not_supported("SQL render exceeded step bound"));
        }
        match step {
            RStep::Visit(id) => {
                let node = tree
                    .get(id)
                    .map_err(|_| internal_err("missing render node"))?;
                match node {
                    Node::NullConst { .. } => out.push("NULL".to_owned()),
                    Node::AConst { val, .. } => out.push(match val {
                        Val::Integer(n) => n.to_string(),
                        Val::Float(s) => s.clone(),
                        Val::Boolean(b) => if *b { "TRUE" } else { "FALSE" }.to_owned(),
                        Val::String(s) => quote_str_lit(s),
                    }),
                    Node::ParamRef { number, .. } => out.push(format!("${number}")),
                    Node::ColumnRef { fields, .. } => {
                        let mut parts = Vec::with_capacity(fields.len());
                        for &fid in fields {
                            match tree
                                .get(fid)
                                .map_err(|_| internal_err("missing ColumnRef field"))?
                            {
                                Node::String(s) => parts.push(quote_ident(s)),
                                Node::AStar => parts.push("*".to_owned()),
                                _ => {
                                    return Err(feature_not_supported(
                                        "unsupported ColumnRef field",
                                    ));
                                }
                            }
                        }
                        if let Some(tbl) = strip_table_qual
                            && parts.len() == 2
                            && let Some(col_part) = parts.get(1)
                        {
                            out.push(format!("{}.{}", quote_ident(&tbl.alias), col_part));
                        } else {
                            out.push(parts.join("."));
                        }
                    }
                    Node::AExprOp {
                        name,
                        lexpr: None,
                        rexpr: Some(r),
                        ..
                    } => {
                        let op = op_name_string(tree, name)?;
                        stack.push(RStep::Unary(op));
                        stack.push(RStep::Visit(*r));
                    }
                    Node::AExprOp {
                        name,
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        let op = op_name_string(tree, name)?;
                        stack.push(RStep::Binary(op));
                        stack.push(RStep::Visit(*r));
                        stack.push(RStep::Visit(*l));
                    }
                    Node::AExpr {
                        kind: AExprKind::In,
                        name,
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        let negated = op_name_eq(tree, name, "<>");
                        let Node::List(items) = tree
                            .get(*r)
                            .map_err(|_| internal_err("IN rhs is not List"))?
                        else {
                            return Err(feature_not_supported("unsupported IN expression"));
                        };
                        let rhs_nodes: Vec<NodeId> = items.iter().flatten().copied().collect();
                        stack.push(RStep::In {
                            negated,
                            arity: rhs_nodes.len(),
                        });
                        for &item in rhs_nodes.iter().rev() {
                            stack.push(RStep::Visit(item));
                        }
                        stack.push(RStep::Visit(*l));
                    }
                    Node::AExpr {
                        kind: kind @ (AExprKind::OpAny | AExprKind::OpAll),
                        name,
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        let op = op_name_string(tree, name)?;
                        stack.push(RStep::AnyAll {
                            op,
                            is_any: *kind == AExprKind::OpAny,
                        });
                        stack.push(RStep::Visit(*r));
                        stack.push(RStep::Visit(*l));
                    }
                    Node::AExpr {
                        kind:
                            kind @ (AExprKind::Between
                            | AExprKind::NotBetween
                            | AExprKind::BetweenSym
                            | AExprKind::NotBetweenSym),
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        let Node::List(items) = tree
                            .get(*r)
                            .map_err(|_| internal_err("BETWEEN rhs is not List"))?
                        else {
                            return Err(feature_not_supported("unsupported BETWEEN"));
                        };
                        let (Some(&Some(lo)), Some(&Some(hi))) = (items.first(), items.get(1))
                        else {
                            return Err(feature_not_supported("malformed BETWEEN"));
                        };
                        stack.push(RStep::Between { kind: *kind });
                        stack.push(RStep::Visit(hi));
                        stack.push(RStep::Visit(lo));
                        stack.push(RStep::Visit(*l));
                    }
                    Node::AExpr {
                        kind: kind @ (AExprKind::Distinct | AExprKind::NotDistinct),
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        stack.push(RStep::Distinct {
                            negated: *kind == AExprKind::NotDistinct,
                        });
                        stack.push(RStep::Visit(*r));
                        stack.push(RStep::Visit(*l));
                    }
                    Node::AExpr {
                        kind: kind @ (AExprKind::Like | AExprKind::ILike),
                        name,
                        lexpr: Some(l),
                        rexpr: Some(r),
                        ..
                    } => {
                        let neg = op_name_eq(tree, name, "!~~") || op_name_eq(tree, name, "!~~*");
                        let op_kw = match (*kind, neg) {
                            (AExprKind::Like, false) => "LIKE",
                            (AExprKind::Like, true) => "NOT LIKE",
                            (AExprKind::ILike, false) => "ILIKE",
                            _ => "NOT ILIKE",
                        };
                        stack.push(RStep::Like { op_kw });
                        stack.push(RStep::Visit(*r));
                        stack.push(RStep::Visit(*l));
                    }
                    Node::BoolExpr { boolop, args, .. } => {
                        stack.push(RStep::Bool {
                            op: *boolop,
                            arity: args.len(),
                        });
                        for &arg in args.iter().rev() {
                            stack.push(RStep::Visit(arg));
                        }
                    }
                    Node::NullTest {
                        arg: Some(a),
                        nulltesttype,
                        ..
                    } => {
                        stack.push(RStep::NullTest(*nulltesttype == 1));
                        stack.push(RStep::Visit(*a));
                    }
                    Node::BooleanTest {
                        arg: Some(a),
                        booltesttype,
                        ..
                    } => {
                        stack.push(RStep::BoolTest(*booltesttype));
                        stack.push(RStep::Visit(*a));
                    }
                    Node::AArrayExpr { elements, .. } => {
                        stack.push(RStep::Array {
                            arity: elements.len(),
                        });
                        for &e in elements.iter().rev() {
                            stack.push(RStep::Visit(e));
                        }
                    }
                    Node::FuncCall(fc) => {
                        let name = func_call_name(tree, fc)
                            .ok_or_else(|| feature_not_supported("unnamed function call"))?
                            .to_ascii_lowercase();
                        stack.push(RStep::Func {
                            name,
                            star: fc.agg_star,
                            distinct: fc.agg_distinct,
                            arity: fc.args.len(),
                        });
                        for &arg in fc.args.iter().rev() {
                            stack.push(RStep::Visit(arg));
                        }
                    }
                    Node::CoalesceExpr { args, .. } => {
                        stack.push(RStep::Coalesce { arity: args.len() });
                        for &arg in args.iter().rev() {
                            stack.push(RStep::Visit(arg));
                        }
                    }
                    Node::CaseExpr {
                        arg,
                        args,
                        defresult,
                        ..
                    } => {
                        stack.push(RStep::Case {
                            has_arg: arg.is_some(),
                            when_count: args.len(),
                            has_default: defresult.is_some(),
                        });
                        if let Some(d) = defresult {
                            stack.push(RStep::Visit(*d));
                        }
                        for &w in args.iter().rev() {
                            let Node::CaseWhen {
                                expr: Some(we),
                                result: Some(wr),
                                ..
                            } = tree.get(w).map_err(|_| internal_err("missing CaseWhen"))?
                            else {
                                return Err(feature_not_supported("malformed CASE WHEN"));
                            };
                            stack.push(RStep::Visit(*wr));
                            stack.push(RStep::Visit(*we));
                        }
                        if let Some(a) = arg {
                            stack.push(RStep::Visit(*a));
                        }
                    }
                    Node::TypeCast {
                        arg: Some(a),
                        type_name: Some(tn),
                        ..
                    } => {
                        let type_sql = render_type_name(tree, *tn)?;
                        stack.push(RStep::Cast { type_sql });
                        stack.push(RStep::Visit(*a));
                    }
                    _ => {
                        return Err(feature_not_supported(
                            "unsupported SQL expression node in distributed gather",
                        ));
                    }
                }
            }
            RStep::Unary(op) => {
                let r = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                out.push(format!("({op}{r})"));
            }
            RStep::Binary(op) => {
                let r = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let l = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                out.push(format!("({l} {op} {r})"));
            }
            RStep::Bool { op, arity } => {
                let start = out
                    .len()
                    .checked_sub(arity)
                    .ok_or_else(|| internal_err("render bool underflow"))?;
                let args: Vec<String> = out.drain(start..).collect();
                let sql = match op {
                    BoolOp::Not => format!("(NOT {})", args.first().map_or("NULL", String::as_str)),
                    BoolOp::And => format!("({})", args.join(" AND ")),
                    BoolOp::Or => format!("({})", args.join(" OR ")),
                };
                out.push(sql);
            }
            RStep::NullTest(is_not) => {
                let a = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let kw = if is_not { "IS NOT NULL" } else { "IS NULL" };
                out.push(format!("({a} {kw})"));
            }
            RStep::BoolTest(kind) => {
                let a = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let kw = match kind {
                    0 => "IS TRUE",
                    1 => "IS NOT TRUE",
                    2 => "IS FALSE",
                    3 => "IS NOT FALSE",
                    4 => "IS UNKNOWN",
                    5 => "IS NOT UNKNOWN",
                    _ => return Err(feature_not_supported("unsupported boolean test")),
                };
                out.push(format!("({a} {kw})"));
            }
            RStep::In { negated, arity } => {
                let start = out
                    .len()
                    .checked_sub(arity)
                    .ok_or_else(|| internal_err("render IN underflow"))?;
                let items: Vec<String> = out.drain(start..).collect();
                let l = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let kw = if negated { "NOT IN" } else { "IN" };
                out.push(format!("({l} {kw} ({}))", items.join(", ")));
            }
            RStep::AnyAll { op, is_any } => {
                let r = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let l = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let kw = if is_any { "ANY" } else { "ALL" };
                out.push(format!("({l} {op} {kw}({r}))"));
            }
            RStep::Between { kind } => {
                let hi = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let lo = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let l = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let kw = match kind {
                    AExprKind::Between => "BETWEEN",
                    AExprKind::NotBetween => "NOT BETWEEN",
                    AExprKind::BetweenSym => "BETWEEN SYMMETRIC",
                    _ => "NOT BETWEEN SYMMETRIC",
                };
                out.push(format!("({l} {kw} {lo} AND {hi})"));
            }
            RStep::Distinct { negated } => {
                let r = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let l = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let kw = if negated {
                    "IS NOT DISTINCT FROM"
                } else {
                    "IS DISTINCT FROM"
                };
                out.push(format!("({l} {kw} {r})"));
            }
            RStep::Like { op_kw } => {
                let r = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                let l = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                out.push(format!("({l} {op_kw} {r})"));
            }
            RStep::Array { arity } => {
                let start = out
                    .len()
                    .checked_sub(arity)
                    .ok_or_else(|| internal_err("render ARRAY underflow"))?;
                let items: Vec<String> = out.drain(start..).collect();
                out.push(format!("ARRAY[{}]", items.join(", ")));
            }
            RStep::Func {
                name,
                star,
                distinct,
                arity,
            } => {
                let start = out
                    .len()
                    .checked_sub(arity)
                    .ok_or_else(|| internal_err("render func underflow"))?;
                let args: Vec<String> = out.drain(start..).collect();
                if star {
                    out.push(format!("{name}(*)"));
                } else if distinct {
                    out.push(format!("{name}(DISTINCT {})", args.join(", ")));
                } else {
                    out.push(format!("{name}({})", args.join(", ")));
                }
            }
            RStep::Coalesce { arity } => {
                let start = out
                    .len()
                    .checked_sub(arity)
                    .ok_or_else(|| internal_err("render coalesce underflow"))?;
                let args: Vec<String> = out.drain(start..).collect();
                out.push(format!("COALESCE({})", args.join(", ")));
            }
            RStep::Case {
                has_arg,
                when_count,
                has_default,
            } => {
                let total = usize::from(has_arg)
                    .saturating_add(when_count.saturating_mul(2))
                    .saturating_add(usize::from(has_default));
                let start = out
                    .len()
                    .checked_sub(total)
                    .ok_or_else(|| internal_err("render case underflow"))?;
                let mut parts: Vec<String> = out.drain(start..).collect();
                let def_s = if has_default { parts.pop() } else { None };
                let mut iter = parts.into_iter();
                let mut sql = String::from("(CASE");
                if has_arg && let Some(a) = iter.next() {
                    sql.push(' ');
                    sql.push_str(&a);
                }
                for _ in 0..when_count {
                    if let (Some(w), Some(r)) = (iter.next(), iter.next()) {
                        sql.push_str(&format!(" WHEN {w} THEN {r}"));
                    }
                }
                if let Some(d) = def_s {
                    sql.push_str(&format!(" ELSE {d}"));
                }
                sql.push_str(" END)");
                out.push(sql);
            }
            RStep::Cast { type_sql } => {
                let a = out.pop().ok_or_else(|| internal_err("render underflow"))?;
                out.push(format!("CAST({a} AS {type_sql})"));
            }
        }
    }
    out.pop()
        .ok_or_else(|| internal_err("expression render produced empty output"))
}

fn render_type_name(tree: &Tree, tn_id: NodeId) -> Result<String, PgError> {
    let Node::TypeName {
        names,
        array_bounds,
        ..
    } = tree
        .get(tn_id)
        .map_err(|_| internal_err("missing TypeName"))?
    else {
        return Err(feature_not_supported("unsupported TypeName"));
    };
    let mut parts = Vec::with_capacity(names.len());
    for &nid in names {
        if let Ok(Node::String(s)) = tree.get(nid) {
            if s == "pg_catalog" && names.len() > 1 {
                continue;
            }
            parts.push(s.as_str());
        }
    }
    let mut base = parts.join(".");
    for _ in array_bounds {
        base.push_str("[]");
    }
    Ok(base)
}

/// Checks whether `ranges` has at least one split table or non-empty `local_holders` (utility
/// helper for tests and callers).
#[must_use]
pub fn is_distributed_read_active(ranges: &RangeMap, local_holders: &BTreeSet<GroupId>) -> bool {
    !ranges.is_empty() || !local_holders.is_empty()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::postgres::catalog::TableRangeEpoch;
    use crate::postgres::ranges::signed_to_pos;
    use crate::postgres::remote::encode_wire_select_result;
    use crate::reshard::NodeId as ReshardNodeId;
    use crate::reshard::directory::{Change, Directory, Proposal};

    struct TestCatalog {
        tables: BTreeMap<String, (u32, Vec<Column>, Vec<usize>)>,
    }

    impl TestCatalog {
        fn new() -> Self {
            let mut tables = BTreeMap::new();
            tables.insert(
                "pgbench_accounts".to_owned(),
                (
                    16384,
                    vec![
                        Column {
                            name: "aid".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: true,
                        },
                        Column {
                            name: "bid".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                        Column {
                            name: "abalance".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                    ],
                    vec![1],
                ),
            );
            tables.insert(
                "account_meta".to_owned(),
                (
                    16385,
                    vec![
                        Column {
                            name: "aid".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: true,
                        },
                        Column {
                            name: "tag".to_owned(),
                            type_oid: type_oid::TEXT,
                            typmod: -1,
                            not_null: false,
                        },
                    ],
                    vec![1],
                ),
            );
            tables.insert(
                "pgbench_branches".to_owned(),
                (
                    16386,
                    vec![
                        Column {
                            name: "bid".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: true,
                        },
                        Column {
                            name: "bbalance".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                    ],
                    vec![1],
                ),
            );
            tables.insert(
                "pgbench_history".to_owned(),
                (
                    16387,
                    vec![
                        Column {
                            name: "aid".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                        Column {
                            name: "delta".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                    ],
                    vec![],
                ),
            );
            Self { tables }
        }
    }

    impl Relations for TestCatalog {
        fn namespace(&self, name: &str) -> Option<u32> {
            if name == "public" { Some(2200) } else { None }
        }
        fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
            if namespace != 2200 {
                return None;
            }
            self.tables.get(name).map(|(oid, _, _)| *oid)
        }
        fn name(&self, oid: u32) -> Option<(u32, String)> {
            self.tables
                .iter()
                .find(|(_, (o, _, _))| *o == oid)
                .map(|(n, _)| (2200, n.clone()))
        }
        fn namespace_name(&self, oid: u32) -> Option<String> {
            if oid == 2200 {
                Some("public".to_owned())
            } else {
                None
            }
        }
        fn columns(&self, oid: u32) -> Vec<Column> {
            self.tables
                .values()
                .find(|(o, _, _)| *o == oid)
                .map(|(_, c, _)| c.clone())
                .unwrap_or_default()
        }
        fn primary_key(&self, relation: u32) -> Vec<usize> {
            self.tables
                .values()
                .find(|(o, _, _)| *o == relation)
                .map(|(_, _, pk)| pk.clone())
                .unwrap_or_default()
        }
    }

    fn three_way_directory() -> Directory {
        let mut dir = Directory::with_external_root(GroupId(2), 3, ReshardNodeId(1)).unwrap();
        let cut1 = signed_to_pos(100);
        let cut2 = signed_to_pos(200);
        let c1 = dir
            .propose_with_group(
                &Proposal::Split {
                    group: GroupId(2),
                    at: cut1,
                },
                Some(GroupId(3)),
            )
            .unwrap();
        let Change::Begin { ref op, .. } = c1 else {
            panic!("expected Begin");
        };
        let op1 = op.id;
        dir.apply(&c1).unwrap();
        dir.apply(&Change::Cutover(op1)).unwrap();
        dir.apply(&Change::Flip(op1)).unwrap();
        dir.apply(&Change::End(op1)).unwrap();
        let c2 = dir
            .propose_with_group(
                &Proposal::Split {
                    group: GroupId(3),
                    at: cut2,
                },
                Some(GroupId(4)),
            )
            .unwrap();
        let Change::Begin { ref op, .. } = c2 else {
            panic!("expected Begin");
        };
        let op2 = op.id;
        dir.apply(&c2).unwrap();
        dir.apply(&Change::Cutover(op2)).unwrap();
        dir.apply(&Change::Flip(op2)).unwrap();
        dir.apply(&Change::End(op2)).unwrap();
        dir
    }

    fn three_range_live() -> LiveRanges {
        let dir = three_way_directory();
        let mut ranges = RangeMap::default();
        ranges.tables.insert(
            16384,
            TableRanges {
                key: KeyMap::Ordered {
                    column: 1,
                    ty: KeyType::Int4,
                },
                directory: dir.clone(),
                leads: BTreeMap::new(),
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 0,
                },
            },
        );
        ranges.tables.insert(
            16385,
            TableRanges {
                key: KeyMap::Ordered {
                    column: 1,
                    ty: KeyType::Int4,
                },
                directory: dir,
                leads: BTreeMap::new(),
                epoch: TableRangeEpoch {
                    version: 2,
                    conf_version: 0,
                },
            },
        );
        LiveRanges {
            epoch: 2,
            ranges,
            local_holders: BTreeSet::from([GroupId(3), GroupId(4)]),
        }
    }

    fn parse_select(sql: &str) -> (Tree, NodeId) {
        let (tree, stmts) = gram::parse(sql.as_bytes()).unwrap();
        let Node::RawStmt {
            stmt: Some(stmt_node),
            ..
        } = tree.get(stmts[0]).unwrap()
        else {
            panic!("not raw stmt");
        };
        let stmt_id = *stmt_node;
        (tree, stmt_id)
    }

    #[test]
    fn w49_4_avg_skewed_shards_uses_exact_sum_over_count_not_avg_of_avgs() {
        let cat = TestCatalog::new();
        let live = three_range_live();
        let sql = "SELECT AVG(abalance) FROM pgbench_accounts";
        let (tree, stmt_node) = parse_select(sql);
        assert!(needs_gather_rewrite(&tree, stmt_node));

        let plan = plan_gather_select(GatherPlanRequest {
            tree: &tree,
            stmt_node,
            catalog: &cat,
            live: &live,
            home: GroupId(2),
            routed_groups: None,
            params: &[],
            param_oids: &[],
            requested_types: &[],
            raw_bind_bytes: None,
        })
        .unwrap();
        let GatherPlan::ShardFanout(sf) = plan else {
            panic!("expected ShardFanout");
        };
        assert_eq!(sf.groups.len(), 3);
        assert_eq!(sf.output_columns[0].type_oid, type_oid::NUMERIC);
        // Shard 1: 1 row of 100 (sum=100, cnt=1)
        // Shard 2: 40 rows of 10 (sum=400, cnt=40)
        // Shard 3: 5 rows of 20 (sum=100, cnt=5)
        // True global AVG = 600 / 46 = 13.0434782608695652 (naive avg of avgs = 43.3333!)
        let cols = vec![
            make_wire_col("sum".to_owned(), 0, 0, type_oid::INT8, -1),
            make_wire_col("count".to_owned(), 0, 0, type_oid::INT8, -1),
        ];
        let mut wires = Vec::new();
        for (sum, cnt) in [("100", "1"), ("400", "40"), ("100", "5")] {
            let mut buf = Vec::new();
            encode_wire_select_result(
                &cols,
                &[vec![Some(sum.to_owned()), Some(cnt.to_owned())]],
                true,
                &mut buf,
            )
            .unwrap();
            wires.push(buf);
        }
        let budget = crate::memory::process();
        let merged = merge_shard_fanout(&sf, &wires, &budget).unwrap();
        assert_eq!(
            merged.rows,
            vec![vec![Some("13.0434782608695652".to_owned())]]
        );
    }

    #[test]
    fn w49_4_count_distinct_deduplicates_globally_across_shards() {
        let cat = TestCatalog::new();
        let live = three_range_live();
        let sql = "SELECT COUNT(DISTINCT bid) FROM pgbench_accounts";
        let (tree, stmt_node) = parse_select(sql);
        let GatherPlan::ShardFanout(sf) = plan_gather_select(GatherPlanRequest {
            tree: &tree,
            stmt_node,
            catalog: &cat,
            live: &live,
            home: GroupId(2),
            routed_groups: None,
            params: &[],
            param_oids: &[],
            requested_types: &[],
            raw_bind_bytes: None,
        })
        .unwrap() else {
            panic!("expected ShardFanout");
        };
        let cols = vec![make_wire_col("bid".to_owned(), 0, 0, type_oid::INT4, -1)];
        let shard_sets = [
            vec![
                vec![Some("1".to_owned())],
                vec![Some("2".to_owned())],
                vec![None],
            ],
            vec![vec![Some("2".to_owned())], vec![Some("3".to_owned())]],
            vec![vec![Some("1".to_owned())], vec![Some("3".to_owned())]],
        ];
        let mut wires = Vec::new();
        for rows in shard_sets {
            let mut buf = Vec::new();
            encode_wire_select_result(&cols, &rows, true, &mut buf).unwrap();
            wires.push(buf);
        }
        let budget = crate::memory::process();
        let merged = merge_shard_fanout(&sf, &wires, &budget).unwrap();
        // Distinct non-null values across all 3 shards = {1, 2, 3} => 3 (NOT 2+2+2 = 6!).
        assert_eq!(merged.rows, vec![vec![Some("3".to_owned())]]);
    }

    #[test]
    fn w49_4_in_and_any_prune_strictly_below_total_ranges() {
        let cat = TestCatalog::new();
        let live = three_range_live();
        for sql in [
            "SELECT aid, abalance FROM pgbench_accounts WHERE aid IN (10, 150)",
            "SELECT aid, abalance FROM pgbench_accounts WHERE aid = ANY(ARRAY[10, 150])",
        ] {
            let (tree, stmt_node) = parse_select(sql);
            let GatherPlan::ShardFanout(sf) = plan_gather_select(GatherPlanRequest {
                tree: &tree,
                stmt_node,
                catalog: &cat,
                live: &live,
                home: GroupId(2),
                routed_groups: None,
                params: &[],
                param_oids: &[],
                requested_types: &[],
                raw_bind_bytes: None,
            })
            .unwrap() else {
                panic!("expected ShardFanout for {sql}");
            };
            // Keys 10 -> Group 2, 150 -> Group 3; Group 4 is pruned!
            assert_eq!(sf.groups, vec![GroupId(2), GroupId(3)], "{sql}");
        }
    }

    #[test]
    fn w49_4_colocated_join_pushes_down_and_broadcast_join_plans_coordinator() {
        let cat = TestCatalog::new();
        let live = three_range_live();

        // 1. Colocated join: pgbench_accounts + account_meta share identical spans and join on aid.
        let (t1, s1) = parse_select(
            "SELECT a.aid, m.tag FROM pgbench_accounts a JOIN account_meta m ON a.aid = m.aid ORDER BY a.aid",
        );
        let p1 = plan_gather_select(GatherPlanRequest {
            tree: &t1,
            stmt_node: s1,
            catalog: &cat,
            live: &live,
            home: GroupId(2),
            routed_groups: None,
            params: &[],
            param_oids: &[],
            requested_types: &[],
            raw_bind_bytes: None,
        })
        .unwrap();
        assert!(matches!(p1, GatherPlan::ShardFanout(ref sf) if sf.is_colocated_join));

        // 2. Split + unsplit broadcast join: pgbench_accounts LEFT JOIN pgbench_branches.
        let (t2, s2) = parse_select(
            "SELECT a.aid, b.bbalance FROM pgbench_accounts a LEFT JOIN pgbench_branches b ON a.bid = b.bid ORDER BY a.aid",
        );
        let p2 = plan_gather_select(GatherPlanRequest {
            tree: &t2,
            stmt_node: s2,
            catalog: &cat,
            live: &live,
            home: GroupId(2),
            routed_groups: None,
            params: &[],
            param_oids: &[],
            requested_types: &[],
            raw_bind_bytes: None,
        })
        .unwrap();
        assert!(matches!(p2, GatherPlan::CoordinatorJoin(_)));
    }

    #[test]
    fn w49_4_unsupported_multigroup_shapes_fail_closed_0a000() {
        let cat = TestCatalog::new();
        let live = three_range_live();
        for sql in [
            "SELECT aid FROM pgbench_accounts FOR UPDATE",
            "SELECT aid, row_number() OVER (ORDER BY aid) FROM pgbench_accounts",
            "SELECT aid FROM pgbench_accounts UNION ALL SELECT aid FROM pgbench_accounts",
            "WITH cte AS (SELECT aid FROM pgbench_accounts) SELECT aid FROM cte",
            "SELECT aid FROM pgbench_accounts WHERE aid IN (SELECT bid FROM pgbench_branches)",
        ] {
            let (tree, stmt_node) = parse_select(sql);
            let err = plan_gather_select(GatherPlanRequest {
                tree: &tree,
                stmt_node,
                catalog: &cat,
                live: &live,
                home: GroupId(2),
                routed_groups: None,
                params: &[],
                param_oids: &[],
                requested_types: &[],
                raw_bind_bytes: None,
            })
            .unwrap_err();
            assert_eq!(err.code.code(), "0A000", "expected 0A000 for {sql}");
        }
    }

    #[test]
    fn w49_4_portal_cursor_emits_portal_suspended_then_command_complete_exact() {
        let budget = crate::memory::process();
        let rows = vec![
            vec![Some("1".to_owned())],
            vec![Some("2".to_owned())],
            vec![Some("3".to_owned())],
            vec![Some("4".to_owned())],
            vec![Some("5".to_owned())],
        ];
        let charge = charge_rows(&budget, &rows).unwrap();
        let mut cursor = GatherPortalCursor::from_result(GatheredResult {
            columns: vec![make_wire_col(
                "aid".to_owned(),
                16384,
                1,
                type_oid::INT4,
                -1,
            )],
            rows,
            charge,
        });
        let mut c1 = Vec::new();
        assert!(!cursor.emit_chunk(3, &mut c1).unwrap());
        assert!(c1.ends_with(&crate::postgres::wire::PORTAL_SUSPENDED));
        assert_eq!(decode_wire_select_result(&c1).unwrap().rows.len(), 3);

        let mut c2 = Vec::new();
        assert!(cursor.emit_chunk(3, &mut c2).unwrap());
        assert!(!c2.ends_with(&crate::postgres::wire::PORTAL_SUSPENDED));
        assert_eq!(decode_wire_select_result(&c2).unwrap().rows.len(), 2);
    }

    #[test]
    fn w49_8b_b11_join_fetch_literal_dollar_does_not_attach_bind_params() {
        let (tree_lit, stmt_lit) = parse_select("SELECT a.id FROM a WHERE a.note = '$100'");
        let Node::SelectStmt(s_lit) = tree_lit.get(stmt_lit).unwrap() else {
            panic!("expected SelectStmt");
        };
        assert!(
            !expr_contains_param_ref(&tree_lit, s_lit.where_clause.unwrap()),
            "literal '$100' must NOT be treated as a $n bind parameter"
        );

        let (tree_param, stmt_param) =
            parse_select("SELECT a.id FROM a WHERE a.note = '$100' AND a.amount > $1");
        let Node::SelectStmt(s_param) = tree_param.get(stmt_param).unwrap() else {
            panic!("expected SelectStmt");
        };
        assert!(
            expr_contains_param_ref(&tree_param, s_param.where_clause.unwrap()),
            "real $1 ParamRef must be detected structurally"
        );
    }
}
