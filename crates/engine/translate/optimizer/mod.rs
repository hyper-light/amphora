use super::{
    collate::get_collseq_from_expr,
    emitter::Resolver,
    plan::{
        DeletePlan, GroupBy, HashJoinType, InSeekSource, IterationDirection, JoinInfo,
        JoinOrderMember, JoinOrigin, JoinType, JoinedTable, MinMaxDef, MultiIndexBranch,
        MultiIndexScanOp, Operation, OrderTerms, Plan, Search, SeekDef, SeekKey, SelectPlan,
        SetOperation, SimpleAggregate, TablePlanEstimate, TableReferences, UnmatchedRightRowsPlan,
        UpdatePlan, WhereTerm, WhereTermOrigin,
    },
};
use crate::alloc::TursoIteratorExt;
use crate::schema::GeneratedType;
use crate::translate::plan::{BitSet, ColumnMask, MultiIndexBranchAccess};
use crate::translate::planner::{table_mask_from_expr, TableMask};
use crate::{
    function::{AggFunc, Deterministic},
    index_method::{IndexMethodAttachment, IndexMethodCostContext, IndexMethodCostEstimate},
    numeric::Numeric,
    schema::{
        BTreeCharacteristics, BTreeTable, ColDef, Column, Index, IndexColumn, Schema, Table, Type,
        ROWID_SENTINEL,
    },
    translate::{
        expr::{
            expr_reads_another_table, expr_references_any_subquery, expr_references_subquery_id,
            expression_can_fail_on_input, walk_expr, WalkControl,
        },
        insert::ROWID_COLUMN,
        optimizer::{
            access_method::{
                find_best_access_method_for_join_order, AccessMethod, AccessMethodParams,
                WholeReads,
            },
            constraints::{
                ConstraintUseCandidate, RangeConstraintRef, SeekRangeConstraint, TableConstraints,
            },
            cost::RowCountEstimate,
            multi_index::{MultiIndexBranchAccessParams, MultiIndexBranchParams},
            order::{ColumnTarget, OrderTarget},
        },
        plan::{
            DmlSafetyReason, EphemeralRowidMode, HashJoinOp, IndexMethodQuery,
            NonFromClauseSubquery, QueryDestination, ResultSetColumn, Scan, SeekKeyComponent,
            SubqueryEvalPhase, SubqueryOrigin, SubqueryState, UpdateSetClause, WriteSetPlan,
        },
        trigger_exec::has_triggers_including_temp,
    },
    types::SeekOp,
    util::{
        count_fts_column_args, exprs_are_equivalent, simple_bind_expr, try_capture_parameters,
        try_capture_parameters_column_agnostic,
    },
    vdbe::{
        affinity::Affinity,
        builder::{CursorKey, CursorType, ProgramBuilder},
    },
    LimboError, Result,
};
use crate::{turso_assert, turso_assert_eq, turso_debug_assert, turso_soft_unreachable};
use amphora_engine_ext::{ConstraintInfo, ConstraintUsage};
use amphora_engine_parser::ast::RefAct;
use amphora_engine_parser::ast::{
    self, Expr, SortOrder, SubqueryType, TableInternalId, TriggerEvent,
};
use constraints::{
    add_implied_column_equalities, can_use_partial_index, constraints_from_where_clause,
    partial_index, partial_index_predicate_terms, Constraint,
};
use cost::{estimate_scan_cost, estimate_sort_cpu_cost, Cost};
use join::{
    compute_best_join_order_with_context, count_subquery_calls_for_plan, BestJoinOrderResult,
    ColumnarCatalog, CorrelatedSubqueryEstimate, JoinN, JoinPlanningContext,
};
use lift_common_subexpressions::{anti_joined_tables, column_read_can_raise, rewrite_or_terms};
use order::{
    compute_order_target, plan_satisfies_order_target, simple_aggregate_order_target,
    EliminatesSortBy, OrderTargetPurpose,
};
use rustc_hash::FxHashMap as HashMap;
use smallvec::SmallVec;
use std::{
    cmp::Ordering,
    collections::{BTreeSet, VecDeque},
    sync::Arc,
};

pub(crate) mod access_method;
pub(crate) mod adaptive;
mod cardinality;
pub(crate) mod column_path;
pub(crate) mod constraints;
pub(crate) mod cost;
pub(crate) mod cost_fit;
pub(crate) mod cost_params;
pub(crate) mod diamond;
pub(crate) mod join;
pub(crate) mod learned_costs;
pub(crate) mod lift_common_subexpressions;
pub(crate) mod lip;
pub(crate) mod multi_index;
pub(crate) mod order;
pub mod plan_hints;
pub(crate) mod predicate_transfer;
mod row_value;
mod sample_filter;
pub(crate) mod search_budget;
pub(crate) mod unnest;

#[derive(Debug, Default)]
pub(crate) struct AvailableIndexes {
    indexes_by_table_id: HashMap<TableInternalId, VecDeque<Arc<Index>>>,
}

impl AvailableIndexes {
    fn for_table_references(resolver: &Resolver, table_references: &TableReferences) -> Self {
        let indexes_by_table_id: HashMap<TableInternalId, VecDeque<Arc<Index>>> = table_references
            .joined_tables()
            .iter()
            .filter(|jt| matches!(jt.table, Table::BTree(_) | Table::Virtual(_))) // only b-tree tables can have indexes
            .filter_map(|jt| {
                // Amphora: an index in an online schema change's intermediate state lacks the
                // entries of rows its backfill hasn't reached, so no plan reads it (CP-T1.12).
                let indexes = resolver.with_schema(jt.database_id, |schema| {
                    schema.indexes.get(jt.table.get_name()).map(|indexes| {
                        indexes
                            .iter()
                            .filter(|index| index.is_public())
                            .cloned()
                            .collect::<VecDeque<_>>()
                    })
                })?;
                Some((jt.internal_id, indexes))
            })
            .collect();

        Self {
            indexes_by_table_id,
        }
    }

    /// Add at most one existing primary root per joined table. It is a query
    /// candidate only: schema index iterators still describe secondary storage.
    fn with_primary_roots(mut self, tables: &TableReferences) -> Result<Self> {
        for table in tables.joined_tables() {
            let Some(btree) = table.btree().filter(|btree| !btree.has_rowid) else {
                continue;
            };
            let primary = Arc::new(Index::without_rowid_primary_key(&btree)?);
            self.indexes_by_table_id.try_reserve(1)?;
            let indexes = self
                .indexes_by_table_id
                .entry(table.internal_id)
                .or_default();
            indexes.try_reserve(1)?;
            indexes.push_back(primary);
        }
        Ok(self)
    }

    pub(crate) fn indexes_for_table(
        &self,
        table_id: TableInternalId,
    ) -> Option<&VecDeque<Arc<Index>>> {
        self.indexes_by_table_id.get(&table_id)
    }

    pub(crate) fn btree_indexes_for_column(
        &self,
        table_id: TableInternalId,
        column_pos: usize,
    ) -> impl Iterator<Item = &Index> {
        self.indexes_for_table(table_id)
            .into_iter()
            .flat_map(|indexes| indexes.iter())
            .filter(move |index| {
                index.index_method.is_none()
                    && index.column_table_pos_to_index_pos(column_pos) == Some(0)
            })
            .map(Arc::as_ref)
    }

    fn btree_index_by_name(&self, table: &JoinedTable, index_name: &str) -> Option<Arc<Index>> {
        self.indexes_for_table(table.internal_id)?
            .iter()
            .find(|index| {
                index.name.eq_ignore_ascii_case(index_name)
                    && index.index_method.is_none()
                    && !table
                        .btree()
                        .is_some_and(|btree| index.is_without_rowid_primary_key(&btree))
            })
            .cloned()
    }

    #[cfg(test)]
    pub(crate) fn insert_for_table_name(
        &mut self,
        joined_tables: &[JoinedTable],
        table_name: &str,
        indexes: VecDeque<Arc<Index>>,
    ) {
        let table_ref = joined_tables
            .iter()
            .find(|table_ref| table_ref.table.get_name() == table_name)
            .expect("test table should exist");
        self.indexes_by_table_id
            .insert(table_ref.internal_id, indexes);
    }

    #[cfg(test)]
    pub(crate) fn push_front_for_table_name(
        &mut self,
        joined_tables: &[JoinedTable],
        table_name: &str,
        index: Arc<Index>,
    ) {
        let table_ref = joined_tables
            .iter()
            .find(|table_ref| table_ref.table.get_name() == table_name)
            .expect("test table should exist");
        self.indexes_by_table_id
            .entry(table_ref.internal_id)
            .or_default()
            .push_front(index);
    }
}

/// A candidate index method that could be used for table access in a join query.
/// This struct captures all information needed to construct an IndexMethodQuery
/// operation, allowing the DP join ordering algorithm to consider custom index
/// methods alongside BTree indexes.
#[derive(Debug, Clone)]
pub struct IndexMethodCandidate {
    /// Index of the table in the joined_tables list
    pub table_idx: usize,
    /// The index that defines this index method
    pub index: Arc<Index>,
    /// Pattern index from the index method definition that matched
    pub pattern_idx: usize,
    /// Arguments captured from pattern matching
    pub arguments: Vec<ast::Expr>,
    /// Mapping from synthetic column IDs to pattern column IDs for covered columns
    pub covered_columns: HashMap<usize, usize>,
    /// Index in WHERE clause that was covered by this pattern (if any)
    pub where_covered: Option<usize>,
    /// Cost estimate from the index method
    pub cost_estimate: Option<IndexMethodCostEstimate>,
}

impl IndexMethodCandidate {
    /// Build the IndexMethodQuery operation from this candidate
    pub fn to_query(&self) -> IndexMethodQuery {
        IndexMethodQuery {
            index: self.index.clone(),
            pattern_idx: self.pattern_idx,
            arguments: self.arguments.clone(),
            covered_columns: self.covered_columns.clone(),
        }
    }
}

/// Result of successfully matching an index method pattern against a query.
/// This intermediate struct allows both `collect_index_method_candidates` and
/// `optimize_table_access_with_custom_modules` to share pattern matching logic.
#[derive(Debug, Clone)]
struct IndexMethodPatternMatch {
    /// Pattern index from the index method definition that matched
    pattern_idx: usize,
    /// Parameters captured from pattern matching (positional placeholders)
    parameters: HashMap<i32, ast::Expr>,
    /// Index in WHERE clause that was covered by this pattern (if any)
    where_covered: Option<usize>,
    /// Whether the pattern explicitly handles ORDER BY
    pattern_has_order_by: bool,
    /// Whether the pattern explicitly handles LIMIT
    pattern_has_limit: bool,
    /// Pattern result columns (needed for covered columns calculation)
    pattern_columns: Vec<ast::ResultColumn>,
}

pub(crate) fn plan_index_method_predicate<'a>(
    term: &WhereTerm,
    table_references: &'a TableReferences,
    resolver: &Resolver,
) -> Option<(&'a JoinedTable, IndexMethodQuery)> {
    let available_indexes = AvailableIndexes::for_table_references(resolver, table_references);
    for table in table_references.joined_tables() {
        let Some(indexes) = available_indexes.indexes_for_table(table.internal_id) else {
            continue;
        };
        for index in indexes {
            let Some(module) = &index.index_method else {
                continue;
            };
            if index.is_backing_btree_index() {
                continue;
            }
            for (pattern_idx, pattern) in module.definition().patterns.iter().enumerate() {
                let Some(matched) = try_match_index_method_pattern(
                    pattern,
                    table,
                    std::slice::from_ref(term),
                    &[],
                    &None,
                    &None,
                    pattern_idx,
                    true,
                ) else {
                    continue;
                };
                if matched.where_covered.is_none() {
                    continue;
                }
                return Some((
                    table,
                    IndexMethodQuery {
                        index: index.clone(),
                        pattern_idx,
                        arguments: sorted_arguments_from_parameters(&matched.parameters),
                        covered_columns: HashMap::default(),
                    },
                ));
            }
        }
    }
    None
}

/// Try to match an index method pattern against a query's clauses.
#[allow(clippy::too_many_arguments)]
fn try_match_index_method_pattern(
    pattern: &ast::Select,
    table: &JoinedTable,
    query_where_terms: &[WhereTerm],
    order_by: &[(
        Box<ast::Expr>,
        SortOrder,
        Option<amphora_engine_parser::ast::NullsOrder>,
    )],
    limit: &Option<Box<Expr>>,
    offset: &Option<Box<Expr>>,
    pattern_idx: usize,
    soft_bind_errors: bool,
) -> Option<IndexMethodPatternMatch> {
    let mut pattern = pattern.clone();
    if pattern.with.is_some() || !pattern.body.compounds.is_empty() {
        return None;
    }

    let ast::OneSelect::Select {
        columns,
        from: Some(ast::FromClause { select, joins }),
        distinctness: None,
        where_clause: ref mut pattern_where_clause,
        group_by: None,
        window_clause,
    } = &mut pattern.body.select
    else {
        if soft_bind_errors {
            return None;
        }
        panic!("unexpected select pattern body");
    };

    if !window_clause.is_empty() || !joins.is_empty() {
        return None;
    }

    let ast::SelectTable::Table(name, _, _) = select.as_ref() else {
        if soft_bind_errors {
            return None;
        }
        panic!("unexpected from clause");
    };

    // Bind expressions to this table
    for column in columns.iter_mut() {
        if let ast::ResultColumn::Expr(e, _) = column {
            if soft_bind_errors {
                if simple_bind_expr(table, &[], e).is_err() {
                    return None;
                }
            } else {
                simple_bind_expr(table, &[], e).ok()?;
            }
        }
    }
    for column in pattern.order_by.iter_mut() {
        if soft_bind_errors {
            if simple_bind_expr(table, columns, &mut column.expr).is_err() {
                return None;
            }
        } else {
            simple_bind_expr(table, columns, &mut column.expr).ok()?;
        }
    }
    if let Some(pattern_where) = pattern_where_clause {
        if soft_bind_errors {
            if simple_bind_expr(table, columns, pattern_where).is_err() {
                return None;
            }
        } else {
            simple_bind_expr(table, columns, pattern_where).ok()?;
        }
    }

    if name.name.as_str() != table.table.get_name() {
        return None;
    }

    let pattern_has_order_by = !pattern.order_by.is_empty();
    let pattern_has_limit = pattern.limit.is_some();

    // If pattern has ORDER BY, it must match exactly
    if pattern_has_order_by && order_by.len() != pattern.order_by.len() {
        return None;
    }

    let mut where_query_covered: Option<usize> = None;
    let mut parameters = HashMap::default();

    // Match ORDER BY if pattern has it
    if pattern_has_order_by {
        for (pattern_column, (query_column, query_order, query_nulls)) in
            pattern.order_by.iter().zip(order_by.iter())
        {
            if *query_order != pattern_column.order.unwrap_or(SortOrder::Asc) {
                return None;
            }
            // If the query has explicit NULLS ordering, the index pattern cannot
            // satisfy it (index methods have no NULLS awareness).
            if query_nulls.is_some() {
                return None;
            }
            let num_col_args = count_fts_column_args(&pattern_column.expr);
            let captured = if num_col_args > 0 {
                try_capture_parameters_column_agnostic(
                    &pattern_column.expr,
                    query_column,
                    num_col_args,
                )
            } else {
                try_capture_parameters(&pattern_column.expr, query_column)
            };
            parameters.extend(captured?);
        }
    }

    // Match LIMIT if pattern has it
    match (pattern.limit.as_ref().map(|x| &x.expr), limit) {
        (Some(_), None) => return None,
        (Some(pattern_limit), Some(query_limit)) => {
            let captured = try_capture_parameters(pattern_limit, query_limit)?;
            parameters.extend(captured);
        }
        (None, Some(_)) | (None, None) => {}
    }

    // Match OFFSET if pattern has it
    match (
        pattern.limit.as_ref().and_then(|x| x.offset.as_ref()),
        offset,
    ) {
        (Some(_), None) => return None,
        (Some(pattern_off), Some(query_off)) => {
            let captured = try_capture_parameters(pattern_off, query_off)?;
            parameters.extend(captured);
        }
        (None, Some(_)) if pattern_has_limit => return None,
        (None, Some(_)) | (None, None) => {}
    }

    // Match WHERE clause
    if let Some(pattern_where) = pattern_where_clause {
        for (i, query_where) in query_where_terms.iter().enumerate() {
            let num_col_args = count_fts_column_args(pattern_where);
            let captured = if num_col_args > 0 {
                try_capture_parameters_column_agnostic(
                    pattern_where,
                    &query_where.expr,
                    num_col_args,
                )
            } else {
                try_capture_parameters(pattern_where, &query_where.expr)
            };
            let Some(captured) = captured else {
                continue;
            };
            if captured.iter().any(|(key, value)| {
                parameters
                    .get(key)
                    .is_some_and(|previous| !exprs_are_equivalent(previous, value))
            }) {
                continue;
            }
            parameters.extend(captured);
            where_query_covered = Some(i);
            break;
        }
    }

    // Pattern requires WHERE but we didn't match any
    if pattern_where_clause.is_some() && where_query_covered.is_none() {
        return None;
    }

    let where_covered_completely = query_where_terms.is_empty()
        || (where_query_covered.is_some() && query_where_terms.len() == 1);

    // When WHERE is not completely covered, skip patterns with ORDER BY/LIMIT
    // because post-filtering would disrupt the order or apply limits incorrectly
    if !where_covered_completely && (pattern_has_order_by || pattern_has_limit) {
        return None;
    }

    Some(IndexMethodPatternMatch {
        pattern_idx,
        parameters,
        where_covered: where_query_covered,
        pattern_has_order_by,
        pattern_has_limit,
        pattern_columns: columns.clone(),
    })
}

/// Build covered columns mapping from pattern columns.
/// Returns a HashMap mapping synthetic column IDs to pattern column IDs.
fn build_covered_columns_mapping(
    module: &dyn IndexMethodAttachment,
    pattern_columns: &[ast::ResultColumn],
    parameters: &HashMap<i32, ast::Expr>,
) -> HashMap<usize, usize> {
    let mut covered_column_id = 1_000_000;
    let mut covered_columns = HashMap::default();
    for (pattern_column_id, pattern_column) in pattern_columns.iter().enumerate() {
        let ast::ResultColumn::Expr(pattern_expr, _) = pattern_column else {
            continue;
        };
        let Some(_substituted) = module.result_column(pattern_expr, parameters) else {
            continue;
        };
        covered_columns.insert(covered_column_id, pattern_column_id);
        covered_column_id += 1;
    }
    covered_columns
}

/// Sort parameters by key and extract just the expressions as a Vec.
fn sorted_arguments_from_parameters(parameters: &HashMap<i32, ast::Expr>) -> Vec<ast::Expr> {
    let mut arguments: Vec<_> = parameters.iter().collect();
    arguments.sort_by_key(|(&i, _)| i);
    arguments.iter().map(|(_, e)| (*e).clone()).collect()
}

/// Collect index method candidates for all tables that have custom index methods.
/// This function performs pattern matching but does NOT apply the operations,
/// allowing the DP join ordering algorithm to consider index methods as candidates.
#[allow(clippy::too_many_arguments)]
fn collect_index_method_candidates(
    table_references: &TableReferences,
    available_indexes: &AvailableIndexes,
    where_clause: &[WhereTerm],
    order_by: &[(
        Box<ast::Expr>,
        SortOrder,
        Option<amphora_engine_parser::ast::NullsOrder>,
    )],
    group_by: &Option<GroupBy>,
    limit: &Option<Box<Expr>>,
    offset: &Option<Box<Expr>>,
    base_table_rows: &[RowCountEstimate],
    params: &cost_params::CostModelParams,
) -> Result<Vec<IndexMethodCandidate>> {
    let mut candidates = Vec::new();

    // Group by is not supported for index methods
    if group_by.is_some() {
        return Ok(candidates);
    }

    let tables = table_references.joined_tables();
    for (table_idx, table) in tables.iter().enumerate() {
        let Some(indexes) = available_indexes.indexes_for_table(table.internal_id) else {
            continue;
        };

        for index in indexes {
            let Some(module) = &index.index_method else {
                continue;
            };
            if index.is_backing_btree_index() {
                continue;
            }

            let definition = module.definition();
            for (pattern_idx, pattern) in definition.patterns.iter().enumerate() {
                // Use shared helper for pattern matching
                let Some(pattern_match) = try_match_index_method_pattern(
                    pattern,
                    table,
                    where_clause,
                    order_by,
                    limit,
                    offset,
                    pattern_idx,
                    true, // continue on binding failures
                ) else {
                    continue;
                };

                // Build covered columns mapping from pattern match
                let covered_columns = build_covered_columns_mapping(
                    module.as_ref(),
                    &pattern_match.pattern_columns,
                    &pattern_match.parameters,
                );

                // Sort and collect arguments before costing so the index
                // method can inspect captured literals such as LIMIT.
                let arguments = sorted_arguments_from_parameters(&pattern_match.parameters);

                // Get cost estimate from the index method
                let cost_estimate = module.init().ok().and_then(|cursor| {
                    let base_rows = base_table_rows
                        .get(table_idx)
                        .map(|r| **r)
                        .unwrap_or(params.rows_per_table_fallback);
                    cursor.estimate_cost(&IndexMethodCostContext {
                        pattern_idx: pattern_match.pattern_idx,
                        base_table_rows: base_rows,
                        arguments: &arguments,
                    })
                });

                candidates.push(IndexMethodCandidate {
                    table_idx,
                    index: index.clone(),
                    pattern_idx: pattern_match.pattern_idx,
                    arguments,
                    covered_columns,
                    where_covered: pattern_match.where_covered,
                    cost_estimate,
                });

                // Found a match for this table+index, try next index
                break;
            }
        }
    }

    Ok(candidates)
}

#[tracing::instrument(skip_all, level = tracing::Level::DEBUG)]
#[amphora_engine_macros::trace_stack]
pub fn optimize_plan(
    program: &mut ProgramBuilder,
    plan: &mut Plan,
    resolver: &Resolver,
) -> Result<()> {
    let resources_before = subquery_resources(plan);
    match plan {
        Plan::Select(plan) => optimize_select_plan(plan, resolver)?,
        Plan::Delete(plan) => optimize_delete_plan(plan, resolver)?,
        Plan::Update(plan) => optimize_update_plan(program, plan, resolver)?,
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            optimize_select_plan(right_most, resolver)?;
            for (plan, _) in left {
                optimize_select_plan(plan, resolver)?;
            }
        }
        Plan::RecursiveCte(recursive_cte) => {
            optimize_recursive_cte_query(&mut recursive_cte.initial_query, resolver)?;
            optimize_recursive_cte_query(&mut recursive_cte.recursive_query, resolver)?;
        }
    }
    let resources_after = subquery_resources(plan);
    for cursor_id in resources_before
        .cursor_ids
        .difference(&resources_after.cursor_ids)
    {
        program.release_cursor_id(*cursor_id);
    }
    for (start, count) in resources_before
        .register_ranges
        .difference(&resources_after.register_ranges)
    {
        program.release_registers(*start, *count);
    }
    // When debug tracing is enabled, print the optimized plan as a SQL string for debugging
    tracing::debug!(plan_sql = plan.to_string());
    Ok(())
}

#[derive(Default)]
struct SubqueryResources {
    cursor_ids: BTreeSet<usize>,
    register_ranges: BTreeSet<(usize, usize)>,
}

/// Find result storage reserved by subqueries in a plan.
fn subquery_resources(plan: &Plan) -> SubqueryResources {
    fn add_subqueries(subqueries: &[NonFromClauseSubquery], resources: &mut SubqueryResources) {
        for subquery in subqueries {
            match &subquery.query_type {
                SubqueryType::Exists { .. } => {}
                SubqueryType::RowValue {
                    result_reg_start,
                    num_regs,
                } => {
                    resources
                        .register_ranges
                        .insert((*result_reg_start, *num_regs));
                }
                SubqueryType::In { cursor_id, .. } => {
                    resources.cursor_ids.insert(*cursor_id);
                }
            }
            if let SubqueryState::Unevaluated {
                plan: Some(child_plan),
            } = &subquery.state
            {
                add_plan(child_plan, resources);
            }
        }
    }

    fn add_select(plan: &SelectPlan, resources: &mut SubqueryResources) {
        add_subqueries(&plan.non_from_clause_subqueries, resources);
        for table in plan.table_references.joined_tables() {
            if let Table::FromClauseSubquery(subquery) = &table.table {
                add_plan(&subquery.plan, resources);
            }
        }
    }

    fn add_plan(plan: &Plan, resources: &mut SubqueryResources) {
        match plan {
            Plan::Select(plan) => add_select(plan, resources),
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                for (plan, _) in left {
                    add_select(plan, resources);
                }
                add_select(right_most, resources);
            }
            Plan::RecursiveCte(plan) => {
                add_plan(&plan.initial_query, resources);
                add_plan(&plan.recursive_query, resources);
            }
            Plan::Delete(plan) => {
                add_subqueries(&plan.non_from_clause_subqueries, resources);
                if let Some(rowset_plan) = &plan.rowset_plan {
                    add_select(rowset_plan, resources);
                }
            }
            Plan::Update(plan) => {
                add_subqueries(&plan.non_from_clause_subqueries, resources);
                if let Some(write_set_plan) = &plan.write_set_plan {
                    add_select(&write_set_plan.select, resources);
                }
            }
        }
    }

    let mut resources = SubqueryResources::default();
    add_plan(plan, &mut resources);
    resources
}

fn optimize_recursive_cte_query(query: &mut Plan, resolver: &Resolver) -> Result<()> {
    let mut cache = SubqueryPlanCache::default();
    optimize_recursive_cte_query_with_cache(query, resolver, &mut cache)
}

fn optimize_recursive_cte_query_with_cache(
    query: &mut Plan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
) -> Result<()> {
    match query {
        Plan::Select(select) => optimize_select_plan_with_cache(select, resolver, cache),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            for (select, _) in left {
                optimize_select_plan_with_cache(select, resolver, cache)?;
            }
            optimize_select_plan_with_cache(right_most, resolver, cache)
        }
        Plan::RecursiveCte(_) | Plan::Delete(_) | Plan::Update(_) => Err(
            LimboError::InternalError("recursive CTE query is not a SELECT".to_string()),
        ),
    }
}

#[cfg(all(feature = "fts", not(target_family = "wasm")))]
/// Transform MATCH expressions to fts_match() function calls.
fn transform_match_to_fts_match(
    where_clause: &mut [WhereTerm],
    resolver: &Resolver,
    table_references: &TableReferences,
) -> Result<()> {
    use super::ast::{FunctionTail, LikeOperator, Name, TableInternalId};
    use super::expr::{walk_expr_mut, WalkControl};

    // Helper to extract table ID from a column expression
    fn get_table_id_from_expr(expr: &Expr) -> Option<TableInternalId> {
        match expr {
            Expr::Column { table, .. } => Some(*table),
            Expr::Parenthesized(exprs) if !exprs.is_empty() => get_table_id_from_expr(&exprs[0]),
            _ => None,
        }
    }

    // Helper to check if a table has an FTS index by its internal ID.
    // Resolve against the schema of the table's own database, so MATCH also
    // plans against FTS indexes in ATTACHed databases.
    let table_has_fts_index = |table_id: TableInternalId| -> bool {
        table_references
            .joined_tables()
            .iter()
            .find(|t| t.internal_id == table_id)
            .and_then(|t| {
                if let Table::BTree(btree) = &t.table {
                    Some(
                        resolver
                            .with_schema(t.database_id, |schema| schema.has_fts_index(&btree.name)),
                    )
                } else {
                    None
                }
            })
            .unwrap_or(false)
    };

    let mut match_without_fts = false;
    for term in where_clause.iter_mut() {
        let _ = walk_expr_mut(&mut term.expr, &mut |e: &mut Expr| -> Result<WalkControl> {
            match e {
                Expr::Like {
                    lhs,
                    not,
                    op: LikeOperator::Match,
                    rhs,
                    escape: _,
                } => {
                    // Check if the specific table referenced by this MATCH has an FTS index
                    let has_fts = get_table_id_from_expr(lhs).is_some_and(table_has_fts_index);

                    if !has_fts {
                        match_without_fts = true;
                        // Don't transform, we'll error after the walk
                        return Ok(WalkControl::SkipChildren);
                    }

                    // Transform MATCH to fts_match():
                    // - `col MATCH 'query'` -> `fts_match(col, 'query')`
                    // - `(col1, col2) MATCH 'query'` -> `fts_match(col1, col2, 'query')`
                    let mut args: Vec<Box<Expr>> = match lhs.as_ref() {
                        Expr::Parenthesized(cols) => cols.clone(),
                        _ => vec![lhs.clone()],
                    };
                    args.push(rhs.clone());

                    let func_call = Expr::FunctionCall {
                        name: Name::exact("fts_match".to_string()),
                        distinctness: None,
                        args,
                        order_by: vec![],
                        within_group: vec![],
                        filter_over: FunctionTail {
                            filter_clause: None,
                            over_clause: None,
                        },
                    };
                    if *not {
                        // For NOT MATCH, just wrap the whole thing in a unary NOT
                        *e = Expr::Unary(ast::UnaryOperator::Not, Box::new(func_call));
                    } else {
                        *e = func_call;
                    }
                    Ok(WalkControl::Continue)
                }
                _ => Ok(WalkControl::Continue),
            }
        });
    }

    if match_without_fts {
        return Err(LimboError::ParseError(
            "unable to use function MATCH in the requested context".to_string(),
        ));
    }

    Ok(())
}

/// Detect whether this plan qualifies for the simple-aggregate fast path.
///
/// Analogous to SQLite's `isSimpleCount()` + `minMaxQuery()`.
/// Must be called before `optimize_table_access` so the order target is available.
fn detect_simple_aggregate(plan: &SelectPlan) -> Option<SimpleAggregate> {
    // Common preconditions shared by count(*) and min/max.
    if plan.aggregates.len() != 1
        || plan.table_references.joined_tables().len() != 1
        || plan.result_columns.len() != 1
        || plan.group_by.is_some()
        || plan.contains_constant_false_condition
        || plan.aggregates.first().unwrap().filter_expr.is_some()
    {
        return None;
    }

    let table_ref = plan.table_references.joined_tables().first().unwrap();
    let agg = plan.aggregates.first().unwrap();
    let result_expr = &plan.result_columns.first().unwrap().expr;

    // The result column must be exactly the aggregate expression (not wrapped in
    // something like `length(count(*))`).
    if !exprs_are_equivalent(result_expr, &agg.original_expr) {
        return None;
    }

    let is_unfiltered_btree_count = matches!(table_ref.table, Table::BTree(..))
        && plan.table_references.outer_query_refs().is_empty()
        && plan.where_clause.is_empty()
        && plan.offset.is_none();

    match agg.func {
        AggFunc::Count0 if is_unfiltered_btree_count => Some(SimpleAggregate::Count),
        AggFunc::Count
            if is_unfiltered_btree_count
                && matches!(agg.distinctness, super::plan::Distinctness::NonDistinct)
                && agg.args[0].is_nonnull(&plan.table_references) =>
        {
            Some(SimpleAggregate::Count)
        }
        AggFunc::Min | AggFunc::Max
            if agg.args.len() == 1
                && matches!(
                    table_ref.table,
                    Table::BTree(..) | Table::FromClauseSubquery(..)
                ) =>
        {
            // Unlike COUNT(*), MIN/MAX may still use the fast path with a
            // WHERE clause as long as the chosen access path can walk directly
            // to the first qualifying extremum row.
            let argument = agg.args[0].clone();
            let order = if matches!(agg.func, AggFunc::Min) {
                SortOrder::Asc
            } else {
                SortOrder::Desc
            };
            let collation = get_collseq_from_expr(&argument, &plan.table_references)
                .ok()
                .flatten();
            Some(SimpleAggregate::MinMax(Box::new(MinMaxDef {
                func: agg.func.clone(),
                argument,
                order,
                collation,
            })))
        }
        _ => None,
    }
}

/// The table reads chosen by the join search.
struct TableAccessPlan {
    access_methods: Vec<AccessMethod>,
    constraints: Vec<TableConstraints>,
    join: JoinN,
    /// Each table position contains an optional unmatched-right plan.
    /// `None` means no extra read, or a default scan when the join needs one.
    unmatched_right_rows_plans: Vec<Option<UnmatchedRightRowsPlan>>,
    subquery_calls: SmallVec<[CorrelatedSubqueryEstimate; 2]>,
    order_target: Option<OrderTarget>,
    sort_eliminated: bool,
    initial_input_rows: f64,
    /// Amphora (T-QT.5.3): the costs the plan was found with, and each table's rows, for the star
    /// filters chosen once the plan is applied.
    params: cost_params::CostModelParams,
    base_rows: Vec<f64>,
    filtered_rows: Vec<f64>,
}

#[derive(Default)]
struct SubqueryPlanCache {
    // The original and changed forms copy the same child subqueries. Keep a
    // finished child plan so the next copy does not plan that child again.
    from_clause: HashMap<TableInternalId, Plan>,
    correlated: HashMap<(TableInternalId, u64), Plan>,
}

/**
 * Make a few passes over the plan to optimize it.
 * TODO: these could probably be done in less passes,
 * but having them separate makes them easier to understand
 */
#[amphora_engine_macros::trace_stack]
pub fn optimize_select_plan(plan: &mut SelectPlan, resolver: &Resolver) -> Result<()> {
    let mut cache = SubqueryPlanCache::default();
    optimize_select_plan_with_cache(plan, resolver, &mut cache)
}

/// Whether the unnested form can be emitted.
///
/// Unnesting moves a subquery's WHERE clause into the outer query, so a term
/// that is always false can travel with it, as in
/// `WHERE a IN (SELECT z FROM t WHERE 'abc' AND t.z = o.b)`. The emitter skips
/// loop setup for a query that returns no rows, and that setup is where a table
/// the rewrite added to the FROM clause gets its result registers. Reading
/// those registers afterwards is a bug, so run the correlated form instead. It
/// returns the same rows.
fn rewritten_form_is_emittable(rewritten: &SelectPlan) -> bool {
    !rewritten.contains_constant_false_condition
}

#[amphora_engine_macros::trace_stack]
fn optimize_select_plan_with_cache(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
) -> Result<()> {
    if !plan
        .non_from_clause_subqueries
        .iter()
        .any(|subquery| subquery.correlated)
    {
        return optimize_select_plan_form(plan, resolver, cache);
    }

    #[cfg(feature = "simulator")]
    if resolver.subquery_unnesting_mode() == crate::SubqueryUnnestingMode::Disabled {
        return optimize_select_plan_form(plan, resolver, cache);
    }

    // TODO: Let join search run a correlated subquery as soon as all columns
    // that it needs are ready. It can then compare that step with the added
    // join tables in one search. Until then, both forms need their own search.
    let mut rewritten = plan.clone();
    let rewrites =
        unnest::rewrite_correlated_subqueries(&mut rewritten, resolver, unnest::Reach::General)?;
    if !rewrites.any {
        return optimize_select_plan_form(plan, resolver, cache);
    }
    // PL.10: where the general forms went further than the fixed patterns, the patterns' form is
    // planned too, and kept where it is the cheapest: a query the patterns served keeps its plan
    // when a general form would cost more.
    let mut patterns = None;
    if rewrites.general {
        let mut form = plan.clone();
        if unnest::rewrite_correlated_subqueries(&mut form, resolver, unnest::Reach::Patterns)?.any
        {
            patterns = Some(form);
        }
    }

    #[cfg(feature = "simulator")]
    if resolver.subquery_unnesting_mode() == crate::SubqueryUnnestingMode::Forced {
        let rewritten_table_plan =
            find_select_plan_form(&mut rewritten, resolver, cache, false, None)?;
        if !rewritten_form_is_emittable(&rewritten) {
            return optimize_select_plan_form(plan, resolver, cache);
        }
        *plan = rewritten;
        apply_select_table_plan(plan, rewritten_table_plan, resolver)?;
        return Ok(());
    }

    // Amphora (QT.5): a connection that asks for hash joins only asks that its joins run as hash
    // joins. A correlated subquery left in place runs as a nested loop beneath its query, so the
    // unnested form is taken wherever it can be emitted, as the forced unnesting mode takes it,
    // rather than weighed against that loop.
    if resolver.join_methods().hash_shaped_only() {
        let rewritten_table_plan =
            find_select_plan_form(&mut rewritten, resolver, cache, false, None)?;
        if !rewritten_form_is_emittable(&rewritten) {
            return optimize_select_plan_form(plan, resolver, cache);
        }
        *plan = rewritten;
        apply_select_table_plan(plan, rewritten_table_plan, resolver)?;
        return Ok(());
    }

    let original_table_plan = find_select_plan_form(plan, resolver, cache, true, None)?;
    // The query already returns no rows, so a cheaper form cannot be found.
    if plan.contains_constant_false_condition {
        apply_select_table_plan(plan, original_table_plan, resolver)?;
        return Ok(());
    }
    let cost_limit = plan.estimated_cost.map(Cost);
    let rewritten_table_plan =
        find_select_plan_form(&mut rewritten, resolver, cache, false, cost_limit)?;
    // A form that returns no rows costs nothing, so it would always win the
    // comparison below. Check that it can be emitted before comparing costs.
    let use_rewritten = rewritten_form_is_emittable(&rewritten)
        && matches!(
            (plan.estimated_cost, rewritten.estimated_cost),
            (Some(original_cost), Some(rewritten_cost)) if rewritten_cost <= original_cost
        );
    tracing::debug!(
        original_cost = plan.estimated_cost,
        rewritten_cost = rewritten.estimated_cost,
        use_rewritten,
        "correlated-subquery form cost comparison"
    );
    if let Some(mut form) = patterns {
        let best_cost = if use_rewritten {
            rewritten.estimated_cost
        } else {
            plan.estimated_cost
        };
        let form_table_plan =
            find_select_plan_form(&mut form, resolver, cache, false, best_cost.map(Cost))?;
        // At equal cost the form with fewer subqueries left wins, as below: the general form over
        // the patterns', the patterns' over the written one.
        let wins = |form_cost: f64, best_cost: f64| {
            if use_rewritten {
                form_cost < best_cost
            } else {
                form_cost <= best_cost
            }
        };
        if rewritten_form_is_emittable(&form)
            && matches!(
                (best_cost, form.estimated_cost),
                (Some(best_cost), Some(form_cost)) if wins(form_cost, best_cost)
            )
        {
            *plan = form;
            apply_select_table_plan(plan, form_table_plan, resolver)?;
            return Ok(());
        }
    }
    if use_rewritten {
        // Equal work is better without one subquery call per outer row.
        *plan = rewritten;
        apply_select_table_plan(plan, rewritten_table_plan, resolver)?;
    } else {
        apply_select_table_plan(plan, original_table_plan, resolver)?;
    }

    Ok(())
}

/// Choose table reads for one version of a query.
fn optimize_select_plan_form(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
) -> Result<()> {
    let table_plan = find_select_plan_form(plan, resolver, cache, false, None)?;
    apply_select_table_plan(plan, table_plan, resolver)
}

/// Find the table reads for one version of a query.
fn find_select_plan_form(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
    save_subquery_plans: bool,
    cost_limit: Option<Cost>,
) -> Result<Option<TableAccessPlan>> {
    let schema = resolver.schema();
    #[cfg(feature = "optimizer_params")]
    let base: &cost_params::CostModelParams = &cost_params::LOADED_PARAMS;
    #[cfg(not(feature = "optimizer_params"))]
    let base: &cost_params::CostModelParams = &cost_params::DEFAULT_PARAMS;
    // Amphora: what a table lookup costs depends on the connection's cache (decision 5).
    // Amphora (PL.12): and with the values its estimates may read for the statement's parameters.
    let params = &base
        .with_cache_pages(resolver.cache_pages())
        .with_page_bytes(resolver.page_bytes())
        .with_statement_memory(resolver.statement_memory())
        .with_learned(resolver.learned_weights())
        .with_rowid_seek(resolver.learned_rowid_seek())
        .with_cached_page(resolver.learned_cached_page())
        .with_fitted(resolver.fitted_weights())
        .with_plan_values(resolver.plan_values())
        .with_is_value_estimate(resolver.is_value_estimate());
    plan.estimated_output_rows = None;
    plan.estimated_cost = None;

    // A rewrite can move MATCH terms out of a subquery, so do this after the
    // query form has been chosen.
    #[cfg(all(feature = "fts", not(target_family = "wasm")))]
    transform_match_to_fts_match(&mut plan.where_clause, resolver, &plan.table_references)?;

    // EXISTS only needs one row. Add LIMIT 1 to subqueries left after the
    // rewrite. The rewrite must see the limit written by the user, if any.
    for subquery in &mut plan.non_from_clause_subqueries {
        if matches!(subquery.query_type, ast::SubqueryType::Exists { .. }) {
            if let SubqueryState::Unevaluated {
                plan: Some(inner_plan),
                ..
            } = &mut subquery.state
            {
                if let Plan::Select(ref mut inner_plan) = inner_plan.as_mut() {
                    if inner_plan.limit.is_none() {
                        inner_plan.limit = Some(Box::new(Expr::Literal(ast::Literal::Numeric(
                            "1".to_string(),
                        ))));
                    }
                }
            }
        }
    }
    optimize_subqueries(plan, resolver, cache, save_subquery_plans)?;
    let available_indexes =
        AvailableIndexes::for_table_references(resolver, &plan.table_references)
            .with_primary_roots(&plan.table_references)?;
    rewrite_or_terms(
        &mut plan.where_clause,
        &available_indexes,
        &anti_joined_tables(&plan.table_references),
        &|table, column| column_read_can_raise(&plan.table_references, resolver, table, column),
    )?;
    if let ConstantConditionEliminationResult::ImpossibleCondition = eliminate_constant_conditions(
        &mut plan.where_clause,
        plan.table_references.has_right_or_full_join(),
    )? {
        plan.contains_constant_false_condition = true;
        plan.estimated_output_rows = Some(0.0);
        plan.estimated_cost = Some(0.0);
        // The plan reads no table: each access is estimated at no rows, so EXPLAIN gives the join
        // its estimate, 0, as it does any other plan's (decision 13).
        for (position, table) in plan
            .table_references
            .joined_tables_mut()
            .iter_mut()
            .enumerate()
        {
            table.plan_estimate = Some(TablePlanEstimate {
                input_rows: 0.0,
                rows_per_input: 0.0,
                output_rows: 0.0,
                access_cost: 0.0,
                total_cost: 0.0,
                position,
                star_filter: None,
            });
        }
        plan_correlated_subqueries(plan, resolver, &[], cache, save_subquery_plans)?;
        return Ok(None);
    }

    plan.simple_aggregate = detect_simple_aggregate(plan);
    let hashed_aggregates = if crate::translate::group_by::groups_may_hash(plan) {
        Some(plan.aggregates.len())
    } else {
        None
    };
    // Amphora: a read of one table, with no grouping, aggregate, window or DISTINCT between it
    // and its LIMIT, may stop after the rows the LIMIT and OFFSET keep (decisions 16 and 17, E5).
    let row_goal = (plan.table_references.joined_tables().len() == 1
        && plan.group_by.is_none()
        && plan.aggregates.is_empty()
        && plan.window.is_none()
        && !plan.distinctness.is_distinct())
    .then(|| {
        plan.limit
            .as_deref()
            .and_then(|limit| limit_row_goal(limit, plan.offset.as_deref()))
    })
    .flatten();
    let allow_columnar_scan = resolver.versioned_storage().is_some()
        && (crate::translate::parallel::column_copy_eligible(plan)
            || ((!plan.aggregates.is_empty() || plan.group_by.is_some())
                && !plan.table_references.joined_tables().is_empty())
            || plan.table_references.joined_tables().len() > 1);
    let table_plan = find_table_access_plan(
        schema,
        resolver,
        &mut plan.result_columns,
        &mut plan.table_references,
        &available_indexes,
        &mut plan.where_clause,
        &mut plan.order_by,
        &mut plan.group_by,
        plan.simple_aggregate.as_ref(),
        &plan.non_from_clause_subqueries,
        &mut plan.limit,
        &mut plan.offset,
        plan.input_cardinality_hint.unwrap_or(1.0),
        cost_limit,
        hashed_aggregates,
        row_goal,
        allow_columnar_scan,
    )?;

    if matches!(plan.simple_aggregate, Some(SimpleAggregate::MinMax(_)))
        && !table_plan
            .as_ref()
            .is_some_and(|table_plan| table_plan.sort_eliminated)
    {
        plan.simple_aggregate = None;
    }

    let table_cost = table_plan.as_ref().map(|table_plan| {
        table_plan.join.cost + required_group_sort_and_read_cost(plan, table_plan, params)
    });
    let mut subquery_calls = table_plan
        .as_ref()
        .map(|table_plan| table_plan.subquery_calls.clone())
        .unwrap_or_default();

    if let Some(table_plan) = table_plan.as_ref() {
        let rows_before_limit =
            estimate_select_output_rows(plan, table_plan.join.output_cardinality, schema);
        let rows_before_limit = distinct_rows(plan, rows_before_limit, params);
        let mut rows = rows_before_limit;
        if let Some(limit_rows) = plan.limit.as_deref().and_then(literal_limit_rows) {
            rows = rows.min(limit_rows);
            if rows_before_limit > 0.0 {
                // These call counts cover the full result. LIMIT only
                // needs the same share of those calls.
                let call_scale = (rows / rows_before_limit).min(1.0);
                for estimate in &mut subquery_calls {
                    estimate.calls *= call_scale;
                }
            }
        }
        plan.estimated_output_rows = Some(rows);
        for estimate in &mut subquery_calls {
            if let Some(subquery) = plan
                .non_from_clause_subqueries
                .iter()
                .find(|subquery| subquery.internal_id == estimate.subquery_id)
            {
                estimate.calls = subquery_calls_where_it_runs(
                    subquery.eval_phase,
                    estimate.calls,
                    rows_before_limit,
                );
            }
        }
    }

    plan_correlated_subqueries(plan, resolver, &subquery_calls, cache, save_subquery_plans)?;

    let table_cost = table_cost.or_else(|| {
        plan.table_references
            .joined_tables()
            .is_empty()
            .then_some(Cost(0.0))
    });
    if let Some(table_cost) = table_cost {
        let subquery_cost =
            plan.non_from_clause_subqueries
                .iter()
                .try_fold(0.0, |total, subquery| {
                    let SubqueryState::Unevaluated {
                        plan: Some(inner_plan),
                    } = &subquery.state
                    else {
                        return None;
                    };
                    let calls = if subquery.correlated {
                        subquery_calls
                            .iter()
                            .find(|estimate| estimate.subquery_id == subquery.internal_id)
                            .map(|estimate| estimate.calls)
                            .unwrap_or_else(|| plan.input_cardinality_hint.unwrap_or(1.0))
                    } else {
                        1.0
                    };
                    // Starting the subquery program takes work on every call.
                    let call_cost = calls.max(1.0) * params.cpu_cost_per_seek;
                    inner_plan
                        .estimated_cost()
                        .map(|cost| total + cost + call_cost)
                });
        if let Some(subquery_cost) = subquery_cost {
            plan.estimated_cost = Some(table_cost.0 + subquery_cost);
        }
    }

    Ok(table_plan)
}

fn required_group_sort_and_read_cost(
    plan: &SelectPlan,
    table_plan: &TableAccessPlan,
    params: &cost_params::CostModelParams,
) -> Cost {
    let group_sort_eliminated = table_plan.sort_eliminated
        && table_plan.order_target.as_ref().is_some_and(|target| {
            matches!(
                &target.purpose,
                OrderTargetPurpose::EliminatesSort(
                    EliminatesSortBy::Group | EliminatesSortBy::GroupByAndOrder
                )
            )
        });
    if plan.group_by.as_ref().is_none_or(|group| group.sort_elided) || group_sort_eliminated {
        return Cost(0.0);
    }
    let rows = table_plan.join.output_cardinality;
    // Amphora: a GROUP BY grouped in a hash table reads back its groups, not its rows (decision 7).
    match table_plan.order_target.as_ref() {
        Some(target) => {
            let read_back = target.hashed_groups.map_or(rows, |groups| groups.min(rows));
            Cost(
                cost::order_cost(target, rows, params).0
                    + estimate_scan_cost(read_back, 1.0, params).0,
            )
        }
        None => estimate_sort_cpu_cost(rows, params) + estimate_scan_cost(rows, 1.0, params),
    }
}

/// Amphora: the groups a GROUP BY over `target`'s columns makes, as ANALYZE counts the distinct
/// values of an index of their one table that those columns lead, if a hash table of `num_accs`
/// accumulators holds them within its budget (`docs/design/planner.md` decision 7). None when
/// ANALYZE doesn't say or they don't fit: not supplying the order is then costed as a sort. The
/// budget is the statement's, `statement_memory` (executor decision 8): the most any one of its
/// tables is given.
fn estimate_hashed_groups(
    target: &OrderTarget,
    num_accs: usize,
    statement_memory: usize,
    tables: &TableReferences,
    available_indexes: &AvailableIndexes,
    schema: &Schema,
) -> Option<f64> {
    let table_id = target.columns.first()?.table_id;
    let mut columns = Vec::with_capacity(target.columns.len());
    for column in &target.columns {
        match column.target {
            ColumnTarget::Column(pos) if column.table_id == table_id => columns.push(pos),
            _ => return None,
        }
    }
    let btree = tables.find_joined_table_by_internal_id(table_id)?.btree()?;
    let stats = schema.analyze_stats.table_stats(&btree.name)?;
    let leading = columns.len();
    let groups = available_indexes
        .indexes_for_table(table_id)?
        .iter()
        .filter(|index| {
            index.index_method.is_none()
                && index.columns.len() >= leading
                && index
                    .columns
                    .iter()
                    .take(leading)
                    .all(|c| columns.contains(&c.pos_in_table))
        })
        .find_map(|index| {
            let stat = stats.index_stats.get(&index.name)?;
            let total = stat.total_rows.or(stats.row_count)?;
            let per_group = *stat
                .avg_rows_per_distinct_prefix
                .get(leading.checked_sub(1)?)?;
            if per_group == 0 {
                return None;
            }
            Some(total as f64 / per_group as f64)
        })?;
    let room =
        crate::vdbe::group_table::groups_in_budget(leading, num_accs, statement_memory) as f64;
    if groups <= room {
        Some(groups)
    } else {
        None
    }
}

/// Write the winning table plan into one version of a query.
fn apply_select_table_plan(
    plan: &mut SelectPlan,
    table_plan: Option<TableAccessPlan>,
    resolver: &Resolver,
) -> Result<()> {
    let Some(table_plan) = table_plan else {
        return Ok(());
    };
    let sort_was_eliminated = table_plan.sort_eliminated;
    let saved_order_by = if sort_was_eliminated {
        Some(plan.order_by.clone())
    } else {
        None
    };
    let group_sort_already_elided = plan
        .group_by
        .as_ref()
        .is_some_and(|group| group.sort_elided);
    let dp_sort_penalty = if sort_was_eliminated {
        cost::estimate_sort_cpu_cost(table_plan.join.output_cardinality, &table_plan.params).0
    } else {
        0.0
    };
    let (lip_params, lip_base_rows, lip_filtered_rows, dp_plan_cost) = (
        table_plan.params.clone(),
        table_plan.base_rows.clone(),
        table_plan.filtered_rows.clone(),
        table_plan.join.cost.0,
    );
    let (join_order, loop_order) = apply_table_access_plan(
        resolver,
        &mut plan.table_references,
        &mut plan.where_clause,
        &mut plan.order_by,
        &mut plan.group_by,
        table_plan,
    )?;
    plan.join_order = join_order;
    plan.loop_order = loop_order;
    // Amphora (QT.5, PL.5, W3-5): unified RPT+ multi-hop & cyclic cascade predicate transfer.
    let allow_build_materialization = plan.table_references.outer_query_refs().is_empty()
        && !plan
            .non_from_clause_subqueries
            .iter()
            .any(|sq| sq.correlated);
    let transfer_plan =
        predicate_transfer::plan_transfer_graph(&predicate_transfer::TransferPlanInput {
            rule: resolver.star_filters(),
            tables: &plan.table_references,
            where_clause: &plan.where_clause,
            join_order: &plan.join_order,
            base_rows: &lip_base_rows,
            filtered_rows: &lip_filtered_rows,
            allow_build_materialization,
            params: &lip_params,
        });
    plan.table_references.set_predicate_transfer(transfer_plan);
    // Amphora (W3-6A): upgrade cyclic equi-join cores and multi-branch hash-join diamonds to the
    // unified Diamond `Lookup`/`Expand` + Free Join Lazy `COLT` execution plan before finalizing
    // binary build-input materialization.
    let applied_diamond = diamond::apply_diamond_colt_plan(
        plan,
        resolver,
        &diamond::DiamondPlanInput {
            base_rows: &lip_base_rows,
            filtered_rows: &lip_filtered_rows,
            params: &lip_params,
            dp_plan_cost,
            sort_was_eliminated,
            dp_sort_penalty,
        },
    )?;
    if applied_diamond && sort_was_eliminated {
        plan.loop_order.clear();
        if let Some(order_by) = saved_order_by {
            plan.order_by = order_by;
        }
        if let Some(group) = plan.group_by.as_mut() {
            group.sort_elided = group_sort_already_elided;
        }
    }
    // When an inner hash-join build table receives an RPT+ lookahead filter, materialize its
    // filtered rowids so `star::emit_builds`/`star::emit_probes` prune rows BEFORE `HashBuild`.
    // Restrict to the leading probe loop (`join_order[0]`) with a plain table-scan build input
    // and no bushy `build_group` so `select.rs` emits pure `RowidOnly` materialization and never
    // absorbs prior loops into a multi-table `KeyPayload` prefix.
    // Diamond/COLT plans probe RPT+ directly inside each build scan without ephemeral copies.
    if !applied_diamond
        && allow_build_materialization
        && !plan.table_references.predicate_transfer().is_empty()
    {
        let first_loop_idx = plan.join_order.first().map(|m| m.original_idx);
        let has_bushy_build_group = plan
            .table_references
            .joined_tables()
            .iter()
            .any(|t| matches!(&t.op, Operation::HashJoin(hj) if !hj.build_group.is_empty()));
        if !has_bushy_build_group {
            let plain_scan_targets: Vec<bool> = plan
                .table_references
                .joined_tables()
                .iter()
                .enumerate()
                .map(|(idx, table)| {
                    matches!(
                        &table.op,
                        Operation::Scan(Scan::BTreeTable { index: None, .. })
                    ) && !table.selected_index_stores_used_columns()
                        && plan
                            .table_references
                            .predicate_transfer()
                            .probes_for(idx)
                            .is_some()
                })
                .collect();
            for joined_table in plan.table_references.joined_tables_mut().iter_mut() {
                if let Operation::HashJoin(ref mut hj) = joined_table.op {
                    if hj.join_type == HashJoinType::Inner
                        && !hj.materialize_build_input
                        && hj.build_group.is_empty()
                        && hj.diamond_plan.is_none()
                        && first_loop_idx == Some(hj.probe_table_idx)
                        && plain_scan_targets
                            .get(hj.build_table_idx)
                            .copied()
                            .unwrap_or(false)
                    {
                        hj.materialize_build_input = true;
                    }
                }
            }
        }
    }
    Ok(())
}

fn optimize_delete_plan(plan: &mut DeletePlan, resolver: &Resolver) -> Result<()> {
    let schema = resolver.schema();
    let available_indexes =
        AvailableIndexes::for_table_references(resolver, &plan.table_references)
            .with_primary_roots(&plan.table_references)?;
    #[cfg(all(feature = "fts", not(target_family = "wasm")))]
    transform_match_to_fts_match(&mut plan.where_clause, resolver, &plan.table_references)?;

    rewrite_or_terms(
        &mut plan.where_clause,
        &available_indexes,
        &anti_joined_tables(&plan.table_references),
        &|table, column| column_read_can_raise(&plan.table_references, resolver, table, column),
    )?;
    if let ConstantConditionEliminationResult::ImpossibleCondition =
        eliminate_constant_conditions(&mut plan.where_clause, false)?
    {
        plan.contains_constant_false_condition = true;
        return Ok(());
    }

    if let Some(rowset_plan) = plan.rowset_plan.as_mut() {
        optimize_select_plan(rowset_plan, resolver)?;
    }

    let mut order_by = vec![];
    let _ = optimize_table_access(
        schema,
        resolver,
        &mut plan.result_columns,
        &mut plan.table_references,
        &available_indexes,
        &mut plan.where_clause,
        &mut order_by,
        &mut None,
        None,
        &plan.non_from_clause_subqueries,
        &mut None,
        &mut None,
        1.0,
    )?;

    Ok(())
}

fn optimize_update_plan(
    program: &mut ProgramBuilder,
    plan: &mut UpdatePlan,
    resolver: &Resolver,
) -> Result<()> {
    let schema = resolver.schema();
    let is_update_from = !plan.from_tables.joined_tables().is_empty();
    if is_update_from {
        plan.safety.require(DmlSafetyReason::UpdateFrom);
    }
    let mut target_tables = TableReferences::new(
        vec![plan.target_table.clone()],
        plan.from_tables.outer_query_refs().to_vec(),
    );
    #[cfg(all(feature = "fts", not(target_family = "wasm")))]
    transform_match_to_fts_match(&mut plan.where_clause, resolver, &target_tables)?;
    let available_indexes = AvailableIndexes::for_table_references(resolver, &target_tables)
        .with_primary_roots(&target_tables)?;
    rewrite_or_terms(
        &mut plan.where_clause,
        &available_indexes,
        &anti_joined_tables(&target_tables),
        &|table, column| column_read_can_raise(&target_tables, resolver, table, column),
    )?;
    if let ConstantConditionEliminationResult::ImpossibleCondition = eliminate_constant_conditions(
        &mut plan.where_clause,
        plan.from_tables.has_right_or_full_join(),
    )? {
        plan.contains_constant_false_condition = true;
        if is_update_from {
            let update_from_set_result_columns = update_from_set_result_columns(&plan.set_clauses);
            build_update_write_set_plan(program, plan, update_from_set_result_columns)?;
        }
        return Ok(());
    }
    if is_update_from {
        let update_from_set_result_columns = update_from_set_result_columns(&plan.set_clauses);
        build_update_write_set_plan(program, plan, update_from_set_result_columns)?;
        optimize_select_plan(
            &mut plan
                .write_set_plan
                .as_mut()
                .expect("UPDATE ... FROM must build its write-set SELECT before optimization")
                .select,
            resolver,
        )?;
        return Ok(());
    }

    let mut order_by = vec![];
    let optimize_result = optimize_table_access(
        schema,
        resolver,
        &mut [],
        &mut target_tables,
        &available_indexes,
        &mut plan.where_clause,
        &mut order_by,
        &mut None,
        None,
        &plan.non_from_clause_subqueries,
        &mut None,
        &mut None,
        1.0,
    )?;
    plan.target_table = target_tables
        .joined_tables()
        .first()
        .expect("UPDATE must optimize exactly one target table")
        .clone();

    if let Some(reason) = update_write_set_reason(plan, resolver)? {
        plan.safety.require(reason);
    }

    if !plan.safety.requires_stable_write_set() {
        return Ok(());
    }

    let join_order = optimize_result.unwrap_or_else(|| default_join_order(&target_tables));

    build_update_write_set_plan(program, plan, Vec::new())?;
    plan.write_set_plan
        .as_mut()
        .expect("stable-write-set UPDATE must build a write-set SELECT")
        .select
        .join_order = join_order;
    Ok(())
}

fn update_write_set_reason(
    plan: &UpdatePlan,
    resolver: &Resolver,
) -> Result<Option<DmlSafetyReason>> {
    let table_ref = &plan.target_table;
    let reason = 'requires: {
        let Some(btree_table_arc) = table_ref.table.btree() else {
            break 'requires None;
        };
        let btree_table = btree_table_arc.as_ref();

        // Multi-index scans gather rowids from multiple index branches.
        // For UPDATE, we always use the prebuilt ephemeral-table path so writes run against
        // that fixed rowid list (no surprises from branch/index overlap).
        if matches!(table_ref.op, Operation::MultiIndexScan(_)) {
            break 'requires Some(DmlSafetyReason::MultiIndexScan);
        }

        // Index method cursors that stream lazily need rowids collected first.
        if let Operation::IndexMethodQuery(query) = &table_ref.op {
            let attachment = query
                .index
                .index_method
                .as_ref()
                .expect("IndexMethodQuery always has an index_method attachment");
            if !attachment.definition().results_materialized {
                break 'requires Some(DmlSafetyReason::IndexMethodNotMaterialized);
            }
        }

        // Check if there are UPDATE triggers
        let updated_cols: ColumnMask = plan
            .set_clauses
            .iter()
            .map(|set_clause| set_clause.column_index)
            .try_collect()?;
        let database_id = table_ref.database_id;
        if has_triggers_including_temp(
            resolver,
            database_id,
            TriggerEvent::Update,
            Some(&updated_cols),
            btree_table,
        ) {
            break 'requires Some(DmlSafetyReason::Trigger);
        }

        // FK cascading actions on the target's parent key may fire writes on
        // other tables (CASCADE / SET NULL / SET DEFAULT). Those writes can in
        // turn fire triggers that mutate the target table while the UPDATE
        // scan is still iterating it, causing rows to be skipped or visited
        // twice. Self-referential cascades likewise rewrite rows in the
        // target during the scan. Materialize target rowids first to keep
        // the write set stable. (See issue #6460.)
        let referencing_fks = resolver.with_schema(database_id, |s| {
            s.resolved_fks_referencing(&btree_table.name)
        })?;
        for fk in &referencing_fks {
            // RESTRICT judges each row as it changes, so it needs SQLite's order of them, their
            // rowids'.
            if matches!(fk.fk.on_update, RefAct::NoAction) {
                continue;
            }
            if fk.parent_key_may_change(&updated_cols, btree_table)? {
                break 'requires Some(DmlSafetyReason::FkCascade);
            }
        }

        // Any subquery in the WHERE clause is evaluated row-by-row during the
        // UPDATE scan. If the subquery reads a table that the UPDATE could
        // mutate (directly via the target table, or transitively via triggers
        // / FKs), it may observe rows already modified by earlier iterations
        // and produce incorrect results. Detecting all such mutation paths
        // precisely is expensive, so we conservatively materialize target
        // rowids whenever the UPDATE has any WHERE-clause subquery.
        // (See issue #5806.)
        if plan
            .non_from_clause_subqueries
            .iter()
            .any(|sq| sq.origin == SubqueryOrigin::DmlWhere)
        {
            break 'requires Some(DmlSafetyReason::SubqueryInWhere);
        }

        // REPLACE mode requires ephemeral table because REPLACE deletes conflicting rows,
        // which can corrupt the iteration order when iterating via an index.
        if matches!(
            plan.or_conflict,
            Some(amphora_engine_parser::ast::ResolveType::Replace)
        ) {
            break 'requires Some(DmlSafetyReason::ReplaceMode);
        }

        let rowid_alias_used = plan.set_clauses.iter().any(|set_clause| {
            set_clause.column_index != ROWID_SENTINEL
                && btree_table.columns()[set_clause.column_index].is_rowid_alias()
        });
        let direct_rowid_update = plan
            .set_clauses
            .iter()
            .any(|set_clause| set_clause.column_index == ROWID_SENTINEL);
        if rowid_alias_used || direct_rowid_update {
            break 'requires Some(DmlSafetyReason::KeyMutation);
        }

        // The UPDATE must not change entries of the index that it scans.
        let Some(index) = table_ref.op.index() else {
            break 'requires None;
        };
        if plan
            .indexes_to_update
            .iter()
            .any(|updated| updated.name == index.name)
        {
            break 'requires Some(DmlSafetyReason::KeyMutation);
        }
        break 'requires None;
    };

    Ok(reason)
}

fn collect_subquery_ids_from_exprs<'a>(
    exprs: impl IntoIterator<Item = &'a ast::Expr>,
) -> Result<BitSet<amphora_engine_parser::ast::TableInternalId>> {
    use crate::translate::expr::walk_expr;
    use crate::translate::expr::WalkControl;

    let mut ids = BitSet::<amphora_engine_parser::ast::TableInternalId>::default();
    let mut collector = |e: &ast::Expr| -> Result<WalkControl> {
        if let ast::Expr::SubqueryResult { subquery_id, .. } = e {
            ids.set(*subquery_id)?;
        }
        Ok(WalkControl::Continue)
    };
    for expr in exprs {
        walk_expr(expr, &mut collector)?;
    }
    Ok(ids)
}

/// Collect SubqueryResult IDs referenced in SET clause and RETURNING expressions.
/// These subqueries must stay in the main update plan (evaluated during the update phase),
/// not be moved to the ephemeral plan (which only collects rowids).
fn collect_update_phase_subquery_ids(
    plan: &UpdatePlan,
) -> Result<BitSet<amphora_engine_parser::ast::TableInternalId>> {
    let mut ids = collect_subquery_ids_from_exprs(
        plan.set_clauses
            .iter()
            .map(|set_clause| set_clause.expr.as_ref()),
    )?;
    ids.union_with(&collect_subquery_ids_from_exprs(
        plan.returning
            .iter()
            .flat_map(|returning| returning.iter().map(|column| &column.expr)),
    )?)?;
    Ok(ids)
}

fn update_from_scratch_col_name(idx: usize) -> String {
    format!("__update_from_{idx}")
}

fn update_from_scratch_columns(set_clause_count: usize) -> Result<crate::alloc::Vec<Column>> {
    Ok((0..set_clause_count)
        .map(|idx| {
            // Keep scratch-table columns at BLOB affinity so materializing SET payloads
            // does not coerce values before the real target-column affinity is applied.
            Column::new(
                Some(update_from_scratch_col_name(idx)),
                "BLOB".to_string(),
                None,
                None,
                Type::Blob,
                None,
                ColDef::default(),
            )
        })
        .try_collect()?)
}

/// Build the SELECT that gathers the stable write set for an UPDATE before the
/// mutating write loop runs.
///
/// Plain UPDATE materializes only target rowids. `UPDATE ... FROM` materializes
/// both the chosen SET payloads and the target rowid, using the FROM-side graph
/// plus the target table as the read-side SELECT source.
fn build_update_write_set_plan(
    program: &mut ProgramBuilder,
    plan: &mut UpdatePlan,
    update_from_set_result_columns: Vec<ResultSetColumn>,
) -> Result<()> {
    let scratch_table_id = program.table_reference_counter.next();
    let is_update_from = !plan.from_tables.joined_tables().is_empty();
    let columns = if is_update_from {
        update_from_scratch_columns(plan.set_clauses.len())?
    } else {
        std::iter::once((*ROWID_COLUMN).clone()).try_collect()?
    };
    let ephemeral_table = Arc::new(BTreeTable::new(
        0, // root_page, not relevant for ephemeral table definition
        "ephemeral_scratch".to_string(),
        crate::alloc::vec![],
        columns,
        BTreeCharacteristics::HAS_ROWID,
        crate::alloc::vec![],
        crate::alloc::vec![],
        crate::alloc::vec![],
        None,
    ));

    let temp_cursor_id = program.alloc_cursor_id_keyed(
        CursorKey::table(scratch_table_id),
        CursorType::BTreeTable(ephemeral_table.clone()),
    );

    let write_set_tables = if is_update_from {
        let mut from_tables = plan.from_tables.clone();
        let mut target_table = plan.target_table.clone();
        target_table.join_info = Some(JoinInfo {
            join_type: JoinType::Inner,
            using: vec![],
            no_reorder: false,
            lateral: false,
        });
        from_tables.add_joined_table(target_table);
        from_tables
    } else {
        TableReferences::new(
            vec![plan.target_table.clone()],
            plan.from_tables.outer_query_refs().to_vec(),
        )
    };
    let rowid_internal_id = plan.target_table.internal_id;

    let mut result_columns = update_from_set_result_columns;
    result_columns.push(ResultSetColumn {
        expr: Expr::RowId {
            database: None,
            table: rowid_internal_id,
        },
        alias: None,
        implicit_column_name: None,
        contains_aggregates: false,
    });

    let join_order = default_join_order(&write_set_tables);
    let write_set_select = SelectPlan {
        table_references: write_set_tables,
        result_columns,
        where_clause: std::mem::take(&mut plan.where_clause),
        group_by: None,     // N/A
        order_by: vec![],   // N/A
        aggregates: vec![], // N/A
        limit: None,        // N/A
        query_destination: QueryDestination::EphemeralTable {
            cursor_id: temp_cursor_id,
            table: ephemeral_table,
            rowid_mode: EphemeralRowidMode::FromResultColumns,
        },
        join_order,
        offset: None,
        contains_constant_false_condition: false,
        distinctness: super::plan::Distinctness::NonDistinct,
        values: vec![],
        window: None,
        input_cardinality_hint: None,
        estimated_output_rows: None,
        in_identity: None,
        estimated_cost: None,
        // For regular UPDATEs, only WHERE-clause subqueries move into the ephemeral plan.
        // For UPDATE ... FROM, SET expressions become part of the ephemeral SELECT payload,
        // so their subqueries move too.
        // RETURNING subqueries always remain in the main update plan.
        non_from_clause_subqueries: {
            let ids_to_keep_in_main_plan = if is_update_from {
                collect_subquery_ids_from_exprs(
                    plan.returning
                        .iter()
                        .flat_map(|returning| returning.iter().map(|column| &column.expr)),
                )?
            } else {
                collect_update_phase_subquery_ids(plan)?
            };
            let mut ephemeral_subs = Vec::new();
            let mut remaining = Vec::new();
            for mut sq in plan.non_from_clause_subqueries.drain(..) {
                if ids_to_keep_in_main_plan.get(sq.internal_id) {
                    remaining.push(sq);
                } else {
                    if is_update_from && sq.origin == SubqueryOrigin::DmlSet {
                        sq.eval_phase = SubqueryEvalPhase::BeforeLoop;
                    }
                    ephemeral_subs.push(sq);
                }
            }
            plan.non_from_clause_subqueries = remaining;
            ephemeral_subs
        },
        simple_aggregate: None,
        phantom_params: vec![],
        loop_order: vec![],
    };

    plan.write_set_plan = Some(WriteSetPlan {
        select: write_set_select,
        scratch_table_id,
    });

    if is_update_from {
        // For UPDATE ... FROM, the SET expression payloads are materialized, so they are direct
        // column references to the scratch table.
        for (idx, set_clause) in plan.set_clauses.iter_mut().enumerate() {
            set_clause.update_from_result = Some(Box::new(Expr::Column {
                database: None,
                table: scratch_table_id,
                column: idx,
                is_rowid_alias: false,
            }));
        }
    }

    Ok(())
}

fn default_join_order(table_references: &TableReferences) -> Vec<JoinOrderMember> {
    table_references
        .joined_tables()
        .iter()
        .enumerate()
        .map(|(i, t)| JoinOrderMember {
            table_id: t.internal_id,
            original_idx: i,
            is_outer: t
                .join_info
                .as_ref()
                .is_some_and(|join_info| join_info.is_outer()),
        })
        .collect()
}

fn update_from_set_result_columns(set_clauses: &[UpdateSetClause]) -> Vec<ResultSetColumn> {
    set_clauses
        .iter()
        .enumerate()
        .map(|(idx, set_clause)| ResultSetColumn {
            expr: set_clause.expr.as_ref().clone(),
            alias: Some(update_from_scratch_col_name(idx)),
            implicit_column_name: None,
            contains_aggregates: false,
        })
        .collect()
}

/// Amphora: the columns of a view or a derived table that its query doesn't read are NULL, which
/// nothing evaluates, as SQLite leaves them (disableUnusedSubqueryResultColumns, select.c; one it
/// flattens has none): an expression that fails on a row fails no query that doesn't read it
/// (finding CW). Every column counts where rows are made distinct, grouped or windowed, and a CTE's,
/// whose rows one of its uses may store for the others. A parameter in one stays, to be bound.
fn leave_out_unread_columns(
    subquery: &mut crate::schema::FromClauseSubquery,
    read: &crate::translate::plan::ColumnUsedMask,
) -> Result<()> {
    if subquery.cte_id().is_some() || subquery.parenthesized_join_columns.is_some() {
        return Ok(());
    }
    let mut arms: Vec<&mut SelectPlan> = match subquery.plan.as_mut() {
        Plan::Select(select) => vec![select],
        Plan::CompoundSelect {
            left,
            right_most,
            order_by: None,
            ..
        } if left
            .iter()
            .all(|(_, operator)| *operator == ast::CompoundOperator::UnionAll) =>
        {
            left.iter_mut()
                .map(|(arm, _)| arm)
                .chain(std::iter::once(right_most.as_mut()))
                .collect()
        }
        _ => return Ok(()),
    };
    if arms.iter().any(|arm| {
        arm.distinctness.is_distinct()
            || arm.group_by.is_some()
            || !arm.aggregates.is_empty()
            || arm.window.is_some()
            || !arm.values.is_empty()
    }) {
        return Ok(());
    }
    for arm in &mut arms {
        let SelectPlan {
            table_references,
            result_columns,
            ..
        } = &mut **arm;
        let mut left_out = false;
        for (position, column) in result_columns.iter_mut().enumerate() {
            // A stored column fails on nothing; one of a derived table may be what fails.
            let stored = match &column.expr {
                Expr::Literal(_) | Expr::RowId { .. } => true,
                Expr::Column { table, .. } => {
                    !table_references.joined_tables().iter().any(|joined| {
                        joined.internal_id == *table
                            && matches!(joined.table, Table::FromClauseSubquery(_))
                    })
                }
                _ => false,
            };
            let mut bound = false;
            walk_expr(&column.expr, &mut |expr| {
                bound |= matches!(expr, Expr::Variable(_));
                Ok(WalkControl::Continue)
            })?;
            if !read.get(position) && !stored && !bound {
                column.expr = Expr::Literal(ast::Literal::Null);
                left_out = true;
            }
        }
        if left_out {
            unmark_unread_columns(arm)?;
        }
    }
    Ok(())
}

/// Amphora: drops a SELECT's subqueries that nothing reads once a column is left out, and takes back
/// the marks of its reads of derived tables' columns, so that theirs are left out in turn. A subquery
/// left may read any.
fn unmark_unread_columns(plan: &mut SelectPlan) -> Result<()> {
    let mut read: rustc_hash::FxHashSet<(TableInternalId, usize)> = Default::default();
    let mut subqueries: rustc_hash::FxHashSet<TableInternalId> = Default::default();
    let exprs = plan
        .result_columns
        .iter()
        .map(|column| &column.expr)
        .chain(plan.where_clause.iter().map(|term| &term.expr))
        .chain(plan.order_by.iter().map(|(expr, _, _)| expr.as_ref()))
        .chain(plan.limit.as_deref())
        .chain(plan.offset.as_deref());
    for expr in exprs {
        walk_expr(expr, &mut |expr| {
            match expr {
                Expr::Column { table, column, .. } => {
                    read.insert((*table, *column));
                }
                Expr::SubqueryResult { subquery_id, .. } => {
                    subqueries.insert(*subquery_id);
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        })?;
    }
    let shared: Vec<TableInternalId> = plan
        .non_from_clause_subqueries
        .iter()
        .filter(|subquery| subqueries.contains(&subquery.internal_id))
        .filter_map(|subquery| subquery.same_query)
        .collect();
    subqueries.extend(shared);
    plan.non_from_clause_subqueries
        .retain(|subquery| subqueries.contains(&subquery.internal_id));
    let lateral = |table: &JoinedTable| {
        matches!(&table.table, Table::FromClauseSubquery(subquery)
            if crate::translate::plan::plan_has_outer_scope_dependency(&subquery.plan))
    };
    let tables = plan.table_references.joined_tables();
    if !plan.non_from_clause_subqueries.is_empty() || tables.iter().any(lateral) {
        return Ok(());
    }
    for table in plan.table_references.joined_tables_mut() {
        if !matches!(table.table, Table::FromClauseSubquery(_)) {
            continue;
        }
        let marked: Vec<usize> = table.col_used_mask.iter().collect();
        for column in marked {
            if !read.contains(&(table.internal_id, column)) {
                table.col_used_mask.clear(column);
            }
        }
    }
    Ok(())
}

fn optimize_subqueries(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    cache: &mut SubqueryPlanCache,
    save_plans: bool,
) -> Result<()> {
    // A window's layer reads its source by position, and marks no column as it does.
    let marks_reads = plan.window.is_none();
    for table in plan.table_references.joined_tables_mut() {
        if let Table::FromClauseSubquery(from_clause_subquery) = &mut table.table {
            let from_clause_subquery = Arc::make_mut(from_clause_subquery);
            if let Some(cached) = cache.from_clause.remove(&table.internal_id) {
                *from_clause_subquery.plan = cached;
                continue;
            }
            if marks_reads {
                leave_out_unread_columns(from_clause_subquery, &table.col_used_mask)?;
            }
            // Use match to handle both SelectPlan and CompoundSelect variants
            match from_clause_subquery.plan.as_mut() {
                Plan::Select(select_plan) => {
                    optimize_select_plan_with_cache(select_plan, resolver, cache)?
                }
                Plan::CompoundSelect {
                    left, right_most, ..
                } => {
                    optimize_select_plan_with_cache(right_most, resolver, cache)?;
                    for (select_plan, _) in left {
                        optimize_select_plan_with_cache(select_plan, resolver, cache)?;
                    }
                }
                Plan::RecursiveCte(recursive_cte) => {
                    optimize_recursive_cte_query_with_cache(
                        &mut recursive_cte.initial_query,
                        resolver,
                        cache,
                    )?;
                    optimize_recursive_cte_query_with_cache(
                        &mut recursive_cte.recursive_query,
                        resolver,
                        cache,
                    )?;
                }
                Plan::Delete(_) | Plan::Update(_) => {
                    turso_soft_unreachable!(
                        "DELETE/UPDATE plans should not appear in FROM clause subqueries"
                    );
                    return Err(LimboError::InternalError(
                        "DELETE/UPDATE plans should not appear in FROM clause subqueries"
                            .to_string(),
                    ));
                }
            }
            if save_plans {
                cache.from_clause.insert(
                    table.internal_id,
                    from_clause_subquery.plan.as_ref().clone(),
                );
            }
        }
    }

    Ok(())
}

/// Plan each correlated subquery with its expected number of calls.
fn plan_correlated_subqueries(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    subquery_calls: &[CorrelatedSubqueryEstimate],
    cache: &mut SubqueryPlanCache,
    save_plans: bool,
) -> Result<()> {
    // A RIGHT or FULL JOIN's unmatched rows go through the loops from its right table on again,
    // the tables before it NULL. A correlated subquery that reads only tables before that right
    // table, in a term those loops evaluate, runs at the right table then, inside what the pass
    // runs again: not after its own last table, a loop the pass skips, where it would keep its
    // value for the last matched row (SQLite gives the NULL row's); and no later, since an index
    // may seek by the term, its key read before the term's own table. RIGHT and FULL JOINs are
    // reordering barriers, so the FROM order says which tables come before one.
    let mut term_tables: SmallVec<[(TableInternalId, TableInternalId); 2]> = SmallVec::new();
    if plan.table_references.has_right_or_full_join() {
        let tables = plan.table_references.joined_tables();
        let from_order = default_join_order(&plan.table_references);
        for term in &plan.where_clause {
            let Ok(crate::translate::plan::EvalAt::Loop(term_position)) =
                crate::translate::planner::determine_where_to_eval_term(
                    term,
                    &from_order,
                    &plan.non_from_clause_subqueries,
                    Some(&plan.table_references),
                )
            else {
                continue;
            };
            // The last such right table at or before the term, not the one whose ON or argument the
            // term is: the pass reads no ON of its own table, and a table function's argument is
            // read before the function's own loop, by the loops and by the pass alike.
            let on_table = term.origin.join_origin().and_then(|origin| {
                tables
                    .iter()
                    .position(|table| table.internal_id == origin.right_table())
            });
            let Some((region, region_table)) = tables.get(..=term_position).and_then(|before| {
                before.iter().enumerate().rev().find(|(position, table)| {
                    Some(*position) != on_table
                        && table
                            .join_info
                            .as_ref()
                            .is_some_and(|join_info| join_info.keeps_right_rows())
                })
            }) else {
                continue;
            };
            walk_expr(&term.expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
                if let ast::Expr::SubqueryResult { subquery_id, .. } = e {
                    let reads_before_region = plan
                        .non_from_clause_subqueries
                        .iter()
                        .find(|subquery| subquery.internal_id == *subquery_id)
                        .map(|subquery| {
                            subquery.required_eval_at(&from_order, Some(&plan.table_references))
                        })
                        .transpose()?
                        .is_some_and(|eval_at| {
                            matches!(eval_at, crate::translate::plan::EvalAt::Loop(position) if position < region)
                        });
                    if reads_before_region {
                        term_tables.push((*subquery_id, region_table.internal_id));
                    }
                }
                Ok(WalkControl::Continue)
            })?;
        }
    }
    for subquery in &mut plan.non_from_clause_subqueries {
        // Write statements plan their subqueries while the statement is built.
        // Planning them again can reuse changed fields such as an ORDER BY that
        // the first plan removed.
        if !subquery.correlated || subquery.origin.is_write_statement() {
            continue;
        }
        let estimate = subquery_calls
            .iter()
            .find(|estimate| estimate.subquery_id == subquery.internal_id);
        subquery.preferred_eval_after_table = term_tables
            .iter()
            .find(|(subquery_id, _)| *subquery_id == subquery.internal_id)
            .map(|(_, table)| *table)
            .or_else(|| estimate.and_then(|estimate| estimate.eval_after_table));
        let call_count = estimate
            .map(|estimate| estimate.calls)
            .unwrap_or_else(|| plan.input_cardinality_hint.unwrap_or(1.0))
            .max(1.0);
        let SubqueryState::Unevaluated {
            plan: Some(inner_plan),
        } = &mut subquery.state
        else {
            continue;
        };
        let key = (subquery.internal_id, call_count.to_bits());
        if let Some(cached) = cache.correlated.remove(&key) {
            **inner_plan = cached;
            continue;
        }
        optimize_plan_for_calls(inner_plan, resolver, call_count, cache)?;
        if save_plans {
            cache.correlated.insert(key, inner_plan.as_ref().clone());
        }
    }

    Ok(())
}

/// Set how many times a plan will run, then plan its table reads again.
fn optimize_plan_for_calls(
    plan: &mut Plan,
    resolver: &Resolver,
    call_count: f64,
    cache: &mut SubqueryPlanCache,
) -> Result<()> {
    let mut optimize = |plan: &mut SelectPlan| -> Result<()> {
        if plan
            .input_cardinality_hint
            .is_some_and(|hint| hint >= call_count)
        {
            return Ok(());
        }
        plan.input_cardinality_hint = Some(call_count);
        optimize_select_plan_with_cache(plan, resolver, cache)
    };

    match plan {
        Plan::Select(plan) => optimize(plan),
        Plan::CompoundSelect {
            left, right_most, ..
        } => {
            for (plan, _) in left {
                optimize(plan)?;
            }
            optimize(right_most)
        }
        Plan::RecursiveCte(_) | Plan::Delete(_) | Plan::Update(_) => Ok(()),
    }
}

#[allow(clippy::too_many_arguments)]
fn optimize_table_access_with_custom_modules(
    result_columns: &mut [ResultSetColumn],
    table_references: &mut TableReferences,
    available_indexes: &AvailableIndexes,
    subqueries: &[NonFromClauseSubquery],
    where_query: &mut [WhereTerm],
    order_by: &mut Vec<(
        Box<ast::Expr>,
        SortOrder,
        Option<amphora_engine_parser::ast::NullsOrder>,
    )>,
    group_by: &mut Option<GroupBy>,
    limit: &mut Option<Box<Expr>>,
    offset: &mut Option<Box<Expr>>,
) -> Result<bool> {
    let tables = table_references.joined_tables();
    if tables.is_empty() {
        return Ok(false);
    }

    // group by is not supported for now
    if group_by.is_some() {
        return Ok(false);
    }

    // Only optimize the first table with custom index methods.
    // This allows FTS to be used as the driving table in joins.
    let table = &tables[0];
    let Some(indexes) = available_indexes.indexes_for_table(table.internal_id) else {
        return Ok(false);
    };
    for index in indexes {
        let Some(module) = &index.index_method else {
            continue;
        };
        if index.is_backing_btree_index() {
            continue;
        }
        let definition = module.definition();
        'patterns: for (pattern_idx, pattern) in definition.patterns.iter().enumerate() {
            let Some(pattern_match) = try_match_index_method_pattern(
                pattern,
                table,
                where_query,
                order_by,
                limit,
                offset,
                pattern_idx,
                false, // panic on binding failures
            ) else {
                continue;
            };

            for argument in pattern_match.parameters.values() {
                if !table_mask_from_expr(argument, table_references, subqueries)?.is_empty() {
                    continue 'patterns;
                }
            }

            // Mark WHERE clause as consumed
            if let Some(where_covered) = pattern_match.where_covered {
                where_query[where_covered].consumed = true;
            }

            // Build covered columns mapping and update result_columns.
            // This differs from collect_index_method_candidates: we modify result_columns
            // and increment covered_column_id per matching query column, not per pattern column.
            let mut covered_column_id = 1_000_000;
            let mut covered_columns = HashMap::default();
            for (pattern_column_id, pattern_column) in
                pattern_match.pattern_columns.iter().enumerate()
            {
                let ast::ResultColumn::Expr(pattern_expr, _) = pattern_column else {
                    continue;
                };
                let Some(substituted) =
                    module.result_column(pattern_expr, &pattern_match.parameters)
                else {
                    continue;
                };
                for query_column in result_columns.iter_mut() {
                    if !exprs_are_equivalent(&query_column.expr, &substituted) {
                        continue;
                    }
                    query_column.expr = ast::Expr::Column {
                        database: None,
                        table: table.internal_id,
                        column: covered_column_id,
                        is_rowid_alias: false,
                    };
                    covered_columns.insert(covered_column_id, pattern_column_id);
                    covered_column_id += 1;
                }
            }

            // Calculate whether WHERE is completely covered for ORDER BY/LIMIT clearing
            let where_covered_completely = where_query.is_empty()
                || (pattern_match.where_covered.is_some() && where_query.len() == 1);

            // Only clear ORDER BY/LIMIT/OFFSET if:
            // 1. The pattern explicitly handles them (has ORDER BY/LIMIT), AND
            // 2. WHERE is completely covered (no post-filtering needed)
            // Otherwise, keep them so they're applied after post-filtering
            if pattern_match.pattern_has_order_by && where_covered_completely {
                let _ = order_by.drain(..);
            }
            if pattern_match.pattern_has_limit && where_covered_completely {
                let _ = limit.take();
                let _ = offset.take();
            }

            // Sort and collect arguments
            let arguments = sorted_arguments_from_parameters(&pattern_match.parameters);

            table_references.joined_tables_mut()[0].op =
                Operation::IndexMethodQuery(IndexMethodQuery {
                    index: index.clone(),
                    pattern_idx: pattern_match.pattern_idx,
                    covered_columns,
                    arguments,
                });
            return Ok(true);
        }
    }
    Ok(false)
}

/// We do a single pass over projected, grouping, filtering, and ordering expressions to
/// capture every expression that could be served directly from an expression index,
/// including parts of larger expressions such as `lower(a)` inside an aggregate argument.
/// Example:
///   CREATE INDEX idx ON t(lower(a));
///   SELECT lower(a) FROM t WHERE lower(a) ORDER BY lower(a);
/// Both the SELECT list, WHERE, and ORDER BY can be covered by idx, avoiding a
/// table cursor entirely. Recording them upfront lets both the cost model
/// and covering checks reuse the same facts.
fn register_index_expression_usages_for_plan(
    table_references: &mut TableReferences,
    result_columns: &[ResultSetColumn],
    order_by: &[(
        Box<ast::Expr>,
        SortOrder,
        Option<amphora_engine_parser::ast::NullsOrder>,
    )],
    group_by: Option<&GroupBy>,
    where_clause: &mut [WhereTerm],
) -> Result<()> {
    table_references.reset_expression_index_usages();

    let mut register = |expr: &ast::Expr| {
        walk_expr(expr, &mut |part| {
            table_references.register_expression_index_usage(part);
            Ok(WalkControl::Continue)
        })
    };

    for rc in result_columns {
        register(&rc.expr)?;
    }
    for (expr, _, _) in order_by {
        register(expr)?;
    }
    for where_term in where_clause {
        register(&where_term.expr)?;
    }

    if let Some(group_by) = group_by {
        for expr in &group_by.exprs {
            register(expr)?;
        }
        if let Some(having) = &group_by.having {
            for expr in having {
                register(expr)?;
            }
        }
    }
    Ok(())
}

/// Derive a base row-count estimate for a table, preferring ANALYZE stats.
fn base_row_estimate(
    schema: &Schema,
    table: &JoinedTable,
    params: &cost_params::CostModelParams,
) -> RowCountEstimate {
    match &table.table {
        Table::BTree(btree) => {
            if let Some(stats) = schema.analyze_stats.table_stats(&btree.name) {
                if let Some(rows) = stats.row_count.or_else(|| {
                    stats
                        .index_stats
                        .values()
                        .find_map(|idx_stat| idx_stat.total_rows)
                }) {
                    // Amphora (PL.9, decision (lane pl9)): ANALYZE's count with the rows inserted less
                    // those deleted since, so the count follows the table between ANALYZE runs.
                    let analyzed = rows as f64;
                    let rows = match params.plan_values.as_deref() {
                        Some(values) => values.live_rows(
                            &btree.name,
                            analyzed,
                            crate::row_changes::statistics_error(stats, analyzed),
                        ),
                        None => analyzed,
                    };
                    return RowCountEstimate::AnalyzeStats(rows);
                }
            }
            RowCountEstimate::hardcoded_fallback(params)
        }
        Table::FromClauseSubquery(subquery) => match subquery.plan.as_ref() {
            Plan::Select(plan) => {
                if let Some(rows) = plan.estimated_output_rows {
                    // Amphora (PL.13, lane replan-6): the rows a fill of this very subquery counted
                    // past its estimate stand in for the estimate, and the plan notes the rows it
                    // read. A correlated subquery's rows are per outer row: not read.
                    let rows = match (subquery.identity, params.plan_values.as_deref()) {
                        (Some(identity), Some(values))
                            if !crate::translate::plan::plan_is_correlated(&subquery.plan) =>
                        {
                            values.subquery_rows(identity, rows)
                        }
                        _ => rows,
                    };
                    return RowCountEstimate::AnalyzeStats(rows.max(1.0));
                }
                RowCountEstimate::hardcoded_fallback(params)
            }
            Plan::CompoundSelect {
                left, right_most, ..
            } => {
                let fallback = *RowCountEstimate::hardcoded_fallback(params);
                let combined = compound_arms_rows(left, right_most, |p| {
                    Some(p.estimated_output_rows.unwrap_or(fallback))
                })
                .unwrap_or(fallback);
                RowCountEstimate::AnalyzeStats(combined.max(1.0))
            }
            _ => RowCountEstimate::hardcoded_fallback(params),
        },
        _ => RowCountEstimate::hardcoded_fallback(params),
    }
}

/// Read a group count from ANALYZE for a simple list of table columns.
///
/// For an index that starts with the GROUP BY columns, sqlite_stat1 stores the
/// total row count and the average rows for one key. Dividing them gives the
/// number of groups.
fn group_count_from_analyze(plan: &SelectPlan, group_by: &GroupBy, schema: &Schema) -> Option<f64> {
    group_count_from_index_stats(plan, group_by, schema).map(|(groups, ..)| groups)
}

/// [group_count_from_analyze]'s group count, with the stored average rows a group of the index
/// that gave it and the statistics of its table (PL.13, lane replan-8: the count's error).
fn group_count_from_index_stats<'a>(
    plan: &SelectPlan,
    group_by: &GroupBy,
    schema: &'a Schema,
) -> Option<(f64, u64, &'a crate::stats::TableStat)> {
    let mut table_id = None;
    let mut columns: SmallVec<[usize; 4]> = SmallVec::new();
    for expr in &group_by.exprs {
        let Expr::Column { table, column, .. } = expr else {
            return None;
        };
        if table_id.is_some_and(|id| id != *table) {
            return None;
        }
        table_id = Some(*table);
        columns.push(*column);
    }

    let table_id = table_id?;
    let table = plan
        .table_references
        .joined_tables()
        .iter()
        .find(|table| table.internal_id == table_id)?;
    let btree = table.btree()?;
    let table_stats = schema.analyze_stats.table_stats(&btree.name)?;

    table_stats
        .index_stats
        .iter()
        .filter_map(|(index_name, index_stats)| {
            let index = schema.get_index(&btree.name, index_name)?;
            if index.where_clause.is_some() || index.columns.len() < columns.len() {
                return None;
            }
            let columns_match =
                index
                    .columns
                    .iter()
                    .zip(&columns)
                    .all(|(index_column, group_column)| {
                        index_column.expr.is_none() && index_column.pos_in_table == *group_column
                    });
            if !columns_match {
                return None;
            }
            let total_rows = index_stats.total_rows? as f64;
            let rows_per_group = *index_stats
                .avg_rows_per_distinct_prefix
                .get(columns.len().checked_sub(1)?)?;
            if rows_per_group > 0 {
                Some((total_rows / rows_per_group as f64, rows_per_group))
            } else {
                None
            }
        })
        .fold(
            None,
            |best: Option<(f64, u64)>, (groups, rows_per_group)| {
                Some(match best {
                    Some(best) if best.0 >= groups => best,
                    _ => (groups, rows_per_group),
                })
            },
        )
        .map(|(groups, rows_per_group)| (groups, rows_per_group, table_stats))
}

/// Amphora (PL.13, lane replan-12; `docs/design/planner.md`, "Stored subquery results"): a SELECT
/// DISTINCT's output rows, where an ORDER BY sorter after the DISTINCT counted them past their
/// estimate (`main_loop::distinct_sorter_check`), stand in for the estimate, and the rows planned
/// on are noted under the DISTINCT's identity (`subquery_rows::distinct_identity`) for the sorter
/// to check. The estimate itself is `rows`, the rows read, as before. Only where the plan reads
/// such counts (adaptive joins on), for one run (`input_cardinality_hint` at most one), with no
/// GROUP BY, aggregate or window between the read and the DISTINCT.
fn distinct_rows(plan: &SelectPlan, rows: f64, params: &cost_params::CostModelParams) -> f64 {
    let Some(values) = params
        .plan_values
        .as_deref()
        .filter(|values| values.reads_subquery_rows())
    else {
        return rows;
    };
    if !plan.distinctness.is_distinct()
        || plan.group_by.is_some()
        || !plan.aggregates.is_empty()
        || plan.window.is_some()
        || plan.input_cardinality_hint.unwrap_or(1.0) > 1.0
    {
        return rows;
    }
    match crate::subquery_rows::distinct_identity(
        plan.joined_tables(),
        &plan.where_clause,
        &plan.result_columns,
    ) {
        Some(identity) => values.subquery_rows(identity, rows),
        None => rows,
    }
}

/// Amphora (PL.13, lane replan-11; `docs/design/planner.md`, "Filtered builds"): once the join
/// order is chosen, the rows the plan estimated for each join prefix a hash join's build input is
/// materialized from (the tables before its probe, its build table among them) are noted under the
/// prefix's identity (`subquery_rows::prefix_identity`, keyed as a whole join's rows are), so the
/// materialization is checked against them (`main_loop::join_prefix_check`); a count stored there
/// is read in their place, as the join search did (`cardinality::JoinedSetRows::rows`). The rows
/// are the search's own for that set (`JoinN::prefix_cardinalities`). Only where the search reads
/// such counts: adaptive joins on, a plan for one run of inner joins only, left-deep (a bushy run
/// is joined among itself, apart from the tables before it), and a prefix of two tables or more.
fn note_materialized_prefixes(
    best_plan: &JoinN,
    access_methods_arena: &[AccessMethod],
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
    where_clause: &[WhereTerm],
    initial_input_cardinality: f64,
    params: &cost_params::CostModelParams,
) {
    let Some(values) = params
        .plan_values
        .as_deref()
        .filter(|values| values.reads_subquery_rows())
    else {
        return;
    };
    if initial_input_cardinality > 1.0
        || !best_plan.is_left_deep()
        || table_references.joined_tables().iter().any(|joined| {
            joined.join_info.as_ref().is_some_and(|info| {
                info.is_outer() || info.is_semi_or_anti() || info.keeps_right_rows()
            })
        })
    {
        return;
    }
    for (pos, (_, method)) in best_plan.data.iter().enumerate() {
        let Some(AccessMethodParams::HashJoin {
            build_table_idx,
            materialize_build_input: true,
            ..
        }) = access_methods_arena
            .get(*method)
            .map(|method| &method.params)
        else {
            continue;
        };
        let (Some(before), Some(rows)) = (
            best_plan.data.get(..pos),
            pos.checked_sub(1)
                .and_then(|last| best_plan.prefix_cardinalities.get(last)),
        ) else {
            continue;
        };
        if before.len() < 2 || before.iter().all(|(table, _)| table != build_table_idx) {
            continue;
        }
        let mut prefix = TableMask::default();
        if before.iter().any(|(table, _)| prefix.set(*table).is_err()) {
            continue;
        }
        if let Some(identity) = crate::subquery_rows::prefix_identity(
            table_references,
            subqueries,
            where_clause,
            &prefix,
        ) {
            values.subquery_rows(identity, *rows);
        }
    }
}

/// Amphora (PL.13, lane replan-8; `docs/design/planner.md`, "Stored subquery results"): the
/// relative error of a GROUP BY plan's estimated output rows where ANALYZE's group count set them
/// ([group_count_from_analyze], the estimate being the fewer of the groups and the rows read), so
/// a grouped result is checked against its group count's error, not its rows'. Two independent
/// parts, in quadrature:
/// - the stored average: sqlite_stat1 keeps `ceil(total / groups)` (`translate::analyze`, as
///   SQLite's analyze.c), so an average `a` of two or more stands for groups between `total / a`
///   and `total / (a - 1)`: up to `1 / (a - 1)` more than read. An average of one is exact;
/// - the statistics' own error, as a count read from them has (`row_changes::statistics_error`).
///
/// `None` where the estimate did not come from ANALYZE's groups: no GROUP BY, keys that are not
/// one table's columns an index starts with, or fewer rows read (or a LIMIT) setting it. There the
/// estimate is the rows', and so is its error.
pub(crate) fn group_count_error(plan: &SelectPlan, schema: &Schema) -> Option<f64> {
    let group_by = plan
        .group_by
        .as_ref()
        .filter(|group_by| !group_by.exprs.is_empty())?;
    let (groups, rows_per_group, table_stats) =
        group_count_from_index_stats(plan, group_by, schema)?;
    let calls = plan.input_cardinality_hint.unwrap_or(1.0);
    if plan.estimated_output_rows? < calls * groups.max(1.0) {
        return None;
    }
    let stored_average = match rows_per_group {
        0 | 1 => 0.0,
        a => a.checked_sub(1).map_or(0.0, |below| (below as f64).recip()),
    };
    let total_rows = table_stats
        .row_count
        .map_or(groups * rows_per_group as f64, |rows| rows as f64);
    let statistics = crate::row_changes::statistics_error(table_stats, total_rows);
    Some(stored_average.hypot(statistics))
}

/// Amphora: the calls of a correlated subquery that runs where `phase` says, `loop_calls` being
/// the rows of the loop where its outer columns are read and `output_rows` the query's output rows.
/// One that an aggregate's or a GROUP BY's output reads runs at each read there, once an output
/// row, so at most that often however many rows its loop reads; any other runs once a row of its
/// loop (`docs/design/planner.md`, decision 9).
fn subquery_calls_where_it_runs(
    phase: SubqueryEvalPhase,
    loop_calls: f64,
    output_rows: f64,
) -> f64 {
    match phase {
        SubqueryEvalPhase::GroupedOutput | SubqueryEvalPhase::UngroupedAggregateOutput => {
            loop_calls.min(output_rows)
        }
        SubqueryEvalPhase::BeforeLoop
        | SubqueryEvalPhase::Loop(_)
        | SubqueryEvalPhase::RowOutput
        | SubqueryEvalPhase::WindowOutput
        | SubqueryEvalPhase::PreWrite
        | SubqueryEvalPhase::PostWriteReturning => loop_calls,
    }
}

/// Estimate the rows returned by a SELECT after grouping or an aggregate.
fn estimate_select_output_rows(plan: &SelectPlan, input_rows: f64, schema: &Schema) -> f64 {
    let calls = plan.input_cardinality_hint.unwrap_or(1.0);
    let Some(group_by) = &plan.group_by else {
        return if plan.aggregates.is_empty() {
            input_rows
        } else {
            calls
        };
    };
    if group_by.exprs.is_empty() {
        return calls;
    }
    if let Some(groups) = group_count_from_analyze(plan, group_by, schema) {
        return input_rows.min(calls * groups.max(1.0));
    }

    let mut table_ids: SmallVec<[TableInternalId; 2]> = SmallVec::new();
    for expr in &group_by.exprs {
        crate::translate::expr::walk_expr(expr, &mut |expr| -> Result<
            crate::translate::expr::WalkControl,
        > {
            let table_id = match expr {
                Expr::Column { table, .. } | Expr::RowId { table, .. } => Some(*table),
                _ => None,
            };
            if let Some(table_id) = table_id {
                if !table_ids.contains(&table_id) {
                    table_ids.push(table_id);
                }
            }
            Ok(crate::translate::expr::WalkControl::Continue)
        })
        .expect("walking a GROUP BY expression cannot fail");
    }
    if table_ids.is_empty() {
        return calls;
    }

    #[cfg(feature = "optimizer_params")]
    let params: &cost_params::CostModelParams = &cost_params::LOADED_PARAMS;
    #[cfg(not(feature = "optimizer_params"))]
    let params: &cost_params::CostModelParams = &cost_params::DEFAULT_PARAMS;

    let rows_per_call = table_ids.iter().try_fold(1.0, |rows, table_id| {
        let table = plan
            .table_references
            .joined_tables()
            .iter()
            .find(|table| table.internal_id == *table_id)?;
        Some(rows * *base_row_estimate(schema, table, params))
    });
    rows_per_call.map_or(input_rows, |rows| input_rows.min(calls * rows))
}

/// Amphora: the row goal of a read under `limit` and `offset` (decisions 16 and 17). Literals give
/// the rows they keep. A LIMIT or OFFSET known only as the statement runs gives the fewest rows the
/// read can keep: a literal LIMIT's, or one row and a literal OFFSET's. A negative literal LIMIT is
/// no limit, and a negative literal OFFSET leaves no goal, as decision 16 had it.
fn limit_row_goal(limit: &Expr, offset: Option<&Expr>) -> Option<cost::RowGoal> {
    let literal = |expr: &Expr| crate::util::parse_signed_number(expr).is_ok();
    let skip = match offset {
        None => Some(0.0),
        Some(offset) if literal(offset) => Some(literal_limit_rows(offset)?),
        Some(_) => None,
    };
    match (literal_limit_rows(limit), skip) {
        (Some(rows), Some(skip)) => Some(cost::RowGoal::Rows(rows + skip)),
        (Some(rows), None) => Some(cost::RowGoal::AtLeast(rows)),
        (None, _) if literal(limit) => None,
        (None, skip) => Some(cost::RowGoal::AtLeast(1.0 + skip.unwrap_or(0.0))),
    }
}

/// The rows a LIMIT keeps when it is a literal number: a negative LIMIT is no limit in SQLite, and
/// any other expression is known only as the statement runs.
fn literal_limit_rows(limit: &Expr) -> Option<f64> {
    match crate::util::parse_signed_number(limit).ok()? {
        crate::types::Value::Numeric(Numeric::Integer(value)) if value >= 0 => Some(value as f64),
        crate::types::Value::Numeric(Numeric::Float(value)) => {
            let value: f64 = value.into();
            if value >= 0.0 {
                Some(value)
            } else {
                None
            }
        }
        _ => None,
    }
}

/// The rows a planned SELECT is estimated to return, as EXPLAIN QUERY PLAN FORMAT=JSON gives them
/// (`output_rows`): a VALUES its rows; otherwise the optimizer's estimate, its join's rows after
/// grouping and aggregation, cut to a literal LIMIT; a SELECT reading no table one row, or none
/// when its WHERE is never true, cut to a literal LIMIT. None only for a plan the optimizer gave
/// no estimate.
pub(crate) fn select_output_rows(plan: &SelectPlan) -> Option<f64> {
    if !plan.values.is_empty() {
        return Some(plan.values.len() as f64);
    }
    if let Some(rows) = plan.estimated_output_rows {
        return Some(rows);
    }
    if !plan.table_references.joined_tables().is_empty() {
        return None;
    }
    let rows: f64 = if plan.contains_constant_false_condition {
        0.0
    } else {
        1.0
    };
    Some(match plan.limit.as_deref().and_then(literal_limit_rows) {
        Some(limit) => rows.min(limit),
        None => rows,
    })
}

/// A compound SELECT's rows from its arms' (`left`, then `right_most`), folded left to right as
/// `(A op1 B) op2 C` reads: UNION ALL and UNION add the next arm's, INTERSECT keeps the smaller,
/// EXCEPT keeps its left side's. Each grows or stays as an arm's rows grow, but for EXCEPT's right
/// arm, which it never reads. None when an arm has no estimate.
pub(crate) fn compound_arms_rows(
    left: &[(SelectPlan, ast::CompoundOperator)],
    right_most: &SelectPlan,
    rows: impl Fn(&SelectPlan) -> Option<f64>,
) -> Option<f64> {
    let mut arms = left
        .iter()
        .map(|(plan, _)| plan)
        .chain(std::iter::once(right_most));
    let mut combined = rows(arms.next()?)?;
    for ((_, op), arm) in left.iter().zip(arms) {
        let arm = rows(arm)?;
        combined = match op {
            ast::CompoundOperator::UnionAll | ast::CompoundOperator::Union => combined + arm,
            ast::CompoundOperator::Intersect => combined.min(arm),
            ast::CompoundOperator::Except => combined,
        };
    }
    Some(combined)
}

/// The rows a compound SELECT is estimated to return (`output_rows`): its arms'
/// ([select_output_rows]) combined ([compound_arms_rows]), cut to a literal LIMIT.
pub(crate) fn compound_output_rows(
    left: &[(SelectPlan, ast::CompoundOperator)],
    right_most: &SelectPlan,
    limit: Option<&Expr>,
) -> Option<f64> {
    let rows = compound_arms_rows(left, right_most, select_output_rows)?;
    Some(match limit.and_then(literal_limit_rows) {
        Some(limit) => rows.min(limit),
        None => rows,
    })
}

/// Returns true if a WHERE-term predicate is null-rejecting for a table: the
/// term can never be TRUE when every column of the table is NULL. On a row an
/// outer join null-extended, every column of the table IS NULL, so such a
/// term filters that row out — the join then behaves like an inner join and
/// can be rewritten to one.
///
/// Port of SQLite's `impliesNotNullRow` (expr.c). Conservative: returns false
/// when unsure. `IS`, `IS NOT` and `IS NULL` tests, functions, CASE and row
/// values can all turn NULL inputs into TRUE (or into non-NULL values a
/// comparison then accepts), so nothing below them counts. A comparison or an
/// arithmetic expression yields NULL when an input is NULL, so for those it
/// is enough that one input mentions the table.
fn where_term_rejects_null_row(
    expr: &ast::Expr,
    table_id: ast::TableInternalId,
    table_references: Option<&TableReferences>,
) -> bool {
    use ast::Operator::*;
    let rejects = |expr: &ast::Expr| where_term_rejects_null_row(expr, table_id, table_references);
    let is_direct_virtual_column = |expr: &ast::Expr| {
        let ast::Expr::Column { table, .. } = expr else {
            return false;
        };
        table_references
            .and_then(|tables| tables.find_joined_table_by_internal_id(*table))
            .is_some_and(|table| matches!(table.table, Table::Virtual(_)))
    };
    match expr {
        ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. } => *table == table_id,

        // These can be TRUE (or produce a non-NULL value) even when every
        // input is NULL, so nothing below them proves anything.
        ast::Expr::Binary(_, Is | IsNot, _)
        | ast::Expr::IsNull(_)
        | ast::Expr::NotNull(_)
        | ast::Expr::Case { .. }
        | ast::Expr::FunctionCall { .. }
        | ast::Expr::FunctionCallStar { .. }
        | ast::Expr::Like { .. } => false,

        // Both arms must reject on their own: `x OR y` can be TRUE through
        // the other arm, and under a NOT so can `x AND y`. (Top-level WHERE
        // terms are already split on AND, so an AND here sits under a NOT or
        // inside parentheses, where the polarity is unknown.)
        ast::Expr::Binary(lhs, And | Or, rhs) => rejects(lhs) && rejects(rhs),

        // SQLite lets virtual tables interpret `x=NULL` as a usable constraint.
        // A comparison with a virtual column does not prove that either row exists.
        ast::Expr::Binary(
            lhs,
            Equals | NotEquals | Less | LessEquals | Greater | GreaterEquals,
            rhs,
        ) if is_direct_virtual_column(lhs) || is_direct_virtual_column(rhs) => false,

        // A comparison with a NULL input is never TRUE, and an arithmetic or
        // concatenation result with a NULL input is NULL. Either side counts.
        ast::Expr::Binary(lhs, _, rhs) => rejects(lhs) || rejects(rhs),

        // NULL is never in a list. (An empty list has no such guarantee:
        // `x NOT IN ()` is TRUE for NULL x.)
        ast::Expr::InList {
            lhs,
            rhs: in_list_values,
            ..
        } => !in_list_values.is_empty() && rejects(lhs),

        // `x NOT BETWEEN y AND z` can be TRUE for NULL x only when y or z is
        // NULL too, so it is enough that x rejects, or both bounds do.
        ast::Expr::Between {
            lhs, start, end, ..
        } => rejects(lhs) || (rejects(start) && rejects(end)),

        // NULL-propagating wrappers.
        ast::Expr::Unary(_, inner) | ast::Expr::Cast { expr: inner, .. } => rejects(inner),
        ast::Expr::Collate(inner, _) => rejects(inner),
        // A single-element parenthesized expression is just grouping; a
        // row value (more elements) is compared element-wise and can be
        // TRUE with a NULL element.
        ast::Expr::Parenthesized(exprs) => exprs.len() == 1 && rejects(&exprs[0]),

        // Literals, parameters, subqueries, and anything else: no proof.
        _ => false,
    }
}

/// Enforce INDEXED BY / NOT INDEXED hints by validating index existence and
/// filtering constraint candidates accordingly.
fn enforce_indexed_by_hints(
    table_references: &TableReferences,
    available_indexes: &AvailableIndexes,
    where_clause: &[WhereTerm],
    simple_aggregate: Option<&SimpleAggregate>,
    constraints_per_table: &mut [TableConstraints],
) -> Result<()> {
    for (i, table_ref) in table_references.joined_tables().iter().enumerate() {
        let Some(ref indexed) = table_ref.indexed else {
            continue;
        };
        if table_ref.btree().is_none() {
            continue;
        }
        let Some(cs) = constraints_per_table.get_mut(i) else {
            continue;
        };
        match indexed {
            ast::Indexed::IndexedBy(name) => {
                let idx_name = name.as_str();
                // Verify the index exists and belongs to this table.
                let forced_index = available_indexes.btree_index_by_name(table_ref, idx_name);
                let Some(forced_index) = forced_index else {
                    crate::bail_parse_error!("no such index: {}", idx_name);
                };
                // A partial index can omit rows that a later RIGHT or FULL JOIN must keep.
                // SQLite treats that forced index as unusable, even if its predicate matches WHERE.
                let forced_partial_index_unusable = forced_index.where_clause.is_some()
                    && (table_references.is_left_of_right_or_full_join(table_ref.internal_id)
                        || !can_use_partial_index(forced_index.as_ref(), table_ref, where_clause));
                if forced_partial_index_unusable
                    && matches!(simple_aggregate, Some(SimpleAggregate::Count))
                {
                    // SQLite's isSimpleCount() path emits OP_Count without
                    // invoking sqlite3WhereBegin(), so a forced unusable
                    // partial index is ignored here instead of causing
                    // "no query solution".
                    cs.candidates.retain(|c| c.index.is_none());
                    continue;
                }
                if forced_partial_index_unusable {
                    crate::bail_parse_error!("no query solution");
                }
                keep_index_hint_candidates(&mut cs.candidates, Some(forced_index));
            }
            ast::Indexed::NotIndexed => keep_index_hint_candidates(&mut cs.candidates, None),
        }
    }
    Ok(())
}

/// Keep only the access candidates that an INDEXED BY or NOT INDEXED clause allows.
///
/// `forced_index` is the INDEXED BY index, or `None` for NOT INDEXED, which
/// keeps only the rowid candidates. If no WHERE term constrains the forced
/// index, this adds a candidate that scans it.
fn keep_index_hint_candidates(
    candidates: &mut Vec<ConstraintUseCandidate>,
    forced_index: Option<Arc<Index>>,
) {
    let Some(forced_index) = forced_index else {
        candidates.retain(|candidate| candidate.index.is_none());
        return;
    };
    candidates.retain(|candidate| {
        candidate
            .index
            .as_ref()
            .is_some_and(|index| Arc::ptr_eq(index, &forced_index))
    });
    if candidates.is_empty() {
        candidates.push(ConstraintUseCandidate {
            index: Some(forced_index),
            refs: Vec::new(),
        });
    }
}

/// Choose table reads and write them into the query plan.
#[allow(clippy::too_many_arguments)]
fn optimize_table_access(
    schema: &Schema,
    resolver: &Resolver,
    result_columns: &mut [ResultSetColumn],
    table_references: &mut TableReferences,
    available_indexes: &AvailableIndexes,
    where_clause: &mut Vec<WhereTerm>,
    order_by: &mut Vec<(
        Box<ast::Expr>,
        SortOrder,
        Option<amphora_engine_parser::ast::NullsOrder>,
    )>,
    group_by: &mut Option<GroupBy>,
    simple_aggregate: Option<&SimpleAggregate>,
    subqueries: &[NonFromClauseSubquery],
    limit: &mut Option<Box<Expr>>,
    offset: &mut Option<Box<Expr>>,
    initial_input_cardinality: f64,
) -> Result<Option<Vec<JoinOrderMember>>> {
    let Some(plan) = find_table_access_plan(
        schema,
        resolver,
        result_columns,
        table_references,
        available_indexes,
        where_clause,
        order_by,
        group_by,
        simple_aggregate,
        subqueries,
        limit,
        offset,
        initial_input_cardinality,
        None,
        None,
        None,
        false,
    )?
    else {
        return Ok(None);
    };

    let (join_order, _) = apply_table_access_plan(
        resolver,
        table_references,
        where_clause,
        order_by,
        group_by,
        plan,
    )?;
    Ok(Some(join_order))
}

/// Find the best table reads without writing them into table operations.
#[allow(clippy::too_many_arguments)]
fn find_table_access_plan(
    schema: &Schema,
    resolver: &Resolver,
    result_columns: &mut [ResultSetColumn],
    table_references: &mut TableReferences,
    available_indexes: &AvailableIndexes,
    where_clause: &mut Vec<WhereTerm>,
    order_by: &mut Vec<(
        Box<ast::Expr>,
        SortOrder,
        Option<amphora_engine_parser::ast::NullsOrder>,
    )>,
    group_by: &mut Option<GroupBy>,
    simple_aggregate: Option<&SimpleAggregate>,
    subqueries: &[NonFromClauseSubquery],
    limit: &mut Option<Box<Expr>>,
    offset: &mut Option<Box<Expr>>,
    initial_input_cardinality: f64,
    cost_limit: Option<Cost>,
    // Amphora: the aggregates of a GROUP BY that would group in a hash table were its rows not
    // read in its order (`docs/design/planner.md` decision 7), None for one that would sort.
    hashed_aggregates: Option<usize>,
    // Amphora: the rows a one-table read may stop after (decisions 16 and 17), None to read to the
    // end.
    row_goal: Option<cost::RowGoal>,
    // Whether the statement is a single-table COLUMNAR aggregate eligible to execute on a column copy.
    allow_columnar_scan: bool,
) -> Result<Option<TableAccessPlan>> {
    // When optimizer_params feature is enabled, use lazily-loaded params (cached process-wide).
    // Otherwise, use the compile-time static for zero overhead.
    #[cfg(feature = "optimizer_params")]
    let base: &cost_params::CostModelParams = &cost_params::LOADED_PARAMS;
    #[cfg(not(feature = "optimizer_params"))]
    let base: &cost_params::CostModelParams = &cost_params::DEFAULT_PARAMS;
    // Amphora: what a table lookup costs depends on the connection's cache (decision 5).
    // Amphora (PL.12): and with the values its estimates may read for the statement's parameters.
    let params = &base
        .with_cache_pages(resolver.cache_pages())
        .with_page_bytes(resolver.page_bytes())
        .with_statement_memory(resolver.statement_memory())
        .with_learned(resolver.learned_weights())
        .with_rowid_seek(resolver.learned_rowid_seek())
        .with_cached_page(resolver.learned_cached_page())
        .with_fitted(resolver.fitted_weights())
        .with_plan_values(resolver.plan_values())
        .with_is_value_estimate(resolver.is_value_estimate());

    if table_references.joined_tables().is_empty() {
        return Ok(None);
    }
    // PL.8 (T-PL.8.7): no cap on the tables a join names. A table set is a `TableMask`, a bitset
    // whose words grow to the highest table the query names (`BitSet::set`, its allocation
    // fallible), so its size comes from the query, which the statement's length bounds; the
    // search's subsets are bounded by its budget (`search_budget`), past which the greedy search
    // plans the join in the tables' count squared.

    // A WHERE term that is never true on a NULL row lets an outer join drop
    // the NULL rows it would add, which turns it into a stricter join:
    //
    //   t1 LEFT JOIN t2  ... WHERE t2.x = 5   -- runs as t1 JOIN t2
    //   t1 FULL JOIN t2  ... WHERE t2.x = 5   -- runs as t1 RIGHT JOIN t2
    //   t1 FULL JOIN t2  ... WHERE t1.x = 5   -- runs as t1 LEFT JOIN t2
    //   t1 RIGHT JOIN t2 ... WHERE t1.x = 5   -- runs as t1 JOIN t2
    //
    // Like SQLite (select.c, tag-select-0220), this checks each table once,
    // from left to right, and never goes back to change a join it already
    // checked. Expression index usages below depend on which tables can still
    // get NULL rows.
    for table_index in 0..table_references.joined_tables().len() {
        let table = &table_references.joined_tables()[table_index];
        let table_id = table.internal_id;
        let join_type = table
            .join_info
            .as_ref()
            .map(|join_info| join_info.join_type);
        let has_later_right_or_full_join = table_references.is_left_of_right_or_full_join(table_id);

        // An outer join's own ON terms do not prove that its right table has a
        // row. SQLite also ignores inner ON terms to the left of a RIGHT or
        // FULL JOIN, because that join's NULL rows skip them.
        let right_side_must_exist =
            matches!(join_type, Some(JoinType::LeftOuter | JoinType::FullOuter))
                && where_clause.iter().any(|term| {
                    let term_can_reduce_join = if has_later_right_or_full_join {
                        term.origin.join_origin().is_none()
                    } else {
                        !term.origin.is_outer_join()
                    };
                    term_can_reduce_join
                        && where_term_rejects_null_row(&term.expr, table_id, Some(table_references))
                });
        if right_side_must_exist {
            let join_info = table_references.joined_tables_mut()[table_index]
                .join_info
                .as_mut()
                .expect("an outer right table has join information");
            join_info.join_type = match join_info.join_type {
                JoinType::LeftOuter => {
                    change_join_origin_to_inner(where_clause, table_id);
                    JoinType::Inner
                }
                JoinType::FullOuter => JoinType::RightOuter,
                _ => unreachable!("only a LEFT or FULL JOIN reaches this branch"),
            };
        }

        if !has_later_right_or_full_join {
            continue;
        }

        // SQLite ignores every ON term for this test. An inner ON term to
        // the left of a RIGHT JOIN does not require that left row to exist.
        let left_side_must_exist = where_clause.iter().any(|term| {
            term.origin.join_origin().is_none()
                && where_term_rejects_null_row(&term.expr, table_id, Some(table_references))
        });
        if !left_side_must_exist {
            continue;
        }

        for later_table in table_references.joined_tables_mut()[table_index + 1..].iter_mut() {
            let Some(join_info) = later_table.join_info.as_mut() else {
                continue;
            };
            join_info.join_type = match join_info.join_type {
                JoinType::RightOuter => {
                    change_join_origin_to_inner(where_clause, later_table.internal_id);
                    JoinType::Inner
                }
                JoinType::FullOuter => JoinType::LeftOuter,
                other => other,
            };
        }
    }

    // Amphora (PL.8, T-PL.8.1): `t0 RIGHT JOIN t1 ON p` is `t1 LEFT JOIN t0 ON p`, CD-C's
    // commutativity of a left outer join with its mirror (docs/design/planner.md, lane pl8's
    // decision). Written as a RIGHT JOIN, t1's unmatched-row pass runs after every loop, so the
    // tables after it may not move before it; written as a LEFT JOIN, they move freely and only t0
    // must follow t1.
    commute_leading_right_join(table_references, where_clause);

    let has_expression_idx_or_partial_idx = table_references.joined_tables().iter().any(|t| {
        matches!(&t.table, Table::BTree(_) if available_indexes
            .indexes_for_table(t.internal_id)
            .is_some_and(|indexes| indexes.iter().any(|index| index.is_expression_index() || index.where_clause.is_some())))
    });

    if has_expression_idx_or_partial_idx {
        register_index_expression_usages_for_plan(
            table_references,
            result_columns,
            order_by.as_slice(),
            group_by.as_ref(),
            where_clause,
        )?;
    }

    // For single-table queries, try to optimize with custom index methods directly.
    // This is the fast path that preserves the original behavior.
    // Skip when INDEXED BY / NOT INDEXED is specified — those force a specific btree index or table scan.
    let is_single_table = table_references.joined_tables().len() == 1;
    let has_indexed_by_hint = table_references
        .joined_tables()
        .iter()
        .any(|t| t.indexed.is_some());
    if is_single_table && !has_indexed_by_hint {
        let optimized = optimize_table_access_with_custom_modules(
            result_columns,
            table_references,
            available_indexes,
            subqueries,
            where_clause,
            order_by,
            group_by,
            limit,
            offset,
        )?;
        if optimized {
            return Ok(None);
        }
    }

    let mut access_methods_arena = Vec::new();

    // For multi-table queries, collect index method candidates to pass to the DP algorithm.
    // This allows the optimizer to consider index methods at any position in the join order.
    let base_table_rows = table_references
        .joined_tables()
        .iter()
        .map(|t| base_row_estimate(schema, t, params))
        .collect::<Vec<_>>();

    let index_method_candidates = if !is_single_table {
        collect_index_method_candidates(
            table_references,
            available_indexes,
            where_clause,
            order_by,
            group_by,
            limit,
            offset,
            &base_table_rows,
            params,
        )?
    } else {
        Vec::new()
    };
    let mut maybe_order_target = simple_aggregate
        .and_then(|sa| simple_aggregate_order_target(sa, table_references))
        .or_else(|| compute_order_target(order_by, group_by.as_mut(), table_references));
    if let (Some(target), Some(num_accs)) = (maybe_order_target.as_mut(), hashed_aggregates) {
        if matches!(
            target.purpose,
            OrderTargetPurpose::EliminatesSort(
                EliminatesSortBy::Group | EliminatesSortBy::GroupByAndOrder
            )
        ) {
            target.hashed_groups = estimate_hashed_groups(
                target,
                num_accs,
                params.statement_memory,
                table_references,
                available_indexes,
                schema,
            );
        }
    }

    add_implied_column_equalities(where_clause, table_references)?;
    let mut constraints_per_table = constraints_from_where_clause(
        where_clause,
        table_references,
        available_indexes,
        subqueries,
        schema,
        params,
    )?;

    // Enforce INDEXED BY / NOT INDEXED after outer-join rewrites settle, because
    // a null-rejecting WHERE term can turn a LEFT JOIN into an INNER JOIN and
    // then safely prove a forced partial index.
    enforce_indexed_by_hints(
        table_references,
        available_indexes,
        where_clause,
        simple_aggregate,
        &mut constraints_per_table,
    )?;

    // PL.8 (lane pl8-16): the order this block ran in when the statement was last planned, and
    // the margin it keeps its place by (`join::keep_carried`).
    let join_order_key = join::join_order_key(table_references.joined_tables());
    let carried_order = resolver.carried_join_order(&join_order_key);
    let planning_context = JoinPlanningContext {
        maybe_order_target: maybe_order_target.as_ref(),
        cost_limit,
        allow_automatic_index: resolver.automatic_indexes()
            && resolver.join_methods() != crate::JoinMethods::NestedLoopsOnly,
        join_methods: resolver.join_methods(),
        star_filters: resolver.star_filters(),
        search_budget: resolver.join_search(),
        sorted_fetches: resolver.sorted_fetches(),
        row_goal,
        carried_order: carried_order.as_deref(),
        carried_margin: resolver.join_margin(),
        left_join_probes: resolver.bushy_left_join_probes(),
        columnar_catalog: ColumnarCatalog(if allow_columnar_scan {
            resolver.versioned_storage()
        } else {
            None
        }),
    };

    let Some(best_join_order_result) = compute_best_join_order_with_context(
        table_references.joined_tables(),
        initial_input_cardinality,
        planning_context,
        &constraints_per_table,
        &base_table_rows,
        &mut access_methods_arena,
        where_clause,
        subqueries,
        &index_method_candidates,
        params,
        &schema.analyze_stats,
        available_indexes,
        table_references,
        schema,
    )?
    else {
        return Ok(None);
    };

    let BestJoinOrderResult {
        best_plan,
        best_ordered_plan,
        filtered_table_rows,
    } = best_join_order_result;

    // See if best_ordered_plan is better than the overall best_plan if we add a sorting penalty
    // to the unordered plan's cost.
    let best_plan = if let Some(best_ordered_plan) = best_ordered_plan {
        let best_unordered_plan_cost = best_plan.cost;
        let best_ordered_plan_cost = best_ordered_plan.cost;
        const SORT_COST_PER_ROW_MULTIPLIER: f64 = 0.001;
        let sorting_penalty = Cost(best_plan.output_cardinality * SORT_COST_PER_ROW_MULTIPLIER);
        if best_unordered_plan_cost + sorting_penalty > best_ordered_plan_cost {
            best_ordered_plan
        } else {
            best_plan
        }
    } else {
        best_plan
    };
    // PL.8 (lane pl8-16): the order chosen, for the statement's next plan to weigh; a bushy plan
    // carries none.
    if best_plan.is_left_deep() {
        resolver.record_join_order(join_order_key, best_plan.table_numbers().collect());
    }

    note_materialized_prefixes(
        &best_plan,
        &access_methods_arena,
        table_references,
        subqueries,
        where_clause,
        initial_input_cardinality,
        params,
    );

    // PL.8: a bushy plan's run reads its rows before the loops, so it keeps no order.
    let sort_eliminated = best_plan.is_left_deep()
        && maybe_order_target.as_ref().is_some_and(|order_target| {
            plan_satisfies_order_target(
                &best_plan,
                &access_methods_arena,
                table_references.joined_tables(),
                &constraints_per_table,
                order_target,
                schema,
            )
        });
    let subquery_calls = count_subquery_calls_for_plan(
        &best_plan,
        &access_methods_arena,
        &constraints_per_table,
        table_references,
        where_clause,
        subqueries,
        initial_input_cardinality,
        params,
    )?;
    let unmatched_right_rows_plans = plan_unmatched_right_rows(
        resolver,
        table_references,
        where_clause,
        subqueries,
        &base_table_rows,
        &best_plan,
        available_indexes,
        schema,
        params,
    )?;

    Ok(Some(TableAccessPlan {
        access_methods: access_methods_arena,
        constraints: constraints_per_table,
        join: best_plan,
        unmatched_right_rows_plans,
        subquery_calls,
        order_target: maybe_order_target,
        sort_eliminated,
        initial_input_rows: initial_input_cardinality,
        params: params.clone(),
        base_rows: base_table_rows.iter().map(|rows| **rows).collect(),
        filtered_rows: filtered_table_rows,
    }))
}

/// Plan the read that finds the unmatched right rows of each RIGHT or FULL JOIN.
///
/// SQLite plans this read as a new query over one table. The read uses only
/// WHERE terms whose source tables are available. It does not use ON terms
/// because those terms decide which right rows match.
#[allow(clippy::too_many_arguments)]
fn plan_unmatched_right_rows(
    resolver: &Resolver,
    table_references: &TableReferences,
    where_clause: &[WhereTerm],
    subqueries: &[NonFromClauseSubquery],
    base_table_rows: &[RowCountEstimate],
    best_plan: &JoinN,
    available_indexes: &AvailableIndexes,
    schema: &Schema,
    params: &cost_params::CostModelParams,
) -> Result<Vec<Option<UnmatchedRightRowsPlan>>> {
    let table_numbers = best_plan.table_numbers().collect::<Vec<_>>();
    let mut plans = vec![None; table_references.joined_tables().len()];

    for (table_index, table) in table_references.joined_tables().iter().enumerate() {
        // B-tree and virtual sources use the normal access planner again.
        // The emitter has separate paths for materialized and recursive sources.
        if !matches!(table.table, Table::BTree(_) | Table::Virtual(_))
            || !table
                .join_info
                .as_ref()
                .is_some_and(JoinInfo::keeps_right_rows)
        {
            continue;
        }

        let loop_index = table_numbers
            .iter()
            .position(|candidate| *candidate == table_index)
            .expect("the right table of a RIGHT or FULL JOIN must be in the join order");
        // The chosen main-loop order controls the available search values.
        // A prior table can supply a value, but a table in a later loop cannot.
        let available_tables: TableMask =
            table_numbers[..=loop_index].iter().copied().try_collect()?;
        let left_tables: TableMask = table_numbers[..loop_index].iter().copied().try_collect()?;
        // A later RIGHT or FULL JOIN can use this row as its left input.
        // In that case, a WHERE term here can change which later rows match.
        let can_use_where_terms =
            !table_references.is_left_of_right_or_full_join(table.internal_id);
        // This planning copy keeps each WHERE term in its original position.
        // Seek plans and multi-index plans store these positions. A literal true
        // replaces each term that this read cannot use. The term then creates no constraint.
        let mut where_clause_for_unmatched_rows = where_clause.to_vec();
        for term in &mut where_clause_for_unmatched_rows {
            if term.origin.table_function_table() == Some(table.internal_id) {
                // SQLite copies the table-function call into its one-table
                // FROM clause. The copied source has no outer join type, so
                // SQLite marks the new argument constraint as an inner ON term.
                term.origin = WhereTermOrigin::TableFunction(JoinOrigin::Inner(table.internal_id));
                term.consumed = false;
                continue;
            }
            let term_tables = table_mask_from_expr(&term.expr, table_references, subqueries)?;
            // The loops plan and code a correlated subquery once, for themselves: its hash tables,
            // its cursors and its own subqueries' results are named by its tables. A second coding
            // of it here would share and spoil them, so its term is left to the shared body, which
            // decides every WHERE term for each unmatched row.
            let reads_correlated_subquery = subqueries.iter().any(|subquery| {
                subquery.correlated && expr_references_subquery_id(&term.expr, subquery.internal_id)
            });
            if !can_use_where_terms
                || term.origin.join_origin().is_some()
                || !available_tables.contains_all_set_bits_of(&term_tables)
                || reads_correlated_subquery
            {
                term.expr = Expr::Literal(ast::Literal::Numeric("1".to_string()));
                term.consumed = true;
            }
        }
        // SQLite plans the unmatched-right read with a one-table FROM clause.
        // Turso keeps the other table entries for expression binding and table
        // masks. It clears their join metadata so they do not add join barriers.
        let mut tables_for_unmatched_rows = table_references.clone();
        for table in tables_for_unmatched_rows.joined_tables_mut() {
            table.join_info = None;
        }
        let unmatched_table = &tables_for_unmatched_rows.joined_tables()[table_index];
        let mut constraints_for_unmatched_rows = constraints_from_where_clause(
            &where_clause_for_unmatched_rows,
            &tables_for_unmatched_rows,
            available_indexes,
            subqueries,
            schema,
            params,
        )?
        .swap_remove(table_index);
        // The main plan already checked the INDEXED BY index. The unmatched-row
        // read follows the same hint, as in SQLite.
        if let Some(indexed) = &table.indexed {
            let forced_index = match indexed {
                ast::Indexed::IndexedBy(name) => Some(
                    available_indexes
                        .btree_index_by_name(table, name.as_str())
                        .expect("the main plan checked that the INDEXED BY index exists"),
                ),
                ast::Indexed::NotIndexed => None,
            };
            keep_index_hint_candidates(
                &mut constraints_for_unmatched_rows.candidates,
                forced_index,
            );
        }
        // The chosen prefix gives the access planner the same table position
        // and the same prior tables as the main plan.
        let join_prefix = table_numbers[..=loop_index]
            .iter()
            .map(|&original_idx| {
                let table = &table_references.joined_tables()[original_idx];
                JoinOrderMember {
                    table_id: table.internal_id,
                    original_idx,
                    is_outer: table.join_info.as_ref().is_some_and(JoinInfo::is_outer),
                }
            })
            .collect::<Vec<_>>();
        let base_row_count = base_table_rows[table_index];
        // This read runs once. It does not set the final result order, and no
        // other query form supplies a cost limit for this read.
        let Some(access_method) = find_best_access_method_for_join_order(
            unmatched_table,
            &constraints_for_unmatched_rows,
            &left_tables,
            &join_prefix,
            JoinPlanningContext {
                maybe_order_target: None,
                cost_limit: None,
                // In SQLite, `WHERE_RIGHT_JOIN` mode disables automatic indexes.
                allow_automatic_index: false,
                join_methods: resolver.join_methods(),
                // A RIGHT or FULL JOIN takes no star filter (`lip::choose`).
                star_filters: crate::StarFilters::Off,
                search_budget: resolver.join_search(),
                sorted_fetches: false,
                row_goal: None,
                carried_order: None,
                carried_margin: 0.0,
                // A RIGHT or FULL JOIN plans no bushy plan (`join::bushy_core`).
                left_join_probes: false,
                columnar_catalog: ColumnarCatalog(None),
            },
            &where_clause_for_unmatched_rows,
            // The result subroutine evaluates all WHERE terms after matching.
            &[],
            available_indexes,
            &tables_for_unmatched_rows,
            subqueries,
            schema,
            &schema.analyze_stats,
            1.0,
            base_row_count,
            params,
            // This read runs once, after the main loops.
            WholeReads::Allowed,
        )?
        else {
            // The rowid candidate, or the INDEXED BY candidate, can always scan the table.
            return Err(LimboError::InternalError(
                "the unmatched-row read found no access method".to_string(),
            ));
        };
        let operation = operation_for_unmatched_right_rows(
            resolver,
            table_references,
            unmatched_table,
            where_clause,
            &mut where_clause_for_unmatched_rows,
            &constraints_for_unmatched_rows,
            access_method,
        )?;
        let conditions = where_clause_for_unmatched_rows
            .iter()
            .filter(|term| !term.consumed)
            .map(|term| term.expr.clone())
            .collect();
        plans[table_index] = Some(UnmatchedRightRowsPlan {
            operation,
            conditions,
        });
    }

    Ok(plans)
}

/// Build the operation for an unmatched-right read.
///
/// B-tree metadata refers to the original clause. A table function uses the
/// constraints that SQLite creates again for its one-table read.
fn operation_for_unmatched_right_rows(
    resolver: &Resolver,
    table_references: &TableReferences,
    unmatched_table: &JoinedTable,
    original_where_clause: &[WhereTerm],
    where_clause_for_unmatched_rows: &mut [WhereTerm],
    table_constraints: &TableConstraints,
    access_method: AccessMethod,
) -> Result<Operation> {
    match access_method.params {
        AccessMethodParams::BTreeTable {
            iter_dir,
            index,
            build_index,
            constraint_refs,
        } => {
            turso_assert!(
                !build_index,
                "the unmatched-right pass cannot build an index"
            );
            if let Some(index) = partial_index(index.as_ref()) {
                // SQLite proves the partial-index predicate in its copied
                // one-table query, where this source has no outer join type.
                mark_partial_index_predicate_terms_consumed(
                    index,
                    unmatched_table,
                    where_clause_for_unmatched_rows,
                    false,
                )?;
            }
            if constraint_refs.is_empty() {
                return Ok(Operation::Scan(Scan::BTreeTable { iter_dir, index }));
            }
            mark_seek_constraints_consumed(
                &table_constraints.constraints,
                &constraint_refs,
                where_clause_for_unmatched_rows,
                false,
                false,
            );
            btree_search_operation(
                &table_constraints.constraints,
                &constraint_refs,
                iter_dir,
                index,
                original_where_clause,
                table_references,
                resolver,
            )
        }
        AccessMethodParams::ColumnarScan {
            iter_dir,
            constraint_refs,
            ..
        } => {
            if constraint_refs.is_empty() {
                return Ok(Operation::Scan(Scan::BTreeTable {
                    iter_dir,
                    index: None,
                }));
            }
            mark_seek_constraints_consumed(
                &table_constraints.constraints,
                &constraint_refs,
                where_clause_for_unmatched_rows,
                false,
                false,
            );
            btree_search_operation(
                &table_constraints.constraints,
                &constraint_refs,
                iter_dir,
                None,
                original_where_clause,
                table_references,
                resolver,
            )
        }
        AccessMethodParams::InSeek {
            index,
            affinity,
            where_term_idx,
        } => {
            let source = in_seek_source(&original_where_clause[where_term_idx].expr, affinity)?;
            where_clause_for_unmatched_rows[where_term_idx].consumed = true;
            Ok(Operation::Search(Search::InSeek { index, source }))
        }
        AccessMethodParams::MultiIndexScan {
            branches,
            where_term_idx,
            set_op,
        } => {
            where_clause_for_unmatched_rows[where_term_idx].consumed = true;
            if let SetOperation::Intersection {
                additional_consumed_terms,
            } = &set_op
            {
                for term_index in additional_consumed_terms {
                    where_clause_for_unmatched_rows[term_index].consumed = true;
                }
            }
            build_multi_index_scan_operation(
                branches,
                where_term_idx,
                set_op,
                original_where_clause,
                table_references,
                resolver,
            )
        }
        AccessMethodParams::VirtualTable {
            idx_num,
            idx_str,
            constraints,
            constraint_usages,
        } => build_vtab_scan_op(
            where_clause_for_unmatched_rows,
            table_constraints,
            &idx_num,
            &idx_str,
            &constraints,
            &constraint_usages,
            Some(table_references),
            false,
        ),
        _ => Err(LimboError::InternalError(
            "the unmatched-right pass chose an unsupported table read".to_string(),
        )),
    }
}

/// Turn a RIGHT JOIN whose left side is the FROM list's first table alone into the LEFT JOIN of
/// the same two tables the other way round: `t0 RIGHT JOIN t1 ON p` is `t1 LEFT JOIN t0 ON p`
/// (Moerkotte, Fender and Eich, "On the correct and complete enumeration of the core search
/// space", SIGMOD 2013: a right outer join is its mirrored left outer join; docs/design/planner.md,
/// lane pl8's decision). The swap is made before the join search: star columns, USING columns and
/// every expression are bound by table ID already, and what reads a table's place in the FROM list
/// (`is_left_of_right_or_full_join`, `outer_join_may_null_extend`) reads it live, so each table is
/// null-extended exactly where it was. Only B-tree tables are swapped: a table function's
/// arguments or a FROM subquery may read the table written before it.
fn commute_leading_right_join(
    table_references: &mut TableReferences,
    where_clause: &mut [WhereTerm],
) {
    let tables = table_references.joined_tables_mut();
    let is_leading_right_join = match tables.as_slice() {
        [left, right, ..] => {
            left.join_info.is_none()
                && matches!(left.table, Table::BTree(_))
                && matches!(right.table, Table::BTree(_))
                && right.join_info.as_ref().is_some_and(|join_info| {
                    join_info.join_type == JoinType::RightOuter
                        && !join_info.lateral
                        && !join_info.no_reorder
                })
        }
        _ => false,
    };
    if !is_leading_right_join {
        return;
    }
    tables.swap(0, 1);
    let [first, second, ..] = tables.as_mut_slice() else {
        return;
    };
    let Some(mut join_info) = first.join_info.take() else {
        return;
    };
    join_info.join_type = JoinType::LeftOuter;
    first.unmatched_right_rows_plan = None;
    let (old_right, new_right) = (first.internal_id, second.internal_id);
    second.join_info = Some(join_info);
    for term in where_clause {
        term.origin = match term.origin {
            WhereTermOrigin::Join(JoinOrigin::Outer(table)) if table == old_right => {
                WhereTermOrigin::Join(JoinOrigin::Outer(new_right))
            }
            origin => origin,
        }
    }
}

/// Change an outer-join origin to an inner-join origin.
///
/// SQLite keeps its `EP_InnerON` marker after it reduces the join. A later
/// RIGHT JOIN must still know that the term came from ON or USING.
fn change_join_origin_to_inner(where_clause: &mut [WhereTerm], table_id: ast::TableInternalId) {
    for term in where_clause {
        term.origin = match term.origin {
            WhereTermOrigin::Join(JoinOrigin::Outer(table)) if table == table_id => {
                WhereTermOrigin::Join(JoinOrigin::Inner(table))
            }
            WhereTermOrigin::TableFunction(JoinOrigin::Outer(table)) if table == table_id => {
                WhereTermOrigin::TableFunction(JoinOrigin::Inner(table))
            }
            origin => origin,
        }
    }
}

/// Write chosen table reads into the query plan.
/// PL.8: the build group of each inner join of a bushy plan, by the position of its probe in
/// `JoinN::data`. A run `data[start..end]` is joined among itself in the materialized input of the
/// hash join at `data[end]`, whose build table is the run's last table; the loops before the run
/// stay loops, and the probe reads the run's rows from the payload. For inner joins this is the
/// tree `((before run) probe)`, the same rows as any order of them. What the emitter can't run is
/// refused with a typed error: nested runs, a run not followed by such a hash join, a run or probe
/// whose join keeps its position (outer, semi, anti, lateral), a RIGHT or FULL JOIN anywhere, and a
/// plan whose order removed a sort (the run's loops no longer run in the plan's order).
/// Lane pl8-19: a run may hold a LEFT JOIN the search moves (`join::is_movable_left_join`), read by
/// a loop, whose ON terms read the run's tables only and hold no subquery: the build input joins
/// and null-extends it as a left-deep plan does, and the main plan reads its rows, NULL rows
/// included, from the payload (`join::bushy_pair_keeps_left_joins` says why that is the join's
/// answer). Lane pl8-20: its probe may be one too, read by the outer hash join a LEFT JOIN's table
/// gets (`HashJoinType::LeftOuter`), whose ON terms hold no subquery: each outer row's probe pass
/// marks the run's rows it matched and the rest come out NULL-extended after it, once for that
/// outer row (`join::bushy_pair_keeps_left_joins` says why that is the join's answer). The search
/// plans one only behind `Connection::set_bushy_left_join_probes`.
fn bushy_build_groups(
    plan: &JoinN,
    access_methods_arena: &[AccessMethod],
    table_references: &TableReferences,
    where_clause: &[WhereTerm],
    sort_eliminated: bool,
) -> Result<Vec<(usize, TableMask)>> {
    let mut groups = Vec::new();
    if plan.is_left_deep() {
        return Ok(groups);
    }
    let refuse = |why: &str| -> Result<Vec<(usize, TableMask)>> {
        Err(LimboError::InternalError(format!(
            "PL.8: the bushy join plan {} can't be run: {why}",
            plan.tree_text()?
        )))
    };
    // The tree's own checks: runs nest or stay apart, at least two tables each.
    plan.tree()?;
    if sort_eliminated {
        return refuse("its order removed a sort");
    }
    if table_references.has_right_or_full_join() {
        return refuse("it has a RIGHT or FULL JOIN");
    }
    for run in plan.inner_joins.iter() {
        let nested = plan
            .inner_joins
            .iter()
            .any(|other| other != run && other.start <= run.start && run.end <= other.end);
        if nested {
            return refuse("a run nests in another");
        }
        let Some(&(probe_table, probe_method)) = plan.data.get(run.end) else {
            return refuse("a run has no probe after it");
        };
        let Some(&(last_table, _)) = run.end.checked_sub(1).and_then(|last| plan.data.get(last))
        else {
            return refuse("a run is empty");
        };
        // The probe's hash join, built from the run's last table: an inner one, or (lane pl8-20)
        // the outer one of a LEFT JOIN's table, which keeps the run's rows each outer row's probe
        // pass didn't match.
        let probe_join_type =
            access_methods_arena
                .get(probe_method)
                .and_then(|method| match method.params {
                    AccessMethodParams::HashJoin {
                        build_table_idx,
                        probe_table_idx,
                        materialize_build_input: true,
                        join_type: join_type @ (HashJoinType::Inner | HashJoinType::LeftOuter),
                        ..
                    } if build_table_idx == last_table && probe_table_idx == probe_table => {
                        Some(join_type)
                    }
                    _ => None,
                });
        let Some(probe_join_type) = probe_join_type else {
            return refuse(
                "a run's probe is not an inner or LEFT hash join built from its last table",
            );
        };
        let mut group = TableMask::default();
        for &(table, _) in plan.data.get(run.start..run.end).unwrap_or_default() {
            group.set(table)?;
        }
        // A run's table that probes a hash table built outside the run would join that table
        // inside the build input; the run is joined among itself only.
        let probes_outside = plan
            .data
            .get(run.start..run.end)
            .unwrap_or_default()
            .iter()
            .any(|&(_, method)| {
                matches!(
                    access_methods_arena.get(method).map(|method| &method.params),
                    Some(AccessMethodParams::HashJoin { build_table_idx, materialize_build_input, .. })
                        if !group.get(*build_table_idx) || *materialize_build_input
                )
            });
        if probes_outside {
            return refuse(
                "a run's table probes a hash table built outside the run or from a materialized input",
            );
        }
        let mut left_joins = 0usize;
        let mut left_join_probes = 0usize;
        let mut constrained = false;
        for (table, method) in plan
            .data
            .get(run.start..run.end)
            .unwrap_or_default()
            .iter()
            .copied()
            .chain([(probe_table, probe_method)])
        {
            let Some(joined) = table_references.joined_tables().get(table) else {
                return refuse("a run's table is not in the query");
            };
            if !joined
                .join_info
                .as_ref()
                .is_some_and(JoinInfo::is_ordering_constrained)
            {
                continue;
            }
            // A LEFT JOIN probe (lane pl8-20): its outer hash join makes the NULL rows, for the
            // run's rows each outer row's probe pass didn't match; its ON terms run at the probe,
            // which reads every table before it, so only a subquery keeps it out.
            if table == probe_table {
                let on_origin = JoinOrigin::Outer(joined.internal_id);
                let on_has_subquery = where_clause.iter().any(|term| {
                    term.origin.join_origin() == Some(on_origin)
                        && crate::translate::expr::expr_references_any_subquery(&term.expr)
                });
                if probe_join_type == HashJoinType::LeftOuter
                    && join::is_movable_left_join(joined)
                    && !on_has_subquery
                {
                    left_join_probes = left_join_probes.saturating_add(1);
                    continue;
                }
                constrained = true;
                break;
            }
            if !join::is_movable_left_join(joined) {
                constrained = true;
                break;
            }
            let looped = !matches!(
                access_methods_arena
                    .get(method)
                    .map(|method| &method.params),
                Some(AccessMethodParams::HashJoin { .. })
            );
            let on_origin = JoinOrigin::Outer(joined.internal_id);
            let mut on_in_run = true;
            for term in where_clause {
                if term.origin.join_origin() != Some(on_origin) {
                    continue;
                }
                if crate::translate::expr::expr_references_any_subquery(&term.expr) {
                    on_in_run = false;
                    break;
                }
                let mask = table_mask_from_expr(&term.expr, table_references, &[])?;
                if !group.contains_all_set_bits_of(&mask) {
                    on_in_run = false;
                    break;
                }
            }
            if !looped || !on_in_run {
                return refuse(
                    "a run's LEFT JOIN is read by a hash join or its ON terms read past the run",
                );
            }
            left_joins = left_joins.saturating_add(1);
        }
        if constrained {
            return refuse("a table of a run or its probe keeps its place in the join");
        }
        #[cfg(test)]
        if left_joins > 0 {
            bushy_search_tests::LEFT_JOINS_IN_RUNS
                .with(|runs| runs.set(runs.get().saturating_add(left_joins)));
        }
        #[cfg(test)]
        if left_join_probes > 0 {
            bushy_search_tests::LEFT_JOIN_PROBES
                .with(|probes| probes.set(probes.get().saturating_add(left_join_probes)));
        }
        #[cfg(not(test))]
        let _ = (left_joins, left_join_probes);
        groups.push((run.end, group));
    }
    Ok(groups)
}

#[cfg(test)]
pub(crate) mod bushy_test_hook {
    //! PL.8: a hand-built bushy plan for the emitter's tests, before the search makes them.
    use super::*;
    use std::cell::Cell;

    thread_local! {
        /// The position at which the build side of the plan's first materialized hash join is
        /// split: the tables before it stay loops, the rest up to the probe form the build group.
        pub(crate) static SPLIT: Cell<Option<usize>> = const { Cell::new(None) };
    }

    thread_local! {
        /// Pins the left-deep plan the hook splits: the tables in the FROM order, each read by a
        /// loop but the last, which probes a hash join built from the table before it. The search
        /// would rarely choose that plan for a test's few rows, so the test builds it.
        pub(crate) static PIN: Cell<bool> = const { Cell::new(false) };
    }

    thread_local! {
        /// With `PIN`: the FROM positions of the tables that probe a hash join, one bit each; with
        /// none, the last table alone.
        pub(crate) static PIN_HASH_JOINS: Cell<u64> = const { Cell::new(0) };
    }

    /// Whether a bushy-plan test hook is actively pinning the join order or split.
    pub(crate) fn is_active() -> bool {
        PIN.with(Cell::get) || SPLIT.with(|split| split.get().is_some())
    }

    /// Whether the pinned plan's table at `position`, of `tables`, probes a hash join.
    pub(crate) fn hash_join_pinned_at(position: usize, tables: usize) -> bool {
        match PIN_HASH_JOINS.with(Cell::get) {
            0 => tables.checked_sub(1) == Some(position),
            positions => u32::try_from(position)
                .ok()
                .and_then(|shift| positions.checked_shr(shift))
                .is_some_and(|bits| bits & 1 == 1),
        }
    }

    thread_local! {
        /// How many plans `split_build_side` made bushy.
        pub(crate) static APPLIED: Cell<usize> = const { Cell::new(0) };
    }

    /// The plan with the first run `data[split..probe]` the emitter can run as the build group of
    /// the hash join at `probe`, the split from `SPLIT` on: a bushy plan of the same tables.
    pub(crate) fn split_build_side(
        plan: JoinN,
        access_methods_arena: &mut [AccessMethod],
        table_references: &TableReferences,
        where_clause: &[WhereTerm],
        sort_eliminated: bool,
    ) -> JoinN {
        let Some(first_split) = SPLIT.with(Cell::get) else {
            return plan;
        };
        if !plan.is_left_deep() {
            return plan;
        }
        for probe in 0..plan.data.len() {
            // The hand-built plan materializes the probe's build input from the run.
            let Some(&(_, probe_method)) = plan.data.get(probe) else {
                continue;
            };
            let materialized = match access_methods_arena
                .get_mut(probe_method)
                .map(|method| &mut method.params)
            {
                Some(AccessMethodParams::HashJoin {
                    materialize_build_input,
                    ..
                }) => std::mem::replace(materialize_build_input, true),
                _ => continue,
            };
            for split in first_split.max(1)..probe.saturating_sub(1) {
                let mut bushy = plan.clone();
                bushy.inner_joins.push(join::InnerJoin {
                    start: split,
                    end: probe,
                });
                if bushy_build_groups(
                    &bushy,
                    access_methods_arena,
                    table_references,
                    where_clause,
                    sort_eliminated,
                )
                .is_ok()
                {
                    APPLIED.with(|applied| applied.set(applied.get() + 1));
                    return bushy;
                }
            }
            if let Some(AccessMethodParams::HashJoin {
                materialize_build_input,
                ..
            }) = access_methods_arena
                .get_mut(probe_method)
                .map(|method| &mut method.params)
            {
                *materialize_build_input = materialized;
            }
        }
        plan
    }

    #[cfg(test)]
    mod tests {
        #![allow(
            clippy::unwrap_used,
            clippy::indexing_slicing,
            clippy::arithmetic_side_effects
        )]
        use super::{APPLIED, PIN, PIN_HASH_JOINS, SPLIT};
        use crate::io::MemoryIO;
        use crate::sync::Arc;
        use crate::{ConnectOpts, Database, JoinMethods, SqliteDialect};
        use std::cell::Cell;

        fn rows(conn: &Arc<crate::Connection>, sql: &str) -> Vec<String> {
            let mut stmt = conn.prepare(sql).unwrap();
            let mut rows: Vec<String> = stmt
                .run_collect_rows()
                .unwrap()
                .into_iter()
                .map(|row| {
                    row.iter()
                        .map(|value| value.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .collect();
            rows.sort();
            rows
        }

        /// PL.8 piece 1 (T-PL.8.2): a hand-built bushy plan, a run of the left-deep plan's tables
        /// joined among themselves into the build input of the hash join after them while the
        /// tables before the run stay loops, answers as the left-deep plan does.
        #[test]
        fn t_pl_8_2_a_bushy_build_group_answers_as_the_left_deep_plan() {
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            for sql in [
                "CREATE TABLE a(id INTEGER PRIMARY KEY, x INT)",
                "CREATE TABLE b(id INTEGER PRIMARY KEY, x INT, y INT, qid INT)",
                "CREATE TABLE q(id INTEGER PRIMARY KEY, y INT)",
                "CREATE TABLE c(id INTEGER PRIMARY KEY, y INT, z INT)",
                "CREATE TABLE p(id INTEGER PRIMARY KEY, z INT, w INT)",
                "CREATE INDEX c_y ON c(y)",
            ] {
                conn.execute(sql).unwrap();
            }
            for id in 1..=6 {
                conn.execute(format!("INSERT INTO a VALUES ({id}, {id})"))
                    .unwrap();
            }
            for id in 1..=12 {
                conn.execute(format!(
                    "INSERT INTO b VALUES ({id}, {}, {}, {})",
                    id % 5,
                    id % 3,
                    id % 4 + 1
                ))
                .unwrap();
            }
            for id in 1..=4 {
                conn.execute(format!("INSERT INTO q VALUES ({id}, {})", id % 3))
                    .unwrap();
            }
            for id in 1..=15 {
                conn.execute(format!(
                    "INSERT INTO c VALUES ({id}, {}, {})",
                    id % 3,
                    id % 4
                ))
                .unwrap();
            }
            for id in 1..=20 {
                conn.execute(format!("INSERT INTO p VALUES ({id}, {}, {id})", id % 4))
                    .unwrap();
            }
            // Statistics, so the pinned plan's build input is estimated at its few rows.
            conn.execute("ANALYZE").unwrap();
            let queries = [
                "SELECT a.id, b.id, c.id, p.id FROM a JOIN b ON b.x > a.x JOIN c ON c.y = b.y \
                 JOIN p ON p.z = c.z",
                "SELECT a.id, b.id, c.id, p.id, p.w FROM a JOIN b ON b.x > a.x JOIN c ON c.y = b.y \
                 JOIN p ON p.z = c.z WHERE a.x + c.z < 7 AND b.id <> p.w",
                "SELECT count(*), sum(p.w) FROM a, b, c, p WHERE b.x = a.x AND c.y = b.y AND p.z = c.z",
                "SELECT a.id, b.id, c.id, p.id FROM a JOIN b ON b.x = a.x JOIN c ON c.y = b.y \
                 JOIN p ON p.z = c.z AND p.w > a.x",
                            "SELECT a.id, b.id, c.id, p.id FROM a, b JOIN c ON c.y = b.y JOIN p ON p.z = c.z \
                 WHERE a.id = 2",
                "SELECT a.id, b.id, c.id, p.id, p.w FROM a, b JOIN c ON c.y = b.y \
                 JOIN p ON p.z = c.z WHERE a.id = 3 AND b.x <> a.x AND p.w > a.x + c.id",
                "SELECT a.id, b.id, q.id, c.id FROM a, b JOIN q ON q.id = b.qid \
                 JOIN c ON c.z = q.y WHERE a.id = 2 AND b.x <> a.x",
                "SELECT a.id, b.id, q.id, c.id, c.y FROM a, b JOIN q ON q.id = b.qid \
                 JOIN c ON c.z = q.y AND c.y <> a.x WHERE a.id = 4",
            ];
            let mut compared = 0;
            for methods in [JoinMethods::ByCost, JoinMethods::HashJoinsOnly] {
                conn.set_join_methods(methods);
                for sql in queries {
                    // The plan the search chooses, left-deep.
                    PIN.with(|pin| pin.set(false));
                    SPLIT.with(|split| split.set(None));
                    let left_deep = rows(&conn, sql);
                    // The pinned left-deep plan: loops, then a hash join at the last table.
                    PIN.with(|pin| pin.set(true));
                    let pinned = rows(&conn, sql);
                    let pinned_plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
                    // The same plan with the tables after the first joined among themselves
                    // into the hash join's build input: a bushy tree `(a ((b c) p))`.
                    APPLIED.with(|applied| applied.set(0));
                    SPLIT.with(|split| split.set(Some(1)));
                    let bushy = rows(&conn, sql);
                    let made_bushy = APPLIED.with(Cell::get);
                    SPLIT.with(|split| split.set(None));
                    PIN.with(|pin| pin.set(false));
                    assert!(!left_deep.is_empty(), "{sql}");
                    // Non-vacuity: this query's plan was run bushy.
                    assert!(
                        made_bushy > 0,
                        "{methods:?}: no plan was made bushy: {sql}: {pinned_plan:?}"
                    );
                    assert_eq!(pinned, left_deep, "{methods:?} pinned: {sql}");
                    assert_eq!(bushy, left_deep, "{methods:?} bushy: {sql}");
                    compared += 1;
                }
            }
            assert_eq!(compared, 16);
        }

        /// PL.8 (TPC-H q05's shape, lane T4): a hand-built plan with two materialized build
        /// inputs, a left-deep one (`c` and `o`, probed from `l`) and a bushy run (`s` and `n`,
        /// probed from `r`), and a WHERE term across the two, `c.nid = s.nid`. Each input's
        /// subplan runs only the terms its own tables hold, so the main plan runs that one.
        /// Expect: both inputs materialized, the run built (`APPLIED`), and the answer the plan
        /// of nested loops gives. Lane T3: consumed by the two inputs together, the term ran
        /// nowhere and q05 at SF0.1 answered 23x high.
        #[test]
        fn t_pl_8_2_a_term_across_two_build_inputs_runs_in_the_main_plan() {
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            for sql in [
                "CREATE TABLE c(id INTEGER PRIMARY KEY, nid INT)",
                "CREATE TABLE o(id INTEGER PRIMARY KEY, cid INT)",
                "CREATE TABLE l(id INTEGER PRIMARY KEY, oid INT, sk INT, price INT)",
                "CREATE TABLE s(id INTEGER PRIMARY KEY, k INT, nid INT)",
                "CREATE TABLE n(id INTEGER PRIMARY KEY, rid INT, name TEXT)",
                "CREATE TABLE r(id INTEGER PRIMARY KEY, name TEXT)",
                "INSERT INTO r VALUES (1, 'ASIA'), (2, 'EUROPE'), (3, 'AMERICA')",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 9) \
                 INSERT INTO n SELECT i, i % 3 + 1, 'n' || i FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 30) \
                 INSERT INTO c SELECT i, i % 9 + 1 FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 120) \
                 INSERT INTO o SELECT i, i % 30 + 1 FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 600) \
                 INSERT INTO l SELECT i, i % 120 + 1, i % 20, i FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 20) \
                 INSERT INTO s SELECT i, i % 20, i % 9 + 1 FROM x",
                "ANALYZE",
            ] {
                conn.execute(sql).unwrap();
            }
            // `+ 0` keeps `s` from a seek by a table outside its run.
            let sql = "SELECT n.name, count(*), sum(l.price) FROM c, o, l, s, n, r \
                       WHERE o.cid = c.id AND l.oid = o.id AND l.sk = s.k + 0 \
                       AND c.nid = s.nid + 0 AND n.id = s.nid AND r.id = n.rid \
                       AND r.name = 'ASIA' GROUP BY n.name";
            conn.set_join_methods(JoinMethods::NestedLoopsOnly);
            let nested_loops = rows(&conn, sql);
            conn.set_join_methods(JoinMethods::ByCost);
            // Loops in the FROM order, hash joins at `l` and `r`, and the run `s n` built for `r`.
            PIN.with(|pin| pin.set(true));
            PIN_HASH_JOINS.with(|positions| positions.set((1 << 2) | (1 << 5)));
            SPLIT.with(|split| split.set(Some(3)));
            APPLIED.with(|applied| applied.set(0));
            let bushy = rows(&conn, sql);
            let made_bushy = APPLIED.with(Cell::get);
            let plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
            SPLIT.with(|split| split.set(None));
            PIN_HASH_JOINS.with(|positions| positions.set(0));
            PIN.with(|pin| pin.set(false));
            let inputs = plan
                .iter()
                .filter(|line| line.contains("MATERIALIZE"))
                .count();
            assert!(made_bushy > 0, "no plan was made bushy: {plan:?}");
            assert_eq!(inputs, 2, "two materialized build inputs: {plan:?}");
            assert!(!nested_loops.is_empty());
            assert_eq!(bushy, nested_loops, "{plan:?}");
        }

        /// PL.8 (TPC-H q05's slow plan, lane T4): a bushy run `o c l` built for `s`'s hash join,
        /// in which `c` probes `o`'s hash table and `l` is read by a seek on `o`'s key. The run's
        /// subplan reads `o` through `c`'s probe, not a loop of its own; its seek on `l` must
        /// stand, as the planner priced it. Expect: the run built (`APPLIED`), the answer the
        /// plan of nested loops gives, and no table read whole more than once: the statement's
        /// full-scan steps at most the rows of all its tables. Lane T3: the seek fell to a scan of
        /// `l` for each of the run's `c` and `o` rows, q05's 23,291 scans of lineitem.
        #[test]
        fn t_pl_8_2_a_seek_on_a_probed_build_table_stands_in_its_run() {
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            for sql in [
                "CREATE TABLE r(id INTEGER PRIMARY KEY)",
                "CREATE TABLE o(id INTEGER PRIMARY KEY, cid INT)",
                "CREATE TABLE c(id INTEGER PRIMARY KEY, x INT)",
                "CREATE TABLE l(id INTEGER PRIMARY KEY, oid INT, sk INT)",
                "CREATE TABLE s(id INTEGER PRIMARY KEY, k INT)",
                "CREATE INDEX l_oid ON l(oid)",
                // Enough rows that `r.id = 1` seeks: one row, so `c`'s hash join stays unmaterialized.
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 1000) \
                 INSERT INTO r SELECT i FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 200) \
                 INSERT INTO o SELECT i, i % 50 + 1 FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 50) \
                 INSERT INTO c SELECT i, i FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 2000) \
                 INSERT INTO l SELECT i, i % 200 + 1, i % 25 FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 25) \
                 INSERT INTO s SELECT i, i % 25 FROM x",
                "ANALYZE",
            ] {
                conn.execute(sql).unwrap();
            }
            let sql = "SELECT count(*), sum(l.id), sum(s.id) FROM r, o, c, l, s \
                       WHERE r.id = 1 AND c.id = o.cid AND l.oid = o.id AND s.k = l.sk";
            conn.set_join_methods(JoinMethods::NestedLoopsOnly);
            let nested_loops = rows(&conn, sql);
            // Each table read whole once, and the run's rows once more from its input.
            let count = |sql: &str| -> u64 { rows(&conn, sql)[0].parse().unwrap() };
            let once =
                count(
                    "SELECT (SELECT count(*) FROM r) + (SELECT count(*) FROM o) \
                 + (SELECT count(*) FROM c) + (SELECT count(*) FROM l) + (SELECT count(*) FROM s)",
                ) + count("SELECT count(*) FROM o, c, l WHERE c.id = o.cid AND l.oid = o.id");
            conn.set_join_methods(JoinMethods::ByCost);
            // Loops in the FROM order, hash joins at `c` and `s`, and the run `o c l` built for `s`.
            PIN.with(|pin| pin.set(true));
            PIN_HASH_JOINS.with(|positions| positions.set((1 << 2) | (1 << 4)));
            SPLIT.with(|split| split.set(Some(1)));
            APPLIED.with(|applied| applied.set(0));
            let mut stmt = conn.prepare(sql).unwrap();
            let mut bushy: Vec<String> = stmt
                .run_collect_rows()
                .unwrap()
                .into_iter()
                .map(|row| {
                    row.iter()
                        .map(|value| value.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .collect();
            bushy.sort();
            let full_scan_steps = stmt.stmt_status(crate::StatementStatusCounter::FullscanStep);
            let made_bushy = APPLIED.with(Cell::get);
            let plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
            SPLIT.with(|split| split.set(None));
            PIN_HASH_JOINS.with(|positions| positions.set(0));
            PIN.with(|pin| pin.set(false));
            assert!(made_bushy > 0, "no plan was made bushy: {plan:?}");
            assert!(!nested_loops.is_empty());
            assert_eq!(bushy, nested_loops, "{plan:?}");
            assert!(
                full_scan_steps <= once,
                "{full_scan_steps} full-scan steps, {once} reading each table and the run once: {plan:?}"
            );
        }

        /// T6's q05 shape at small scale (6 tables, 60,000 lines, 500 suppliers in ASIA), where a
        /// run `s n` probed by `r` matches each outer row to every supplier in ASIA, and
        /// `l.sk = s.id` and `c.nk = s.nk`, joining the run to the outer loops, run only after
        /// that match. Returns the connection, the query, the nested loops' answer, and the rows
        /// that match alone visits (the outer rows times the run's rows in ASIA).
        fn q05_shape() -> (Arc<crate::Connection>, &'static str, Vec<String>, u64) {
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            for sql in [
                "CREATE TABLE r(id INTEGER PRIMARY KEY, name TEXT)",
                "CREATE TABLE n(id INTEGER PRIMARY KEY, rk INT)",
                "CREATE TABLE s(id INTEGER PRIMARY KEY, nk INT)",
                "CREATE TABLE c(id INTEGER PRIMARY KEY, nk INT)",
                "CREATE TABLE o(id INTEGER PRIMARY KEY, cid INT, d INT)",
                "CREATE TABLE l(id INTEGER PRIMARY KEY, oid INT, sk INT)",
                "CREATE INDEX l_oid ON l(oid)",
                "CREATE INDEX n_rk ON n(rk)",
                "CREATE INDEX s_nk ON s(nk)",
                "CREATE INDEX c_nk ON c(nk)",
                "INSERT INTO r VALUES (1, 'AFRICA'), (2, 'AMERICA'), (3, 'ASIA'), (4, 'EUROPE'), \
                 (5, 'MIDDLE EAST')",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 25) \
                 INSERT INTO n SELECT i, i % 5 + 1 FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 2500) \
                 INSERT INTO s SELECT i, i % 25 + 1 FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 1500) \
                 INSERT INTO c SELECT i, i / 7 % 25 + 1 FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 15000) \
                 INSERT INTO o SELECT i, i % 1500 + 1, i % 7 FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 60000) \
                 INSERT INTO l SELECT i, i % 15000 + 1, i * 7919 % 2500 + 1 FROM x",
                "ANALYZE",
            ] {
                conn.execute(sql).unwrap();
            }
            let sql = "SELECT n.id, count(*) FROM c, o, l, s, n, r \
                       WHERE c.id = o.cid AND l.oid = o.id AND l.sk = s.id AND c.nk = s.nk \
                       AND s.nk = n.id AND n.rk = r.id AND r.name = 'ASIA' AND o.d = 3 \
                       GROUP BY n.id";
            conn.set_join_methods(JoinMethods::NestedLoopsOnly);
            let nested_loops = rows(&conn, sql);
            let count = |sql: &str| -> u64 { rows(&conn, sql)[0].parse().unwrap() };
            let late_match = count(
                "SELECT count(*) FROM c, o, l WHERE c.id = o.cid AND l.oid = o.id AND o.d = 3",
            ) * count(
                "SELECT count(*) FROM s, n, r WHERE s.nk = n.id AND n.rk = r.id AND r.name = 'ASIA'",
            );
            conn.set_join_methods(JoinMethods::ByCost);
            (conn, sql, nested_loops, late_match)
        }

        /// `sql` planned by cost: its rows, sorted; the VM steps it took; and its plan.
        fn by_cost(conn: &Arc<crate::Connection>, sql: &str) -> (Vec<String>, u64, Vec<String>) {
            let mut stmt = conn.prepare(sql).unwrap();
            let mut chosen: Vec<String> = stmt
                .run_collect_rows()
                .unwrap()
                .into_iter()
                .map(|row| {
                    row.iter()
                        .map(|value| value.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .collect();
            chosen.sort();
            let steps = stmt.stmt_status(crate::StatementStatusCounter::VmStep);
            (
                chosen,
                steps,
                rows(conn, &format!("EXPLAIN QUERY PLAN {sql}")),
            )
        }

        /// Lane T6 (TPC-H q05 at SF1 passed 10 s): the planner prices the late match's visits,
        /// so the plan it chooses takes fewer steps than that match alone visits, and answers as
        /// the nested loops do.
        #[test]
        fn t6_q05_terms_from_a_run_to_the_outer_loops_are_priced_after_its_match() {
            let (conn, sql, nested_loops, late_match) = q05_shape();
            let (chosen, steps, plan) = by_cost(&conn, sql);
            assert!(!nested_loops.is_empty());
            assert_eq!(chosen, nested_loops, "{plan:?}");
            assert!(
                steps < late_match,
                "{steps} steps, the match before the terms alone visits {late_match}: {plan:?}"
            );
        }

        /// Lane T13 (PL.13, the versioned cost snapshot; `docs/design/planner.md`): do plan q05's
        /// shape against one version of the cost inputs, then move the database's learned seek
        /// weight a millionfold and plan again against that same version; expect one plan, and
        /// the learned weights moved (so the version, not the learning, made the plan).
        #[test]
        fn t13_two_plannings_against_one_version_choose_one_plan() {
            use crate::translate::optimizer::learned_costs::Work;
            let (conn, sql, _, _) = q05_shape();
            let version = conn.db.learned_costs.weights_at(Some(1.0)).unwrap();
            conn.pin_cost_weights(Some(version));
            let (first_rows, _, first) = by_cost(&conn, sql);
            let seek = conn.db.learned_costs.nanos_per(Work::Seek).unwrap();
            for _ in 0..128 {
                conn.db
                    .learned_costs
                    .observe(Work::Seek, 1e9, seek * 1e6 * 1e9);
            }
            let moved = conn.db.learned_costs.weights_at(Some(1.0)).unwrap();
            let (second_rows, _, second) = by_cost(&conn, sql);
            conn.pin_cost_weights(None);
            assert!(
                moved.seek > version.seek * 1e3,
                "the learning did not move: {version:?} {moved:?}"
            );
            assert_eq!(
                first, second,
                "two plannings against one version chose two plans"
            );
            assert_eq!(first_rows, second_rows);
        }

        /// Lane T7 (TPC-H q05, option i): the late terms each visit runs are priced per visit.
        /// Every weight is pinned at the planner bench's calibration on adacachy2 (T6's, at
        /// 952f5766: in rows' visits a seek 18.55, a hash build 25.81, a probe 4.82, a sort 1.27,
        /// a Bloom lookup 4.99, a WHERE step 6.77; a row's visit 0.00027 of a page read at SF1;
        /// every page read from the file). With seeks and builds dearer by a growing factor and
        /// the WHERE step at nothing, the pricing before this lane, the first state that takes
        /// the late match (some step count at or past what it visits) is the slow plan's; with
        /// the WHERE step at its measured price, that same state takes a plan doing less work,
        /// and answers as the nested loops do.
        #[test]
        fn t7_q05_late_terms_priced_per_visit_keep_the_late_match_out() {
            use crate::translate::optimizer::learned_costs::LearnedWeights;
            let (conn, sql, nested_loops, late_match) = q05_shape();
            conn.set_parallel_mode(crate::morsel::ParallelMode::Off);
            let pin = |factor: f64, where_step: f64| {
                conn.pin_cost_weights(Some(LearnedWeights {
                    row_in_pages: Some(0.00027),
                    seek: 18.55 * factor,
                    hash_build: 25.81 * factor,
                    hash_probe: 4.82,
                    sort: 1.27,
                    bloom_probe: 4.99,
                    where_step,
                    page_miss: Some(1.0),
                }));
            };
            let mut seen = Vec::new();
            let mut slow_state = None;
            for factor in (0..14).map(|power| f64::from(1u32 << power)) {
                pin(factor, 0.0);
                let (_, steps, plan) = by_cost(&conn, sql);
                if steps >= late_match {
                    slow_state = Some((factor, plan));
                    break;
                }
                seen.push((factor, steps));
            }
            let Some((factor, slow_plan)) = slow_state else {
                conn.pin_cost_weights(None);
                panic!("no pinned state took the late match ({late_match} visits): {seen:?}");
            };
            pin(factor, 6.77);
            let (chosen, steps, plan) = by_cost(&conn, sql);
            conn.pin_cost_weights(None);
            assert_eq!(chosen, nested_loops, "{plan:?}");
            assert!(
                steps < late_match,
                "seeks and builds x{factor}: {steps} steps, the late match visits {late_match}: \
                 {plan:?}; with no WHERE step: {slow_plan:?}"
            );
        }

        /// Lane T8 (TPC-H q19 at SF1, 17x SQLite's time): q19's shape at small scale, an OR of
        /// three branches each joining `p` to `l` with terms on each table alone. `p`'s terms
        /// keep 239 of its 2,000 rows, yet they stayed inside the OR, which also reads `l`, so
        /// `p` was priced at every row (the branches' brands are all of them, so the IN filter
        /// on brand keeps every part) and the plan read all 60,000 of `l`. Each table's share of
        /// the OR now filters it alone, so the plan starts from `p`'s few rows and seeks `l` by
        /// its index. Expect: fewer VM steps than reading `l` whole with its own filters (work
        /// any plan reading all of `l` does), and the answer of the same OR inside a CASE, which
        /// no share is taken from.
        #[test]
        fn t8_q19_each_tables_share_of_an_or_filters_it_before_the_join() {
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            conn.set_parallel_mode(crate::morsel::ParallelMode::Off);
            for sql in [
                "CREATE TABLE p(id INTEGER PRIMARY KEY, brand INT, container INT, size INT)",
                "CREATE TABLE l(id INTEGER PRIMARY KEY, pk INT, qty INT, mode INT, instr INT, \
                 price INT)",
                "CREATE INDEX l_pk ON l(pk)",
                // Brand, container and size independent; each part's 30 lines take each
                // quantity once, and every mode and instruction in turn.
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 2000) \
                 INSERT INTO p SELECT i, i % 3, i / 3 % 10, i / 30 % 50 + 1 FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 60000) \
                 INSERT INTO l SELECT i, i % 2000 + 1, i / 2000 % 50 + 1, (i * 3 + i / 2000) % 7, \
                 (i + i / 2000) % 4, i % 1000 FROM x",
                "ANALYZE",
            ] {
                conn.execute(sql).unwrap();
            }
            let branches = "(p.id = l.pk AND p.brand = 0 AND p.container IN (0, 1, 2, 3) \
                 AND l.qty >= 1 AND l.qty <= 11 AND p.size BETWEEN 1 AND 5 \
                 AND l.mode IN (0, 1) AND l.instr = 0) \
                 OR (p.id = l.pk AND p.brand = 1 AND p.container IN (4, 5, 6, 7) \
                 AND l.qty >= 10 AND l.qty <= 20 AND p.size BETWEEN 1 AND 10 \
                 AND l.mode IN (0, 1) AND l.instr = 0) \
                 OR (p.id = l.pk AND p.brand = 2 AND p.container IN (6, 7, 8, 9) \
                 AND l.qty >= 20 AND l.qty <= 30 AND p.size BETWEEN 1 AND 15 \
                 AND l.mode IN (0, 1) AND l.instr = 0)";
            let sql = format!("SELECT count(*), sum(l.price) FROM l, p WHERE {branches}");
            let unshared = rows(
                &conn,
                &format!(
                    "SELECT count(*), sum(l.price) FROM l, p \
                     WHERE p.id = l.pk AND CASE WHEN {branches} THEN 1 ELSE 0 END = 1"
                ),
            );
            let (_, whole_l, _) = by_cost(
                &conn,
                "SELECT count(*), sum(l.price) FROM l WHERE l.mode IN (0, 1) AND l.instr = 0",
            );
            let (answer, steps, plan) = by_cost(&conn, &sql);
            assert_ne!(unshared, vec!["0,".to_string()], "no row passes the OR");
            assert_eq!(answer, unshared, "{plan:?}");
            assert!(
                steps < whole_l,
                "{steps} steps, reading l whole with its own filters takes {whole_l}: {plan:?}"
            );
        }

        /// Lane T9 (T8's open edge): a table's share of a WHERE OR runs on rows the OR itself may
        /// never reach. Here no line joins a part, so the OR, and its LIKEs with an ESCAPE of two
        /// characters, one on each table so whichever table a plan reads first holds one, run on
        /// no row: the query answers as the same OR inside a CASE (which no share is taken from)
        /// does, rather than raising the ESCAPE's error from a share.
        #[test]
        fn t9_a_share_of_an_or_raises_no_error_the_or_would_not() {
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            for sql in [
                "CREATE TABLE p(id INTEGER PRIMARY KEY, name TEXT, size INT)",
                "CREATE TABLE l(id INTEGER PRIMARY KEY, pk INT, qty INT, tag TEXT)",
                "CREATE INDEX l_pk ON l(pk)",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 2000) \
                 INSERT INTO p SELECT i, char(97 + i % 26) || i, i % 50 FROM x",
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 60000) \
                 INSERT INTO l SELECT i, 100000 + i % 2000, i % 50, char(97 + i % 26) || i FROM x",
                "ANALYZE",
            ] {
                conn.execute(sql).unwrap();
            }
            let outcome = |sql: &str| -> std::result::Result<Vec<String>, String> {
                let mut stmt = conn.prepare(sql).map_err(|e| e.to_string())?;
                let rows = stmt.run_collect_rows().map_err(|e| e.to_string())?;
                Ok(rows
                    .into_iter()
                    .map(|row| {
                        row.iter()
                            .map(|v| v.to_string())
                            .collect::<Vec<_>>()
                            .join(",")
                    })
                    .collect())
            };
            let branches = "(p.id = l.pk AND p.name LIKE 'a%' ESCAPE 'xy' AND p.size < 5 \
                 AND l.tag LIKE 'c%' ESCAPE 'xy' AND l.qty = 1) \
                 OR (p.id = l.pk AND p.name LIKE 'b%' ESCAPE 'xy' AND p.size < 10 \
                 AND l.tag LIKE 'd%' ESCAPE 'xy' AND l.qty = 2)";
            let unshared = outcome(&format!(
                "SELECT count(*) FROM l, p WHERE p.id = l.pk \
                 AND CASE WHEN {branches} THEN 1 ELSE 0 END = 1"
            ));
            assert_eq!(unshared, Ok(vec!["0".to_string()]));
            let sql = format!("SELECT count(*) FROM l, p WHERE {branches}");
            assert_eq!(
                outcome(&sql),
                unshared,
                "{:?}",
                outcome(&format!("EXPLAIN QUERY PLAN {sql}"))
            );
        }

        /// PL.8 (T-PL.8.13, lane pl8-19): the hand-built bushy tree `(a ((b l c) p))` whose run
        /// holds a LEFT JOIN of `q` (as `l`) on `b`, the run's table its ON reads, matching some
        /// of `b`'s rows and not others; with an ON term no index reads, and WHERE terms on the
        /// padded side alone and with the probe's table, which must stay above the join. Expect:
        /// the run built (`APPLIED`, and the LEFT JOIN counted in a group), and every answer, NULL
        /// rows counted, the left-deep plans' and the nested loops' (the hook needs the LEFT JOIN
        /// read by a loop, so only `ByCost`).
        #[test]
        fn t_pl_8_13_a_left_join_in_a_hand_built_run_answers_as_the_left_deep_plan() {
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            for sql in [
                "CREATE TABLE a(id INTEGER PRIMARY KEY, x INT)",
                "CREATE TABLE b(id INTEGER PRIMARY KEY, x INT, y INT, qid INT)",
                "CREATE TABLE q(id INTEGER PRIMARY KEY, y INT)",
                "CREATE TABLE c(id INTEGER PRIMARY KEY, y INT, z INT)",
                "CREATE TABLE p(id INTEGER PRIMARY KEY, z INT, w INT)",
                "CREATE INDEX c_y ON c(y)",
            ] {
                conn.execute(sql).unwrap();
            }
            for id in 1..=6 {
                conn.execute(format!("INSERT INTO a VALUES ({id}, {id})"))
                    .unwrap();
            }
            for id in 1..=12 {
                conn.execute(format!(
                    "INSERT INTO b VALUES ({id}, {}, {}, {})",
                    id % 5,
                    id % 3,
                    id % 4 + 1
                ))
                .unwrap();
            }
            for id in 1..=4 {
                conn.execute(format!("INSERT INTO q VALUES ({id}, {})", id % 3))
                    .unwrap();
            }
            for id in 1..=15 {
                conn.execute(format!(
                    "INSERT INTO c VALUES ({id}, {}, {})",
                    id % 3,
                    id % 4
                ))
                .unwrap();
            }
            for id in 1..=20 {
                conn.execute(format!("INSERT INTO p VALUES ({id}, {}, {id})", id % 4))
                    .unwrap();
            }
            // Statistics, so the pinned plan's build input is estimated at its few rows.
            conn.execute("ANALYZE").unwrap();
            let from = "FROM a JOIN b ON b.x > a.x LEFT JOIN q l ON l.id = b.qid + 2";
            let rest = "JOIN c ON c.y = b.y JOIN p ON p.z = c.z";
            let select = "SELECT a.id, b.id, l.id, l.y, c.id, p.id";
            for (on_extra, filter) in [
                ("", ""),
                (" AND l.y <> 1", ""),
                ("", " WHERE l.id IS NULL"),
                ("", " WHERE l.y IS NULL OR l.y + p.w > 9"),
            ] {
                let sql = format!("{select} {from}{on_extra} {rest}{filter}");
                conn.set_join_methods(JoinMethods::NestedLoopsOnly);
                let nested_loops = rows(&conn, &sql);
                conn.set_join_methods(JoinMethods::ByCost);
                PIN.with(|pin| pin.set(false));
                SPLIT.with(|split| split.set(None));
                let left_deep = rows(&conn, &sql);
                PIN.with(|pin| pin.set(true));
                let pinned = rows(&conn, &sql);
                let pinned_plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
                APPLIED.with(|applied| applied.set(0));
                super::super::bushy_search_tests::LEFT_JOINS_IN_RUNS.with(|runs| runs.set(0));
                SPLIT.with(|split| split.set(Some(1)));
                let bushy = rows(&conn, &sql);
                let made_bushy = APPLIED.with(Cell::get);
                let in_runs = super::super::bushy_search_tests::LEFT_JOINS_IN_RUNS.with(Cell::get);
                SPLIT.with(|split| split.set(None));
                PIN.with(|pin| pin.set(false));
                assert!(!nested_loops.is_empty(), "{sql}");
                assert!(
                    made_bushy > 0,
                    "no plan was made bushy: {sql}: {pinned_plan:?}"
                );
                assert!(
                    in_runs > 0,
                    "no LEFT JOIN in the run: {sql}: {pinned_plan:?}"
                );
                assert_eq!(left_deep, nested_loops, "left-deep: {sql}");
                assert_eq!(bushy, nested_loops, "bushy: {sql}: {pinned_plan:?}");
                // The pinned left-deep plan materializes every table before the probe, the LEFT
                // JOIN's with them: today's path, checked last so a failure here is told apart.
                assert_eq!(pinned, nested_loops, "pinned: {sql}: {pinned_plan:?}");
            }
        }

        /// PL.8 (T-PL.8.14, lane pl8-20): the hand-built bushy tree `(a ((b c) LEFT JOIN p))`,
        /// whose probe is the LEFT JOIN's table `p`, read by the outer hash join built from the
        /// run `b c`: for each row of `a`, the run's rows the probe pass matched join `p`'s rows,
        /// and the rest come out once with `p` NULL. `p.w = c.id` matches `c`'s ids past 8 only,
        /// so both kinds stand; `b.x > a.x` joins the outer loop to the run, so a run's row comes
        /// out only for the rows of `a` it joins, NULL rows included. With: an ON term no index
        /// reads, on `p` alone and on `p` and the outer loop (each must make NULL rows, not drop
        /// rows), `WHERE p.id IS NULL`, and a WHERE term on `p` and the run (both above the join,
        /// on the NULL rows too). Expect: the plan made bushy around the LEFT JOIN probe
        /// (`APPLIED`, `LEFT_JOIN_PROBES`), and every answer, NULL rows counted, the nested loops'
        /// and the left-deep plans'.
        #[test]
        fn t_pl_8_14_a_left_join_probing_a_hand_built_run_answers_as_nested_loops() {
            use super::super::bushy_search_tests::LEFT_JOIN_PROBES;
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            for sql in [
                "CREATE TABLE a(id INTEGER PRIMARY KEY, x INT)",
                "CREATE TABLE b(id INTEGER PRIMARY KEY, x INT, y INT)",
                "CREATE TABLE c(id INTEGER PRIMARY KEY, y INT, z INT)",
                "CREATE TABLE p(id INTEGER PRIMARY KEY, z INT, w INT)",
                "CREATE INDEX c_y ON c(y)",
            ] {
                conn.execute(sql).unwrap();
            }
            for id in 1..=6 {
                conn.execute(format!("INSERT INTO a VALUES ({id}, {id})"))
                    .unwrap();
            }
            for id in 1..=12 {
                conn.execute(format!(
                    "INSERT INTO b VALUES ({id}, {}, {})",
                    id % 5,
                    id % 3
                ))
                .unwrap();
            }
            for id in 1..=15 {
                conn.execute(format!(
                    "INSERT INTO c VALUES ({id}, {}, {})",
                    id % 3,
                    id % 4
                ))
                .unwrap();
            }
            for id in 1..=20 {
                conn.execute(format!(
                    "INSERT INTO p VALUES ({id}, {}, {})",
                    id % 4,
                    id % 10 + 9
                ))
                .unwrap();
            }
            conn.execute("ANALYZE").unwrap();
            let select = "SELECT a.id, b.id, c.id, p.id, p.z";
            let from = "FROM a JOIN b ON b.x > a.x JOIN c ON c.y = b.y LEFT JOIN p ON p.w = c.id";
            for (on_extra, filter) in [
                ("", ""),
                (" AND p.z <> 1", ""),
                (" AND p.z + a.x > 4", ""),
                ("", " WHERE p.id IS NULL"),
                ("", " WHERE p.id IS NULL OR p.z + b.x > 4"),
            ] {
                let sql = format!("{select} {from}{on_extra}{filter}");
                conn.set_join_methods(JoinMethods::NestedLoopsOnly);
                let nested_loops = rows(&conn, &sql);
                conn.set_join_methods(JoinMethods::ByCost);
                PIN.with(|pin| pin.set(false));
                SPLIT.with(|split| split.set(None));
                let left_deep = rows(&conn, &sql);
                PIN.with(|pin| pin.set(true));
                let pinned = rows(&conn, &sql);
                let pinned_plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
                APPLIED.with(|applied| applied.set(0));
                LEFT_JOIN_PROBES.with(|probes| probes.set(0));
                SPLIT.with(|split| split.set(Some(1)));
                let bushy = rows(&conn, &sql);
                let bushy_plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
                let made_bushy = APPLIED.with(Cell::get);
                let probes = LEFT_JOIN_PROBES.with(Cell::get);
                SPLIT.with(|split| split.set(None));
                PIN.with(|pin| pin.set(false));
                eprintln!("bushy={made_bushy} probes={probes}: {sql}: {bushy_plan:?}");
                assert!(!nested_loops.is_empty(), "{sql}");
                // Non-vacuity: both kinds of row stand in the answer.
                assert!(
                    nested_loops.iter().any(|row| row.ends_with(",,")),
                    "no NULL row: {sql}"
                );
                assert!(
                    made_bushy > 0,
                    "no plan was made bushy: {sql}: {pinned_plan:?}"
                );
                assert!(
                    probes > 0,
                    "the LEFT JOIN didn't probe the run: {sql}: {bushy_plan:?}"
                );
                assert_eq!(left_deep, nested_loops, "left-deep: {sql}");
                assert_eq!(bushy, nested_loops, "bushy: {sql}: {bushy_plan:?}");
                assert_eq!(pinned, nested_loops, "pinned: {sql}: {pinned_plan:?}");
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod bushy_search_tests {
    //! PL.8 piece 2: the bushy plans the search makes, run by the emitter.
    use std::cell::Cell;

    thread_local! {
        /// How many plans with a build group the planner handed to the emitter: what shows a
        /// test's query was run bushy.
        pub(crate) static BUSHY_PLANS: Cell<usize> = const { Cell::new(0) };
        /// How many LEFT JOINs the planner handed to the emitter inside a build group (lane
        /// pl8-19): what shows a test's LEFT JOIN was joined inside the bushy run.
        pub(crate) static LEFT_JOINS_IN_RUNS: Cell<usize> = const { Cell::new(0) };
        /// How many LEFT JOINs the planner handed to the emitter as a build group's probe (lane
        /// pl8-20): what shows a test's LEFT JOIN probed the bushy run.
        pub(crate) static LEFT_JOIN_PROBES: Cell<usize> = const { Cell::new(0) };
        /// The estimated cost of the last join plan the planner handed to the emitter (lane
        /// pl8-20): what the switch's report compares.
        pub(crate) static LAST_JOIN_COST: Cell<f64> = const { Cell::new(0.0) };
    }

    #[cfg(test)]
    mod tests {
        #![allow(
            clippy::unwrap_used,
            clippy::indexing_slicing,
            clippy::arithmetic_side_effects
        )]
        use super::{BUSHY_PLANS, LAST_JOIN_COST, LEFT_JOINS_IN_RUNS, LEFT_JOIN_PROBES};
        use crate::io::MemoryIO;
        use crate::sync::Arc;
        use crate::{BushyLeftJoinProbes, ConnectOpts, Database, JoinMethods, SqliteDialect};
        use std::cell::Cell;

        fn rows(conn: &Arc<crate::Connection>, sql: &str) -> Vec<String> {
            let mut stmt = conn.prepare(sql).unwrap();
            let mut rows: Vec<String> = stmt
                .run_collect_rows()
                .unwrap()
                .into_iter()
                .map(|row| {
                    row.iter()
                        .map(|value| value.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .collect();
            rows.sort();
            rows
        }

        /// The queries over `facts`: each joins `d1 ⋈ f1` to `f2` under `d2`'s filter.
        const FACT_QUERIES: [&str; 3] = [
            "SELECT d1.id, f1.id, f2.id, d2.id FROM d1, f1, f2, d2 \
             WHERE f1.d1 = d1.id AND d1.cat = 3 AND f2.k = f1.k AND f2.d2 = d2.id AND d2.id = 7",
            "SELECT count(*), sum(f1.id), sum(f2.id) FROM d1, f1, f2, d2 \
             WHERE f1.d1 = d1.id AND d1.cat = 3 AND f2.k = f1.k AND f2.d2 = d2.id AND d2.id = 7",
            "SELECT count(*), sum(f1.id - f2.id) FROM d1, f1, f2, d2 \
             WHERE f1.d1 = d1.id AND d1.cat = 3 AND f2.k = f1.k AND f2.d2 = d2.id AND d2.cat = 7",
        ];

        /// Two dimensions of 50 rows and two facts of 12,000, analyzed
        /// (`t_pl_8_2_the_search_picks_the_bushy_plan_where_it_is_cheapest` says why that size).
        /// The bushy tests' facts run under `AMPHORA_WEIGHT_RULE=blend`'s control rule for the
        /// weight rules' A/B at the plan (T-PL.8.8, lane pl8-16: 20 copies at once under each
        /// rule, `pl8-16-test.sh`); batch means otherwise.
        fn facts() -> (Arc<Database>, Arc<crate::Connection>) {
            let io = Arc::new(MemoryIO::new());
            let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = db.connect(ConnectOpts::new()).unwrap();
            if std::env::var("AMPHORA_WEIGHT_RULE").as_deref() == Ok("blend") {
                conn.set_weight_rule(crate::WeightRule::Blend);
            }
            for sql in [
                "CREATE TABLE d1(id INTEGER PRIMARY KEY, cat INT)",
                "CREATE TABLE d2(id INTEGER PRIMARY KEY, cat INT)",
                "CREATE TABLE f1(id INTEGER PRIMARY KEY, d1 INT, k INT)",
                "CREATE TABLE f2(id INTEGER PRIMARY KEY, d2 INT, k INT)",
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 50) \
                 INSERT INTO d1 SELECT x, x % 25 FROM n",
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 50) \
                 INSERT INTO d2 SELECT x, x % 25 FROM n",
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 12000) \
                 INSERT INTO f1 SELECT x, x % 50 + 1, x % 2 FROM n",
                "WITH RECURSIVE n(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM n WHERE x < 12000) \
                 INSERT INTO f2 SELECT x, x % 50 + 1, x % 2 FROM n",
                "ANALYZE",
            ] {
                conn.execute(sql).unwrap();
            }
            (db, conn)
        }

        /// PL.8 piece 2 (T-PL.8.2): two large fact tables, each cut down by a filtered dimension,
        /// joined to each other on a key with few values. Every left-deep order joins one fact's
        /// cut to the other whole fact first and drags the large result through the last
        /// dimension's filter; the bushy plan builds `d1 ⋈ f1` once into a hash join's input and
        /// probes it from `f2`, under the one row of `d2`. The search picks it, the emitter runs
        /// it (`BUSHY_PLANS`), and it answers as the plan of nested loops does.
        ///
        /// The facts hold 12,000 rows each (lane pl8-14), so the bushy plan is cheapest at any
        /// hash-probe weight measured on any machine (10 to 400 rows' visits): the plan of nested
        /// loops that wins once probes are dear visits `n * n / 50` rows (each of `f2`'s `n / 50`
        /// rows under `d2` scans `f1`), the bushy plan's probes grow with `n` alone, and each
        /// plan's cost is linear in the weights, so the bushy plan's lead over every other is
        /// least at a corner of the weights' range. With 3,000 rows the plan of nested loops won at
        /// a probe of 400 (170 with a quarter of this machine's seek and build); with 12,000, the
        /// bushy plan won at every corner: probes of 10 and 400, seeks and builds a quarter to four
        /// times adacachy's learned ones (kiln run r1271).
        #[test]
        fn t_pl_8_2_the_search_picks_the_bushy_plan_where_it_is_cheapest() {
            let (_db, conn) = facts();
            for sql in FACT_QUERIES {
                conn.set_join_methods(JoinMethods::NestedLoopsOnly);
                let nested_loops = rows(&conn, sql);
                conn.set_join_methods(JoinMethods::ByCost);
                BUSHY_PLANS.with(|plans| plans.set(0));
                let searched = rows(&conn, sql);
                let made_bushy = BUSHY_PLANS.with(Cell::get);
                let plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
                eprintln!("bushy={made_bushy}: {sql}: {plan:?}");
                assert!(made_bushy > 0, "not planned bushy: {sql}: {plan:?}");
                assert!(!nested_loops.is_empty(), "{sql}");
                assert_eq!(searched, nested_loops, "{sql}: {plan:?}");
            }
        }

        /// PL.8 (T-PL.8.2, lane pl8-16): the fact query's core followed by a LEFT JOIN of a
        /// dimension whose ON term reads the probe's table (`f2`) or a table of the run (`f1`),
        /// matching some rows and not others (ids past 50 have no row), then two LEFT JOINs in a
        /// row. Expect: the core still planned bushy (`BUSHY_PLANS`), the LEFT JOINs after it as
        /// loops, and every answer, null-extended rows counted, the plan of nested loops gives.
        #[test]
        fn t_pl_8_2_left_joins_follow_a_bushy_plan() {
            let (_db, conn) = facts();
            let select = "SELECT count(*), sum(f1.id), sum(f2.id), count(s.id), sum(s.cat)";
            let core = "FROM d1, f1, f2, d2";
            let filter = "WHERE f1.d1 = d1.id AND d1.cat = 3 AND f2.k = f1.k AND f2.d2 = d2.id \
                          AND d2.id = 7";
            for left in [
                "LEFT JOIN d2 s ON s.id = f2.id % 60",
                "LEFT JOIN d2 s ON s.id = f1.id % 60",
                "LEFT JOIN d1 t ON t.id = f1.id % 70 LEFT JOIN d2 s ON s.id = t.id + 5",
            ] {
                let sql = format!("{select} {core} {left} {filter}");
                conn.set_join_methods(JoinMethods::NestedLoopsOnly);
                let nested_loops = rows(&conn, &sql);
                conn.set_join_methods(JoinMethods::ByCost);
                BUSHY_PLANS.with(|plans| plans.set(0));
                let searched = rows(&conn, &sql);
                let made_bushy = BUSHY_PLANS.with(Cell::get);
                let plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
                eprintln!("bushy={made_bushy}: {sql}: {plan:?}");
                assert!(!nested_loops.is_empty(), "{sql}");
                assert_eq!(searched, nested_loops, "{sql}: {plan:?}");
                assert!(made_bushy > 0, "not planned bushy: {sql}: {plan:?}");
            }
        }

        /// PL.8 (T-PL.8.13, lane pl8-19): the fact query with a LEFT JOIN of a dimension hung on
        /// `d1` or on `d2` (each a side the bushy run can be), an inner join after it, so the LEFT
        /// JOIN is in the bushy core: rows of the dimension stand with a match and without (ids
        /// past 50 have no row). With each: an ON term no index reads (it must make NULL rows, not
        /// drop rows), a WHERE term on the padded side alone and one on it and the probe's table
        /// (both must stay above the join, on the NULL rows too). Expect: every answer, NULL rows
        /// counted, the plan of nested loops gives; each query planned bushy; and the LEFT JOIN
        /// read inside a build group (`LEFT_JOINS_IN_RUNS`) in every query.
        ///
        /// Lane pl8-20: the LEFT JOIN's dimension keeps six rows (`cat < 3`), the other one
        /// (`id = 7` or `id = 3`). Lane pl8-22: each side reaches its fact through an index made
        /// for the join, so the plan with the LEFT JOIN in the run and its mirror differ only by
        /// which side is built and which probes.
        ///
        /// Lane C6: the search takes the one or the other by the hash probe's weight, which each
        /// query's run moves, so no weights learned here put the LEFT JOIN in the run for all
        /// eight. Priced with the others at 8.2, 25 and 0.005736 (adacachy2's, pinned), the six
        /// queries without `AND s.id IS NULL` alone take it at a probe of 20 rows' visits and more
        /// (the seventh below 104 only: past that its left-deep plan is cheaper), the pair with it
        /// at 92 and more; see the record of lane C6. The design promises the answer, and that the
        /// shape is what is tested (T-PL.8.13), not which shape the weights learned choose
        /// (docs/design/planner.md, the decision of lane pl8-19, "Falsified by"). So each query is
        /// answered on the weights learned, twice, by cost; then the weights are stated and its
        /// LEFT JOIN is in a run of a bushy plan, its answer the nested loops'.
        #[test]
        fn t_pl_8_13_a_left_join_inside_a_bushy_run_keeps_its_null_rows() {
            use crate::translate::optimizer::learned_costs::LearnedWeights;
            let (_db, conn) = facts();
            let select = "SELECT count(*), sum(f1.id), sum(f2.id), count(s.id), sum(s.cat)";
            // The hash probe's weight that puts the LEFT JOIN in the run: past which the mirror
            // plan, with the LEFT JOIN an outer loop, costs more.
            for (on_extra, above, hash_probe) in [
                ("", "", 40.0),
                (" AND s.cat <> 11 AND s.cat <> 17", "", 40.0),
                ("", " AND s.id IS NULL", 312.9),
                ("", " AND (s.id IS NULL OR s.cat + f2.k = 11)", 40.0),
            ] {
                for (from, filter) in [
                    (
                        format!(
                            "FROM d1 LEFT JOIN d2 s ON s.id = d1.id * 12{on_extra} \
                             JOIN f1 ON f1.d1 = d1.id JOIN f2 ON f2.k = f1.k \
                             JOIN d2 ON f2.d2 = d2.id"
                        ),
                        "WHERE d1.cat < 3 AND d2.id = 7",
                    ),
                    (
                        format!(
                            "FROM d2 LEFT JOIN d1 s ON s.id = d2.id * 6{on_extra} \
                             JOIN f2 ON f2.d2 = d2.id JOIN f1 ON f2.k = f1.k \
                             JOIN d1 ON f1.d1 = d1.id"
                        ),
                        "WHERE d2.cat < 3 AND d1.id = 3",
                    ),
                ] {
                    let sql = format!("{select} {from} {filter}{above}");
                    conn.set_join_methods(JoinMethods::NestedLoopsOnly);
                    let nested_loops = rows(&conn, &sql);
                    assert!(!nested_loops.is_empty(), "{sql}");
                    conn.set_join_methods(JoinMethods::ByCost);
                    for run in ["first", "second"] {
                        let plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
                        assert_eq!(
                            rows(&conn, &sql),
                            nested_loops,
                            "{sql}: the {run} run on the weights learned: {plan:?}"
                        );
                    }
                    conn.pin_cost_weights(Some(LearnedWeights {
                        row_in_pages: Some(0.005736),
                        seek: 8.2,
                        hash_build: 25.0,
                        hash_probe,
                        sort: 3.0,
                        bloom_probe: 10.0,
                        where_step: 1.0,
                        page_miss: None,
                    }));
                    conn.set_bushy_left_join_probes(BushyLeftJoinProbes::Off);
                    BUSHY_PLANS.with(|plans| plans.set(0));
                    LEFT_JOINS_IN_RUNS.with(|runs| runs.set(0));
                    let searched = rows(&conn, &sql);
                    let made_bushy = BUSHY_PLANS.with(Cell::get);
                    let in_runs = LEFT_JOINS_IN_RUNS.with(Cell::get);
                    let plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
                    conn.set_bushy_left_join_probes(BushyLeftJoinProbes::ByCost);
                    conn.pin_cost_weights(None);
                    eprintln!("bushy={made_bushy} in_runs={in_runs}: {sql}: {plan:?}");
                    assert_eq!(searched, nested_loops, "{sql}: {plan:?}");
                    assert!(made_bushy > 0, "not planned bushy: {sql}: {plan:?}");
                    assert!(in_runs > 0, "no LEFT JOIN inside a run: {sql}: {plan:?}");
                }
            }
        }

        /// One database of `tests/fixtures/outer_joins.tsv`: the statements that fill it, and its
        /// queries with SQLite's answers, each with how many columns its ORDER BY reads (0: one row
        /// of aggregates, compared as it stands).
        struct OuterJoins {
            name: &'static str,
            fill: Vec<&'static str>,
            queries: Vec<(usize, &'static str, &'static str)>,
        }

        fn outer_joins(name: &str) -> OuterJoins {
            let mut out: Vec<OuterJoins> = Vec::new();
            for line in include_str!("../../tests/fixtures/outer_joins.tsv").lines() {
                let fields: Vec<&'static str> = line.split('\t').collect();
                match fields.as_slice() {
                    ["db", name] => out.push(OuterJoins {
                        name,
                        fill: Vec::new(),
                        queries: Vec::new(),
                    }),
                    ["sql", sql] => out.last_mut().unwrap().fill.push(sql),
                    ["q", sql, want] => out.last_mut().unwrap().queries.push((0, sql, want)),
                    ["o", keys, sql, want] => {
                        out.last_mut()
                            .unwrap()
                            .queries
                            .push((keys.parse().unwrap(), sql, want))
                    }
                    _ => assert!(line.starts_with('#'), "{line}"),
                }
            }
            out.into_iter().find(|db| db.name == name).unwrap()
        }

        /// FNV-1a 64 of lines, as `bench/sqlite_outer_joins.py` sums SQLite's rows.
        fn lines_sum(lines: &[String]) -> u64 {
            lines
                .join("\n")
                .bytes()
                .fold(0xCBF2_9CE4_8422_2325_u64, |sum, byte| {
                    (sum ^ u64::from(byte)).wrapping_mul(0x100_0000_01B3)
                })
        }

        /// What `sql` answers, as the fixture writes SQLite's answer (`keys` 0: its row; otherwise
        /// its rows' count, the sum of them sorted and the sum of their first `keys` columns in the
        /// order they came), and its first rows for a report.
        fn outer_join_outcome(
            conn: &Arc<crate::Connection>,
            sql: &str,
            keys: usize,
        ) -> (String, Vec<String>) {
            let got = conn
                .prepare(sql)
                .and_then(|mut stmt| stmt.run_collect_rows());
            let rows: Vec<Vec<String>> = match got {
                Ok(rows) => rows
                    .into_iter()
                    .map(|row| row.iter().map(|value| value.to_string()).collect())
                    .collect(),
                Err(error) => return (format!("refused: {error}"), Vec::new()),
            };
            let mut lines: Vec<String> = rows.iter().map(|row| row.join(",")).collect();
            let first = lines.iter().take(6).cloned().collect();
            if keys == 0 {
                return (lines.join(";"), first);
            }
            let ordered: Vec<String> = rows.iter().map(|row| row[..keys].join(",")).collect();
            lines.sort();
            (
                format!(
                    "{}:{:016x}:{:016x}",
                    rows.len(),
                    lines_sum(&lines),
                    lines_sum(&ordered)
                ),
                first,
            )
        }

        /// How a query of the outer joins' sweep is planned.
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum OuterJoinPlans {
            /// By cost, on the learned weights.
            ByCost,
            /// By cost, on weights pinned at a seek's, a hash build's and a hash probe's rows'
            /// visits, with LEFT JOIN probes allowed.
            Weights(f64, f64, f64),
            /// The FROM order left-deep, its last table's hash join built from the run that starts
            /// at this position.
            HandBuilt(usize),
        }

        /// The sweep's plan settings.
        const OUTER_JOIN_PLANS: [OuterJoinPlans; 6] = [
            OuterJoinPlans::ByCost,
            OuterJoinPlans::Weights(2.0, 0.5, 0.5),
            OuterJoinPlans::Weights(2000.0, 0.5, 0.5),
            OuterJoinPlans::Weights(2000.0, 50.0, 0.5),
            OuterJoinPlans::HandBuilt(1),
            OuterJoinPlans::HandBuilt(2),
        ];

        /// The worker settings a plan runs at: the ones where the plans differ (`WherePlansDiffer`,
        /// the small shards in the gate: by cost and with every join a hash join), or all five
        /// whatever the plan.
        #[derive(Clone, Copy, Debug, PartialEq)]
        enum OuterJoinWorkers {
            WherePlansDiffer,
            All,
        }

        /// What the sweep's runs did: what its answers were worth.
        #[derive(Debug, Default)]
        struct OuterJoinRuns {
            runs: usize,
            bushy: usize,
            left_joins_in_runs: usize,
            left_join_probes: usize,
            /// The runs whose joins' workers built hash tables, by the workers stated.
            hooked: std::collections::BTreeMap<usize, usize>,
            /// The runs planned bushy that also took the hook.
            bushy_hooked: usize,
        }

        /// PL.8 (T-PL.8.13, lanes C3 and C6): left, right and full joins among inner ones, four and
        /// five tables in drawn FROM orders at three sizes, and the fact queries with their outer
        /// join hung every way, each as a row of aggregates, as its rows under an ORDER BY (with a
        /// LIMIT in some) and as groups in their keys' order, with SQLite's own answers
        /// (`bench/sqlite_outer_joins.py`). Do: run each with or without statistics, by cost, under
        /// weights that make seeks dear and hash joins cheap and the other way round, with LEFT JOIN
        /// probes allowed, and as the hand-built bushy trees of its FROM order; each with the
        /// parallel mode off and at 1, 2 and 8 stated workers. Expect: SQLite's answer every time,
        /// its rows, their NULLs and their order.
        ///
        /// A test takes the plan settings of `plans`, each at the worker settings of `workers`; with
        /// a shard's tests together every statement meets every setting and every worker count.
        /// `must_be_bushy` and `must_hook`: whether one of `plans`' settings must make a bushy plan,
        /// and whether workers must build a hash table in it, in this database (so a setting that
        /// stops making them shows).
        fn outer_joins_answer_as_sqlite(
            name: &str,
            analyzed: bool,
            plans: &[OuterJoinPlans],
            workers: OuterJoinWorkers,
            must_be_bushy: bool,
            must_hook: bool,
        ) {
            use super::super::bushy_test_hook::{APPLIED, PIN, SPLIT};
            use crate::translate::optimizer::learned_costs::LearnedWeights;
            use crate::vdbe::morsel::{MachineCosts, ParallelMode};
            use std::sync::atomic::Ordering;
            let db = outer_joins(name);
            let io = Arc::new(MemoryIO::new());
            let database = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
            let conn = database.connect(ConnectOpts::new()).unwrap();
            for sql in &db.fill {
                conn.execute(*sql).unwrap();
            }
            if analyzed {
                conn.execute("ANALYZE").unwrap();
            }
            // The worker settings, and the table an outer join of two probes on them.
            let padded = crate::OuterJoinProbe::Padded;
            let stated_workers = [
                None,
                Some((1, padded)),
                Some((2, padded)),
                Some((8, padded)),
                Some((8, crate::OuterJoinProbe::Kept)),
            ];
            let mut ran = OuterJoinRuns::default();
            let mut wrong: Vec<String> = Vec::new();
            let mut slowest: Vec<(u128, String)> = Vec::new();
            for plan in plans {
                match *plan {
                    OuterJoinPlans::ByCost => {}
                    OuterJoinPlans::Weights(seek, hash_build, hash_probe) => {
                        conn.set_bushy_left_join_probes(BushyLeftJoinProbes::ByCost);
                        conn.pin_cost_weights(Some(LearnedWeights {
                            row_in_pages: Some(0.003),
                            seek,
                            hash_build,
                            hash_probe,
                            sort: 3.0,
                            bloom_probe: 10.0,
                            where_step: 1.0,
                            page_miss: None,
                        }));
                    }
                    OuterJoinPlans::HandBuilt(split) => {
                        conn.pin_cost_weights(None);
                        conn.set_bushy_left_join_probes(BushyLeftJoinProbes::Off);
                        PIN.with(|pin| pin.set(true));
                        SPLIT.with(|first| first.set(Some(split)));
                    }
                }
                let parallel = workers == OuterJoinWorkers::All
                    || matches!(
                        plan,
                        OuterJoinPlans::ByCost | OuterJoinPlans::Weights(2000.0, 0.5, 0.5)
                    );
                for stated in stated_workers {
                    if stated.is_some() && !parallel {
                        continue;
                    }
                    conn.set_parallel_mode(ParallelMode::Off);
                    if let Some((count, probe)) = stated {
                        conn.set_parallel_mode(ParallelMode::On);
                        conn.set_parallel_outer_probe(probe);
                        *conn.morsel_costs.lock() = Some(MachineCosts::stated(
                            std::num::NonZeroUsize::new(count).unwrap(),
                            1.0,
                            1.0,
                        ));
                    }
                    for (keys, sql, want) in &db.queries {
                        BUSHY_PLANS.with(|plans| plans.set(0));
                        LEFT_JOINS_IN_RUNS.with(|runs| runs.set(0));
                        LEFT_JOIN_PROBES.with(|probes| probes.set(0));
                        APPLIED.with(|applied| applied.set(0));
                        let links = conn.morsel_join_links.load(Ordering::Relaxed);
                        let began = std::time::Instant::now();
                        let (got, first) = outer_join_outcome(&conn, sql, *keys);
                        slowest.push((began.elapsed().as_millis(), format!("{plan:?}: {sql}")));
                        let bushy = BUSHY_PLANS.with(Cell::get) + APPLIED.with(Cell::get);
                        let hooked = conn.morsel_join_links.load(Ordering::Relaxed) > links;
                        ran.runs += 1;
                        ran.bushy += usize::from(bushy > 0);
                        ran.left_joins_in_runs +=
                            usize::from(LEFT_JOINS_IN_RUNS.with(Cell::get) > 0);
                        ran.left_join_probes += usize::from(LEFT_JOIN_PROBES.with(Cell::get) > 0);
                        ran.bushy_hooked += usize::from(bushy > 0 && hooked);
                        if let (Some((count, _)), true) = (stated, hooked) {
                            *ran.hooked.entry(count).or_default() += 1;
                        }
                        if got != *want {
                            wrong.push(format!(
                                "{name} analyzed={analyzed} {plan:?} workers={stated:?}: got {got}, \
                                 SQLite {want}: {sql}: first rows {first:?}: {:?}",
                                conn.prepare(format!("EXPLAIN QUERY PLAN {sql}"))
                                    .and_then(|mut stmt| stmt.run_collect_rows())
                                    .map(|rows| rows
                                        .iter()
                                        .filter_map(|row| row.last().map(ToString::to_string))
                                        .collect::<Vec<_>>())
                            ));
                        }
                    }
                }
                conn.set_parallel_mode(ParallelMode::Off);
                conn.set_parallel_outer_probe(padded);
                conn.pin_cost_weights(None);
                conn.set_bushy_left_join_probes(BushyLeftJoinProbes::Off);
                PIN.with(|pin| pin.set(false));
                SPLIT.with(|first| first.set(None));
            }
            slowest.sort();
            for (millis, what) in slowest.iter().rev().take(3) {
                eprintln!("slowest: {millis} ms, {what}");
            }
            eprintln!("{name} analyzed={analyzed}: {ran:?}, {} wrong", wrong.len());
            for line in &wrong {
                eprintln!("WRONG {line}");
            }
            assert!(wrong.is_empty(), "{} of {} wrong", wrong.len(), ran.runs);
            // Non-vacuity: bushy plans were run, and workers built the hash tables of some joins.
            assert!(ran.bushy > 0 || !must_be_bushy, "{ran:?}");
            assert!(!ran.hooked.is_empty() || !must_hook, "{ran:?}");
        }

        #[test]
        fn t_pl_8_13_outer_joins_answer_as_sqlite_small_analyzed() {
            outer_joins_answer_as_sqlite(
                "small",
                true,
                &OUTER_JOIN_PLANS,
                OuterJoinWorkers::WherePlansDiffer,
                true,
                true,
            );
        }

        #[test]
        fn t_pl_8_13_outer_joins_answer_as_sqlite_small() {
            outer_joins_answer_as_sqlite(
                "small",
                false,
                &OUTER_JOIN_PLANS,
                OuterJoinWorkers::WherePlansDiffer,
                true,
                true,
            );
        }

        #[test]
        fn t_pl_8_13_outer_joins_answer_as_sqlite_small_any_analyzed() {
            outer_joins_answer_as_sqlite(
                "small_any",
                true,
                &OUTER_JOIN_PLANS,
                OuterJoinWorkers::WherePlansDiffer,
                true,
                true,
            );
        }

        #[test]
        fn t_pl_8_13_outer_joins_answer_as_sqlite_small_any() {
            outer_joins_answer_as_sqlite(
                "small_any",
                false,
                &OUTER_JOIN_PLANS,
                OuterJoinWorkers::WherePlansDiffer,
                true,
                true,
            );
        }

        /// The middle and fact shards: each test one plan setting at all five worker settings, so
        /// each ends and the tests of a shard together are every run of C6's sweep. The fact
        /// shard's hand-built trees run with statistics alone: without them one run takes over a
        /// minute in an optimized build.
        macro_rules! outer_join_shard {
            ($reason:literal; $($test:ident: $db:literal, $analyzed:literal, $plan:literal, $bushy:literal, $hooked:literal;)*) => {
                $(
                    #[test]
                    #[ignore = $reason]
                    fn $test() {
                        outer_joins_answer_as_sqlite(
                            $db,
                            $analyzed,
                            &OUTER_JOIN_PLANS[$plan..=$plan],
                            OuterJoinWorkers::All,
                            $bushy,
                            $hooked,
                        );
                    }
                )*
            };
        }

        outer_join_shard! {
            "minutes each in a debug build: 7 to 26 s at CARGO_PROFILE_DEV_OPT_LEVEL=2, --ignored";
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_analyzed_by_cost: "middle", true, 0, false, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_analyzed_seeks_cheap: "middle", true, 1, true, true;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_analyzed_hash_joins_cheap: "middle", true, 2, true, true;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_analyzed_hash_builds_dear: "middle", true, 3, true, true;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_analyzed_hand_built_1: "middle", true, 4, true, true;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_analyzed_hand_built_2: "middle", true, 5, false, true;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_by_cost: "middle", false, 0, false, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_seeks_cheap: "middle", false, 1, false, true;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_hash_joins_cheap: "middle", false, 2, false, true;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_hash_builds_dear: "middle", false, 3, false, true;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_hand_built_1: "middle", false, 4, true, true;
            t_pl_8_13_outer_joins_answer_as_sqlite_middle_hand_built_2: "middle", false, 5, false, true;
        }

        outer_join_shard! {
            "1.5 to 9 minutes each at CARGO_PROFILE_DEV_OPT_LEVEL=2, --ignored; longer in a debug build";
            t_pl_8_13_outer_joins_answer_as_sqlite_facts_analyzed_by_cost: "facts", true, 0, false, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_facts_analyzed_seeks_cheap: "facts", true, 1, true, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_facts_analyzed_hash_joins_cheap: "facts", true, 2, true, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_facts_analyzed_hash_builds_dear: "facts", true, 3, true, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_facts_analyzed_hand_built_1: "facts", true, 4, false, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_facts_analyzed_hand_built_2: "facts", true, 5, false, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_facts_by_cost: "facts", false, 0, false, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_facts_seeks_cheap: "facts", false, 1, false, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_facts_hash_joins_cheap: "facts", false, 2, false, false;
            t_pl_8_13_outer_joins_answer_as_sqlite_facts_hash_builds_dear: "facts", false, 3, false, false;
        }

        /// The bushy tests' queries over `facts` (lanes pl8-14 to pl8-20): the fact queries, with
        /// LEFT JOINs after the core and inside it, with semi and anti joins, and (lane pl8-20) a
        /// LEFT JOIN of the second fact on the first fact and the outer dimension, followed by an
        /// inner join, the shape a LEFT JOIN probe can take: `f1`'s rows whose `k` no row of `f2`
        /// under `d2.id = 7` has (all of those have `k = 0`) come out NULL-extended.
        fn bushy_queries() -> Vec<String> {
            let mut queries: Vec<String> = FACT_QUERIES.iter().map(|sql| sql.to_string()).collect();
            let select = "SELECT count(*), sum(f1.id), sum(f2.id), count(s.id), sum(s.cat)";
            for left in [
                "LEFT JOIN d2 s ON s.id = f2.id % 60",
                "LEFT JOIN d2 s ON s.id = f1.id % 60",
                "LEFT JOIN d1 t ON t.id = f1.id % 70 LEFT JOIN d2 s ON s.id = t.id + 5",
            ] {
                queries.push(format!(
                    "{select} FROM d1, f1, f2, d2 {left} WHERE f1.d1 = d1.id AND d1.cat = 3 \
                     AND f2.k = f1.k AND f2.d2 = d2.id AND d2.id = 7"
                ));
            }
            for (on_extra, above) in [
                ("", ""),
                (" AND s.cat <> 11 AND s.cat <> 17", ""),
                ("", " AND s.id IS NULL"),
                ("", " AND (s.id IS NULL OR s.cat + f2.k = 11)"),
            ] {
                queries.push(format!(
                    "{select} FROM d1 LEFT JOIN d2 s ON s.id = d1.id * 12{on_extra} \
                     JOIN f1 ON f1.d1 = d1.id JOIN f2 ON f2.k = f1.k JOIN d2 ON f2.d2 = d2.id \
                     WHERE d1.cat < 3 AND d2.id = 7{above}"
                ));
                queries.push(format!(
                    "{select} FROM d2 LEFT JOIN d1 s ON s.id = d2.id * 6{on_extra} \
                     JOIN f2 ON f2.d2 = d2.id JOIN f1 ON f2.k = f1.k JOIN d1 ON f1.d1 = d1.id \
                     WHERE d2.cat < 3 AND d1.id = 3{above}"
                ));
            }
            let core = "SELECT count(*), sum(f1.id), sum(f2.id) FROM d1, f1, f2, d2 \
                        WHERE f1.d1 = d1.id AND d1.cat = 3 AND f2.k = f1.k AND f2.d2 = d2.id \
                        AND d2.id = 7";
            for tail in [
                "EXISTS (SELECT 1 FROM d2 s WHERE s.id = f2.id % 60)",
                "NOT EXISTS (SELECT 1 FROM d2 s WHERE s.id = f1.id % 60)",
            ] {
                queries.push(format!("{core} AND {tail}"));
            }
            queries.push(
                "SELECT count(*), sum(f1.id), count(f2.id), sum(f2.id) FROM d2 \
                 JOIN d1 ON d1.cat = 3 JOIN f1 ON f1.d1 = d1.id \
                 LEFT JOIN f2 ON f2.k = f1.k AND f2.d2 = d2.id JOIN d1 t ON t.id = d1.id \
                 WHERE d2.id = 7"
                    .to_string(),
            );
            queries
        }

        /// The plan and its estimated cost (`LAST_JOIN_COST`) the search gives `sql` now.
        fn plan_and_cost(conn: &Arc<crate::Connection>, sql: &str) -> (Vec<String>, f64) {
            LAST_JOIN_COST.with(|cost| cost.set(0.0));
            drop(conn.prepare(sql).unwrap());
            let cost = LAST_JOIN_COST.with(Cell::get);
            (rows(conn, &format!("EXPLAIN QUERY PLAN {sql}")), cost)
        }

        /// PL.8 (T-PL.8.14, lane pl8-20): the A/B of LEFT JOIN probes at the plan. Each bushy
        /// test query is planned with the switch off (the control, the default) and on. Expect:
        /// with it on, every answer the plan of nested loops gives, NULL rows counted, whichever
        /// plan the search picks; the default off; and the report: how many queries change plan
        /// under the switch, how many of those probe with a LEFT JOIN (`LEFT_JOIN_PROBES`), and
        /// each one's estimated cost off and on. A plan the switch changes costs no more by the
        /// planner's estimate than the control's, as the search takes the cheapest it may plan.
        #[test]
        fn t_pl_8_14_ab_left_join_probes_change_bushy_plans_only_where_cheaper() {
            let (_db, conn) = facts();
            assert_eq!(conn.bushy_left_join_probes(), BushyLeftJoinProbes::ByCost);
            let queries = bushy_queries();
            let (mut changed, mut probing) = (0, 0);
            for sql in &queries {
                conn.set_join_methods(JoinMethods::NestedLoopsOnly);
                let nested_loops = rows(&conn, sql);
                conn.set_join_methods(JoinMethods::ByCost);
                conn.set_bushy_left_join_probes(BushyLeftJoinProbes::Off);
                let (off_plan, off_cost) = plan_and_cost(&conn, sql);
                conn.set_bushy_left_join_probes(BushyLeftJoinProbes::ByCost);
                LEFT_JOIN_PROBES.with(|probes| probes.set(0));
                let (on_plan, on_cost) = plan_and_cost(&conn, sql);
                let probes = LEFT_JOIN_PROBES.with(Cell::get);
                let searched = rows(&conn, sql);
                conn.set_bushy_left_join_probes(BushyLeftJoinProbes::Off);
                assert!(!nested_loops.is_empty(), "{sql}");
                assert_eq!(searched, nested_loops, "{sql}: {on_plan:?}");
                if on_plan != off_plan {
                    changed += 1;
                    if probes > 0 {
                        probing += 1;
                    }
                    println!(
                        "changed: cost {off_cost} -> {on_cost} ({:+.3}%), LEFT JOIN probes \
                         {probes}: {sql}\n  off: {off_plan:?}\n  on: {on_plan:?}",
                        (on_cost - off_cost) / off_cost * 100.0
                    );
                    assert!(on_cost <= off_cost, "{sql}: {off_cost} -> {on_cost}");
                }
            }
            println!(
                "LEFT JOIN probes: {changed} of {} bushy test queries change plan, {probing} \
                 of them probing with a LEFT JOIN",
                queries.len()
            );
        }

        /// PL.8 (T-PL.8.2, lane pl8-15): the fact queries with an EXISTS and a NOT EXISTS on a
        /// dimension, each correlated with the probe's table (`f2`) or a table of the run (`f1`):
        /// semi and anti joins, which CD-C keeps after every table before them and the emitter runs
        /// as the last loops. Expect: the core of inner joins still planned bushy (`BUSHY_PLANS`),
        /// the semi and anti joins after it, and every answer the plan of nested loops gives.
        #[test]
        fn t_pl_8_2_semi_and_anti_joins_follow_a_bushy_plan() {
            let (_db, conn) = facts();
            let core = "SELECT count(*), sum(f1.id), sum(f2.id) FROM d1, f1, f2, d2 \
                        WHERE f1.d1 = d1.id AND d1.cat = 3 AND f2.k = f1.k AND f2.d2 = d2.id \
                        AND d2.id = 7";
            for tail in [
                "EXISTS (SELECT 1 FROM d2 s WHERE s.id = f2.id % 60)",
                "NOT EXISTS (SELECT 1 FROM d2 s WHERE s.id = f2.id % 60)",
                "EXISTS (SELECT 1 FROM d2 s WHERE s.id = f1.id % 60)",
                "NOT EXISTS (SELECT 1 FROM d2 s WHERE s.id = f1.id % 60)",
            ] {
                let sql = format!("{core} AND {tail}");
                conn.set_join_methods(JoinMethods::NestedLoopsOnly);
                let nested_loops = rows(&conn, &sql);
                conn.set_join_methods(JoinMethods::ByCost);
                BUSHY_PLANS.with(|plans| plans.set(0));
                let searched = rows(&conn, &sql);
                let made_bushy = BUSHY_PLANS.with(Cell::get);
                let plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
                // Non-vacuity: the EXISTS was planned as a semi or anti join, not a subquery.
                let json = rows(&conn, &format!("EXPLAIN QUERY PLAN FORMAT=JSON {sql}")).join("");
                assert!(
                    json.contains("\"semi\"") || json.contains("\"anti\""),
                    "no semi or anti join: {sql}: {json}"
                );
                assert!(made_bushy > 0, "not planned bushy: {sql}: {plan:?}");
                assert_eq!(searched, nested_loops, "{sql}: {plan:?}");
            }
        }

        /// PL.8 (T-PL.8.2, lane pl8-15): pins the corners of the weights' range the bushy plan's
        /// lead is argued over (`t_pl_8_2_the_search_picks_the_bushy_plan_where_it_is_cheapest`):
        /// a hash probe of 10 and of 400 rows' visits, the least and most the probe's learned
        /// weight was seen at (a quiet host's; adacachy's under load, kiln run r1178), each with
        /// the seek and the hash build a quarter of and four times this machine's learned ones, the
        /// span r1271 swept. Each plan's cost is linear in the weights, so a plan cheapest at every
        /// corner is cheapest inside. Expect: the search plans every query bushy at every corner.
        #[cfg(feature = "simulator")]
        #[test]
        fn t_pl_8_2_the_bushy_plan_is_cheapest_at_every_corner_of_the_weights() {
            let (db, conn) = facts();
            let learned = db.learned_costs.weights().unwrap();
            conn.set_join_methods(JoinMethods::ByCost);
            let mut corners = 0;
            for probe in [10.0, 400.0] {
                for seek in [learned.seek / 4.0, learned.seek * 4.0] {
                    for build in [learned.hash_build / 4.0, learned.hash_build * 4.0] {
                        conn.pin_cost_weights(Some(
                            crate::translate::optimizer::learned_costs::LearnedWeights {
                                seek,
                                hash_build: build,
                                hash_probe: probe,
                                ..learned
                            },
                        ));
                        for sql in FACT_QUERIES {
                            BUSHY_PLANS.with(|plans| plans.set(0));
                            drop(conn.prepare(sql).unwrap());
                            let made_bushy = BUSHY_PLANS.with(Cell::get);
                            let plan = rows(&conn, &format!("EXPLAIN QUERY PLAN {sql}"));
                            assert!(
                                made_bushy > 0,
                                "seek {seek}, build {build}, probe {probe}: {sql}: {plan:?}"
                            );
                        }
                        corners += 1;
                    }
                }
            }
            conn.pin_cost_weights(None);
            assert_eq!(corners, 8);
        }
    }
}

/// Writes `plan` into the tables; its join order, and the ORDER BY its loops give, whose sort it
/// took out of `order_by`.
fn apply_table_access_plan(
    resolver: &Resolver,
    table_references: &mut TableReferences,
    where_clause: &mut [WhereTerm],
    order_by: &mut OrderTerms,
    group_by: &mut Option<GroupBy>,
    plan: TableAccessPlan,
) -> Result<(Vec<JoinOrderMember>, OrderTerms)> {
    let mut loop_order = Vec::new();
    let TableAccessPlan {
        access_methods: mut access_methods_arena,
        constraints: constraints_per_table,
        join: best_plan,
        unmatched_right_rows_plans,
        subquery_calls: _,
        order_target: maybe_order_target,
        sort_eliminated,
        initial_input_rows,
        params: _,
        base_rows: _,
        filtered_rows: _,
    } = plan;

    if sort_eliminated {
        let order_target = maybe_order_target
            .as_ref()
            .expect("a sort can only be removed when the query has an order target");
        match &order_target.purpose {
            OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Group) => {
                if let Some(group) = group_by.as_mut() {
                    group.sort_elided = true;
                }
            }
            OrderTargetPurpose::EliminatesSort(EliminatesSortBy::Order) => {
                loop_order = std::mem::take(order_by);
            }
            OrderTargetPurpose::EliminatesSort(EliminatesSortBy::GroupByAndOrder) => {
                if let Some(group) = group_by.as_mut() {
                    group.sort_elided = true;
                }
                order_by.clear();
            }
            OrderTargetPurpose::Extremum => {}
        }
    }

    #[cfg(test)]
    let best_plan = bushy_test_hook::split_build_side(
        best_plan,
        &mut access_methods_arena,
        table_references,
        where_clause,
        sort_eliminated,
    );
    // PL.8: a bushy plan's inner joins are hash joins whose build side is the run's tables.
    let build_groups = bushy_build_groups(
        &best_plan,
        &access_methods_arena,
        table_references,
        where_clause,
        sort_eliminated,
    )?;
    #[cfg(test)]
    if !build_groups.is_empty() {
        bushy_search_tests::BUSHY_PLANS.with(|plans| plans.set(plans.get() + 1));
    }
    #[cfg(test)]
    bushy_search_tests::LAST_JOIN_COST.with(|cost| cost.set(best_plan.cost.0));
    let (best_access_methods, best_table_numbers) = (
        best_plan.best_access_methods().collect::<Vec<_>>(),
        best_plan.table_numbers().collect::<Vec<_>>(),
    );

    for table in table_references.joined_tables_mut() {
        table.plan_estimate = None;
    }
    let mut input_rows = initial_input_rows;
    let mut total_cost = 0.0;
    for (position, (&table_idx, &access_method_idx)) in best_table_numbers
        .iter()
        .zip(&best_access_methods)
        .enumerate()
    {
        let access_method = &access_methods_arena[access_method_idx];
        total_cost += access_method.cost.0;
        let output_rows = best_plan.prefix_cardinalities[position];
        table_references.joined_tables_mut()[table_idx].plan_estimate = Some(TablePlanEstimate {
            input_rows,
            rows_per_input: if input_rows == 0.0 {
                0.0
            } else {
                output_rows / input_rows
            },
            output_rows,
            access_cost: access_method.cost.0,
            total_cost,
            position,
            star_filter: access_method.star_filter,
        });
        input_rows = output_rows;
    }

    // Collect hash join build/probe table indices. Build tables are excluded from the main
    // join order because they are consumed during hash build. A table may appear as both
    // probe and build (probe->build chaining) only when the build input is materialized.
    let (hash_join_build_tables, hash_join_probe_tables): (TableMask, TableMask) =
        best_access_methods
            .iter()
            .filter_map(|&am_idx| {
                let arena = &access_methods_arena;
                arena.get(am_idx).and_then(|am| {
                    if let AccessMethodParams::HashJoin {
                        build_table_idx,
                        probe_table_idx,
                        ..
                    } = &am.params
                    {
                        Some((*build_table_idx, *probe_table_idx))
                    } else {
                        None
                    }
                })
            })
            .try_unzip()?;
    #[cfg(debug_assertions)]
    {
        let mut probe_tables: TableMask = TableMask::default();
        let mut build_tables: HashMap<usize, bool> = HashMap::default();
        let mut pos_by_table: Vec<Option<usize>> =
            vec![None; table_references.joined_tables().len()];
        for (pos, table_idx) in best_table_numbers.iter().enumerate() {
            pos_by_table[*table_idx] = Some(pos);
        }

        for &am_idx in best_access_methods.iter() {
            let arena = &access_methods_arena;
            let Some(am) = arena.get(am_idx) else {
                continue;
            };
            if let AccessMethodParams::HashJoin {
                build_table_idx,
                probe_table_idx,
                materialize_build_input,
                ..
            } = &am.params
            {
                if let (Some(build_pos), Some(probe_pos)) = (
                    pos_by_table[*build_table_idx],
                    pos_by_table[*probe_table_idx],
                ) {
                    turso_assert!(
                        probe_pos == build_pos + 1,
                        "hash join build/probe tables are not adjacent in join order"
                    );
                }
                probe_tables.set(*probe_table_idx)?;
                build_tables.insert(*build_table_idx, *materialize_build_input);
            }
        }

        for (build_table_idx, materialize_build_input) in build_tables {
            if probe_tables.get(build_table_idx) {
                turso_assert!(
                    materialize_build_input,
                    "probe->build chaining requires materialized build input"
                );
            }
        }
    }
    let hash_join_build_only_tables: TableMask = hash_join_build_tables
        .iter()
        .filter(|table_idx| !hash_join_probe_tables.get(*table_idx))
        .try_collect()?;

    let best_join_order: Vec<JoinOrderMember> = best_table_numbers
        .iter()
        .filter(|table_number| {
            !hash_join_build_tables.get(**table_number)
                || hash_join_probe_tables.get(**table_number)
        })
        .map(|&table_number| JoinOrderMember {
            table_id: table_references.joined_tables_mut()[table_number].internal_id,
            original_idx: table_number,
            is_outer: table_references.joined_tables_mut()[table_number]
                .join_info
                .as_ref()
                .is_some_and(|join_info| join_info.is_outer()),
        })
        .collect();

    // Mutate the Operations in `joined_tables` to use the selected access methods.
    // We iterate over ALL tables (including hash join build tables) to set their operations,
    // even though build tables are not in best_join_order.
    for (i, &table_idx) in best_table_numbers.iter().enumerate() {
        // Skip tables that already have an IndexMethodQuery operation set.
        // This happens when the first table was optimized with a custom index (e.g., FTS)
        // and we're continuing to optimize remaining tables in a multi-table query.
        if matches!(
            table_references.joined_tables()[table_idx].op,
            Operation::IndexMethodQuery(_)
        ) {
            continue;
        }
        let access_method = &mut access_methods_arena[best_access_methods[i]];
        match &mut access_method.params {
            AccessMethodParams::BTreeTable {
                iter_dir,
                index,
                build_index,
                constraint_refs,
            } => {
                if *build_index {
                    turso_assert!(index.is_none(), "a new temporary index must not exist yet");
                    let prior_tables: TableMask =
                        best_table_numbers.iter().take(i).copied().try_collect()?;
                    *constraint_refs = constraints::usable_constraints_for_lhs_mask(
                        &constraints_per_table[table_idx].constraints,
                        &constraints_per_table[table_idx].temporary_index_terms,
                        &prior_tables,
                        table_idx,
                    )
                    .into_vec();
                    turso_assert!(
                        !constraint_refs.is_empty(),
                        "a temporary index must have a search key"
                    );
                    *index = Some(Arc::new(ephemeral_index_build(
                        &table_references.joined_tables()[table_idx],
                        &constraints_per_table[table_idx].constraints,
                        constraint_refs,
                        where_clause,
                        resolver,
                    )?));
                    *build_index = false;
                }
                maybe_remove_index_candidate(
                    index,
                    &table_references.joined_tables()[table_idx],
                    maybe_order_target.as_ref(),
                    sort_eliminated,
                );
                if constraint_refs.is_empty() {
                    if let Some(index) = partial_index(index.as_ref()) {
                        let is_outer_join = table_references.joined_tables()[table_idx]
                            .join_info
                            .as_ref()
                            .is_some_and(|join_info| join_info.is_outer());
                        mark_partial_index_predicate_terms_consumed(
                            index,
                            &table_references.joined_tables()[table_idx],
                            where_clause,
                            is_outer_join,
                        )?;
                    }
                    table_references.joined_tables_mut()[table_idx].op =
                        Operation::Scan(Scan::BTreeTable {
                            iter_dir: *iter_dir,
                            index: index.clone(),
                        });
                    continue;
                } else {
                    let is_outer_join = table_references.joined_tables()[table_idx]
                        .join_info
                        .as_ref()
                        .is_some_and(|join_info| join_info.is_outer());
                    let defer_cross_table_constraints = hash_join_build_only_tables.get(table_idx);
                    if let Some(index) = partial_index(index.as_ref()) {
                        mark_partial_index_predicate_terms_consumed(
                            index,
                            &table_references.joined_tables()[table_idx],
                            where_clause,
                            is_outer_join,
                        )?;
                    }
                    mark_seek_constraints_consumed(
                        &constraints_per_table[table_idx].constraints,
                        constraint_refs,
                        where_clause,
                        is_outer_join,
                        defer_cross_table_constraints,
                    );
                    table_references.joined_tables_mut()[table_idx].op = btree_search_operation(
                        &constraints_per_table[table_idx].constraints,
                        constraint_refs,
                        *iter_dir,
                        index.clone(),
                        where_clause,
                        table_references,
                        resolver,
                    )?;
                }
            }
            AccessMethodParams::ColumnarScan {
                iter_dir,
                constraint_refs,
                skipped_granules,
                total_granules,
            } => {
                tracing::debug!(
                    target: "amphora::column_path",
                    skipped_granules = *skipped_granules,
                    total_granules = *total_granules,
                    "lowered ColumnarScan access method"
                );
                if constraint_refs.is_empty() {
                    table_references.joined_tables_mut()[table_idx].op =
                        Operation::Scan(Scan::BTreeTable {
                            iter_dir: *iter_dir,
                            index: None,
                        });
                    continue;
                }
                let is_outer_join = table_references.joined_tables()[table_idx]
                    .join_info
                    .as_ref()
                    .is_some_and(|join_info| join_info.is_outer());
                let defer_cross_table_constraints = hash_join_build_only_tables.get(table_idx);
                mark_seek_constraints_consumed(
                    &constraints_per_table[table_idx].constraints,
                    constraint_refs,
                    where_clause,
                    is_outer_join,
                    defer_cross_table_constraints,
                );
                table_references.joined_tables_mut()[table_idx].op = btree_search_operation(
                    &constraints_per_table[table_idx].constraints,
                    constraint_refs,
                    *iter_dir,
                    None,
                    where_clause,
                    table_references,
                    resolver,
                )?;
            }
            AccessMethodParams::VirtualTable {
                idx_num,
                idx_str,
                constraints,
                constraint_usages,
            } => {
                let table_id = table_references.joined_tables()[table_idx].internal_id;
                table_references.joined_tables_mut()[table_idx].op = build_vtab_scan_op(
                    where_clause,
                    &constraints_per_table[table_idx],
                    idx_num,
                    idx_str,
                    constraints,
                    constraint_usages,
                    Some(table_references),
                    table_references.outer_join_may_null_extend(table_id),
                )?;
            }
            AccessMethodParams::Subquery { iter_dir } => {
                table_references.joined_tables_mut()[table_idx].op =
                    Operation::Scan(Scan::Subquery {
                        iter_dir: *iter_dir,
                    });
            }
            AccessMethodParams::RecursiveCteInput => {
                table_references.joined_tables_mut()[table_idx].op =
                    Operation::Scan(Scan::RecursiveCteInput);
            }
            AccessMethodParams::MaterializedSubquery {
                index,
                constraint_refs,
                iter_dir,
            } => {
                let table_constraints = constraints_per_table
                    .iter()
                    .find(|c| c.table_id == table_references.joined_tables()[table_idx].internal_id)
                    .expect("should have constraints for this table");

                mark_seek_constraints_consumed(
                    &table_constraints.constraints,
                    constraint_refs,
                    where_clause,
                    false,
                    false,
                );

                // Build seek definition from the constraints
                let seek_def = build_seek_def_from_constraints(
                    &table_constraints.constraints,
                    constraint_refs,
                    *iter_dir,
                    where_clause,
                    Some(table_references),
                    Some(resolver),
                )?;

                table_references.joined_tables_mut()[table_idx].op =
                    Operation::Search(Search::Seek {
                        index: Some(index.clone()),
                        seek_def,
                    });
            }
            AccessMethodParams::HashJoin {
                build_table_idx,
                probe_table_idx,
                join_keys,
                mem_budget,
                materialize_build_input,
                use_bloom_filter,
                bloom_fp_per_key,
                join_type,
                method,
            } => {
                // Mark WHERE clause terms as consumed since we're using hash join
                for join_key in join_keys.iter() {
                    where_clause[join_key.where_clause_idx].consumed = true;
                }
                // Set up hash join operation on the probe table
                table_references.joined_tables_mut()[table_idx].op =
                    Operation::HashJoin(HashJoinOp {
                        build_table_idx: *build_table_idx,
                        probe_table_idx: *probe_table_idx,
                        join_keys: join_keys.clone(),
                        mem_budget: *mem_budget,
                        materialize_build_input: *materialize_build_input,
                        use_bloom_filter: *use_bloom_filter,
                        bloom_fp_per_key: *bloom_fp_per_key,
                        join_type: *join_type,
                        method: *method,
                        build_group: build_groups
                            .iter()
                            .find(|(probe_position, _)| *probe_position == i)
                            .map(|(_, group)| group.clone())
                            .unwrap_or_default(),
                        diamond_plan: None,
                    });
            }
            AccessMethodParams::IndexMethod {
                query,
                where_covered,
            } => {
                // Mark WHERE clause term as consumed if the index method covered it
                if let Some(idx) = where_covered {
                    where_clause[*idx].consumed = true;
                }
                // Set up the index method query operation
                table_references.joined_tables_mut()[table_idx].op =
                    Operation::IndexMethodQuery(query.clone());
            }
            AccessMethodParams::MultiIndexScan {
                branches,
                where_term_idx,
                set_op,
            } => {
                // Mark the primary WHERE clause term as consumed
                where_clause[*where_term_idx].consumed = true;
                // For intersection, also mark additional consumed terms
                if let SetOperation::Intersection {
                    additional_consumed_terms,
                } = set_op
                {
                    for term_idx in additional_consumed_terms.iter() {
                        where_clause[term_idx].consumed = true;
                    }
                }

                table_references.joined_tables_mut()[table_idx].op =
                    build_multi_index_scan_operation(
                        std::mem::take(branches),
                        *where_term_idx,
                        set_op.clone(),
                        where_clause,
                        table_references,
                        resolver,
                    )?;
            }
            AccessMethodParams::InSeek {
                index,
                affinity,
                where_term_idx,
            } => {
                let source = in_seek_source(&where_clause[*where_term_idx].expr, *affinity)?;
                let is_outer_join = table_references.joined_tables()[table_idx]
                    .join_info
                    .as_ref()
                    .is_some_and(|join_info| join_info.is_outer());
                if let Some(index) = partial_index(index.as_ref()) {
                    mark_partial_index_predicate_terms_consumed(
                        index,
                        &table_references.joined_tables()[table_idx],
                        where_clause,
                        is_outer_join,
                    )?;
                }
                where_clause[*where_term_idx].consumed = true;
                table_references.joined_tables_mut()[table_idx].op =
                    Operation::Search(Search::InSeek {
                        index: index.clone(),
                        source,
                    });
            }
        }
    }

    for (table, plan) in table_references
        .joined_tables_mut()
        .iter_mut()
        .zip(unmatched_right_rows_plans)
    {
        table.unmatched_right_rows_plan = plan;
    }

    let mut probe_pos_by_table: Vec<Option<usize>> =
        vec![None; table_references.joined_tables().len()];
    let mut hash_build_by_probe: Vec<Option<usize>> =
        vec![None; table_references.joined_tables().len()];
    for (pos, member) in best_join_order.iter().enumerate() {
        let table = &table_references.joined_tables()[member.original_idx];
        if let Operation::HashJoin(hash_join_op) = &table.op {
            probe_pos_by_table[member.original_idx] = Some(pos);
            hash_build_by_probe[member.original_idx] = Some(hash_join_op.build_table_idx);
        }
    }
    let selected_build_searches: Vec<bool> = table_references
        .joined_tables()
        .iter()
        .map(|table| matches!(table.op, Operation::Search(_)))
        .collect();

    // If hash-join build constraints are still evaluated later (not consumed),
    // avoid materializing the build input to reduce redundant scans.
    for table in table_references.joined_tables_mut().iter_mut() {
        let Operation::HashJoin(hash_join_op) = &mut table.op else {
            continue;
        };
        if !hash_join_op.materialize_build_input {
            continue;
        }
        let Some(probe_pos) = best_join_order
            .iter()
            .position(|member| member.original_idx == hash_join_op.probe_table_idx)
        else {
            continue;
        };
        let build_table_was_prior_probe = probe_pos_by_table
            .get(hash_join_op.build_table_idx)
            .copied()
            .flatten()
            .is_some_and(|pos| pos < probe_pos);
        if build_table_was_prior_probe {
            continue;
        }
        let mut prior_mask: TableMask = best_join_order[..probe_pos]
            .iter()
            .map(|member| member.original_idx)
            .try_collect()?;
        // A hash build table is read through its probe table. Include it when
        // checking which earlier tables can filter this build input.
        for member in &best_join_order[..probe_pos] {
            if let Some(build_table_idx) = hash_build_by_probe[member.original_idx] {
                prior_mask.set(build_table_idx)?;
            }
        }
        let join_key_indices: BitSet = hash_join_op
            .join_keys
            .iter()
            .map(|key| key.where_clause_idx)
            .try_collect()?;
        let build_constraints = &constraints_per_table[hash_join_op.build_table_idx];
        let mut has_prior_constraints = false;
        for constraint in build_constraints.constraints.iter() {
            if !constraint.lhs_mask.intersects(&prior_mask) {
                continue;
            }
            if join_key_indices.get(constraint.where_clause_pos.0) {
                continue;
            }
            has_prior_constraints = true;
            break;
        }
        if !has_prior_constraints && !selected_build_searches[hash_join_op.build_table_idx] {
            hash_join_op.materialize_build_input = false;
        }
    }

    Ok((best_join_order, loop_order))
}

/// Build a multi-index operation for the main loop or an unmatched-right read.
fn build_multi_index_scan_operation(
    branches: Vec<MultiIndexBranchParams>,
    where_term_idx: usize,
    set_op: SetOperation,
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Result<Operation> {
    let mut planned_branches = Vec::with_capacity(branches.len());
    for branch in branches {
        let access = match branch.access {
            MultiIndexBranchAccessParams::Seek {
                constraints,
                constraint_refs,
            } => MultiIndexBranchAccess::Seek {
                seek_def: build_seek_def_from_constraints(
                    &constraints,
                    &constraint_refs,
                    // Multi-index branches always read in the forward direction.
                    IterationDirection::Forwards,
                    where_clause,
                    Some(table_references),
                    Some(resolver),
                )?,
            },
            MultiIndexBranchAccessParams::InSeek { source } => {
                MultiIndexBranchAccess::InSeek { source }
            }
        };
        planned_branches.push(MultiIndexBranch {
            index: branch.index,
            access,
            estimated_rows: branch.estimated_rows,
            union_residuals: branch.residuals,
        });
    }

    Ok(Operation::MultiIndexScan(MultiIndexScanOp {
        branches: planned_branches,
        where_term_idx,
        set_op,
    }))
}

/// Build a B-tree search for the main loop or an unmatched-right read.
fn btree_search_operation(
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
    iter_dir: IterationDirection,
    index: Option<Arc<Index>>,
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    resolver: &Resolver,
) -> Result<Operation> {
    if let Some(index) = index {
        let mut seek_def = build_seek_def_from_constraints(
            constraints,
            constraint_refs,
            iter_dir,
            where_clause,
            Some(table_references),
            Some(resolver),
        )?;
        // Amphora: a row-value range seeks by as many of its elements as the index matches
        // (`docs/design/planner.md`, decision 14).
        row_value::extend_row_bounds(
            &mut seek_def,
            &index,
            constraints,
            constraint_refs,
            where_clause,
            table_references,
            resolver,
        )?;
        return Ok(Operation::Search(Search::Seek {
            index: Some(index),
            seek_def,
        }));
    }
    turso_assert_eq!(
        constraint_refs.len(),
        1,
        "expected exactly one constraint for rowid seek",
        {"constraint_refs": format!("{constraint_refs:?}")}
    );
    if let Some(eq) = &constraint_refs[0].eq {
        return Ok(Operation::Search(Search::RowidEq {
            cmp_expr: constraints[eq.constraint_pos]
                .get_constraining_expr(where_clause, Some(table_references), Some(resolver))
                .1,
        }));
    }
    Ok(Operation::Search(Search::Seek {
        index: None,
        seek_def: build_seek_def_from_constraints(
            constraints,
            constraint_refs,
            iter_dir,
            where_clause,
            Some(table_references),
            Some(resolver),
        )?,
    }))
}

fn in_seek_source(in_expr: &Expr, affinity: Affinity) -> Result<InSeekSource> {
    match in_expr {
        Expr::InList { rhs, .. } => Ok(InSeekSource::LiteralList {
            values: rhs.iter().map(|e| *e.clone()).collect(),
            affinity,
        }),
        Expr::SubqueryResult {
            subquery_id,
            query_type: SubqueryType::In { cursor_id, .. },
            ..
        } => Ok(InSeekSource::Subquery {
            internal_id: *subquery_id,
            cursor_id: *cursor_id,
        }),
        _ => Err(LimboError::InternalError(
            "InSeek where term is not an InList or SubqueryResult expression".into(),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn build_vtab_scan_op(
    where_clause: &mut [WhereTerm],
    table_constraints: &TableConstraints,
    idx_num: &i32,
    idx_str: &Option<String>,
    vtab_constraints: &[ConstraintInfo],
    constraint_usages: &[ConstraintUsage],
    referenced_tables: Option<&TableReferences>,
    outer_join_may_add_nulls: bool,
) -> Result<Operation> {
    if constraint_usages.len() != vtab_constraints.len() {
        return Err(LimboError::ExtensionError(format!(
            "Constraint usage count mismatch (expected {}, got {})",
            vtab_constraints.len(),
            constraint_usages.len()
        )));
    }

    let mut constraints = vec![None; constraint_usages.len()];
    let mut arg_count = 0;

    for (i, vtab_constraint) in vtab_constraints.iter().enumerate() {
        let usage = constraint_usages[i];
        let argv_index = match usage.argv_index {
            Some(idx) if idx >= 1 && (idx as usize) <= constraint_usages.len() => idx,
            Some(idx) => {
                return Err(LimboError::ExtensionError(format!(
                    "argv_index {} is out of valid range [1..{}]",
                    idx,
                    constraint_usages.len()
                )));
            }
            None => continue,
        };

        let zero_based_argv_index = (argv_index - 1) as usize;
        if constraints[zero_based_argv_index].is_some() {
            return Err(LimboError::ExtensionError(format!(
                "duplicate argv_index {argv_index}"
            )));
        }

        let constraint = &table_constraints.constraints[vtab_constraint.index];
        let where_term = &mut where_clause[constraint.where_clause_pos.0];
        // A source argument defines the virtual table, so it never filters a
        // NULL-extended row. Other omitted terms must test that NULL row.
        if usage.omit
            && (!outer_join_may_add_nulls
                || where_term.origin.is_outer_join()
                || where_term.origin.table_function_table() == Some(table_constraints.table_id))
        {
            where_term.consumed = true;
        }
        let (_, expr, _) = constraint.get_constraining_expr(where_clause, referenced_tables, None);
        constraints[zero_based_argv_index] = Some(expr);
        arg_count += 1;
    }

    // Verify that used indices form a contiguous sequence starting from 1
    let constraints = constraints
        .into_iter()
        .take(arg_count)
        .enumerate()
        .map(|(i, c)| {
            c.ok_or_else(|| {
                LimboError::ExtensionError(format!(
                    "argv_index values must form contiguous sequence starting from 1, missing index {}",
                    i + 1
                ))
            })
        })
        .collect::<Result<Vec<_>>>()?;

    Ok(Operation::Scan(Scan::VirtualTable {
        idx_num: *idx_num,
        idx_str: idx_str.clone(),
        constraints,
    }))
}

/// Mark WHERE clause terms as consumed when they are covered by a seek
/// (index seek, ephemeral auto-index seek, or rowid seek).
///
/// `is_outer_join`: skip consuming non-ON WHERE terms for outer joins, because
/// the cursor may land on a NULL-extended row that the WHERE filter must still
/// reject (e.g. `SELECT * FROM t1 LEFT JOIN t2 ON false WHERE t2.id = 5`).
///
/// `defer_cross_table`: skip cross-table constraints for hash-join build-only
/// tables that lack a main-loop cursor — the probe side will evaluate them.
fn mark_seek_constraints_consumed(
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
    where_clause: &mut [WhereTerm],
    is_outer_join: bool,
    defer_cross_table: bool,
) {
    for cref in constraint_refs.iter() {
        for pos in [
            cref.eq.as_ref().map(|e| e.constraint_pos),
            cref.lower_bound,
            cref.upper_bound,
        ] {
            let Some(pos) = pos else { continue };
            let constraint = &constraints[pos];
            // Amphora: an implied bound leaves its term to filter (decision 3).
            if constraint.implied {
                continue;
            }
            let where_term = &mut where_clause[constraint.where_clause_pos.0];
            if where_term.consumed {
                continue;
            }
            if is_outer_join && !where_term.origin.is_outer_join() {
                continue;
            }
            if defer_cross_table && !constraint.lhs_mask.is_empty() {
                continue;
            }
            where_term.consumed = true;
        }
    }
}

pub(crate) fn mark_partial_index_predicate_terms_consumed(
    index: &Index,
    table_reference: &JoinedTable,
    where_clause: &mut [WhereTerm],
    is_outer_join: bool,
) -> Result<()> {
    let predicate_terms = partial_index_predicate_terms(index, table_reference, where_clause)
        .ok_or_else(|| unproven_partial_index(index))?;
    for term_idx in predicate_terms {
        let where_term = &mut where_clause[term_idx];
        if where_term.consumed {
            continue;
        }
        if is_outer_join
            && where_term.origin.join_origin()
                != Some(JoinOrigin::Outer(table_reference.internal_id))
        {
            continue;
        }
        where_term.consumed = true;
    }
    Ok(())
}

/// The planner chose a partial index whose filter the query doesn't prove: its rows would be
/// missing some of the query's, so the statement is refused rather than answered from it.
pub(crate) fn unproven_partial_index(index: &Index) -> LimboError {
    LimboError::InternalError(format!(
        "the planner chose index {} without proving its WHERE from the query",
        index.name
    ))
}

#[derive(Debug, PartialEq, Clone)]
enum ConstantConditionEliminationResult {
    Continue,
    ImpossibleCondition,
}

/// Remove constant true terms and report when a constant false term means no rows.
///
/// SQLite keeps every false inner ON term when the FROM list has a RIGHT or
/// FULL JOIN. This conservative rule keeps later unmatched-right scans reachable.
fn eliminate_constant_conditions(
    where_clause: &mut [WhereTerm],
    has_right_or_full_join: bool,
) -> Result<ConstantConditionEliminationResult> {
    let mut i = 0;
    while i < where_clause.len() {
        let predicate = &where_clause[i];
        if predicate.expr.is_always_true()? {
            // true predicates can be removed since they don't affect the result
            where_clause[i].consumed = true;
            i += 1;
        } else if predicate.expr.is_always_false()? {
            let join_origin = predicate.origin.join_origin();
            // SQLite does not turn these ON terms into a whole-query pre-test.
            // An outer ON term can make a NULL row. An inner ON term to
            // the left of a RIGHT or FULL JOIN can still leave unmatched right rows.
            if join_origin.is_some_and(JoinOrigin::is_outer)
                || (join_origin.is_some() && has_right_or_full_join)
            {
                i += 1;
                continue;
            }
            where_clause
                .iter_mut()
                .for_each(|term| term.consumed = true);
            return Ok(ConstantConditionEliminationResult::ImpossibleCondition);
        } else {
            i += 1;
        }
    }

    Ok(ConstantConditionEliminationResult::Continue)
}

/// Check if the order target collation matches index column collations.
/// Only remove the index when sort elimination selected this plan.
fn maybe_remove_index_candidate(
    index: &mut Option<Arc<Index>>,
    table_reference: &JoinedTable,
    order_target: Option<&OrderTarget>,
    sort_eliminated: bool,
) {
    if !sort_eliminated {
        return;
    }
    if let Some((idx, order_target)) = index.as_mut().zip(order_target) {
        for col_order in &order_target.columns {
            // Only check columns from this table
            if col_order.table_id != table_reference.internal_id {
                continue;
            }

            // Find matching index column
            let matching_idx_col = match &col_order.target {
                ColumnTarget::Column(col_no) => {
                    idx.columns.iter().find(|ic| ic.pos_in_table == *col_no)
                }
                ColumnTarget::RowId => {
                    continue;
                }
                ColumnTarget::Expr(_expr) => {
                    continue;
                }
            };

            if let Some(idx_col) = matching_idx_col {
                // Index columns without explicit COLLATE use BINARY.
                // Treat them as BINARY for ordering compatibility checks.
                if col_order.collation != idx_col.collation.unwrap_or_default() {
                    *index = None;
                    return;
                }
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AlwaysTrueOrFalse {
    AlwaysTrue,
    AlwaysFalse,
}

/**
  Helper trait for expressions that can be optimized
  Implemented for ast::Expr
*/
pub trait Optimizable {
    // if the expression is a constant expression that, when evaluated as a condition, is always true or false
    // return a [ConstantPredicate].
    fn check_always_true_or_false(&self) -> Result<Option<AlwaysTrueOrFalse>>;
    fn is_always_true(&self) -> Result<bool> {
        Ok(self.check_always_true_or_false()? == Some(AlwaysTrueOrFalse::AlwaysTrue))
    }
    fn is_always_false(&self) -> Result<bool> {
        Ok(self.check_always_true_or_false()? == Some(AlwaysTrueOrFalse::AlwaysFalse))
    }
    fn is_constant(&self, resolver: &Resolver<'_>) -> bool;
    fn is_nonnull(&self, tables: &TableReferences) -> bool;
}

impl Optimizable for ast::Expr {
    /// Returns true if the expressions is (verifiably) non-NULL.
    /// It might still be non-NULL even if we return false; we just
    /// weren't able to prove it.
    /// This function is currently very conservative, and will return false
    /// for any expression where we aren't sure and didn't bother to find out
    /// by writing more complex code.
    fn is_nonnull(&self, tables: &TableReferences) -> bool {
        match self {
            Expr::SubqueryResult { .. } => false,
            Expr::Between {
                lhs, start, end, ..
            } => lhs.is_nonnull(tables) && start.is_nonnull(tables) && end.is_nonnull(tables),
            Expr::Binary(_, ast::Operator::Modulus | ast::Operator::Divide, _) => false, // 1 % 0, 1 / 0
            Expr::Binary(_, ast::Operator::ArrowRight | ast::Operator::ArrowRightShift, _) => false, // JSON path may be absent, yielding NULL
            Expr::Binary(_, ast::Operator::ArrayContains | ast::Operator::ArrayOverlap, _) => false,
            Expr::Binary(expr, _, expr1) => expr.is_nonnull(tables) && expr1.is_nonnull(tables),
            Expr::Case {
                when_then_pairs,
                else_expr,
                ..
            } => {
                // With no ELSE, the CASE yields NULL when no WHEN matches.
                // Otherwise its result is one of the THEN values or the ELSE
                // value, so it is non-null only when all of those are. The base
                // is only compared in the WHEN tests and never becomes the
                // result, so its nullability does not matter.
                when_then_pairs
                    .iter()
                    .all(|(_, then)| then.is_nonnull(tables))
                    && else_expr
                        .as_ref()
                        .is_some_and(|else_expr| else_expr.is_nonnull(tables))
            }
            Expr::Cast { expr, .. } => expr.is_nonnull(tables),
            Expr::Collate(expr, _) => expr.is_nonnull(tables),
            Expr::DoublyQualified(..) => {
                panic!("Do not call is_nonnull before DoublyQualified has been rewritten as Column")
            }
            Expr::Exists(..) => false,
            Expr::FunctionCall { .. } => false,
            Expr::FunctionCallStar { .. } => false,
            // A merged USING column is NULL when all of its source columns are NULL.
            Expr::MergedColumn(_) => false,
            Expr::Id(..) => panic!("Do not call is_nonnull before Id has been rewritten as Column"),
            Expr::Column {
                table,
                column,
                is_rowid_alias,
                ..
            } => {
                // SQLite marks columns from the nullable side of an outer join
                // as nullable, even when the table schema says NOT NULL.
                if tables.outer_join_may_null_extend(*table) {
                    return false;
                }
                if *is_rowid_alias {
                    return true;
                }

                let (_, table_ref) = tables
                    .find_table_by_internal_id(*table)
                    .expect("table not found");
                let columns = table_ref.columns();
                let column = &columns[*column];
                // Only INTEGER PRIMARY KEY (rowid alias) is implicitly NOT NULL.
                // Other PRIMARY KEY types (e.g., TEXT PRIMARY KEY) can contain NULL.
                column.is_rowid_alias() || column.trusted_notnull()
            }
            // A rowid is not NULL for a real table row. An outer join can
            // replace that row with a synthetic row whose rowid is NULL.
            Expr::RowId { table, .. } => !tables.outer_join_may_null_extend(*table),
            Expr::InList { lhs, rhs, .. } => {
                lhs.is_nonnull(tables)
                    && (rhs.is_empty() || rhs.iter().all(|v| v.is_nonnull(tables)))
            }
            Expr::InSelect { .. } => false,
            Expr::InTable { .. } => false,
            Expr::IsNull(..) => true,
            Expr::Like {
                op: ast::LikeOperator::Regexp,
                ..
            } => false,
            Expr::Like {
                lhs, rhs, escape, ..
            } => {
                lhs.is_nonnull(tables)
                    && rhs.is_nonnull(tables)
                    && escape
                        .as_ref()
                        .is_none_or(|escape| escape.is_nonnull(tables))
            }
            Expr::Literal(literal) => match literal {
                ast::Literal::Numeric(_) => true,
                ast::Literal::String(_) => true,
                ast::Literal::Blob(_) => true,
                ast::Literal::Keyword(_) => true,
                ast::Literal::Null => false,
                ast::Literal::True => true,
                ast::Literal::False => true,
                ast::Literal::CurrentDate => true,
                ast::Literal::CurrentTime => true,
                ast::Literal::CurrentTimestamp => true,
            },
            Expr::Name(..) => false,
            Expr::NotNull(..) => true,
            Expr::Parenthesized(exprs) => exprs.iter().all(|expr| expr.is_nonnull(tables)),
            Expr::Qualified(..) => {
                panic!("Do not call is_nonnull before Qualified has been rewritten as Column")
            }
            Expr::FieldAccess { .. } => false, // struct/union field extraction can return NULL
            Expr::Raise(..) => false,
            Expr::Subquery(..) => false,
            Expr::Unary(_, expr) => expr.is_nonnull(tables),
            Expr::Variable(..) => false,
            Expr::Register(..) | Expr::TriggerRegister(..) => false, // Register values can be null
            Expr::Default => false,
            Expr::Array { .. } | Expr::Subscript { .. } => {
                unreachable!("Array and Subscript are desugared into function calls by the parser")
            }
        }
    }
    /// Returns true if the expression is a constant i.e. does not depend on columns and can be evaluated only once during the execution
    fn is_constant(&self, resolver: &Resolver<'_>) -> bool {
        match self {
            Expr::SubqueryResult { .. } => false,
            Expr::Between {
                lhs, start, end, ..
            } => {
                lhs.is_constant(resolver)
                    && start.is_constant(resolver)
                    && end.is_constant(resolver)
            }
            Expr::Binary(expr, _, expr1) => {
                expr.is_constant(resolver) && expr1.is_constant(resolver)
            }
            Expr::Case {
                base,
                when_then_pairs,
                else_expr,
            } => {
                base.as_ref().is_none_or(|base| base.is_constant(resolver))
                    && when_then_pairs.iter().all(|(when, then)| {
                        when.is_constant(resolver) && then.is_constant(resolver)
                    })
                    && else_expr
                        .as_ref()
                        .is_none_or(|else_expr| else_expr.is_constant(resolver))
            }
            Expr::Cast { expr, .. } => expr.is_constant(resolver),
            Expr::Collate(expr, _) => expr.is_constant(resolver),
            // Not constant. Normally rewritten to Expr::Column by the optimizer,
            // but CHECK constraints bypass the rewrite pass and legitimately
            // contain DoublyQualified nodes.
            Expr::DoublyQualified(_, _, _) => false,
            Expr::Exists(_) => false,
            Expr::FunctionCall {
                args,
                name,
                filter_over,
                ..
            } => {
                if filter_over.over_clause.is_some() {
                    return false;
                }
                let Some(func) = resolver
                    .resolve_function(name.as_str(), args.len())
                    .ok()
                    .flatten()
                else {
                    return false;
                };
                func.is_deterministic() && args.iter().all(|arg| arg.is_constant(resolver))
            }
            Expr::FunctionCallStar { .. } => false,
            // A merged USING column reads table columns, so its value changes from row to row.
            Expr::MergedColumn(_) => false,
            Expr::Id(_) => true,
            Expr::Column { .. } => false,
            Expr::RowId { .. } => false,
            Expr::InList { lhs, rhs, .. } => {
                lhs.is_constant(resolver)
                    && (rhs.is_empty() || rhs.iter().all(|v| v.is_constant(resolver)))
            }
            Expr::InSelect { .. } => {
                false // might be constant, too annoying to check subqueries etc. implement later
            }
            Expr::InTable { .. } => false,
            Expr::IsNull(expr) => expr.is_constant(resolver),
            Expr::Like {
                lhs, rhs, escape, ..
            } => {
                lhs.is_constant(resolver)
                    && rhs.is_constant(resolver)
                    && escape
                        .as_ref()
                        .is_none_or(|escape| escape.is_constant(resolver))
            }
            Expr::Literal(_) => true,
            Expr::Name(_) => false,
            Expr::NotNull(expr) => expr.is_constant(resolver),
            Expr::Parenthesized(exprs) => exprs.iter().all(|expr| expr.is_constant(resolver)),
            // Not constant. Normally rewritten to Expr::Column by the optimizer,
            // but CHECK constraints bypass the rewrite pass and legitimately
            // contain Qualified nodes.
            Expr::Qualified(_, _) | Expr::FieldAccess { .. } => false,
            Expr::Raise(_, expr) => expr.as_ref().is_none_or(|expr| expr.is_constant(resolver)),
            Expr::Subquery(_) => false,
            Expr::Unary(_, expr) => expr.is_constant(resolver),
            Expr::Variable(_) => true,
            Expr::Register(_) | Expr::TriggerRegister(..) => false,
            Expr::Default => true,
            Expr::Array { .. } | Expr::Subscript { .. } => {
                unreachable!("Array and Subscript are desugared into function calls by the parser")
            }
        }
    }
    /// Returns true if the expression is a constant expression that, when evaluated as a condition, is always true or false
    fn check_always_true_or_false(&self) -> Result<Option<AlwaysTrueOrFalse>> {
        match self {
            Self::Literal(lit) => match lit {
                ast::Literal::Numeric(b) => {
                    if let Ok(int_value) = b.parse::<i64>() {
                        return Ok(Some(if int_value == 0 {
                            AlwaysTrueOrFalse::AlwaysFalse
                        } else {
                            AlwaysTrueOrFalse::AlwaysTrue
                        }));
                    }
                    if let Ok(float_value) = b.parse::<f64>() {
                        return Ok(Some(if float_value == 0.0 {
                            AlwaysTrueOrFalse::AlwaysFalse
                        } else {
                            AlwaysTrueOrFalse::AlwaysTrue
                        }));
                    }

                    Ok(None)
                }
                ast::Literal::String(s) => {
                    // Use Numeric::from to match SQLite's string-to-numeric conversion,
                    // which extracts leading numeric prefixes (e.g., '9S' -> 9, 'abc' -> 0)
                    let without_quotes = s.trim_matches('\'');
                    let numeric = Numeric::from(without_quotes);
                    match numeric.to_bool() {
                        true => Ok(Some(AlwaysTrueOrFalse::AlwaysTrue)),
                        false => Ok(Some(AlwaysTrueOrFalse::AlwaysFalse)),
                    }
                }
                _ => Ok(None),
            },
            Self::Unary(op, expr) => {
                if *op == ast::UnaryOperator::Not {
                    let trivial = expr.check_always_true_or_false()?;
                    return Ok(trivial.map(|t| match t {
                        AlwaysTrueOrFalse::AlwaysTrue => AlwaysTrueOrFalse::AlwaysFalse,
                        AlwaysTrueOrFalse::AlwaysFalse => AlwaysTrueOrFalse::AlwaysTrue,
                    }));
                }

                if *op == ast::UnaryOperator::Negative {
                    let trivial = expr.check_always_true_or_false()?;
                    return Ok(trivial);
                }

                Ok(None)
            }
            Self::InList { lhs: _, not, rhs } => {
                if rhs.is_empty() {
                    return Ok(Some(if *not {
                        AlwaysTrueOrFalse::AlwaysTrue
                    } else {
                        AlwaysTrueOrFalse::AlwaysFalse
                    }));
                }

                Ok(None)
            }
            Self::Binary(lhs, op, rhs) => {
                let lhs_trivial = lhs.check_always_true_or_false()?;
                let rhs_trivial = rhs.check_always_true_or_false()?;
                match op {
                    ast::Operator::And => {
                        if lhs_trivial == Some(AlwaysTrueOrFalse::AlwaysFalse)
                            || rhs_trivial == Some(AlwaysTrueOrFalse::AlwaysFalse)
                        {
                            return Ok(Some(AlwaysTrueOrFalse::AlwaysFalse));
                        }
                        if lhs_trivial == Some(AlwaysTrueOrFalse::AlwaysTrue)
                            && rhs_trivial == Some(AlwaysTrueOrFalse::AlwaysTrue)
                        {
                            return Ok(Some(AlwaysTrueOrFalse::AlwaysTrue));
                        }

                        Ok(None)
                    }
                    ast::Operator::Or => {
                        if lhs_trivial == Some(AlwaysTrueOrFalse::AlwaysTrue)
                            || rhs_trivial == Some(AlwaysTrueOrFalse::AlwaysTrue)
                        {
                            return Ok(Some(AlwaysTrueOrFalse::AlwaysTrue));
                        }
                        if lhs_trivial == Some(AlwaysTrueOrFalse::AlwaysFalse)
                            && rhs_trivial == Some(AlwaysTrueOrFalse::AlwaysFalse)
                        {
                            return Ok(Some(AlwaysTrueOrFalse::AlwaysFalse));
                        }

                        Ok(None)
                    }
                    _ => Ok(None),
                }
            }
            _ => Ok(None),
        }
    }
}

fn ephemeral_index_build(
    table_reference: &JoinedTable,
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
    where_clause: &[WhereTerm],
    resolver: &Resolver<'_>,
) -> Result<Index> {
    let mut ephemeral_columns: crate::alloc::Vec<IndexColumn> = table_reference
        .columns()
        .iter()
        .enumerate()
        // Only copy columns that the query reads.
        .filter(|(index, _)| table_reference.column_is_used(*index))
        .map(|(i, c)| {
            let expr = match c.generated_type() {
                GeneratedType::Virtual { .. } => c.generated_expr().cloned(),
                GeneratedType::NotGenerated => None,
            };
            IndexColumn {
                name: c.name.clone().unwrap(),
                order: SortOrder::Asc,
                nulls_order: None,
                pos_in_table: i,
                collation: c.collation_opt(),
                default: c.default.clone(),
                expr: expr.map(Box::new),
            }
        })
        .try_collect()?;
    // sort so that constraints first, then rest in whatever order they were in in the table
    ephemeral_columns.sort_by(|a, b| {
        let a_constraint = constraint_refs
            .iter()
            .enumerate()
            .find(|(_, c)| c.table_col_pos == Some(a.pos_in_table));
        let b_constraint = constraint_refs
            .iter()
            .enumerate()
            .find(|(_, c)| c.table_col_pos == Some(b.pos_in_table));
        match (a_constraint, b_constraint) {
            (Some(_), None) => Ordering::Less,
            (None, Some(_)) => Ordering::Greater,
            (Some((a_idx, _)), Some((b_idx, _))) => a_idx.cmp(&b_idx),
            (None, None) => Ordering::Equal,
        }
    });
    let mut ephemeral_index = Index {
        name: format!(
            "ephemeral_{}_{}",
            table_reference.table.get_name(),
            table_reference.internal_id
        ),
        columns: ephemeral_columns,
        unique: false,
        ephemeral: true,
        table_name: table_reference.table.get_name().to_string(),
        root_page: 0,
        where_clause: autoindex_prefilter(
            table_reference,
            constraints,
            constraint_refs,
            where_clause,
            resolver,
        )
        .map(Box::new),
        has_rowid: table_reference
            .table
            .btree()
            .is_some_and(|btree| btree.has_rowid),
        index_method: None,
        on_conflict: None,
        state: crate::schema::IndexState::Public,
    };

    if let Some(table) = table_reference.btree().filter(|table| !table.has_rowid) {
        // An automatic index still needs the full row identity: otherwise equal
        // projected fields from distinct primary keys would collapse into one record.
        let mut locator = ephemeral_index.clone();
        locator.ephemeral = false;
        ephemeral_index.columns = locator.physical_columns(&table)?;
    }

    Ok(ephemeral_index)
}

/// Find conditions that can filter rows while an automatic index is built.
///
/// For example, given:
///
/// ```sql
/// SELECT *
/// FROM accounts AS a
/// JOIN events AS e ON e.account_id = a.id
/// WHERE e.created_at >= '2024-01-01';
/// ```
///
/// `e.account_id = a.id` needs the current account, so it is applied when the
/// index is searched. The date condition needs only an event row and a fixed
/// value, so rows before that date can be left out of the index entirely.
fn autoindex_prefilter(
    table_reference: &JoinedTable,
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
    where_clause: &[WhereTerm],
    resolver: &Resolver<'_>,
) -> Option<Expr> {
    let is_outer_join = table_reference
        .join_info
        .as_ref()
        .is_some_and(JoinInfo::is_outer);
    if table_reference
        .join_info
        .as_ref()
        .is_some_and(JoinInfo::is_full_outer)
    {
        return None;
    }

    let mut term_positions = SmallVec::<[usize; 4]>::new();
    for constraint_ref in constraint_refs {
        for constraint_pos in [
            constraint_ref.eq.as_ref().map(|eq| eq.constraint_pos),
            constraint_ref.lower_bound,
            constraint_ref.upper_bound,
        ] {
            let Some(constraint_pos) = constraint_pos else {
                continue;
            };
            let constraint = &constraints[constraint_pos];
            let Some(column_pos) = constraint.table_col_pos else {
                continue;
            };
            let column = &table_reference.columns()[column_pos];
            let depends_on_another_table = !constraint.lhs_mask.is_empty();
            let is_virtual_column = column.is_virtual_generated();
            let is_array = column.is_array();
            let has_custom_type = resolver
                .schema()
                .get_type_def(&column.ty_str, table_reference.table.is_strict())
                .is_some();
            if depends_on_another_table || is_virtual_column || is_array || has_custom_type {
                continue;
            }

            let term_pos = constraint.where_clause_pos.0;
            let term = &where_clause[term_pos];
            let runs_before_outer_join_condition = is_outer_join
                && term.origin.join_origin()
                    != Some(JoinOrigin::Outer(table_reference.internal_id));
            let comes_from_another_outer_join = term
                .origin
                .join_origin()
                .and_then(JoinOrigin::outer_table)
                .is_some_and(|table_id| table_id != table_reference.internal_id);
            // What the constraint reads is not all its term reads: a row-value range bounds its
            // first column alone, and its other elements may be of any table.
            let reads_another_table =
                expr_reads_another_table(&term.expr, table_reference.internal_id);
            let contains_subquery = expr_references_any_subquery(&term.expr);
            // The build scans inner rows whose keys might never be searched.
            // Do not make a possibly failing expression run for those rows.
            let can_fail_for_unused_row = expression_can_fail_on_input(&term.expr);
            let was_already_added = term_positions.contains(&term_pos);
            if runs_before_outer_join_condition
                || comes_from_another_outer_join
                || reads_another_table
                || contains_subquery
                || can_fail_for_unused_row
                || was_already_added
            {
                continue;
            }
            term_positions.push(term_pos);
        }
    }

    term_positions
        .into_iter()
        .map(|term_pos| where_clause[term_pos].expr.clone())
        .reduce(|left, right| Expr::Binary(Box::new(left), ast::Operator::And, Box::new(right)))
}

/// Build a [SeekDef] for a given list of [Constraint]s
pub fn build_seek_def_from_constraints(
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
    iter_dir: IterationDirection,
    where_clause: &[WhereTerm],
    referenced_tables: Option<&TableReferences>,
    resolver: Option<&Resolver>,
) -> Result<SeekDef> {
    if constraint_refs.is_empty() {
        // Zero-prefix seeks are used for extremum scans over an already ordered
        // source: start at one end of the cursor and stop after the first
        // qualifying row.
        let (start_op, end_op) = match iter_dir {
            IterationDirection::Forwards => (SeekOp::GE { eq_only: true }, SeekOp::GT),
            IterationDirection::Backwards => (SeekOp::LE { eq_only: true }, SeekOp::LT),
        };
        return Ok(SeekDef {
            prefix: Vec::new(),
            iter_dir,
            start: SeekKey {
                last_component: SeekKeyComponent::None,
                op: start_op,
                affinity: Affinity::Blob,
            },
            end: SeekKey {
                last_component: SeekKeyComponent::None,
                op: end_op,
                affinity: Affinity::Blob,
            },
            skip: 0,
        });
    }
    // Amphora: refs that start past the index's first column leave the columns before them to a
    // skip-scan (`docs/design/planner.md`, decision 4); every other seek's refs start at it.
    let skip = constraint_refs.first().map_or(0, |cref| cref.index_col_pos);
    // Extract the key values and operators
    let key = constraint_refs
        .iter()
        .map(|cref| {
            cref.as_seek_range_constraint(constraints, where_clause, referenced_tables, resolver)
        })
        .collect();

    let seek_def = build_seek_def(iter_dir, key, skip)?;
    Ok(seek_def)
}

/// Build a [SeekDef] for a given [SeekRangeConstraint] and [IterationDirection].
/// To be usable as a seek key, all but potentially the last term must be equalities.
/// The last term can be a nonequality (range with potentially one unbounded range).
///
/// There are two parts to the seek definition:
/// 1. start [SeekKey], which specifies the key that we will use to seek to the first row that matches the index key.
/// 2. end [SeekKey], which specifies the key that we will use to terminate the index scan that follows the seek.
///
/// There are some nuances to how, and which parts of, the index key can be used in the start and end [SeekKey]s,
/// depending on the operator and iteration order. This function explains those nuances inline when dealing with
/// each case.
///
/// But to illustrate the general idea, consider the following examples:
///
/// 1. For example, having two conditions like (x>10 AND y>20) cannot be used as a valid [SeekKey] GT(x:10, y:20)
///    because the first row greater than (x:10, y:20) might be (x:11, y:19), which does not satisfy the where clause.
///    In this case, only GT(x:10) must be used as the [SeekKey], and rows with y <= 20 must be filtered as a regular condition expression for each value of x.
///
/// 2. In contrast, having (x=10 AND y>20) forms a valid index key GT(x:10, y:20) because after the seek, we can simply terminate as soon as x > 10,
///    i.e. use GT(x:10, y:20) as the start [SeekKey] and GT(x:10) as the end.
///
/// The preceding examples are for an ascending index. The logic is similar for descending indexes, but an important distinction is that
/// since a descending index is laid out in reverse order, the comparison operators are reversed, e.g. LT becomes GT, LE becomes GE, etc.
/// So when you see e.g. a SeekOp::GT below for a descending index, it actually means that we are seeking the first row where the index key is LESS than the seek key.
///
fn build_seek_def(
    iter_dir: IterationDirection,
    mut key: Vec<SeekRangeConstraint>,
    skip: usize,
) -> Result<SeekDef> {
    turso_assert!(!key.is_empty());
    let last = key.last().unwrap();

    // if we searching for exact key - emit definition immediately with prefix as a full key
    if last.eq.is_some() {
        let (start_op, end_op) = match iter_dir {
            IterationDirection::Forwards => (SeekOp::GE { eq_only: true }, SeekOp::GT),
            IterationDirection::Backwards => (SeekOp::LE { eq_only: true }, SeekOp::LT),
        };
        return Ok(SeekDef {
            prefix: key,
            iter_dir,
            start: SeekKey {
                last_component: SeekKeyComponent::None,
                op: start_op,
                affinity: Affinity::Blob,
            },
            end: SeekKey {
                last_component: SeekKeyComponent::None,
                op: end_op,
                affinity: Affinity::Blob,
            },
            skip,
        });
    }
    turso_assert!(last.lower_bound.is_some() || last.upper_bound.is_some());

    // pop last key as we will do some form of range search
    let last = key.pop().unwrap();
    let stored_nulls = last.nulls_order;
    // after that all key components must be equality constraints
    turso_debug_assert!(key.iter().all(|k| k.eq.is_some()));

    // Amphora: a skip-scan's skipped columns are a prefix of each of its seeks.
    let has_prefix = !key.is_empty() || skip > 0;
    let apply_null_boundaries = |start: &mut SeekKey, end: &mut SeekKey| {
        // Sometimes we must add an extra NULL to the key on purpose.
        // We do this so scans over composite indexes match SQLite exactly.
        //
        // A range with only one bound leaves the other side of the scan
        // without a key: the scan just runs until the prefix stops matching.
        // That is a problem when the NULLs of the range column live on that
        // side, because the scan would walk into them, and a comparison like
        // c2<=999 must not return NULL rows. So we add the NULL key on that
        // side: as a start key it makes the scan begin right after the NULLs,
        // as an end key it makes the scan stop right before them. Which side
        // the NULLs live on depends on the column: before all values with
        // NULLS FIRST, after all values with NULLS LAST.
        if !has_prefix {
            return;
        }
        // 1) Choose a better starting point.
        //
        // Example:
        //   INDEX(c1, c2 ASC)
        //   WHERE c1='a' AND c2<=999
        //
        // If we start from key [c1='a'], we hit rows where c2 is NULL first.
        // For this case we want to start right after that NULL boundary.
        // So we:
        // - use start key [c1='a', NULL]
        // - change start op from GE to GT
        // - for backward scans in the symmetric shape, change LE to LT
        if matches!(start.last_component, SeekKeyComponent::None) {
            match (iter_dir, stored_nulls) {
                (IterationDirection::Forwards, ast::NullsOrder::First) => {
                    start.last_component = SeekKeyComponent::Null;
                    start.op = SeekOp::GT;
                }
                (IterationDirection::Backwards, ast::NullsOrder::Last) => {
                    start.last_component = SeekKeyComponent::Null;
                    start.op = SeekOp::LT;
                }
                _ => {}
            }
        }
        // 2) Choose a better stopping point.
        //
        // Example:
        //   INDEX(c1, c2 DESC)
        //   WHERE c1='a' AND c2<=999
        //
        // The stop check must also respect the NULL boundary for c2.
        // So we:
        // - use stop key [c1='a', NULL]
        // - change end op from GT to GE
        // - for backward scans, change LT to LE
        if matches!(end.last_component, SeekKeyComponent::None) {
            match (iter_dir, stored_nulls) {
                (IterationDirection::Forwards, ast::NullsOrder::Last) => {
                    end.last_component = SeekKeyComponent::Null;
                    end.op = SeekOp::GE { eq_only: false };
                }
                (IterationDirection::Backwards, ast::NullsOrder::First) => {
                    end.last_component = SeekKeyComponent::Null;
                    end.op = SeekOp::LE { eq_only: false };
                }
                _ => {}
            }
        }
    };

    // For the commented examples below, keep in mind that since a descending index is laid out in reverse order, the comparison operators are reversed, e.g. LT becomes GT, LE becomes GE, etc.
    // Also keep in mind that index keys are compared based on the number of columns given, so for example:
    // - if key is GT(x:10), then (x=10, y=usize::MAX) is not GT because only X is compared. (x=11, y=<any>) is GT.
    // - if key is GT(x:10, y:20), then (x=10, y=21) is GT because both X and Y are compared.
    // - if key is GT(x:10, y:NULL), then (x=10, y=0) is GT because NULL is always LT in index key comparisons.
    Ok(match iter_dir {
        IterationDirection::Forwards => {
            let (mut start, mut end) = match last.sort_order {
                SortOrder::Asc => {
                    let start = match last.lower_bound {
                        // Forwards, Asc, GT: (x=10 AND y>20)
                        // Start key: start from the first GT(x:10, y:20)
                        Some((ast::Operator::Greater, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::GT,
                            affinity,
                        },
                        // Forwards, Asc, GE: (x=10 AND y>=20)
                        // Start key: start from the first GE(x:10, y:20)
                        Some((ast::Operator::GreaterEquals, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::GE { eq_only: false },
                            affinity,
                        },
                        // Forwards, Asc, None, (x=10 AND y<30)
                        // Start key: start from the first GE(x:10)
                        None => SeekKey {
                            last_component: SeekKeyComponent::None,
                            op: SeekOp::GE { eq_only: false },
                            affinity: Affinity::Blob,
                        },
                        Some((op, _, _)) => {
                            crate::bail_parse_error!("build_seek_def: invalid operator: {:?}", op,)
                        }
                    };
                    let end = match last.upper_bound {
                        // Forwards, Asc, LT, (x=10 AND y<30)
                        // End key: end at first GE(x:10, y:30)
                        Some((ast::Operator::Less, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::GE { eq_only: false },
                            affinity,
                        },
                        // Forwards, Asc, LE, (x=10 AND y<=30)
                        // End key: end at first GT(x:10, y:30)
                        Some((ast::Operator::LessEquals, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::GT,
                            affinity,
                        },
                        // Forwards, Asc, None, (x=10 AND y>20)
                        // End key: end at first GT(x:10)
                        None => SeekKey {
                            last_component: SeekKeyComponent::None,
                            op: SeekOp::GT,
                            affinity: Affinity::Blob,
                        },
                        Some((op, _, _)) => {
                            crate::bail_parse_error!("build_seek_def: invalid operator: {:?}", op,)
                        }
                    };
                    (start, end)
                }
                SortOrder::Desc => {
                    let start = match last.upper_bound {
                        // Forwards, Desc, LT: (x=10 AND y<30)
                        // Start key: start from the first GT(x:10, y:30)
                        Some((ast::Operator::Less, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::GT,
                            affinity,
                        },
                        // Forwards, Desc, LE: (x=10 AND y<=30)
                        // Start key: start from the first GE(x:10, y:30)
                        Some((ast::Operator::LessEquals, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::GE { eq_only: false },
                            affinity,
                        },
                        // Forwards, Desc, None: (x=10 AND y>20)
                        // Start key: start from the first GE(x:10)
                        None => SeekKey {
                            last_component: SeekKeyComponent::None,
                            op: SeekOp::GE { eq_only: false },
                            affinity: Affinity::Blob,
                        },
                        Some((op, _, _)) => {
                            crate::bail_parse_error!("build_seek_def: invalid operator: {:?}", op,)
                        }
                    };
                    let end = match last.lower_bound {
                        // Forwards, Asc, GT, (x=10 AND y>20)
                        // End key: end at first GE(x:10, y:20)
                        Some((ast::Operator::Greater, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::GE { eq_only: false },
                            affinity,
                        },
                        // Forwards, Asc, GE, (x=10 AND y>=20)
                        // End key: end at first GT(x:10, y:20)
                        Some((ast::Operator::GreaterEquals, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::GT,
                            affinity,
                        },
                        // Forwards, Asc, None, (x=10 AND y<30)
                        // End key: end at first GT(x:10)
                        None => SeekKey {
                            last_component: SeekKeyComponent::None,
                            op: SeekOp::GT,
                            affinity: Affinity::Blob,
                        },
                        Some((op, _, _)) => {
                            crate::bail_parse_error!("build_seek_def: invalid operator: {:?}", op,)
                        }
                    };
                    (start, end)
                }
            };
            apply_null_boundaries(&mut start, &mut end);
            SeekDef {
                prefix: key,
                iter_dir,
                start,
                end,
                skip,
            }
        }
        IterationDirection::Backwards => {
            let (mut start, mut end) = match last.sort_order {
                SortOrder::Asc => {
                    let start = match last.upper_bound {
                        // Backwards, Asc, LT: (x=10 AND y<30)
                        // Start key: start from the first LT(x:10, y:30)
                        Some((ast::Operator::Less, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::LT,
                            affinity,
                        },
                        // Backwards, Asc, LT: (x=10 AND y<=30)
                        // Start key: start from the first LE(x:10, y:30)
                        Some((ast::Operator::LessEquals, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::LE { eq_only: false },
                            affinity,
                        },
                        // Backwards, Asc, None: (x=10 AND y>20)
                        // Start key: start from the first LE(x:10)
                        None => SeekKey {
                            last_component: SeekKeyComponent::None,
                            op: SeekOp::LE { eq_only: false },
                            affinity: Affinity::Blob,
                        },
                        Some((op, _, _)) => {
                            crate::bail_parse_error!("build_seek_def: invalid operator: {:?}", op)
                        }
                    };
                    let end = match last.lower_bound {
                        // Backwards, Asc, GT, (x=10 AND y>20)
                        // End key: end at first LE(x:10, y:20)
                        Some((ast::Operator::Greater, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::LE { eq_only: false },
                            affinity,
                        },
                        // Backwards, Asc, GT, (x=10 AND y>=20)
                        // End key: end at first LT(x:10, y:20)
                        Some((ast::Operator::GreaterEquals, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::LT,
                            affinity,
                        },
                        // Backwards, Asc, None, (x=10 AND y<30)
                        // End key: end at first LT(x:10)
                        None => SeekKey {
                            last_component: SeekKeyComponent::None,
                            op: SeekOp::LT,
                            affinity: Affinity::Blob,
                        },
                        Some((op, _, _)) => {
                            crate::bail_parse_error!("build_seek_def: invalid operator: {:?}", op,)
                        }
                    };
                    (start, end)
                }
                SortOrder::Desc => {
                    let start = match last.lower_bound {
                        // Backwards, Desc, LT: (x=10 AND y>20)
                        // Start key: start from the first LT(x:10, y:20)
                        Some((ast::Operator::Greater, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::LT,
                            affinity,
                        },
                        // Backwards, Desc, LE: (x=10 AND y>=20)
                        // Start key: start from the first LE(x:10, y:20)
                        Some((ast::Operator::GreaterEquals, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::LE { eq_only: false },
                            affinity,
                        },
                        // Backwards, Desc, LE: (x=10 AND y<30)
                        // Start key: start from the first LE(x:10)
                        None => SeekKey {
                            last_component: SeekKeyComponent::None,
                            op: SeekOp::LE { eq_only: false },
                            affinity: Affinity::Blob,
                        },
                        Some((op, _, _)) => {
                            crate::bail_parse_error!("build_seek_def: invalid operator: {:?}", op,)
                        }
                    };
                    let end = match last.upper_bound {
                        // Backwards, Desc, LT, (x=10 AND y<30)
                        // End key: end at first LE(x:10, y:30)
                        Some((ast::Operator::Less, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::LE { eq_only: false },
                            affinity,
                        },
                        // Backwards, Desc, LT, (x=10 AND y<=30)
                        // End key: end at first LT(x:10, y:30)
                        Some((ast::Operator::LessEquals, bound, affinity)) => SeekKey {
                            last_component: SeekKeyComponent::Expr(bound),
                            op: SeekOp::LT,
                            affinity,
                        },
                        // Backwards, Desc, LT, (x=10 AND y>20)
                        // End key: end at first LT(x:10)
                        None => SeekKey {
                            last_component: SeekKeyComponent::None,
                            op: SeekOp::LT,
                            affinity: Affinity::Blob,
                        },
                        Some((op, _, _)) => {
                            crate::bail_parse_error!("build_seek_def: invalid operator: {:?}", op,)
                        }
                    };
                    (start, end)
                }
            };
            apply_null_boundaries(&mut start, &mut end);
            SeekDef {
                prefix: key,
                iter_dir,
                start,
                end,
                skip,
            }
        }
    })
}

#[cfg(test)]
mod tests {
    /// Do: price a correlated subquery that a GROUP BY's output reads, its loop reading 200 rows
    /// into one group, one that an ungrouped aggregate's output reads, and ones read in a loop and
    /// in the row body. Expect: one call for each output's, as each runs once an output row
    /// (decision 9), and its loop's 200 for the others; never more calls than its loop's rows
    /// (AC-T1.13.1).
    #[test]
    fn a_subquery_an_output_reads_is_priced_once_an_output_row() {
        use super::{subquery_calls_where_it_runs, SubqueryEvalPhase};
        assert_eq!(
            subquery_calls_where_it_runs(SubqueryEvalPhase::GroupedOutput, 200.0, 1.0),
            1.0
        );
        assert_eq!(
            subquery_calls_where_it_runs(SubqueryEvalPhase::UngroupedAggregateOutput, 200.0, 1.0),
            1.0
        );
        assert_eq!(
            subquery_calls_where_it_runs(SubqueryEvalPhase::Loop(0), 200.0, 1.0),
            200.0
        );
        assert_eq!(
            subquery_calls_where_it_runs(SubqueryEvalPhase::RowOutput, 200.0, 1.0),
            200.0
        );
        assert_eq!(
            subquery_calls_where_it_runs(SubqueryEvalPhase::GroupedOutput, 50.0, 80.0),
            50.0
        );
    }

    /// Do: give limit_row_goal each kind of LIMIT and OFFSET: a literal, a negative literal and a
    /// bound parameter. Expect: literals the rows they keep; a bound LIMIT at least one row and a
    /// literal OFFSET's; a bound OFFSET at least a literal LIMIT's; a negative literal LIMIT no goal,
    /// and a negative literal OFFSET none either (decisions 16 and 17; AC-T1.13.4).
    #[test]
    fn a_limit_known_only_as_the_statement_runs_keeps_the_fewest_rows() {
        use super::{cost::RowGoal, limit_row_goal};
        let goal = |clause: &str| {
            let sql = format!("SELECT 1 {clause}");
            let mut parser = amphora_engine_parser::parser::Parser::new(sql.as_bytes());
            let Some(ast::Cmd::Stmt(ast::Stmt::Select(select))) = parser.next_cmd().unwrap() else {
                panic!("{sql} is not a SELECT");
            };
            let limit = select.limit.unwrap();
            limit_row_goal(&limit.expr, limit.offset.as_deref())
        };
        for (clause, want) in [
            ("LIMIT 8", Some(RowGoal::Rows(8.0))),
            ("LIMIT 8 OFFSET 4", Some(RowGoal::Rows(12.0))),
            ("LIMIT 8 OFFSET ?1", Some(RowGoal::AtLeast(8.0))),
            ("LIMIT ?1", Some(RowGoal::AtLeast(1.0))),
            ("LIMIT ?1 OFFSET 5", Some(RowGoal::AtLeast(6.0))),
            ("LIMIT ?1 OFFSET ?2", Some(RowGoal::AtLeast(1.0))),
            ("LIMIT -1", None),
            ("LIMIT 8 OFFSET -1", None),
        ] {
            assert_eq!(goal(clause), want, "{clause}");
        }
    }

    use super::{where_term_rejects_null_row, Optimizable};
    use crate::translate::emitter::{DoubleQuotedDml, Resolver};
    use crate::{schema::Schema, DatabaseCatalog, RwLock, SymbolTable};
    use amphora_engine_parser::ast::{self, Expr, FunctionTail, Name, TableInternalId};
    use rustc_hash::FxHashMap as HashMap;

    fn empty_resolver<'a>(
        schema: &'a Schema,
        database_schemas: &'a RwLock<HashMap<usize, crate::sync::Arc<Schema>>>,
        temp_database: &'a RwLock<Option<crate::connection::TempDatabase>>,
        attached_databases: &'a RwLock<DatabaseCatalog>,
        syms: &'a SymbolTable,
    ) -> Resolver<'a> {
        Resolver::new(
            schema,
            database_schemas,
            temp_database,
            attached_databases,
            syms,
            true,
            DoubleQuotedDml::Enabled,
            crate::sync::Arc::new(crate::dialect::SqliteDialect),
            &None,
        )
    }

    fn no_tail() -> FunctionTail {
        FunctionTail {
            filter_clause: None,
            over_clause: None,
        }
    }

    fn fn_call(name: &str, args: Vec<Expr>) -> Expr {
        Expr::FunctionCall {
            name: Name::exact(name.to_string()),
            distinctness: None,
            args: args.into_iter().map(Box::new).collect(),
            order_by: vec![],
            within_group: vec![],
            filter_over: no_tail(),
        }
    }

    #[test]
    fn constant_classifier_for_coalesce_with_in_list() {
        let schema = Schema::new();
        let syms = SymbolTable::new();
        let database_schemas = RwLock::new(HashMap::default());
        let attached_databases = RwLock::new(DatabaseCatalog::new());
        let temp_database = RwLock::new(None);
        let resolver = empty_resolver(
            &schema,
            &database_schemas,
            &temp_database,
            &attached_databases,
            &syms,
        );

        let expr = fn_call(
            "coalesce",
            vec![
                fn_call(
                    "length",
                    vec![Expr::Literal(ast::Literal::String("a".into()))],
                ),
                Expr::InList {
                    lhs: Box::new(fn_call(
                        "hex",
                        vec![Expr::Literal(ast::Literal::Blob("X'01'".into()))],
                    )),
                    not: false,
                    rhs: vec![Box::new(Expr::Literal(ast::Literal::Blob("X'02'".into())))],
                },
            ],
        );

        assert!(expr.is_constant(&resolver));
    }

    #[test]
    fn constant_classifier_for_quote_of_column() {
        let schema = Schema::new();
        let syms = SymbolTable::new();
        let database_schemas = RwLock::new(HashMap::default());
        let attached_databases = RwLock::new(DatabaseCatalog::new());
        let temp_database = RwLock::new(None);
        let resolver = empty_resolver(
            &schema,
            &database_schemas,
            &temp_database,
            &attached_databases,
            &syms,
        );

        let expr = fn_call(
            "quote",
            vec![Expr::Column {
                database: None,
                table: TableInternalId::default(),
                column: 0,
                is_rowid_alias: false,
            }],
        );

        assert!(!expr.is_constant(&resolver));
    }

    #[test]
    fn null_rejection_detection_uses_function_resolution() {
        let table = TableInternalId::from(42);
        let expr = Expr::Binary(
            Box::new(fn_call(
                "IFNULL",
                vec![
                    Expr::Column {
                        database: None,
                        table,
                        column: 0,
                        is_rowid_alias: false,
                    },
                    Expr::Literal(ast::Literal::Numeric("2147483647".into())),
                ],
            )),
            ast::Operator::GreaterEquals,
            Box::new(Expr::Literal(ast::Literal::Numeric("127".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None));
    }

    #[test]
    fn null_rejection_detection_requires_target_table_reference() {
        let target_table = TableInternalId::from(7);
        let other_table = TableInternalId::from(8);
        // A term that never mentions the target table can be TRUE on the
        // join's null-extended rows, so it proves nothing about them.
        let expr = Expr::Binary(
            Box::new(fn_call(
                "coalesce",
                vec![
                    Expr::Column {
                        database: None,
                        table: other_table,
                        column: 0,
                        is_rowid_alias: false,
                    },
                    Expr::Literal(ast::Literal::Numeric("0".into())),
                ],
            )),
            ast::Operator::Greater,
            Box::new(Expr::Literal(ast::Literal::Numeric("1".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, target_table, None));
    }

    #[test]
    fn null_rejection_detection_handles_nested_null_masking_functions() {
        let table = TableInternalId::from(9);
        let expr = Expr::Binary(
            Box::new(fn_call(
                "coalesce",
                vec![
                    fn_call(
                        "ifnull",
                        vec![
                            Expr::Column {
                                database: None,
                                table,
                                column: 1,
                                is_rowid_alias: false,
                            },
                            Expr::Literal(ast::Literal::Numeric("0".into())),
                        ],
                    ),
                    Expr::Literal(ast::Literal::Numeric("2".into())),
                ],
            )),
            ast::Operator::Equals,
            Box::new(Expr::Literal(ast::Literal::Numeric("2".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None));
    }

    #[test]
    fn null_rejection_detection_treats_is_operator_as_non_rejecting() {
        let table = TableInternalId::from(11);
        let expr = Expr::Binary(
            Box::new(Expr::Column {
                database: None,
                table,
                column: 0,
                is_rowid_alias: false,
            }),
            ast::Operator::Is,
            Box::new(Expr::Literal(ast::Literal::Null)),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None));
    }

    #[test]
    fn null_rejection_detection_treats_empty_not_in_as_non_rejecting() {
        let table = TableInternalId::from(15);
        let column = Expr::Column {
            database: None,
            table,
            column: 0,
            is_rowid_alias: false,
        };
        let not_in_empty = Expr::InList {
            lhs: Box::new(column.clone()),
            not: true,
            rhs: vec![],
        };
        let in_value = Expr::InList {
            lhs: Box::new(column),
            not: false,
            rhs: vec![Box::new(Expr::Literal(ast::Literal::Numeric("1".into())))],
        };

        assert!(!where_term_rejects_null_row(&not_in_empty, table, None));
        assert!(where_term_rejects_null_row(&in_value, table, None));
    }

    #[test]
    fn null_rejection_detection_treats_is_between_columns_as_non_rejecting() {
        let table = TableInternalId::from(12);
        let expr = Expr::Binary(
            Box::new(Expr::Column {
                database: None,
                table,
                column: 0,
                is_rowid_alias: false,
            }),
            ast::Operator::Is,
            Box::new(Expr::Column {
                database: None,
                table,
                column: 1,
                is_rowid_alias: false,
            }),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None));
    }

    #[test]
    fn null_rejection_detection_treats_is_with_non_null_literal_as_non_rejecting() {
        let table = TableInternalId::from(13);
        let expr = Expr::Binary(
            Box::new(Expr::Column {
                database: None,
                table,
                column: 0,
                is_rowid_alias: false,
            }),
            ast::Operator::Is,
            Box::new(Expr::Literal(ast::Literal::Numeric("5".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None));
    }

    #[test]
    fn null_rejection_detection_treats_is_not_with_non_null_literal_as_non_rejecting() {
        let table = TableInternalId::from(14);
        let expr = Expr::Binary(
            Box::new(Expr::Column {
                database: None,
                table,
                column: 0,
                is_rowid_alias: false,
            }),
            ast::Operator::IsNot,
            Box::new(Expr::Literal(ast::Literal::Numeric("5".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None));
    }

    #[test]
    fn null_rejection_detection_case_with_is_null_check_not_rejecting() {
        let table = TableInternalId::from(15);
        // CASE WHEN t.col IS NULL THEN 1 ELSE t.col END > 0
        let expr = Expr::Binary(
            Box::new(Expr::Case {
                base: None,
                when_then_pairs: vec![(
                    Box::new(Expr::IsNull(Box::new(Expr::Column {
                        database: None,
                        table,
                        column: 0,
                        is_rowid_alias: false,
                    }))),
                    Box::new(Expr::Literal(ast::Literal::Numeric("1".into()))),
                )],
                else_expr: Some(Box::new(Expr::Column {
                    database: None,
                    table,
                    column: 0,
                    is_rowid_alias: false,
                })),
            }),
            ast::Operator::Greater,
            Box::new(Expr::Literal(ast::Literal::Numeric("0".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None));
    }

    #[test]
    fn null_rejection_detection_case_without_null_check_is_rejecting() {
        let table = TableInternalId::from(16);
        // CASE WHEN t.col > 5 THEN t.col ELSE 0 END > 0
        let expr = Expr::Binary(
            Box::new(Expr::Case {
                base: None,
                when_then_pairs: vec![(
                    Box::new(Expr::Binary(
                        Box::new(Expr::Column {
                            database: None,
                            table,
                            column: 0,
                            is_rowid_alias: false,
                        }),
                        ast::Operator::Greater,
                        Box::new(Expr::Literal(ast::Literal::Numeric("5".into()))),
                    )),
                    Box::new(Expr::Column {
                        database: None,
                        table,
                        column: 0,
                        is_rowid_alias: false,
                    }),
                )],
                else_expr: Some(Box::new(Expr::Literal(ast::Literal::Numeric("0".into())))),
            }),
            ast::Operator::Greater,
            Box::new(Expr::Literal(ast::Literal::Numeric("0".into()))),
        );

        // Any CASE can turn NULL inputs into a non-NULL result (here the ELSE
        // arm yields 0 for a NULL t.col), so no CASE term proves anything
        // about null-extended rows. Same rule as SQLite's impliesNotNullRow.
        assert!(!where_term_rejects_null_row(&expr, table, None));
    }

    #[test]
    fn null_rejection_detection_null_test_nested_in_comparison_not_rejecting() {
        let table = TableInternalId::from(18);
        // (t.col IS NULL) = 1 — TRUE on a null-extended row.
        let expr = Expr::Binary(
            Box::new(Expr::Parenthesized(vec![Box::new(Expr::IsNull(Box::new(
                Expr::Column {
                    database: None,
                    table,
                    column: 0,
                    is_rowid_alias: false,
                },
            )))])),
            ast::Operator::Equals,
            Box::new(Expr::Literal(ast::Literal::Numeric("1".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None));
    }

    #[test]
    fn null_rejection_detection_or_needs_both_arms() {
        let table = TableInternalId::from(19);
        let other_table = TableInternalId::from(20);
        let col = |t: TableInternalId, c: usize| Expr::Column {
            database: None,
            table: t,
            column: c,
            is_rowid_alias: false,
        };
        let eq_five = |t: TableInternalId, c: usize| {
            Expr::Binary(
                Box::new(col(t, c)),
                ast::Operator::Equals,
                Box::new(Expr::Literal(ast::Literal::Numeric("5".into()))),
            )
        };

        // t.a = 5 OR t.b = 5: both arms are false when t's columns are NULL.
        let both_arms_on_table = Expr::Binary(
            Box::new(eq_five(table, 0)),
            ast::Operator::Or,
            Box::new(eq_five(table, 1)),
        );
        assert!(where_term_rejects_null_row(
            &both_arms_on_table,
            table,
            None
        ));

        // t.a = 5 OR u.x = 5: the u arm can make the OR true on t's
        // null-extended rows.
        let one_arm_on_other_table = Expr::Binary(
            Box::new(eq_five(table, 0)),
            ast::Operator::Or,
            Box::new(eq_five(other_table, 0)),
        );
        assert!(!where_term_rejects_null_row(
            &one_arm_on_other_table,
            table,
            None
        ));
    }

    #[test]
    fn null_rejection_detection_iif_with_is_null_check_not_rejecting() {
        let table = TableInternalId::from(17);
        // IIF(t.col IS NULL, 1, t.col) > 0
        let expr = Expr::Binary(
            Box::new(fn_call(
                "iif",
                vec![
                    Expr::IsNull(Box::new(Expr::Column {
                        database: None,
                        table,
                        column: 0,
                        is_rowid_alias: false,
                    })),
                    Expr::Literal(ast::Literal::Numeric("1".into())),
                    Expr::Column {
                        database: None,
                        table,
                        column: 0,
                        is_rowid_alias: false,
                    },
                ],
            )),
            ast::Operator::Greater,
            Box::new(Expr::Literal(ast::Literal::Numeric("0".into()))),
        );

        assert!(!where_term_rejects_null_row(&expr, table, None));
    }

    #[test]
    fn null_rejection_detection_ignores_function_calls() {
        let table = TableInternalId::from(21);
        let col = Expr::Column {
            database: None,
            table,
            column: 0,
            is_rowid_alias: false,
        };
        // Like SQLite, a function call proves nothing: it can be true on NULL
        // input. This includes fts_match.
        for name in ["abs", "fts_match"] {
            let expr = fn_call(name, vec![col.clone()]);
            assert!(!where_term_rejects_null_row(&expr, table, None), "{name}");
        }
    }
}
