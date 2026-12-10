use crate::sync::Arc;
use rustc_hash::FxHashMap as HashMap;
use smallvec::SmallVec;
use std::iter;

use amphora_engine_ext::{ConstraintInfo, ConstraintUsage, ResultCode};
use amphora_engine_parser::ast::{self, SortOrder, TableInternalId};

use crate::alloc::{TursoIteratorExt, TursoTryWithCapacityExt, TursoVecExt};
use crate::schema::Schema;
use crate::stats::AnalyzeStats;
use crate::translate::expr::{as_binary_components, comparison_affinity, walk_expr, WalkControl};
use crate::translate::optimizer::constraints::{
    convert_to_vtab_constraint, expr_uses_custom_collation, ordered_ephemeral_key_columns,
    partial_index, partial_index_predicate_terms, BinaryExprSide, Constraint, ConstraintOperator,
    ConstraintRef, RangeConstraintRef,
};
use crate::translate::optimizer::cost::{
    index_rows_per_page, rows_per_leaf_page_for_index, RowCountEstimate,
};
use crate::translate::optimizer::cost_params::CostModelParams;
use crate::translate::plan::{
    plan_has_outer_scope_dependency, BitSet, HashJoinKey, HashJoinType, JoinInfo, JoinOrigin,
    NonFromClauseSubquery, Plan, SetOperation, SubqueryState, TableReferences, WhereTerm,
};
use crate::util::exprs_are_equivalent;
use crate::vdbe::affinity::Affinity;
use crate::{
    schema::{FromClauseSubquery, Index, IndexColumn, Table},
    translate::plan::{IndexMethodQuery, IterationDirection, JoinOrderMember, JoinedTable},
    vtab::VirtualTable,
    LimboError, Result,
};

use super::{
    column_path,
    constraints::{
        usable_constraints_for_join_order, usable_constraints_for_lhs_mask, TableConstraints,
    },
    cost::{
        constraints_selectivity, estimate_btree_depth, estimate_columnar_scan_cost,
        estimate_cost_for_scan_or_seek, estimate_ephemeral_index_build_cost,
        estimate_ephemeral_index_probe_cost, estimate_index_cost, estimate_ordered_cost_to_goal,
        estimate_rows_per_seek, estimate_scan_cost, estimate_skip_scan_cost, AnalyzeCtx,
        ColumnarCostInfo, Cost, IndexInfo, RowGoal,
    },
    join::{ColumnarCatalog, JoinPlanningContext},
    multi_index::{
        consider_multi_index_intersection, consider_multi_index_union, consider_sorted_fetch,
        MultiIndexBranchParams,
    },
    order::{
        btree_access_order_consumed, subquery_intrinsic_order_consumed, ColumnTarget,
        EqualityPrefixScope, OrderTarget,
    },
    AvailableIndexes,
};
use crate::translate::planner::TableMask;

#[derive(Debug, Clone)]
/// Represents a way to access a table.
pub struct AccessMethod {
    /// The estimated page and CPU work for this path.
    pub cost: Cost,
    /// Estimated rows produced per outer row before applying remaining filters.
    pub estimated_rows_per_outer_row: f64,
    /// WHERE-term indices already accounted for by this access path's row estimate.
    pub consumed_where_terms: BitSet<usize>,
    /// Table-type specific access method details.
    pub params: AccessMethodParams,
    /// Amphora (QT.5, T-QT.5.3; lane T19): the star filter `cost` is priced with, if any.
    pub star_filter: Option<crate::translate::plan::StarFilterPrice>,
}

/// Table‑specific details of how an [`AccessMethod`] operates.
#[derive(Debug, Clone)]
pub enum AccessMethodParams {
    BTreeTable {
        /// The direction of iteration for the access method.
        /// Typically this is backwards only if it helps satisfy an [OrderTarget].
        iter_dir: IterationDirection,
        /// The index that is being used, if any. For rowid based searches (and full table scans), this is None.
        index: Option<Arc<Index>>,
        /// True when this path needs a temporary index.
        /// The index is built after the planner chooses one plan.
        build_index: bool,
        /// The constraint references that are being used, if any.
        /// An empty list of constraint refs means a scan (full table or index);
        /// a non-empty list means a search.
        constraint_refs: Vec<RangeConstraintRef>,
    },
    VirtualTable {
        /// Index identifier returned by the table's `best_index` method.
        idx_num: i32,
        /// Optional index string returned by the table's `best_index` method.
        idx_str: Option<String>,
        /// Constraint descriptors passed to the virtual table’s `filter` method.
        /// Each corresponds to a column/operator pair from the WHERE clause.
        constraints: Vec<ConstraintInfo>,
        /// Information returned by the virtual table's `best_index` method
        /// describing how each constraint will be used.
        constraint_usages: Vec<ConstraintUsage>,
    },
    /// FROM-subquery scan. Coroutine-backed scans run forwards; materialized
    /// subqueries may also be scanned backwards when their intrinsic order
    /// matches the requested extremum order.
    Subquery { iter_dir: IterationDirection },
    /// The single row currently being expanded by a recursive CTE.
    RecursiveCteInput,
    /// Materialized subquery with an ephemeral index for seeking.
    /// The subquery results are materialized once into an ephemeral index,
    /// which can then be seeked using join conditions.
    MaterializedSubquery {
        /// The ephemeral index to build and seek into.
        index: Arc<Index>,
        /// The constraint references used for seeking.
        constraint_refs: Vec<RangeConstraintRef>,
        /// The direction to iterate the ephemeral index once positioned.
        iter_dir: IterationDirection,
    },
    HashJoin {
        /// The table to build the hash table from.
        build_table_idx: usize,
        /// The table to probe the hash table with.
        probe_table_idx: usize,
        /// Join key references - each entry contains the where_clause index and which side
        /// of the equality belongs to the build table. Supports expression-based join keys.
        join_keys: Vec<HashJoinKey>,
        /// Memory budget for the hash table in bytes.
        mem_budget: usize,
        /// Whether to store a filtered build input before building the hash table.
        materialize_build_input: bool,
        /// Whether to use a bloom filter on the probe side.
        use_bloom_filter: bool,
        /// Amphora (PL.5): the filter's false-positive rate per distinct build key
        /// (`bloom_filter_rate_per_key`).
        bloom_fp_per_key: f64,
        /// Join semantics: Inner, LeftOuter, or FullOuter.
        join_type: HashJoinType,
        /// QT.5 step 4 (lane qs5-21): by hash or by sort-merge.
        method: crate::translate::plan::HashJoinMethod,
    },
    /// Custom index method access (e.g., FTS).
    /// This variant is used when the optimizer determines that a custom index method
    /// should be used for table access in a join query.
    IndexMethod {
        /// The fully constructed IndexMethodQuery operation to apply to this table.
        query: IndexMethodQuery,
        /// Index in WHERE clause that was covered by this index method (if any).
        where_covered: Option<usize>,
    },
    /// Multi-index scan for OR-by-union or AND-by-intersection optimization.
    /// Used when a WHERE clause has OR/AND terms that can each use a different index.
    /// Example: WHERE a = 1 AND|OR b = 2 with separate indexes on a and b.
    MultiIndexScan {
        /// Each branch represents one term with its own index access.
        branches: Vec<MultiIndexBranchParams>,
        /// Index of the primary WHERE term.
        where_term_idx: usize,
        /// The set operation (Union for OR, Intersection for AND).
        set_op: SetOperation,
    },
    /// IN-list driven index seek.
    InSeek {
        index: Option<Arc<Index>>,
        affinity: Affinity,
        where_term_idx: usize,
    },
    /// Columnar granule scan over a table declared `COLUMNAR`, priced with zone-map skipping
    /// (`skipped_granules / total_granules`) and column projection; lowers to a table scan or
    /// rowid range seek without adding a new `Operation`/`Scan` variant.
    ColumnarScan {
        iter_dir: IterationDirection,
        constraint_refs: Vec<RangeConstraintRef>,
        skipped_granules: u64,
        total_granules: u64,
    },
}

/// Result of generic btree candidate selection before it is wrapped into a full
/// [`AccessMethod`].
pub(super) struct ChosenBtreeCandidate {
    pub(super) iter_dir: IterationDirection,
    pub(super) index: Option<Arc<Index>>,
    pub(super) constraint_refs: SmallVec<[RangeConstraintRef; 2]>,
    pub(super) base_row_count: RowCountEstimate,
    pub(super) cost: Cost,
}

/// Amphora: whether a table may be read whole for each row of the loops before it (PL.6,
/// `docs/design/planner.md`, "Decision (lane pl6)"). A table read whole beneath loops that can give
/// more than one row is read again for each of their rows, whatever its estimate said.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum WholeReads {
    /// The loops before this table give at most one row, or there are none: the read runs once.
    Allowed,
    /// The loops before this table can give more than one row: a seek, an automatic index or a
    /// hash join reads it instead, and a whole read stays only where none of them can.
    Refused,
}

/// Amphora: whether this access reads its B-tree table whole, by no key (a scan of the table or
/// of an index with no constraint seeking it): the read PL.6 keeps out of loops that can give
/// more than one row.
pub(super) fn reads_whole_table(method: &AccessMethod) -> bool {
    matches!(
        &method.params,
        AccessMethodParams::BTreeTable {
            build_index: false,
            constraint_refs,
            ..
        } if constraint_refs.is_empty()
    ) || matches!(
        &method.params,
        AccessMethodParams::ColumnarScan {
            constraint_refs,
            ..
        } if constraint_refs.is_empty()
    )
}

#[derive(Debug, Clone)]
pub(super) struct ChosenInSeekCandidate {
    pub(super) index: Option<Arc<Index>>,
    pub(super) affinity: Affinity,
    pub(super) constraint_idx: usize,
    pub(super) cost: Cost,
    pub(super) estimated_rows_per_outer_row: f64,
}

/// Describes what a caller needs to read from a branch-local scan.
///
/// Ordinary table access needs the scanned rows themselves, but multi-index
/// branches only harvest rowids into a RowSet and fetch full rows later.
/// Making this explicit avoids threading "mystery bool" flags through the cost
/// model.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum BranchReadMode {
    /// Cost the branch as if it only needs rowids from the scan.
    RowIdOnly,
    /// Cost the branch as a normal table/index access that may need full row data.
    FullRow,
}

/// Amphora: SQLite skip-scans an index only where ANALYZE found at least 18 rows sharing each value
/// of its first column (`whereLoopAddBtreeIndex`, `aiRowLogEst[1] >= 42`, 42 the LogEst of 18):
/// scanning 17 rows is almost always quicker than a seek, and extra seeks can cost far more.
const SKIP_SCAN_MIN_ROWS_PER_VALUE: u64 = 18;

/// Amphora: the constraint refs a skip-scan of `index` seeks with, past its first column, and how
/// many rows share a value of that column (`docs/design/planner.md`, decision 4). Only where
/// ANALYZE counted at least [SKIP_SCAN_MIN_ROWS_PER_VALUE] of them, the column is a plain ascending
/// one with its NULLs first, the index is not partial, and a constraint seeks the column after it.
fn skip_scan_refs(
    index: &Index,
    table: &JoinedTable,
    constraints: &[Constraint],
    refs: &[ConstraintRef],
    lhs_mask: &TableMask,
    table_idx: usize,
    analyze_stats: &AnalyzeStats,
) -> Option<(SmallVec<[RangeConstraintRef; 2]>, f64)> {
    let first = index.columns.first()?;
    if index.columns.len() < 2
        || index.where_clause.is_some()
        || first.expr.is_some()
        || first.order != SortOrder::Asc
        || first.effective_nulls_order() != ast::NullsOrder::First
    {
        return None;
    }
    let rows_per_value = *analyze_stats
        .table_stats(table.table.get_name())?
        .index_stats
        .get(&index.name)?
        .avg_rows_per_distinct_prefix
        .first()?;
    if rows_per_value < SKIP_SCAN_MIN_ROWS_PER_VALUE {
        return None;
    }
    // The refs on the columns after the first, as if those led the index.
    let after_first: SmallVec<[ConstraintRef; 4]> = refs
        .iter()
        .filter_map(|cref| {
            Some(ConstraintRef {
                index_col_pos: cref.index_col_pos.checked_sub(1)?,
                ..cref.clone()
            })
        })
        .collect();
    let mut usable =
        usable_constraints_for_lhs_mask(constraints, &after_first, lhs_mask, table_idx);
    if usable.is_empty() {
        return None;
    }
    for cref in usable.iter_mut() {
        cref.index_col_pos = cref.index_col_pos.checked_add(1)?;
    }
    Some((usable, rows_per_value as f64))
}

#[allow(clippy::too_many_arguments)]
/// Choose the best ordinary btree lookup candidate for one table under the
/// current join-order prefix.
///
/// This returns `None` if every forced candidate is unsafe for unmatched-right-row output.
pub(super) fn choose_best_btree_candidate(
    rhs_table: &JoinedTable,
    rhs_constraints: &TableConstraints,
    lhs_mask: &TableMask,
    rhs_table_idx: usize,
    maybe_order_target: Option<&OrderTarget>,
    row_goal: Option<RowGoal>,
    where_clause: &[WhereTerm],
    ready_where: &[(usize, usize)],
    schema: &Schema,
    available_indexes: &AvailableIndexes,
    analyze_stats: &AnalyzeStats,
    input_cardinality: f64,
    base_row_count: RowCountEstimate,
    params: &CostModelParams,
    whole_reads: WholeReads,
) -> Result<Option<ChosenBtreeCandidate>> {
    let keeps_right_rows = rhs_table
        .join_info
        .as_ref()
        .is_some_and(JoinInfo::keeps_right_rows);
    // Seed the baseline with a table scan only if a rowid candidate exists
    // (i.e. no INDEXED BY has removed it). Otherwise start at infinite cost
    // so the forced index candidate always wins.
    let has_rowid_candidate = rhs_constraints.candidates.iter().any(|c| c.index.is_none());
    let mut has_valid_candidate = false;
    let baseline_cost = if has_rowid_candidate {
        estimate_cost_for_scan_or_seek(
            None,
            &[],
            &[],
            input_cardinality,
            base_row_count,
            false,
            params,
            None,
        )
    } else {
        Cost(f64::MAX)
    };
    let baseline_where_work = if has_rowid_candidate && !ready_where.is_empty() {
        where_work_cost(
            *base_row_count,
            &BitSet::default(),
            ready_where,
            input_cardinality,
            params,
        )
    } else {
        Cost(0.0)
    };
    let mut best_ranked_cost = if has_rowid_candidate {
        Cost(baseline_cost.0 + baseline_where_work.0)
    } else {
        Cost(f64::MAX)
    };
    let mut best_choice = ChosenBtreeCandidate {
        iter_dir: IterationDirection::Forwards,
        index: None,
        constraint_refs: SmallVec::new(),
        base_row_count,
        cost: baseline_cost,
    };
    let mut best_adjusted_output = f64::MAX;
    let mut best_is_ordered = false;
    // Amphora (PL.6): where whole reads are refused, any candidate that seeks by a key ranks above
    // one that reads the table whole, whatever their costs; two of a kind compare by cost.
    let refused_whole = |whole: bool| whole_reads == WholeReads::Refused && whole;
    let mut best_is_whole = true;

    // Build a mask for the rhs table itself.
    let mut rhs_table_mask = TableMask::default();
    rhs_table_mask.set(rhs_table_idx)?;

    // Sorting this table's rows costs the same whichever candidate reads them: its rows after
    // every filter ready here, not the whole table (a 50-row seek must not be charged for
    // sorting 200,000 rows and lose to an ordered scan of all of them).
    let sort_cost = match maybe_order_target {
        Some(target) => {
            let ready = rhs_constraints.constraints.iter().filter(|c| {
                lhs_mask.contains_all_set_bits_of(&c.lhs_mask) || c.lhs_mask == rhs_table_mask
            });
            let rows = input_cardinality.max(1.0)
                * *base_row_count
                * constraints_selectivity(ready, &[], params);
            // Amphora: a sort, or a GROUP BY's probes and groups (`docs/design/planner.md`,
            // decision 7).
            crate::translate::optimizer::cost::order_cost(target, rows, params)
        }
        None => Cost(0.0),
    };

    // Estimate cost for each candidate index (including the rowid index) and
    // keep the best candidate. Amphora: an index whose first column no constraint
    // seeks is tried as a skip-scan too (`docs/design/planner.md`, decision 4).
    let trials = rhs_constraints.candidates.iter().flat_map(|candidate| {
        let usable_constraint_refs = usable_constraints_for_lhs_mask(
            &rhs_constraints.constraints,
            &candidate.refs,
            lhs_mask,
            rhs_table_idx,
        );
        let skip_scan = match &candidate.index {
            Some(index) if usable_constraint_refs.is_empty() && !keeps_right_rows => {
                skip_scan_refs(
                    index,
                    rhs_table,
                    &rhs_constraints.constraints,
                    &candidate.refs,
                    lhs_mask,
                    rhs_table_idx,
                    analyze_stats,
                )
            }
            _ => None,
        };
        iter::once((candidate, usable_constraint_refs, None))
            .chain(skip_scan.map(|(refs, rows_per_value)| (candidate, refs, Some(rows_per_value))))
    });
    for (candidate, usable_constraint_refs, skip_rows_per_value) in trials {
        // The unmatched-row pass reads expressions from the table cursor after
        // a full index scan ends. An expression-index cursor cannot supply
        // values to that pass. A constrained seek remains safe because the
        // expression is calculated from the matching table row.
        if keeps_right_rows
            && usable_constraint_refs.is_empty()
            && candidate
                .index
                .as_ref()
                .is_some_and(|index| index.is_expression_index())
        {
            continue;
        }
        has_valid_candidate = true;

        // Amphora: a WITHOUT ROWID table's primary key is the table's own B-tree, every column in
        // its records, so reading it costs no lookup behind it and its leaves hold the table's rows
        // (SQLite marks it covering: convertToWithoutRowidTable, pPk->isCovering).
        let table_primary_key = |index: &Index| {
            rhs_table
                .btree()
                .is_some_and(|btree| index.is_without_rowid_primary_key(&btree))
        };
        let index_info = match candidate.index.as_ref() {
            Some(index) if table_primary_key(index) => IndexInfo {
                unique: index.unique,
                covering: true,
                is_rowid: false,
                column_count: index.columns.len(),
                rows_per_leaf_page: params.rows_per_table_page,
            },
            Some(index) => IndexInfo {
                unique: index.unique,
                covering: rhs_table.index_is_covering(index),
                is_rowid: false,
                column_count: index.columns.len(),
                rows_per_leaf_page: index_rows_per_page(index, rhs_table, params),
            },
            // The table's own B-tree holds every column: read in rowid order, a page is read
            // once, never once as an index page and again as a table page.
            None => IndexInfo {
                unique: true,
                covering: true,
                is_rowid: true,
                column_count: 1,
                rows_per_leaf_page: params.rows_per_table_page,
            },
        };

        let (iter_dir, is_index_ordered) = if let Some(order_target) = maybe_order_target {
            // Reuse the same index-vs-order matching logic as final plan
            // validation, but allow any equality-constrained seek prefix to
            // be skipped here. Candidate scoring only needs to know whether
            // this specific access path can emit rows ordered after its seek
            // key; final global ORDER BY validation is stricter and only
            // skips globally constant prefixes.
            let all_same_direction = btree_access_order_consumed(
                rhs_table,
                IterationDirection::Forwards,
                candidate.index.as_deref(),
                &usable_constraint_refs,
                order_target,
                0,
                schema,
                EqualityPrefixScope::AnyEquality,
            )
            .consumed
                == order_target.columns.len();
            let all_opposite_direction = btree_access_order_consumed(
                rhs_table,
                IterationDirection::Backwards,
                candidate.index.as_deref(),
                &usable_constraint_refs,
                order_target,
                0,
                schema,
                EqualityPrefixScope::AnyEquality,
            )
            .consumed
                == order_target.columns.len();

            if all_same_direction {
                (IterationDirection::Forwards, true)
            } else if all_opposite_direction {
                (IterationDirection::Backwards, true)
            } else {
                (IterationDirection::Forwards, false)
            }
        } else {
            (IterationDirection::Forwards, false)
        };
        // A skip-scan reads forwards alone.
        let (iter_dir, is_index_ordered) = match (skip_rows_per_value, iter_dir) {
            (Some(_), IterationDirection::Backwards) => (IterationDirection::Forwards, false),
            _ => (iter_dir, is_index_ordered),
        };

        let analyze_ctx = AnalyzeCtx {
            rhs_table,
            index: candidate.index.as_ref(),
            stats: analyze_stats,
        };
        // For partial indexes, the index physically contains only the rows whose
        // values pass the index's WHERE clause. Discount the row count estimate
        // accordingly so the cost model recognizes the partial index as cheaper
        // than a full table scan.
        let candidate_base_row_count = match candidate
            .index
            .as_ref()
            .and_then(|idx| idx.where_clause.as_ref())
        {
            Some(where_expr) => {
                let selectivity = super::constraints::estimate_partial_index_where_selectivity(
                    where_expr.as_ref(),
                    rhs_table,
                    schema,
                    available_indexes,
                    params,
                )
                .clamp(1e-6, 1.0);
                RowCountEstimate::AnalyzeStats((*base_row_count * selectivity).max(1.0))
            }
            None => base_row_count,
        };
        let cost = match skip_rows_per_value {
            Some(rows_per_value) => estimate_skip_scan_cost(
                index_info,
                &rhs_constraints.constraints,
                &usable_constraint_refs,
                input_cardinality,
                candidate_base_row_count,
                rows_per_value,
                params,
            ),
            None => estimate_cost_for_scan_or_seek(
                Some(index_info),
                &rhs_constraints.constraints,
                &usable_constraint_refs,
                input_cardinality,
                candidate_base_row_count,
                is_index_ordered,
                params,
                Some(&analyze_ctx),
            ),
        };

        // Residual filter output adjustment (mirrors SQLite's whereLoopOutputAdjust).
        //
        // When two indexes have the same seek cost, the one whose seek
        // prerequisites already cover more residual WHERE constraints will
        // produce fewer output rows (because those residual filters can be
        // accounted for). This breaks ties correctly: a join-driven seek
        // like fromId=e1.toId (prereqs={e1}) can claim credit for the
        // constant residual label='requires', but a constant seek like
        // label='requires' (prereqs={}) cannot claim credit for the
        // join-dependent residual fromId=e1.toId.
        let loop_prereq_mask = {
            let mut mask = TableMask::default();
            for ucref in usable_constraint_refs.iter() {
                for idx in [
                    ucref.eq.as_ref().map(|e| e.constraint_pos),
                    ucref.lower_bound,
                    ucref.upper_bound,
                ]
                .into_iter()
                .flatten()
                {
                    let c = &rhs_constraints.constraints[idx];
                    mask = mask.iter().chain(c.lhs_mask.iter()).try_collect()?;
                }
            }
            mask
        };
        // Tables whose constraints this loop can account for: the loop's own
        // prerequisite tables plus the current table itself.
        let allowed_mask: TableMask = loop_prereq_mask
            .iter()
            .chain(rhs_table_mask.iter())
            .try_collect()?;

        // Collect which constraint positions are consumed by the index seek.
        let consumed: SmallVec<[usize; 8]> = usable_constraint_refs
            .iter()
            .flat_map(|ucref| {
                [
                    ucref.eq.as_ref().map(|e| e.constraint_pos),
                    ucref.lower_bound,
                    ucref.upper_bound,
                ]
                .into_iter()
                .flatten()
            })
            .collect();

        // Multiply selectivities of residual constraints whose prerequisites
        // are within the allowed mask (i.e. already satisfied by this loop).
        let residual_selectivity: f64 = rhs_constraints
            .constraints
            .iter()
            .enumerate()
            .filter(|(i, c)| {
                !consumed.contains(i)
                    && !c.implied
                    && c.usable
                    && c.outer_join_compatible
                    && allowed_mask.contains_all_set_bits_of(&c.lhs_mask)
                    && matches!(
                        c.operator,
                        ConstraintOperator::AstNativeOperator(ast::Operator::Equals)
                            | ConstraintOperator::AstNativeOperator(ast::Operator::Greater)
                            | ConstraintOperator::AstNativeOperator(ast::Operator::GreaterEquals)
                            | ConstraintOperator::AstNativeOperator(ast::Operator::Less)
                            | ConstraintOperator::AstNativeOperator(ast::Operator::LessEquals)
                    )
            })
            .map(|(_, c)| c.selectivity)
            .product();

        // Adjusted output: lower means the loop delivers fewer rows downstream.
        let adjusted_output = residual_selectivity;

        // Amphora: an index read in the query's order stops once it has the rows its LIMIT keeps,
        // so it reads the goal's rows over what the remaining terms keep of them, not its whole
        // range (decision 16; SQLite and PostgreSQL cost such a read to its row goal). A LIMIT
        // known only as the statement runs keeps the q-middle of its rows (decision 17).
        let cost = match (row_goal, is_index_ordered, skip_rows_per_value) {
            (Some(goal), true, None) if residual_selectivity > 0.0 => {
                let to_goal = estimate_ordered_cost_to_goal(
                    index_info,
                    &rhs_constraints.constraints,
                    &usable_constraint_refs,
                    input_cardinality,
                    candidate_base_row_count,
                    goal,
                    residual_selectivity,
                    params,
                    Some(&analyze_ctx),
                );
                if to_goal < cost {
                    to_goal
                } else {
                    cost
                }
            }
            _ => cost,
        };

        // Account for ready WHERE filter evaluation on each candidate's rows when
        // ranking scan vs index paths, matching `cost_with_where_work`. The returned
        // `best_choice.cost` remains pre-WHERE because callers add WHERE work once.
        let candidate_where_work = if ready_where.is_empty() {
            Cost(0.0)
        } else {
            let candidate_rows = if usable_constraint_refs.is_empty() {
                *candidate_base_row_count
            } else {
                estimate_rows_per_seek(
                    index_info,
                    &rhs_constraints.constraints,
                    &usable_constraint_refs,
                    candidate_base_row_count,
                    Some(&analyze_ctx),
                    params,
                )
            };
            let mut consumed_where = consumed_where_terms_from_constraint_refs(
                &rhs_constraints.constraints,
                &usable_constraint_refs,
            )?;
            if let Some(index) = partial_index(candidate.index.as_ref()) {
                consume_partial_index_predicate_terms(
                    &mut consumed_where,
                    index,
                    rhs_table,
                    where_clause,
                )?;
            }
            where_work_cost(
                candidate_rows,
                &consumed_where,
                ready_where,
                input_cardinality,
                params,
            )
        };
        let candidate_ranked = Cost(cost.0 + candidate_where_work.0);

        // Of an ordered and an unordered candidate, the unordered one pays for the sort,
        // whichever of the two came first; two of a kind compare as they are.
        let (candidate_total, best_total) = match (is_index_ordered, best_is_ordered) {
            (true, false) => (candidate_ranked, Cost(best_ranked_cost.0 + sort_cost.0)),
            (false, true) => (Cost(candidate_ranked.0 + sort_cost.0), best_ranked_cost),
            _ => (candidate_ranked, best_ranked_cost),
        };
        let costs_equal = (candidate_total.0 - best_total.0).abs() < 1e-9;
        let candidate_is_whole = usable_constraint_refs.is_empty();
        let better = match (
            refused_whole(candidate_is_whole),
            refused_whole(best_is_whole),
        ) {
            (false, true) => true,
            (true, false) => false,
            _ => {
                candidate_total < best_total
                    || (costs_equal && adjusted_output < best_adjusted_output - 1e-12)
            }
        };
        if better {
            best_ranked_cost = candidate_ranked;
            best_adjusted_output = adjusted_output;
            best_is_ordered = is_index_ordered;
            best_is_whole = candidate_is_whole;
            best_choice = ChosenBtreeCandidate {
                iter_dir,
                index: candidate.index.clone(),
                constraint_refs: usable_constraint_refs,
                base_row_count: candidate_base_row_count,
                cost,
            };
        }
    }

    // `best_choice` starts as a table scan even when INDEXED BY removed that choice.
    // Do not return that placeholder if all forced candidates were rejected.
    Ok(has_valid_candidate.then_some(best_choice))
}

fn consumed_where_terms_from_constraint_refs(
    constraints: &[Constraint],
    constraint_refs: &[RangeConstraintRef],
) -> Result<BitSet<usize>> {
    let mut consumed = BitSet::default();
    for cref in constraint_refs {
        for constraint_idx in [
            cref.eq.as_ref().map(|eq| eq.constraint_pos),
            cref.lower_bound,
            cref.upper_bound,
        ]
        .into_iter()
        .flatten()
        {
            let constraint = &constraints[constraint_idx];
            // Amphora: an implied bound leaves its term to filter (decision 3).
            if constraint.implied {
                continue;
            }
            consumed.set(constraint.where_clause_pos.0)?;
        }
    }
    Ok(consumed)
}

fn consume_partial_index_predicate_terms(
    consumed: &mut BitSet<usize>,
    index: &Index,
    rhs_table: &JoinedTable,
    where_clause: &[WhereTerm],
) -> Result<()> {
    let predicate_terms = partial_index_predicate_terms(index, rhs_table, where_clause)
        .ok_or_else(|| super::unproven_partial_index(index))?;
    for term_idx in predicate_terms {
        consumed.set(term_idx)?;
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
/// Evaluate whether an `IN (...)` predicate should replace the ordinary btree
/// access path with repeated equality seeks.
///
/// This is intentionally separate from `choose_best_btree_candidate()`: the
/// generic btree chooser reasons about a single continuous scan/seek over one
/// candidate, while `InSeek` emits a two-level loop that materializes the RHS
/// into an ephemeral cursor and performs one equality seek per RHS value.
/// Because of that execution shape, only rowid or the first column of an index
/// can drive `InSeek`, and the comparison collation must match the chosen
/// index's first-key collation.
pub(super) fn choose_best_in_seek_candidate(
    rhs_table: &JoinedTable,
    rhs_constraints: &TableConstraints,
    lhs_mask: &TableMask,
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    input_cardinality: f64,
    base_row_count: RowCountEstimate,
    params: &CostModelParams,
    best_cost: Cost,
    read_mode: BranchReadMode,
) -> Result<Option<ChosenInSeekCandidate>> {
    let Table::BTree(btree) = &rhs_table.table else {
        return Err(LimboError::InternalError(
            "consider_in_seek_access_method called on non-BTree table".into(),
        ));
    };

    let base = *base_row_count;
    let tree_depth = estimate_btree_depth(base, params.rows_per_table_page);
    let mut best_in_seek = None;
    let mut best_in_seek_cost = best_cost;
    let may_null_extend = table_references.outer_join_may_null_extend(rhs_table.internal_id);

    for candidate in rhs_constraints.candidates.iter() {
        let first_col_pos = candidate
            .index
            .as_ref()
            .and_then(|idx| idx.columns.first().map(|c| c.pos_in_table));

        let rowid_only = matches!(read_mode, BranchReadMode::RowIdOnly);
        let index_info = match candidate.index.as_ref() {
            Some(index) => IndexInfo {
                unique: index.unique,
                covering: rowid_only || rhs_table.index_is_covering(index),
                is_rowid: false,
                column_count: index.columns.len(),
                rows_per_leaf_page: index_rows_per_page(index, rhs_table, params),
            },
            None => IndexInfo {
                unique: true,
                covering: false,
                is_rowid: true,
                column_count: 1,
                rows_per_leaf_page: params.rows_per_table_page,
            },
        };

        for constraint in &rhs_constraints.constraints {
            let ConstraintOperator::In {
                not,
                estimated_values,
            } = constraint.operator
            else {
                continue;
            };
            if not
                || !constraint.outer_join_compatible
                || !lhs_mask.contains_all_set_bits_of(&constraint.lhs_mask)
            {
                continue;
            }

            // If an outer join can null-extend this table, a WHERE-clause IN
            // term must stay a plain filter so it also runs on the
            // null-extended rows; driving the seek from it would skip them
            // (#8753). ON-clause terms only define what a match is, so they
            // can still drive the seek.
            let term = &where_clause[constraint.where_clause_pos.0];
            if may_null_extend
                && term.origin.join_origin() != Some(JoinOrigin::Outer(rhs_table.internal_id))
            {
                continue;
            }

            let matches = if candidate.index.is_none() {
                constraint.is_rowid
            } else {
                !constraint.is_rowid
                    && constraint.table_col_pos.is_some()
                    && constraint.table_col_pos == first_col_pos
            };
            if !matches {
                continue;
            }

            // `open_loop` copies the chosen index collation onto the ephemeral
            // IN cursor. Reject mismatches here so a BINARY `IN` comparison
            // cannot silently become `NOCASE`/`RTRIM` just because the index is.
            if let (Some(index), Some(col_pos)) = (&candidate.index, constraint.table_col_pos) {
                let constrained_column = &rhs_table.table.columns()[col_pos];
                let table_collation = constrained_column.collation();
                let index_collation = index.columns[0].collation.unwrap_or_default();
                if table_collation != index_collation {
                    continue;
                }
                let idx_aff = constrained_column.affinity();
                if !constraint.satisfies_index_affinity(idx_aff) {
                    continue;
                }
            }

            let rows_per_seek = if (index_info.unique && index_info.column_count == 1)
                || candidate.index.is_none()
            {
                1.0
            } else {
                (base * params.sel_eq_indexed).sqrt().max(1.0)
            };
            let in_cost = estimate_index_cost(
                base,
                tree_depth,
                index_info,
                estimated_values * input_cardinality,
                rows_per_seek,
                params,
            );
            if in_cost >= best_in_seek_cost {
                continue;
            }

            let lhs_affinity = if let Some(col_pos) = constraint.table_col_pos {
                btree
                    .columns()
                    .get(col_pos)
                    .map(|col| col.affinity())
                    .unwrap_or(Affinity::Blob)
            } else {
                Affinity::Integer
            };
            let affinity = comparison_affinity(lhs_affinity, Affinity::None, None, None);
            best_in_seek_cost = in_cost;
            best_in_seek = Some(ChosenInSeekCandidate {
                index: candidate.index.clone(),
                affinity,
                constraint_idx: constraint.where_clause_pos.0,
                cost: in_cost,
                estimated_rows_per_outer_row: (constraint.selectivity * base).max(1.0),
            });
        }
    }

    Ok(best_in_seek)
}

#[allow(clippy::too_many_arguments)]
fn consider_in_seek_access_method(
    rhs_table: &JoinedTable,
    rhs_constraints: &TableConstraints,
    lhs_mask: &TableMask,
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    input_cardinality: f64,
    base_row_count: RowCountEstimate,
    params: &CostModelParams,
    best_cost: Cost,
) -> Result<Option<AccessMethod>> {
    choose_best_in_seek_candidate(
        rhs_table,
        rhs_constraints,
        lhs_mask,
        where_clause,
        table_references,
        input_cardinality,
        base_row_count,
        params,
        best_cost,
        BranchReadMode::FullRow,
    )?
    .map(|chosen| -> Result<AccessMethod> {
        Ok(AccessMethod {
            star_filter: None,
            cost: chosen.cost,
            estimated_rows_per_outer_row: chosen.estimated_rows_per_outer_row,
            consumed_where_terms: iter::once(chosen.constraint_idx).try_collect()?,
            params: AccessMethodParams::InSeek {
                index: chosen.index,
                affinity: chosen.affinity,
                where_term_idx: chosen.constraint_idx,
            },
        })
    })
    .transpose()
}

struct ColumnarScanInputs<'a> {
    rhs_table: &'a JoinedTable,
    rhs_constraints: &'a TableConstraints,
    best_access_method: &'a AccessMethod,
    where_clause: &'a [WhereTerm],
    input_cardinality: f64,
    base_row_count: RowCountEstimate,
    params: &'a CostModelParams,
    whole_reads: WholeReads,
    columnar_catalog: ColumnarCatalog<'a>,
}

/// Evaluates an `AccessMethodParams::ColumnarScan` candidate for a single-table `COLUMNAR`
/// aggregate when an exact column copy actually exists, costing real zone-map granule skipping
/// (`skipped_granules / total_granules`), column projection width, queued deltas, and measured
/// copy-vs-row scan rates via `column_path`.
fn consider_columnar_scan(inputs: ColumnarScanInputs<'_>) -> Result<Option<AccessMethod>> {
    let ColumnarScanInputs {
        rhs_table,
        rhs_constraints,
        best_access_method,
        where_clause,
        input_cardinality,
        base_row_count,
        params,
        whole_reads,
        columnar_catalog,
    } = inputs;
    if columnar_catalog.0.is_none() || whole_reads != WholeReads::Allowed || input_cardinality > 1.0
    {
        return Ok(None);
    }
    let Some(btree) = rhs_table.btree() else {
        return Ok(None);
    };
    if !btree.has_rowid || btree.root_page <= 0 {
        return Ok(None);
    }

    let (iter_dir, constraint_refs) = match &best_access_method.params {
        AccessMethodParams::BTreeTable {
            iter_dir,
            index: None,
            build_index: false,
            constraint_refs,
        } if !constraint_refs.is_empty() && !constraint_refs.iter().any(|r| r.eq.is_some()) => {
            (*iter_dir, constraint_refs.clone())
        }
        _ => (IterationDirection::Forwards, Vec::new()),
    };

    let mut pushed_where_terms =
        consumed_where_terms_from_constraint_refs(&rhs_constraints.constraints, &constraint_refs)?;
    let mut local_filters: Vec<&Constraint> = Vec::new();
    for constraint in &rhs_constraints.constraints {
        if !constraint.lhs_mask.is_empty() || !constraint.outer_join_compatible {
            continue;
        }
        if where_clause
            .get(constraint.where_clause_pos.0)
            .is_none_or(|term| term.consumed)
        {
            continue;
        }
        if matches!(
            constraint.operator,
            ConstraintOperator::AstNativeOperator(
                ast::Operator::Equals
                    | ast::Operator::Less
                    | ast::Operator::LessEquals
                    | ast::Operator::Greater
                    | ast::Operator::GreaterEquals
            )
        ) && (constraint.table_col_pos.is_some() || constraint.is_rowid)
        {
            pushed_where_terms.set(constraint.where_clause_pos.0)?;
            local_filters.push(constraint);
        }
    }

    let is_rowid_point = local_filters.iter().any(|c| {
        c.is_rowid
            && matches!(
                c.operator,
                ConstraintOperator::AstNativeOperator(ast::Operator::Equals)
            )
    });

    let local_selectivity = if local_filters.is_empty() {
        1.0
    } else {
        constraints_selectivity(local_filters.iter().copied(), &[], params).clamp(0.0, 1.0)
    };

    let zone_filters = crate::translate::parallel::columnar_zone_filters(
        &btree,
        rhs_table.internal_id,
        where_clause,
    );
    let rowid_alias = btree.get_rowid_alias_column().map(|(at, _)| at);
    let reals: Vec<usize> = btree
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, c)| c.affinity() == Affinity::Real)
        .map(|(at, _)| at)
        .collect();
    let Some(hint) =
        columnar_catalog.plan_hint(btree.root_page, rowid_alias, &reals, &zone_filters)
    else {
        return Ok(None);
    };
    if !hint.exact {
        return Ok(None);
    }

    let total_granules = hint.total_granules;
    let skipped_granules = hint.skipped_granules.min(total_granules);
    let granule_keep_ratio = if total_granules > 0 {
        let kept = total_granules.saturating_sub(skipped_granules);
        (kept as f64 / total_granules as f64).clamp(0.0, 1.0)
    } else {
        1.0
    };

    let table_rows = hint.rows.saturating_add(hint.queued) as f64;
    let shape = if is_rowid_point {
        column_path::Shape::Point
    } else if !constraint_refs.is_empty() {
        let range_sel = constraints_selectivity(
            constraint_refs
                .iter()
                .flat_map(|r| {
                    [
                        r.eq.as_ref().map(|e| e.constraint_pos),
                        r.lower_bound,
                        r.upper_bound,
                    ]
                    .into_iter()
                    .flatten()
                })
                .filter_map(|idx| rhs_constraints.constraints.get(idx)),
            &[],
            params,
        )
        .clamp(0.0, 1.0);
        column_path::Shape::Range {
            rows: (table_rows * range_sel).max(1.0),
        }
    } else {
        column_path::Shape::Whole
    };

    let copy_to_row_ratio = match (hint.copy_nanos_per_row, hint.rows_nanos_per_row) {
        (Some(copy_ns), Some(row_ns)) if row_ns > 0.0 && copy_ns.is_finite() => {
            let seek_ns = if params.cpu_cost_per_row > 0.0 {
                row_ns * (params.cpu_cost_per_rowid_seek / params.cpu_cost_per_row)
            } else {
                row_ns
            };
            let choice = column_path::choose(
                true,
                shape,
                table_rows,
                column_path::RowRates {
                    row: row_ns,
                    seek: seek_ns,
                },
                column_path::CopyView {
                    exact: hint.exact,
                    reads: (hint.rows as f64) * granule_keep_ratio,
                    queued: hint.queued as f64,
                    nanos_per_row: Some(copy_ns),
                },
            );
            if choice.path != column_path::Path::Copy {
                return Ok(None);
            }
            Some(copy_ns / row_ns)
        }
        _ if shape == column_path::Shape::Point => return Ok(None),
        _ => None,
    };

    let total_columns = btree.columns().len().max(1);
    let used_columns = rhs_table
        .col_used_mask
        .iter()
        .count()
        .clamp(1, total_columns);
    let queued_rows = hint.queued;

    let cost = estimate_columnar_scan_cost(
        *base_row_count,
        input_cardinality,
        ColumnarCostInfo {
            skipped_granules,
            total_granules,
            used_columns,
            total_columns,
            queued_rows,
            copy_to_row_ratio,
        },
        params,
    );
    let estimated_rows_per_outer_row = ((*base_row_count) * local_selectivity).max(1.0);

    Ok(Some(AccessMethod {
        star_filter: None,
        cost,
        estimated_rows_per_outer_row,
        consumed_where_terms: pushed_where_terms,
        params: AccessMethodParams::ColumnarScan {
            iter_dir,
            constraint_refs,
            skipped_granules,
            total_granules,
        },
    }))
}

/// Cost of evaluating ready `WHERE` conditions for a candidate returning `estimated_rows_per_outer_row`.
fn where_work_cost(
    estimated_rows_per_outer_row: f64,
    consumed_where_terms: &BitSet<usize>,
    ready_where: &[(usize, usize)],
    input_cardinality: f64,
    params: &CostModelParams,
) -> Cost {
    let used_steps: usize = ready_where
        .iter()
        .filter(|(term_idx, _)| consumed_where_terms.get(*term_idx))
        .map(|(_, step_count)| step_count)
        .sum();
    let remaining_steps: usize = ready_where
        .iter()
        .filter(|(term_idx, _)| !consumed_where_terms.get(*term_idx))
        .map(|(_, step_count)| step_count)
        .sum();
    let output_rows = input_cardinality * estimated_rows_per_outer_row;
    let used_rows = input_cardinality.max(output_rows);
    let work = used_rows * used_steps as f64 + output_rows * remaining_steps as f64;
    Cost(work * params.cpu_cost_per_where_step)
}

/// Add the cost of ready `WHERE` conditions.
fn cost_with_where_work(
    method: &AccessMethod,
    ready_where: &[(usize, usize)],
    input_cardinality: f64,
    params: &CostModelParams,
) -> Cost {
    method.cost
        + where_work_cost(
            method.estimated_rows_per_outer_row,
            &method.consumed_where_terms,
            ready_where,
            input_cardinality,
            params,
        )
}

pub(super) fn add_where_cost(
    method: &mut AccessMethod,
    ready_where: &[(usize, usize)],
    input_cardinality: f64,
    params: &CostModelParams,
) {
    method.cost = cost_with_where_work(method, ready_where, input_cardinality, params);
}

/// Replace the best method with `method` if it costs less, or, where whole reads are refused, if
/// the best reads the table whole (`method`, an automatic index, an IN seek or a multi-index read,
/// seeks by a key).
fn replace_if_cheaper(
    best_method: &mut AccessMethod,
    best_cost: &mut Cost,
    method: AccessMethod,
    ready_where: &[(usize, usize)],
    input_cardinality: f64,
    params: &CostModelParams,
    whole_reads: WholeReads,
) {
    let cost = cost_with_where_work(&method, ready_where, input_cardinality, params);
    let replaces_refused_whole_read =
        whole_reads == WholeReads::Refused && reads_whole_table(best_method);
    if cost < *best_cost || replaces_refused_whole_read {
        *best_method = method;
        *best_cost = cost;
    }
}

/// Return the best [AccessMethod] for a given join order.
#[allow(clippy::too_many_arguments)]
pub fn find_best_access_method_for_join_order(
    rhs_table: &JoinedTable,
    rhs_constraints: &TableConstraints,
    lhs_mask: &TableMask,
    join_order: &[JoinOrderMember],
    planning_context: JoinPlanningContext<'_>,
    where_clause: &[WhereTerm],
    ready_where: &[(usize, usize)],
    available_indexes: &AvailableIndexes,
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
    schema: &Schema,
    analyze_stats: &AnalyzeStats,
    input_cardinality: f64,
    base_row_count: RowCountEstimate,
    params: &CostModelParams,
    whole_reads: WholeReads,
) -> Result<Option<AccessMethod>> {
    match &rhs_table.table {
        Table::BTree(_) => find_best_access_method_for_btree(
            rhs_table,
            rhs_constraints,
            lhs_mask,
            join_order,
            planning_context.maybe_order_target,
            planning_context.allow_automatic_index,
            planning_context.row_goal,
            planning_context.sorted_fetches,
            planning_context.columnar_catalog,
            where_clause,
            ready_where,
            available_indexes,
            table_references,
            subqueries,
            schema,
            analyze_stats,
            input_cardinality,
            base_row_count,
            // Amphora (PL.7, T-PL.7.1): a table's reads cost its own pages.
            &params.for_table(rhs_table, analyze_stats),
            whole_reads,
        ),
        Table::Virtual(vtab) => find_best_access_method_for_vtab(
            vtab,
            &rhs_constraints.constraints,
            join_order,
            input_cardinality,
            base_row_count,
            params,
        ),
        Table::FromClauseSubquery(subquery) => find_best_access_method_for_subquery(
            rhs_table,
            subquery,
            rhs_constraints,
            join_order,
            planning_context,
            ready_where,
            schema,
            input_cardinality,
            base_row_count,
            params,
        ),
        Table::RecursiveCteInput(_) => Ok(Some(AccessMethod {
            star_filter: None,
            cost: estimate_cost_for_scan_or_seek(
                None,
                &[],
                &[],
                input_cardinality,
                RowCountEstimate::HardcodedFallback(1.0),
                false,
                params,
                None,
            ),
            estimated_rows_per_outer_row: 1.0,
            consumed_where_terms: Default::default(),
            params: AccessMethodParams::RecursiveCteInput,
        })),
    }
}

#[allow(clippy::too_many_arguments)]
/// Return the best B-tree access method, or `None` if `INDEXED BY` leaves no valid method.
fn find_best_access_method_for_btree(
    rhs_table: &JoinedTable,
    rhs_constraints: &TableConstraints,
    lhs_mask: &TableMask,
    join_order: &[JoinOrderMember],
    maybe_order_target: Option<&OrderTarget>,
    allow_automatic_index: bool,
    row_goal: Option<RowGoal>,
    sorted_fetches: bool,
    columnar_catalog: ColumnarCatalog<'_>,
    where_clause: &[WhereTerm],
    ready_where: &[(usize, usize)],
    available_indexes: &AvailableIndexes,
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
    schema: &Schema,
    analyze_stats: &AnalyzeStats,
    input_cardinality: f64,
    base_row_count: RowCountEstimate,
    params: &CostModelParams,
    whole_reads: WholeReads,
) -> Result<Option<AccessMethod>> {
    let rhs_table_idx = join_order.last().unwrap().original_idx;
    // Amphora: the goal holds only when every WHERE term left to evaluate is one of this table's
    // constraints, whose selectivity is known. A term the planner can't estimate could make an
    // ordered read reach its goal late or never, so it keeps the whole range's cost (decision 16).
    let row_goal = row_goal.filter(|_| {
        where_clause.iter().enumerate().all(|(pos, term)| {
            term.consumed
                || rhs_constraints
                    .constraints
                    .iter()
                    .any(|constraint| constraint.where_clause_pos.0 == pos)
        })
    });
    let Some(best) = choose_best_btree_candidate(
        rhs_table,
        rhs_constraints,
        lhs_mask,
        rhs_table_idx,
        maybe_order_target,
        row_goal,
        where_clause,
        ready_where,
        schema,
        available_indexes,
        analyze_stats,
        input_cardinality,
        base_row_count,
        params,
        whole_reads,
    )?
    else {
        return Ok(None);
    };

    let access_base_row_count = best.base_row_count;
    let estimated_rows_per_outer_row = if best.constraint_refs.is_empty() {
        *access_base_row_count
    } else {
        let index_info = match best.index.as_ref() {
            Some(index) => IndexInfo {
                unique: index.unique,
                covering: rhs_table.index_is_covering(index),
                is_rowid: false,
                column_count: index.columns.len(),
                rows_per_leaf_page: index_rows_per_page(index, rhs_table, params),
            },
            None => IndexInfo {
                unique: true,
                covering: true,
                is_rowid: true,
                column_count: 1,
                rows_per_leaf_page: params.rows_per_table_page,
            },
        };
        let analyze_ctx = AnalyzeCtx {
            rhs_table,
            index: best.index.as_ref(),
            stats: analyze_stats,
        };
        estimate_rows_per_seek(
            index_info,
            &rhs_constraints.constraints,
            &best.constraint_refs,
            access_base_row_count,
            Some(&analyze_ctx),
            params,
        )
    };
    let mut consumed_where_terms = consumed_where_terms_from_constraint_refs(
        &rhs_constraints.constraints,
        &best.constraint_refs,
    )?;
    if let Some(index) = partial_index(best.index.as_ref()) {
        consume_partial_index_predicate_terms(
            &mut consumed_where_terms,
            index,
            rhs_table,
            where_clause,
        )?;
    }
    let mut best_access_method = AccessMethod {
        star_filter: None,
        cost: best.cost,
        estimated_rows_per_outer_row,
        consumed_where_terms,
        params: AccessMethodParams::BTreeTable {
            iter_dir: best.iter_dir,
            index: best.index,
            build_index: false,
            constraint_refs: best.constraint_refs.into_vec(),
        },
    };
    let mut best_cost_with_filters =
        cost_with_where_work(&best_access_method, ready_where, input_cardinality, params);

    let keeps_right_rows = rhs_table
        .join_info
        .as_ref()
        .is_some_and(JoinInfo::keeps_right_rows);
    let uses_full_table_scan = matches!(
        &best_access_method.params,
        AccessMethodParams::BTreeTable {
            index: None,
            build_index: false,
            constraint_refs,
            ..
        } if constraint_refs.is_empty()
    );
    // Amphora (PL.6): a whole read the loops before it refuse, a scan of an index as well as of
    // the table, is replaced by any read that seeks by a key, at any cost.
    let whole_read_refused =
        |method: &AccessMethod| whole_reads == WholeReads::Refused && reads_whole_table(method);
    // SQLite does not build this temporary index for the right table of a RIGHT or FULL JOIN.
    // The unmatched-row pass must scan the preserved source after the main loop.
    if rhs_table.indexed.is_none()
        && (uses_full_table_scan || whole_read_refused(&best_access_method))
        && !lhs_mask.is_empty()
        && !keeps_right_rows
        && allow_automatic_index
    {
        let constraint_refs = usable_constraints_for_lhs_mask(
            &rhs_constraints.constraints,
            &rhs_constraints.temporary_index_terms,
            lhs_mask,
            rhs_table_idx,
        );
        if !constraint_refs.is_empty() {
            let column_count = rhs_table
                .columns()
                .iter()
                .enumerate()
                .filter(|(column_idx, _)| rhs_table.column_is_used(*column_idx))
                .count();
            let index_info = IndexInfo {
                unique: false,
                column_count,
                covering: true,
                is_rowid: false,
                rows_per_leaf_page: rows_per_leaf_page_for_index(
                    column_count,
                    rhs_table,
                    params.rows_per_table_page,
                ),
            };
            let rows_per_seek = estimate_rows_per_seek(
                index_info,
                &rhs_constraints.constraints,
                &constraint_refs,
                base_row_count,
                None,
                params,
            );
            let scan_cost = estimate_cost_for_scan_or_seek(
                None,
                &[],
                &[],
                1.0,
                base_row_count,
                false,
                params,
                None,
            );
            let build_cost = estimate_ephemeral_index_build_cost(
                *base_row_count,
                index_info.rows_per_leaf_page,
                params,
            );
            let seek_cost = estimate_ephemeral_index_probe_cost(
                input_cardinality,
                rows_per_seek,
                *base_row_count,
                index_info.rows_per_leaf_page,
                params,
            );
            let cost = scan_cost + build_cost + seek_cost;
            let temporary_index = AccessMethod {
                star_filter: None,
                cost,
                estimated_rows_per_outer_row: rows_per_seek,
                consumed_where_terms: consumed_where_terms_from_constraint_refs(
                    &rhs_constraints.constraints,
                    &constraint_refs,
                )?,
                params: AccessMethodParams::BTreeTable {
                    iter_dir: best.iter_dir,
                    index: None,
                    build_index: true,
                    constraint_refs: Vec::new(),
                },
            };
            replace_if_cheaper(
                &mut best_access_method,
                &mut best_cost_with_filters,
                temporary_index,
                ready_where,
                input_cardinality,
                params,
                whole_reads,
            );
        }
    }

    // An alternative must cost less than the best to be kept, unless the best is a refused whole
    // read, which any of them replaces.
    let alternative_cost_limit = |method: &AccessMethod, cost: Cost| {
        if whole_read_refused(method) {
            Cost(f64::MAX)
        } else {
            cost
        }
    };
    // Skip alternative access methods (columnar scan, in-seek, multi-index) when INDEXED BY or
    // NOT INDEXED is specified — the user explicitly requested a specific index or no index.
    if rhs_table.indexed.is_none() && rhs_table.btree().is_some_and(|b| b.has_rowid) {
        if let Some(columnar_method) = consider_columnar_scan(ColumnarScanInputs {
            rhs_table,
            rhs_constraints,
            best_access_method: &best_access_method,
            where_clause,
            input_cardinality,
            base_row_count,
            params,
            whole_reads,
            columnar_catalog,
        })? {
            replace_if_cheaper(
                &mut best_access_method,
                &mut best_cost_with_filters,
                columnar_method,
                ready_where,
                input_cardinality,
                params,
                whole_reads,
            );
        }

        if let Some(in_seek_method) = consider_in_seek_access_method(
            rhs_table,
            rhs_constraints,
            lhs_mask,
            where_clause,
            table_references,
            input_cardinality,
            base_row_count,
            params,
            alternative_cost_limit(&best_access_method, best_cost_with_filters),
        )? {
            let mut in_seek_method = in_seek_method;
            if let AccessMethodParams::InSeek { index, .. } = &in_seek_method.params {
                if let Some(index) = partial_index(index.as_ref()) {
                    consume_partial_index_predicate_terms(
                        &mut in_seek_method.consumed_where_terms,
                        index,
                        rhs_table,
                        where_clause,
                    )?;
                }
            }
            replace_if_cheaper(
                &mut best_access_method,
                &mut best_cost_with_filters,
                in_seek_method,
                ready_where,
                input_cardinality,
                params,
                whole_reads,
            );
        }

        // Multi-index scans do not record matched rowids for a RIGHT or FULL JOIN,
        // so the unmatched-row pass would emit matched right rows again.
        if keeps_right_rows {
            return Ok(Some(best_access_method));
        }

        if let Some(multi_idx_method) = consider_multi_index_union(
            rhs_table,
            where_clause,
            available_indexes,
            table_references,
            subqueries,
            schema,
            input_cardinality,
            base_row_count,
            params,
            alternative_cost_limit(&best_access_method, best_cost_with_filters),
            lhs_mask,
            analyze_stats,
        )? {
            replace_if_cheaper(
                &mut best_access_method,
                &mut best_cost_with_filters,
                multi_idx_method,
                ready_where,
                input_cardinality,
                params,
                whole_reads,
            );
        }

        if sorted_fetches {
            if let Some(sorted_fetch) = consider_sorted_fetch(
                rhs_table,
                rhs_constraints,
                &best_access_method,
                table_references,
                available_indexes,
                subqueries,
                schema,
                input_cardinality,
                base_row_count,
                params,
                alternative_cost_limit(&best_access_method, best_cost_with_filters),
                analyze_stats,
            )? {
                replace_if_cheaper(
                    &mut best_access_method,
                    &mut best_cost_with_filters,
                    sorted_fetch,
                    ready_where,
                    input_cardinality,
                    params,
                    whole_reads,
                );
            } else if maybe_order_target.is_none()
                && row_goal.is_none()
                && matches!(
                    &best_access_method.params,
                    AccessMethodParams::BTreeTable {
                        index: None,
                        build_index: false,
                        constraint_refs,
                        ..
                    } if constraint_refs.is_empty()
                )
            {
                // When unsorted random table lookups lost to a full table scan, a rowid-sorted
                // fetch over a non-covering secondary index can still beat the full scan.
                for candidate in &rhs_constraints.candidates {
                    let Some(index) = candidate.index.as_ref() else {
                        continue;
                    };
                    if index.index_method.is_some() || rhs_table.index_is_covering(index) {
                        continue;
                    }
                    let usable_constraint_refs = usable_constraints_for_lhs_mask(
                        &rhs_constraints.constraints,
                        &candidate.refs,
                        lhs_mask,
                        rhs_table_idx,
                    );
                    if usable_constraint_refs.is_empty() {
                        continue;
                    }
                    let mut consumed_where_terms = consumed_where_terms_from_constraint_refs(
                        &rhs_constraints.constraints,
                        &usable_constraint_refs,
                    )?;
                    if let Some(partial) = partial_index(Some(index)) {
                        consume_partial_index_predicate_terms(
                            &mut consumed_where_terms,
                            partial,
                            rhs_table,
                            where_clause,
                        )?;
                    }
                    let plain_candidate = AccessMethod {
                        star_filter: None,
                        cost: best_access_method.cost,
                        estimated_rows_per_outer_row: best_access_method
                            .estimated_rows_per_outer_row,
                        consumed_where_terms,
                        params: AccessMethodParams::BTreeTable {
                            iter_dir: IterationDirection::Forwards,
                            index: Some(index.clone()),
                            build_index: false,
                            constraint_refs: usable_constraint_refs.into_vec(),
                        },
                    };
                    if let Some(sorted_fetch) = consider_sorted_fetch(
                        rhs_table,
                        rhs_constraints,
                        &plain_candidate,
                        table_references,
                        available_indexes,
                        subqueries,
                        schema,
                        input_cardinality,
                        base_row_count,
                        params,
                        alternative_cost_limit(&best_access_method, best_cost_with_filters),
                        analyze_stats,
                    )? {
                        replace_if_cheaper(
                            &mut best_access_method,
                            &mut best_cost_with_filters,
                            sorted_fetch,
                            ready_where,
                            input_cardinality,
                            params,
                            whole_reads,
                        );
                    }
                }
            }
        }

        if !has_two_local_constraint_terms(rhs_constraints, where_clause) {
            return Ok(Some(best_access_method));
        }
        if let Some(multi_idx_and_method) = consider_multi_index_intersection(
            rhs_table,
            where_clause,
            available_indexes,
            table_references,
            subqueries,
            schema,
            input_cardinality,
            base_row_count,
            params,
            alternative_cost_limit(&best_access_method, best_cost_with_filters),
            lhs_mask,
            analyze_stats,
        )? {
            replace_if_cheaper(
                &mut best_access_method,
                &mut best_cost_with_filters,
                multi_idx_and_method,
                ready_where,
                input_cardinality,
                params,
                whole_reads,
            );
        }
    }

    Ok(Some(best_access_method))
}

fn has_two_local_constraint_terms(
    constraints: &TableConstraints,
    where_clause: &[WhereTerm],
) -> bool {
    let mut first_term = None;
    for constraint in &constraints.constraints {
        let term = constraint.where_clause_pos.0;
        if !constraint.lhs_mask.is_empty() || where_clause[term].consumed {
            continue;
        }
        if first_term.is_some_and(|first| first != term) {
            return true;
        }
        first_term = Some(term);
    }
    false
}

fn find_best_access_method_for_vtab(
    vtab: &VirtualTable,
    constraints: &[Constraint],
    join_order: &[JoinOrderMember],
    input_cardinality: f64,
    base_row_count: RowCountEstimate,
    params: &CostModelParams,
) -> Result<Option<AccessMethod>> {
    let vtab_constraints = convert_to_vtab_constraint(constraints, join_order)?;

    // TODO: get proper order_by information to pass to the vtab.
    // maybe encode more info on t_ctx? we need: [col_idx , is_descending]
    let best_index_result = vtab.best_index(&vtab_constraints, &[]);

    match best_index_result {
        Ok(index_info) => {
            if index_info.constraint_usages.len() != vtab_constraints.len() {
                return Err(LimboError::ExtensionError(format!(
                    "Constraint usage count mismatch (expected {}, got {})",
                    vtab_constraints.len(),
                    index_info.constraint_usages.len()
                )));
            }
            let has_row_estimate = index_info.estimated_rows != u32::MAX;
            let estimated_rows_per_outer_row = if has_row_estimate {
                f64::from(index_info.estimated_rows)
            } else {
                *base_row_count
            };
            // A row estimate includes each condition passed to the virtual table.
            // Do not apply the same row cut again in the join planner.
            let consumed_where_terms = if has_row_estimate {
                vtab_constraints
                    .iter()
                    .zip(&index_info.constraint_usages)
                    .filter(|(_, usage)| usage.argv_index.is_some())
                    .map(|(vtab_constraint, _)| {
                        constraints[vtab_constraint.index].where_clause_pos.0
                    })
                    .try_collect()?
            } else {
                BitSet::default()
            };
            Ok(Some(AccessMethod {
                star_filter: None,
                // TODO: Base cost on `IndexInfo::estimated_cost`.
                cost: estimate_cost_for_scan_or_seek(
                    None,
                    &[],
                    &[],
                    input_cardinality,
                    base_row_count,
                    false,
                    params,
                    None,
                ),
                estimated_rows_per_outer_row,
                consumed_where_terms,
                params: AccessMethodParams::VirtualTable {
                    idx_num: index_info.idx_num,
                    idx_str: index_info.idx_str,
                    constraints: vtab_constraints,
                    constraint_usages: index_info.constraint_usages,
                },
            }))
        }
        Err(ResultCode::ConstraintViolation) => Ok(None),
        Err(e) => Err(LimboError::from(e)),
    }
}

/// Return the one table read by an expression.
fn one_table_in_expr(expr: &ast::Expr) -> Option<TableInternalId> {
    let mut table = None;
    let mut has_more_than_one = false;
    let result = walk_expr(expr, &mut |e| {
        match e {
            ast::Expr::Column {
                table: found_table, ..
            }
            | ast::Expr::RowId {
                table: found_table, ..
            } => {
                if table.is_some_and(|table| table != *found_table) {
                    has_more_than_one = true;
                } else {
                    table = Some(*found_table);
                }
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    });
    result.ok()?;
    (!has_more_than_one).then_some(table).flatten()
}

/// Return the two tables used by one equal test.
pub(super) fn tables_in_equal_test(expr: &ast::Expr) -> Option<(TableInternalId, TableInternalId)> {
    let Ok(Some((left, operator, right))) = as_binary_components(expr) else {
        return None;
    };
    if !matches!(operator.as_ast_operator(), Some(ast::Operator::Equals)) {
        return None;
    }
    Some((one_table_in_expr(left)?, one_table_in_expr(right)?))
}

/// Find equal tests that a hash join can use.
///
/// Each side must read one table. This function does not mark a test as used.
fn find_hash_join_keys(
    build_table_id: TableInternalId,
    probe_table_id: TableInternalId,
    terms: impl Iterator<Item = (usize, TableInternalId, TableInternalId)>,
) -> SmallVec<[HashJoinKey; 2]> {
    let mut join_keys = SmallVec::new();

    for (where_idx, lhs_table, rhs_table) in terms {
        // Accept either orientation: build=probe or probe=build.
        let build_side = if lhs_table == build_table_id && rhs_table == probe_table_id {
            Some(BinaryExprSide::Lhs)
        } else if rhs_table == build_table_id && lhs_table == probe_table_id {
            Some(BinaryExprSide::Rhs)
        } else {
            None
        };

        if let Some(build_side) = build_side {
            join_keys.push(HashJoinKey {
                where_clause_idx: where_idx,
                build_side,
            });
        }
    }

    join_keys
}

/// Amphora (PL.5, `docs/design/planner.md`, "Decision (lane qs5-9)"): the false-positive rate
/// per distinct build key of a hash join's Bloom filter, or none where a filter costs more than
/// it saves. Every weight is the cost model's, learned per database:
/// - a probe row the filter passes is hashed and probed (`hash_cpu_cost + hash_lookup_cost`);
/// - a filter lookup, for every probe row, costs what calibration measured one to cost, the
///   key's hash included (`bloom_lookup_cost`, `learned_costs::Work::BloomProbe`);
/// - a filter bit is priced at the hash table's own memory: a build row's cost over its bits
///   (`(hash_cpu_cost + hash_insert_cost) / (8 · hash_bytes_per_row)`).
///
/// For `n` keys at rate `p` a filter holds `n·(-ln p)/ln²2` bits, and the probe rows that find no
/// match, `misses`, pay `p` of the probe; the total is least at `p = bit_cost·n / (ln²2 · misses
/// · probe_cost)`. The rate per key is that over `n`, so the filter is sized from the build's
/// measured keys when it ends (`FilterSizing`). The filter is chosen when the total with it,
/// lookups included, is below the misses' probes without it.
pub fn bloom_filter_rate_per_key(
    build_keys: f64,
    probe_rows: f64,
    matched_probe_rows: f64,
    params: &CostModelParams,
) -> Option<f64> {
    let probe_cost = params.hash_cpu_cost + params.hash_lookup_cost;
    match bloom_filter_rate_saving(
        build_keys,
        probe_rows,
        matched_probe_rows,
        probe_cost,
        0.0,
        params,
    ) {
        Some((rate_per_key, true)) => Some(rate_per_key),
        _ => None,
    }
}

/// The filter's rate per key as [bloom_filter_rate_per_key] finds it, for a filter whose misses
/// each save `probe_cost` and whose build adds `build_cost` beyond its bits (a star join's
/// dimension read once more, T-QT.5.3), and whether it pays: `None` when a cost isn't measured or
/// no rate under one is worth its bits.
pub fn bloom_filter_rate_saving(
    build_keys: f64,
    probe_rows: f64,
    matched_probe_rows: f64,
    probe_cost: f64,
    build_cost: f64,
    params: &CostModelParams,
) -> Option<(f64, bool)> {
    bloom_filter_costs(
        build_keys,
        probe_rows,
        matched_probe_rows,
        probe_cost,
        build_cost,
        params,
    )
    .map(|costs| (costs.rate_per_key, costs.with_filter < costs.without))
}

/// A Bloom filter's costs as [bloom_filter_rate_saving] weighs them.
#[derive(Debug, Clone, Copy)]
pub struct BloomFilterCosts {
    /// The rate per key the filter is sized at.
    pub rate_per_key: f64,
    /// Its false-positive rate at the build's keys.
    pub rate: f64,
    /// Its lookups, bits and build, and the probes of the misses it passes.
    pub with_filter: f64,
    /// The misses' probes with no filter.
    pub without: f64,
}

/// [bloom_filter_rate_saving]'s sizing, with the costs it compares: `None` when a cost isn't
/// measured or no rate under one is worth its bits.
pub fn bloom_filter_costs(
    build_keys: f64,
    probe_rows: f64,
    matched_probe_rows: f64,
    probe_cost: f64,
    build_cost: f64,
    params: &CostModelParams,
) -> Option<BloomFilterCosts> {
    let misses = (probe_rows - matched_probe_rows.max(0.0)).max(0.0);
    let lookup_cost = params.bloom_lookup_cost;
    let bit_cost =
        (params.hash_cpu_cost + params.hash_insert_cost) / (8.0 * params.hash_bytes_per_row);
    let measured = [build_keys, misses, probe_cost, bit_cost]
        .iter()
        .all(|v| v.is_finite() && *v > 0.0);
    if !measured || !lookup_cost.is_finite() || !build_cost.is_finite() || build_cost < 0.0 {
        return None;
    }
    let ln2_squared = std::f64::consts::LN_2 * std::f64::consts::LN_2;
    let rate_per_key = bit_cost / (ln2_squared * misses * probe_cost);
    let rate = rate_per_key * build_keys;
    if rate >= 1.0 {
        return None;
    }
    let bits = build_keys * -rate.ln() / ln2_squared;
    let with_filter =
        probe_rows * lookup_cost + misses * rate * probe_cost + bits * bit_cost + build_cost;
    let without = misses * probe_cost;
    Some(BloomFilterCosts {
        rate_per_key,
        rate,
        with_filter,
        without,
    })
}

/// Estimate the cost of a hash join between two tables.
///
/// The cost model accounts for:
/// - Build phase: Creating the hash table from the build side (one-time cost)
/// - Probe phase: Looking up each probe row in the hash table (one scan of probe table)
/// - Match phase: Visiting matching rows and scanning unmatched build rows
/// - Memory pressure: Additional IO cost if the hash table spills to disk
pub fn estimate_hash_join_cost(
    build_cardinality: f64,
    probe_cardinality: f64,
    rows_visited: f64,
    join_type: HashJoinType,
    mem_budget: usize,
    probe_multiplier: f64,
    params: &CostModelParams,
) -> Cost {
    // Estimate if the hash table will fit in memory based on actual row counts
    let estimated_hash_table_size =
        (build_cardinality as usize).saturating_mul(params.hash_bytes_per_row as usize);
    let will_spill = estimated_hash_table_size > mem_budget;

    // Build phase: hash and insert all rows from build table (one-time cost)
    // With real ANALYZE stats, this accurately reflects the actual build table size
    let build_cost = build_cardinality * (params.hash_cpu_cost + params.hash_insert_cost);

    let probe_scan_cost = estimate_scan_cost(probe_cardinality, probe_multiplier, params);
    let probe_hash_cost =
        probe_cardinality * (params.hash_cpu_cost + params.hash_lookup_cost) * probe_multiplier;
    let visit_cost = rows_visited * params.cpu_cost_per_row;
    let unmatched_build_cost = if join_type.keeps_unmatched_build_rows() {
        build_cardinality * params.cpu_cost_per_row
    } else {
        0.0
    };

    // Spill cost: if hash table exceeds memory budget, we need to write/read partitions to disk.
    // Grace hash join writes partitions and reads them back, so it's 2x the page IO.
    // Use page-based IO cost (rows / rows_per_page) rather than per-row IO.
    let spill_cost = if will_spill {
        let build_pages = (build_cardinality / params.rows_per_table_page).ceil();
        let probe_pages = (probe_cardinality / params.rows_per_table_page).ceil();
        // Write both sides to partitions, then read back: 2 * (build_pages + probe_pages)
        (build_pages + probe_pages) * 2.0 * probe_multiplier
    } else {
        0.0
    };

    Cost(
        build_cost
            + probe_scan_cost.0
            + probe_hash_cost
            + visit_cost
            + unmatched_build_cost
            + spill_cost,
    )
}

/// Amphora (QT.5, step 4, lane qs5-20): one input of a sort-merge join, for
/// [estimate_merge_join_cost].
#[derive(Debug, Clone, Copy)]
pub struct MergeInput {
    /// The rows it gives the merge in one pass.
    pub rows: f64,
    /// Rows a page of its table ([CostModelParams::for_table]), for the pages a spilled sort
    /// writes and reads back.
    pub rows_per_page: f64,
    /// Whether its read already gives its rows in the join keys' order (an index on them, or the
    /// rowid), so the merge reads them as they come and sorts nothing.
    pub ordered: bool,
}

impl MergeInput {
    /// What putting this input in key order costs: nothing when its read is ordered; otherwise a
    /// sort's comparisons (`estimate_sort_cpu_cost`), and, where its rows outgrow `mem_budget`,
    /// their pages written once and read back once. That is the sorter's own shape: it holds
    /// rows up to its buffer, writes each full buffer out as a sorted chunk, and merges every
    /// chunk in one pass through a heap (`vdbe/sorter.rs`, `Sorter::init_chunk_heap`), so a
    /// spilled row is written and read once whatever the number of chunks.
    fn sort_cost(&self, mem_budget: usize, params: &CostModelParams) -> Cost {
        if self.ordered {
            return Cost(0.0);
        }
        let rows = self.rows.max(0.0);
        let rows_per_page = self.rows_per_page.max(1.0);
        let row_bytes = params.page_bytes / rows_per_page;
        let spills = rows * row_bytes > mem_budget as f64;
        let spill_pages = if spills {
            2.0 * (rows / rows_per_page).ceil()
        } else {
            0.0
        };
        Cost(super::cost::estimate_sort_cpu_cost(rows, params).0 + spill_pages)
    }
}

/// Amphora (QT.5, step 4, lane qs5-20): the cost of a sort-merge join of `build` and `probe`, in
/// the same plan shape and units as [estimate_hash_join_cost], so the planner can weigh the two
/// at one choice point (`join.rs`, the hash join's candidate).
///
/// The cost model accounts for:
/// - Sort phase: each input not already in key order is sorted ([MergeInput]); the build side
///   once, as a hash join builds once, and the probe side on each of its `probe_multiplier`
///   passes.
/// - Probe scan: the probe table's pages and rows on each pass (`estimate_scan_cost`), as for a
///   hash join.
/// - Merge phase: one key comparison for each row either side gives, on each pass, at a sort's
///   cost a comparison (`sort_cpu_per_row`).
/// - Match phase: visiting matching rows (`rows_visited`), which includes the rows a run of equal
///   keys on one side gives for each equal row on the other; and, for joins that keep unmatched
///   build rows, each of those, which the merge meets in order and needs no pass of its own.
///
/// Unlike a hash join, nothing here is held whole in memory: a merge holds one run of equal keys
/// at a time, and a sort that outgrows `mem_budget` spills its pages rather than the join's.
pub fn estimate_merge_join_cost(
    build: MergeInput,
    probe: MergeInput,
    rows_visited: f64,
    join_type: HashJoinType,
    mem_budget: usize,
    probe_multiplier: f64,
    params: &CostModelParams,
) -> Cost {
    let passes = probe_multiplier.max(0.0);
    let build_sort = build.sort_cost(mem_budget, params).0;
    let probe_sort = probe.sort_cost(mem_budget, params).0 * passes;
    let probe_scan_cost = estimate_scan_cost(probe.rows, probe_multiplier, params);
    let merge_cost = (build.rows.max(0.0) + probe.rows.max(0.0)) * passes * params.sort_cpu_per_row;
    let visit_cost = rows_visited * params.cpu_cost_per_row;
    let unmatched_build_cost = if join_type.keeps_unmatched_build_rows() {
        build.rows.max(0.0) * params.cpu_cost_per_row
    } else {
        0.0
    };
    Cost(
        build_sort
            + probe_sort
            + probe_scan_cost.0
            + merge_cost
            + visit_cost
            + unmatched_build_cost,
    )
}

/// Amphora (QT.5, step 4, lane qs5-20): whether a sort-merge join's inputs come in its key order
/// already, the build side read by `build_read` and the probe side by the hash join's own read of
/// it, a forward scan of its table. The merge may lead with any of its keys, so it leads with the
/// one that leaves the most inputs ordered ([read_in_key_order]).
pub(super) fn merge_inputs_in_key_order(
    build_table: &JoinedTable,
    build_read: Option<&AccessMethod>,
    probe_table: &JoinedTable,
    join_keys: &[HashJoinKey],
    where_clause: &[WhereTerm],
) -> (bool, bool) {
    join_keys
        .iter()
        .map(|key| {
            (
                read_in_key_order(build_table, build_read, key.get_build_expr(where_clause)),
                read_in_key_order(probe_table, None, key.get_probe_expr(where_clause)),
            )
        })
        // Ordered as the count of sides in key order: both, then either, then neither.
        .max_by_key(|&(build, probe)| (build && probe, build || probe))
        .unwrap_or((false, false))
}

/// Whether `read` gives `table`'s rows in the order of `key`, its side of a join key: a forward
/// read of the table where the key is its rowid (`read` none is a forward scan of the table), or
/// of an index whose first column is the key's column, ascending in its default collation. A read
/// that seeks, builds an index or isn't a B-tree's gives no order a merge can rely on.
fn read_in_key_order(table: &JoinedTable, read: Option<&AccessMethod>, key: &ast::Expr) -> bool {
    let column = match key {
        ast::Expr::Column {
            table: id,
            column,
            is_rowid_alias,
            ..
        } if *id == table.internal_id => {
            if *is_rowid_alias {
                None
            } else {
                Some(*column)
            }
        }
        ast::Expr::RowId { table: id, .. } if *id == table.internal_id => None,
        _ => return false,
    };
    let rowid_order = column.is_none() && table.btree().is_some_and(|btree| btree.has_rowid);
    match read.map(|method| &method.params) {
        None => rowid_order,
        Some(AccessMethodParams::BTreeTable {
            iter_dir: IterationDirection::Forwards,
            index: None,
            build_index: false,
            constraint_refs,
        }) if constraint_refs.is_empty() => rowid_order,
        Some(AccessMethodParams::ColumnarScan {
            iter_dir: IterationDirection::Forwards,
            constraint_refs,
            ..
        }) if constraint_refs.is_empty() => rowid_order,
        Some(AccessMethodParams::BTreeTable {
            iter_dir: IterationDirection::Forwards,
            index: Some(index),
            build_index: false,
            constraint_refs,
        }) if constraint_refs.is_empty() => column.is_some_and(|column| {
            index.columns.first().is_some_and(|first| {
                first.expr.is_none()
                    && first.pos_in_table == column
                    && matches!(first.order, SortOrder::Asc)
                    && first.collation.is_none()
            })
        }),
        Some(_) => false,
    }
}

/// Try to create a hash join access method for joining two tables.
#[allow(clippy::too_many_arguments)]
pub fn try_hash_join_access_method(
    build_table: &JoinedTable,
    probe_table: &JoinedTable,
    build_table_idx: usize,
    probe_table_idx: usize,
    build_constraints: &TableConstraints,
    probe_constraints: &TableConstraints,
    where_clause: &mut [WhereTerm],
    equal_terms: impl Iterator<Item = (usize, TableInternalId, TableInternalId)>,
    max_distinct_build_keys: f64,
    build_cardinality: f64,
    probe_cardinality: f64,
    probe_multiplier: f64,
    subqueries: &[NonFromClauseSubquery],
    joined_tables: &[JoinedTable],
    params: &CostModelParams,
) -> Result<Option<AccessMethod>> {
    if probe_table
        .join_info
        .as_ref()
        .is_some_and(JoinInfo::keeps_right_rows)
    {
        return Ok(None);
    }
    let hash_join_type = hash_join_type(probe_table);

    if should_not_use_hash_join(build_table, probe_table, subqueries, joined_tables) {
        return Ok(None);
    }

    let join_keys = find_hash_join_keys(
        build_table.internal_id,
        probe_table.internal_id,
        equal_terms.filter(|(where_idx, _, _)| {
            // A LEFT JOIN can use only its own ON terms to decide which rows matched.
            // A semi or anti join gets its match terms from the EXISTS or NOT EXISTS subquery.
            matches!(
                hash_join_type,
                HashJoinType::Inner | HashJoinType::LeftAnti | HashJoinType::LeftSemi
            ) || where_clause[*where_idx].origin.join_origin()
                == Some(JoinOrigin::Outer(probe_table.internal_id))
        }),
    );
    tracing::debug!(
        build_table = build_table.table.get_name(),
        probe_table = probe_table.table.get_name(),
        join_key_count = join_keys.len(),
        "hash-join equi-join keys"
    );

    if join_keys.is_empty() {
        return Ok(None);
    }
    // Custom-collated equality depends on a connection-owned callback, so the
    // hash join planner cannot derive a stable hash/equality pair here.
    if join_keys.iter().any(|join_key| {
        expr_uses_custom_collation(join_key.get_build_expr(where_clause))
            || expr_uses_custom_collation(join_key.get_probe_expr(where_clause))
    }) {
        return Ok(None);
    }

    let probe_join_key_selectivity = join_keys
        .iter()
        .map(|key| {
            probe_constraints
                .constraints
                .iter()
                .find(|constraint| constraint.where_clause_pos.0 == key.where_clause_idx)
                .map_or(params.sel_eq_unindexed, |constraint| constraint.selectivity)
        })
        .product::<f64>();
    let rows_per_build_row = if hash_keys_cover_unique_build_key(
        build_table,
        build_constraints,
        &join_keys,
        where_clause,
    ) {
        probe_cardinality / max_distinct_build_keys.max(1.0)
    } else {
        probe_cardinality * probe_join_key_selectivity
    };
    let estimated_rows_per_outer_row = match hash_join_type {
        HashJoinType::Inner => rows_per_build_row,
        HashJoinType::LeftOuter => rows_per_build_row.max(1.0),
        HashJoinType::LeftAnti => 1.0,
        // Each build row goes on at most once, at its first match.
        HashJoinType::LeftSemi => rows_per_build_row.min(1.0),
        HashJoinType::FullOuter => rows_per_build_row
            .max(1.0)
            .max(probe_cardinality / build_cardinality.max(1.0)),
    };

    // A semi join still visits every matching pair to find each build row's first match.
    let visited_per_outer_row = match hash_join_type {
        HashJoinType::LeftSemi => rows_per_build_row,
        _ => estimated_rows_per_outer_row,
    };
    let cost = estimate_hash_join_cost(
        build_cardinality,
        probe_cardinality,
        build_cardinality * visited_per_outer_row * probe_multiplier,
        hash_join_type,
        params.statement_memory,
        probe_multiplier,
        params,
    );
    Ok(Some(AccessMethod {
        star_filter: None,
        cost,
        estimated_rows_per_outer_row,
        consumed_where_terms: join_keys
            .iter()
            .map(|key| key.where_clause_idx)
            .try_collect()?,
        params: AccessMethodParams::HashJoin {
            build_table_idx,
            probe_table_idx,
            join_keys: join_keys.into_vec(),
            mem_budget: params.statement_memory,
            materialize_build_input: false,
            use_bloom_filter: false,
            bloom_fp_per_key: 0.0,
            join_type: hash_join_type,
            method: crate::translate::plan::HashJoinMethod::Hash,
        },
    }))
}

/// Returns true if we should definitely not use a hash join.
///
/// Jump to the end of the function to see the list of conditions we check.
fn should_not_use_hash_join(
    build_table: &JoinedTable,
    probe_table: &JoinedTable,
    subqueries: &[NonFromClauseSubquery],
    joined_tables: &[JoinedTable],
) -> bool {
    let (Table::BTree(build_btree), Table::BTree(probe_btree)) =
        (&build_table.table, &probe_table.table)
    else {
        return true;
    };
    let both_sides_have_rowid = || -> bool { build_btree.has_rowid && probe_btree.has_rowid };
    let both_tables_are_the_same_table = || -> bool {
        // Avoid hash join on self-joins over the same underlying table: a nested-loop
        // with index seek is usually preferred and avoids double-buffering the table
        // in the hash table.
        probe_btree.root_page == build_btree.root_page
    };
    let has_indexed_by_directives = || -> bool {
        // Explicit INDEXED BY / NOT INDEXED directives must be honored. A hash join
        // bypasses the normal access-path selection for the build/probe pair, so it
        // would ignore the user's requested scan shape.
        build_table.indexed.is_some() || probe_table.indexed.is_some()
    };
    let build_side_is_semi_or_anti = || -> bool {
        // A semi or anti join's own table is only ever the probe side: a left anti hash join
        // emits unmatched build rows after the probe scan, and a left semi hash join emits a
        // build row at its first match (G6 step 5).
        build_table
            .join_info
            .as_ref()
            .is_some_and(|ji| ji.is_semi_or_anti())
    };
    let build_table_is_null_row = || -> bool {
        // Can't build from a NullRow'd table — the hash table would hold real data
        // even when the cursor is in NullRow mode.
        build_table
            .join_info
            .as_ref()
            .is_some_and(|ji| ji.is_outer())
    };
    let is_using_or_natural_join = || -> bool {
        // USING joins need their merged output column, which the hash join does not produce.
        build_table
            .join_info
            .as_ref()
            .is_some_and(|ji| !ji.using.is_empty())
            || probe_table
                .join_info
                .as_ref()
                .is_some_and(|ji| !ji.using.is_empty())
    };
    let some_correlated_subqueries_reference_the_joined_tables = || -> bool {
        subqueries
            .iter()
            .filter(|s| s.correlated)
            .filter_map(|s| {
                if let SubqueryState::Unevaluated { plan } = &s.state {
                    Some(plan)
                } else {
                    None
                }
            })
            .flatten()
            .flat_map(|plan| plan.used_outer_query_ref_ids())
            .any(|table_internal_id| {
                table_internal_id == build_table.internal_id
                    || table_internal_id == probe_table.internal_id
            })
    };

    let some_lateral_subqueries_read_tables_on_their_left = || -> bool {
        joined_tables
            .iter()
            .any(|table| table.join_info.as_ref().is_some_and(|ji| ji.lateral))
    };

    // we should not use a hash join if...
    !both_sides_have_rowid()
        || both_tables_are_the_same_table()
        || has_indexed_by_directives()
        || build_side_is_semi_or_anti()
        || build_table_is_null_row()
        || is_using_or_natural_join()
        || some_correlated_subqueries_reference_the_joined_tables()
        || some_lateral_subqueries_read_tables_on_their_left()
}

fn hash_join_type(probe_table: &JoinedTable) -> HashJoinType {
    if probe_table
        .join_info
        .as_ref()
        .is_some_and(|ji| ji.is_anti())
    {
        HashJoinType::LeftAnti
    } else if probe_table
        .join_info
        .as_ref()
        .is_some_and(|ji| ji.is_semi())
    {
        HashJoinType::LeftSemi
    } else if probe_table
        .join_info
        .as_ref()
        .is_some_and(|ji| ji.is_outer())
    {
        HashJoinType::LeftOuter
    } else {
        HashJoinType::Inner
    }
}

/// Return true when the hash keys contain one complete unique key from the build table.
fn hash_keys_cover_unique_build_key(
    build_table: &JoinedTable,
    build_constraints: &TableConstraints,
    join_keys: &[HashJoinKey],
    where_clause: &[WhereTerm],
) -> bool {
    let mut join_key_indices = SmallVec::<[usize; 4]>::new();
    for join_key in join_keys {
        match join_key.get_build_expr(where_clause) {
            ast::Expr::Column {
                table,
                is_rowid_alias,
                ..
            } if *table == build_table.internal_id => {
                if *is_rowid_alias {
                    return true;
                }
                join_key_indices.push(join_key.where_clause_idx);
            }
            ast::Expr::RowId { table, .. } if *table == build_table.internal_id => return true,
            _ => {}
        }
    }

    build_constraints.candidates.iter().any(|candidate| {
        candidate.index.as_ref().is_some_and(|index| {
            index.unique
                && index.where_clause.is_none()
                && !index.columns.is_empty()
                && index
                    .columns
                    .iter()
                    .enumerate()
                    .all(|(index_col_pos, column)| {
                        column.expr.is_none()
                            && candidate.refs.iter().any(|constraint_ref| {
                                constraint_ref.index_col_pos == index_col_pos
                                    && join_key_indices.contains(
                                        &build_constraints.constraints
                                            [constraint_ref.constraint_vec_pos]
                                            .where_clause_pos
                                            .0,
                                    )
                            })
                    })
        })
    })
}

/// Check whether a subquery's intrinsic row order (from its ORDER BY or
/// finalized inner scan) already satisfies the outer order target, and if so
/// in which direction.
///
/// Backwards iteration (`Last`/`Prev`) is only possible when
/// `table_materialization_required` is true — coroutine scans cannot be
/// reversed at runtime.
fn intrinsic_subquery_scan_direction(
    rhs_table: &JoinedTable,
    subquery: &FromClauseSubquery,
    maybe_order_target: Option<&OrderTarget>,
    table_materialization_required: bool,
    schema: &Schema,
) -> Option<IterationDirection> {
    let order_target = maybe_order_target?;
    let cols = &order_target.columns;

    let matches_forwards = subquery_intrinsic_order_consumed(
        rhs_table.internal_id,
        subquery,
        IterationDirection::Forwards,
        cols,
        schema,
    ) == cols.len();
    if matches_forwards {
        return Some(IterationDirection::Forwards);
    }

    let matches_backwards = table_materialization_required
        && subquery_intrinsic_order_consumed(
            rhs_table.internal_id,
            subquery,
            IterationDirection::Backwards,
            cols,
            schema,
        ) == cols.len();
    matches_backwards.then_some(IterationDirection::Backwards)
}

/// Find the best access method for a FROM clause subquery.
///
/// Uncorrelated FROM-subqueries can either stay as coroutine scans or be treated
/// like a table-backed row source with a synthesized ephemeral probe index. When
/// the latter is worthwhile, we materialize the subquery into an EphemeralTable
/// and later build the probe index lazily in the main-loop open phase.
#[expect(clippy::too_many_arguments)]
fn find_best_access_method_for_subquery(
    rhs_table: &JoinedTable,
    subquery: &FromClauseSubquery,
    rhs_constraints: &TableConstraints,
    join_order: &[JoinOrderMember],
    planning_context: JoinPlanningContext<'_>,
    ready_where: &[(usize, usize)],
    schema: &Schema,
    input_cardinality: f64,
    base_row_count: RowCountEstimate,
    params: &CostModelParams,
) -> Result<Option<AccessMethod>> {
    use super::constraints::ConstraintRef;
    let maybe_order_target = planning_context.maybe_order_target;

    let coroutine_scan_cost = estimate_cost_for_scan_or_seek(
        None,
        &[],
        &[],
        input_cardinality,
        base_row_count,
        false,
        params,
        None,
    );
    let subquery_cost = subquery.plan.estimated_cost().unwrap_or(0.0);
    let coroutine_reexecution_overhead =
        Cost((input_cardinality - 1.0).max(0.0) * *base_row_count * params.cpu_cost_per_seek);
    let coroutine_cost = coroutine_scan_cost
        + coroutine_reexecution_overhead
        + Cost(input_cardinality * subquery_cost);
    let table_materialization_required = subquery.requires_table_materialization();
    let can_direct_materialize_index = subquery.supports_direct_index_materialization();
    let scan_cost = if table_materialization_required {
        // Explicit MATERIALIZED hints and shared CTEs already produce a table-backed
        // row source. Scanning them behaves like rescanning cached rows, not rerunning
        // a coroutine body for each outer probe.
        coroutine_scan_cost + Cost(subquery_cost)
    } else {
        // The generic scan model treats repeated probes like cached rescans of a
        // row source. A coroutine-backed subquery is slightly more expensive: each
        // extra outer row reruns the subquery program instead of probing a
        // materialized result. Charge that extra work explicitly here.
        coroutine_cost
    };

    // Plans with outer-scope dependencies cannot be materialized once -
    // they must re-execute for each outer row. Use coroutine for these.
    // This check must come first because correlated CTEs should NOT share materialized data.
    if plan_has_outer_scope_dependency(&subquery.plan) {
        return Ok(Some(AccessMethod {
            star_filter: None,
            // Correlated subqueries always rerun for each outer row, even if the
            // enclosing CTE/subquery might otherwise be shareable.
            cost: coroutine_cost,
            estimated_rows_per_outer_row: *base_row_count,
            consumed_where_terms: Default::default(),
            params: AccessMethodParams::Subquery {
                iter_dir: IterationDirection::Forwards,
            },
        }));
    }

    // SQLite does not build an automatic index on the right side of a
    // RIGHT JOIN or FULL JOIN. The unmatched-row pass must scan that source.
    if rhs_table
        .join_info
        .as_ref()
        .is_some_and(JoinInfo::keeps_right_rows)
    {
        return Ok(Some(AccessMethod {
            star_filter: None,
            cost: scan_cost,
            estimated_rows_per_outer_row: *base_row_count,
            consumed_where_terms: Default::default(),
            params: AccessMethodParams::Subquery {
                iter_dir: IterationDirection::Forwards,
            },
        }));
    }

    // Build synthetic index columns from the constraints this materialized
    // subquery could probe. Because the index is ephemeral, we can order its
    // key columns to fit the chosen seek shape: equality columns first, then
    // range-only columns, then the remaining payload columns.
    let usable: Vec<(usize, &Constraint)> = rhs_constraints
        .constraints
        .iter()
        .enumerate()
        .filter(|(_, c)| {
            matches!(
                c.operator.as_ast_operator(),
                Some(
                    ast::Operator::Equals
                        | ast::Operator::Greater
                        | ast::Operator::GreaterEquals
                        | ast::Operator::Less
                        | ast::Operator::LessEquals
                )
            ) && c.can_drive_index_seek(&subquery.columns)
        })
        .collect();

    // For extremum (MIN/MAX) targets we can reuse the subquery's intrinsic
    // order as a plain scan when every usable constraint is on the extremum
    // column itself. Once other key columns participate, the direct table
    // scan no longer has a simple "walk from one end" shape.
    let extremum_constraints_compatible = maybe_order_target.is_some_and(|ot| ot.is_extremum())
        && match maybe_order_target
            .and_then(|ot| ot.columns.first())
            .map(|c| &c.target)
        {
            Some(ColumnTarget::Column(pos)) => {
                usable.iter().all(|(_, c)| c.table_col_pos == Some(*pos))
            }
            _ => false,
        };

    // Try to reuse the subquery's intrinsic row order (from its ORDER BY or
    // finalized inner scan) to satisfy the outer order target directly.
    // For non-extremum targets this only applies when there are no seek
    // constraints — with constraints, we fall through to the materialized
    // index path which has its own order-satisfaction logic.
    if extremum_constraints_compatible || usable.is_empty() {
        if let Some(iter_dir) = intrinsic_subquery_scan_direction(
            rhs_table,
            subquery,
            maybe_order_target,
            table_materialization_required,
            schema,
        ) {
            return Ok(Some(AccessMethod {
                star_filter: None,
                cost: scan_cost,
                estimated_rows_per_outer_row: *base_row_count,
                consumed_where_terms: Default::default(),
                params: AccessMethodParams::Subquery { iter_dir },
            }));
        }
    }

    if usable.is_empty() {
        return Ok(Some(AccessMethod {
            star_filter: None,
            cost: scan_cost,
            estimated_rows_per_outer_row: *base_row_count,
            consumed_where_terms: Default::default(),
            params: AccessMethodParams::Subquery {
                iter_dir: IterationDirection::Forwards,
            },
        }));
    }

    let usable_constraints: Vec<&Constraint> = usable.iter().map(|(_, c)| *c).collect();
    let key_col_positions = ordered_ephemeral_key_columns(&usable_constraints);
    if key_col_positions.is_empty() {
        return Ok(Some(AccessMethod {
            star_filter: None,
            cost: scan_cost,
            estimated_rows_per_outer_row: *base_row_count,
            consumed_where_terms: Default::default(),
            params: AccessMethodParams::Subquery {
                iter_dir: IterationDirection::Forwards,
            },
        }));
    }

    let key_col_pos_to_index_pos: HashMap<usize, usize> = key_col_positions
        .iter()
        .enumerate()
        .map(|(index_col_pos, table_col_pos)| (*table_col_pos, index_col_pos))
        .collect();

    // Map each usable constraint to a ConstraintRef
    let mut temp_constraint_refs: Vec<ConstraintRef> = usable
        .iter()
        .map(|(orig_idx, c)| {
            let table_col_pos = c.table_col_pos.expect("table_col_pos was Some above");
            let index_col_pos = *key_col_pos_to_index_pos
                .get(&table_col_pos)
                .expect("table_col_pos must exist in key_col_positions");
            ConstraintRef {
                constraint_vec_pos: *orig_idx,
                index_col_pos,
                sort_order: SortOrder::Asc,
                nulls_order: ast::NullsOrder::First,
            }
        })
        .collect();

    temp_constraint_refs.sort_by_key(|x| x.index_col_pos);

    // Filter to only constraints that can be used given the current join order
    let usable_constraint_refs = usable_constraints_for_join_order(
        &rhs_constraints.constraints,
        &temp_constraint_refs,
        join_order,
    )?;

    let has_search_constraints = !usable_constraint_refs.is_empty();
    if !has_search_constraints {
        tracing::trace!(
            table = rhs_table.table.get_name(),
            cost = ?scan_cost,
            "using coroutine subquery access because no usable seek constraints remain"
        );
        return Ok(Some(AccessMethod {
            star_filter: None,
            cost: scan_cost,
            estimated_rows_per_outer_row: *base_row_count,
            consumed_where_terms: Default::default(),
            params: AccessMethodParams::Subquery {
                iter_dir: IterationDirection::Forwards,
            },
        }));
    }

    let ephemeral_index =
        materialized_subquery_ephemeral_index(rhs_table, subquery, &key_col_positions)?;
    let (iter_dir, _is_index_ordered, order_satisfiability_bonus) =
        materialized_subquery_order_properties(
            rhs_table,
            &ephemeral_index,
            &usable_constraint_refs,
            maybe_order_target,
            schema,
            base_row_count,
            params,
        );

    let estimated_rows_per_outer_row =
        if grouped_subquery_lookup_is_unique(subquery, &usable_constraint_refs) {
            1.0
        } else {
            estimate_rows_per_seek(
                IndexInfo {
                    unique: false,
                    column_count: key_col_positions.len(),
                    covering: true,
                    is_rowid: false,
                    rows_per_leaf_page: params.rows_per_table_page,
                },
                &rhs_constraints.constraints,
                &usable_constraint_refs,
                base_row_count,
                None,
                params,
            )
        };
    let one_pass_scan_cost =
        estimate_cost_for_scan_or_seek(None, &[], &[], 1.0, base_row_count, false, params, None);
    let rows_per_leaf_page = rows_per_leaf_page_for_index(
        ephemeral_index.columns.len(),
        rhs_table,
        params.rows_per_table_page,
    );
    let append_build_cost =
        estimate_ephemeral_index_build_cost(*base_row_count, rows_per_leaf_page, params);
    let seek_setup_cost = if table_materialization_required || can_direct_materialize_index {
        // Both table-backed materialization and direct-index materialization avoid
        // the extra "scan table into probe index" pass. They differ in storage,
        // not in setup work.
        one_pass_scan_cost + append_build_cost
    } else {
        // Compound SELECTs and other table-backed materializations need two passes:
        // first produce the ephemeral table, then scan it once to build the probe
        // index used by SEARCH.
        one_pass_scan_cost + one_pass_scan_cost + append_build_cost
    };
    let seek_cost = estimate_ephemeral_index_probe_cost(
        input_cardinality,
        estimated_rows_per_outer_row,
        *base_row_count,
        rows_per_leaf_page,
        params,
    );
    let total_cost = Cost(subquery_cost) + seek_setup_cost + seek_cost;
    let scan_method = AccessMethod {
        star_filter: None,
        cost: scan_cost,
        estimated_rows_per_outer_row: *base_row_count,
        consumed_where_terms: Default::default(),
        params: AccessMethodParams::Subquery {
            iter_dir: IterationDirection::Forwards,
        },
    };
    let index_method = AccessMethod {
        star_filter: None,
        cost: total_cost,
        estimated_rows_per_outer_row,
        consumed_where_terms: consumed_where_terms_from_constraint_refs(
            &rhs_constraints.constraints,
            &usable_constraint_refs,
        )?,
        params: AccessMethodParams::MaterializedSubquery {
            index: ephemeral_index,
            constraint_refs: usable_constraint_refs,
            iter_dir,
        },
    };
    let scan_cost = cost_with_where_work(&scan_method, ready_where, input_cardinality, params);
    let index_cost = cost_with_where_work(&index_method, ready_where, input_cardinality, params);

    if index_cost >= scan_cost + order_satisfiability_bonus {
        Ok(Some(scan_method))
    } else {
        Ok(Some(index_method))
    }
}

/// A grouped query has at most one row for one full group key.
fn grouped_subquery_lookup_is_unique(
    subquery: &FromClauseSubquery,
    constraint_refs: &[RangeConstraintRef],
) -> bool {
    let Plan::Select(plan) = subquery.plan.as_ref() else {
        return false;
    };
    let Some(group_by) = &plan.group_by else {
        return false;
    };
    if group_by.exprs.is_empty() {
        return false;
    }

    group_by.exprs.iter().all(|group_expr| {
        plan.result_columns
            .iter()
            .position(|column| exprs_are_equivalent(&column.expr, group_expr))
            .is_some_and(|column_pos| {
                constraint_refs.iter().any(|constraint| {
                    constraint.table_col_pos == Some(column_pos) && constraint.eq.is_some()
                })
            })
    })
}

/// Describe the temporary index layout we would build on top of a materialized
/// subquery if the planner chooses a seekable access path.
///
/// This is planner metadata, not the runtime build step itself. The optimizer
/// needs this shape up front so it can reason about seek prefixes, order
/// coverage, and result-column remapping before any bytecode is emitted.
fn materialized_subquery_ephemeral_index(
    rhs_table: &JoinedTable,
    subquery: &FromClauseSubquery,
    key_col_positions: &[usize],
) -> Result<Arc<Index>> {
    let mut index_columns: crate::alloc::Vec<IndexColumn> =
        crate::alloc::Vec::try_with_capacity_ext(subquery.columns.len())?;
    let mut seen_col_positions = std::collections::HashSet::new();

    for &col_pos in key_col_positions {
        let column = subquery
            .columns
            .get(col_pos)
            .expect("key column position out of bounds for materialized subquery");
        if !seen_col_positions.insert(col_pos) {
            continue;
        }
        index_columns
            .push_within_capacity(IndexColumn {
                name: column.name.clone().unwrap_or_default(),
                order: SortOrder::Asc,
                nulls_order: None,
                pos_in_table: col_pos,
                collation: column.collation_opt(),
                default: column.default.clone(),
                expr: None,
            })
            .expect("subquery index columns vector was preallocated to subquery.columns.len()");
    }

    for (col_pos, column) in subquery.columns.iter().enumerate() {
        if seen_col_positions.contains(&col_pos) {
            continue;
        }
        index_columns
            .push_within_capacity(IndexColumn {
                name: column.name.clone().unwrap_or_default(),
                order: SortOrder::Asc,
                nulls_order: None,
                pos_in_table: col_pos,
                collation: column.collation_opt(),
                default: column.default.clone(),
                expr: None,
            })
            .expect("subquery index columns vector was preallocated to subquery.columns.len()");
    }

    Ok(Arc::new(Index {
        // Match the runtime autoindex naming so EQP and bytecode make it clear
        // that this is a synthetic probe/index-on-temp-table path.
        name: format!("ephemeral_subquery_{}", rhs_table.internal_id),
        columns: index_columns,
        unique: false,
        ephemeral: true,
        table_name: subquery.name.clone(),
        root_page: 0,
        where_clause: None,
        has_rowid: true,
        index_method: None,
        on_conflict: None,
        state: crate::schema::IndexState::Public,
    }))
}

/// Decide whether the synthetic materialized-subquery index would also satisfy
/// the requested order target, and if so in which direction.
///
/// The returned bonus is the estimated sorter work avoided by getting rows in
/// the right order directly from the temporary index.
fn materialized_subquery_order_properties(
    rhs_table: &JoinedTable,
    index: &Arc<Index>,
    constraint_refs: &[RangeConstraintRef],
    maybe_order_target: Option<&OrderTarget>,
    schema: &Schema,
    base_row_count: RowCountEstimate,
    params: &CostModelParams,
) -> (IterationDirection, bool, Cost) {
    let Some(order_target) = maybe_order_target else {
        return (IterationDirection::Forwards, false, Cost(0.0));
    };

    // Candidate scoring may ignore any equality-constrained prefix because a
    // seek fixes those columns to one value before iteration begins.
    let all_same_direction = btree_access_order_consumed(
        rhs_table,
        IterationDirection::Forwards,
        Some(index.as_ref()),
        constraint_refs,
        order_target,
        0,
        schema,
        EqualityPrefixScope::AnyEquality,
    )
    .consumed
        == order_target.columns.len();
    let all_opposite_direction = btree_access_order_consumed(
        rhs_table,
        IterationDirection::Backwards,
        Some(index.as_ref()),
        constraint_refs,
        order_target,
        0,
        schema,
        EqualityPrefixScope::AnyEquality,
    )
    .consumed
        == order_target.columns.len();

    if !(all_same_direction || all_opposite_direction) {
        return (IterationDirection::Forwards, false, Cost(0.0));
    }

    // Amphora: what the order saves: a sort, or a GROUP BY's probes and groups (decision 7).
    let order_bonus =
        crate::translate::optimizer::cost::order_cost(order_target, *base_row_count, params);
    (
        if all_same_direction {
            IterationDirection::Forwards
        } else {
            IterationDirection::Backwards
        },
        true,
        order_bonus,
    )
}

#[cfg(test)]
mod merge_join_cost_tests {
    //! Amphora (QT.5, step 4, lane qs5-20, T-QT.5.15): a sort-merge join's cost beside a hash
    //! join's.
    use super::{estimate_hash_join_cost, estimate_merge_join_cost, MergeInput};
    use crate::translate::optimizer::cost_params::DEFAULT_PARAMS;
    use crate::translate::plan::HashJoinType;

    fn input(rows: f64, ordered: bool) -> MergeInput {
        MergeInput {
            rows,
            rows_per_page: DEFAULT_PARAMS.rows_per_table_page,
            ordered,
        }
    }

    #[test]
    fn qt_5_15_merge_of_ordered_inputs_sorts_nothing() {
        let params = &DEFAULT_PARAMS;
        let cost = estimate_merge_join_cost(
            input(100.0, true),
            input(1_000.0, true),
            250.0,
            HashJoinType::Inner,
            usize::MAX,
            1.0,
            params,
        );
        let expected = 1_000.0 / params.rows_per_table_page
            + 1_000.0 * params.cpu_cost_per_row
            + 1_100.0 * params.sort_cpu_per_row
            + 250.0 * params.cpu_cost_per_row;
        assert!(
            (cost.0 - expected).abs() < 1e-9 * expected,
            "{} {expected}",
            cost.0
        );
    }

    #[test]
    fn qt_5_15_unordered_inputs_pay_their_sorts() {
        let params = &DEFAULT_PARAMS;
        let ordered = estimate_merge_join_cost(
            input(100.0, true),
            input(1_000.0, true),
            250.0,
            HashJoinType::Inner,
            usize::MAX,
            1.0,
            params,
        );
        let unordered = estimate_merge_join_cost(
            input(100.0, false),
            input(1_000.0, false),
            250.0,
            HashJoinType::Inner,
            usize::MAX,
            1.0,
            params,
        );
        let sorts = 100.0 * 100f64.log2() * params.sort_cpu_per_row
            + 1_000.0 * 1_000f64.log2() * params.sort_cpu_per_row;
        assert!(
            (unordered.0 - ordered.0 - sorts).abs() < 1e-9 * sorts,
            "{} {} {sorts}",
            unordered.0,
            ordered.0
        );
    }

    #[test]
    fn qt_5_15_a_sort_past_its_memory_writes_and_reads_its_pages_once() {
        let params = &DEFAULT_PARAMS;
        let rows = 100_000.0;
        let row_bytes = params.page_bytes / params.rows_per_table_page;
        let fits = (rows * row_bytes) as usize + 1;
        let cost_at = |mem_budget| {
            estimate_merge_join_cost(
                input(rows, false),
                input(0.0, true),
                0.0,
                HashJoinType::Inner,
                mem_budget,
                1.0,
                params,
            )
            .0
        };
        let pages = (rows / params.rows_per_table_page).ceil();
        let spilled = cost_at(fits - 2) - cost_at(fits);
        assert!(
            (spilled - 2.0 * pages).abs() < 1e-9 * pages,
            "{spilled} {pages}"
        );
    }

    #[test]
    fn qt_5_15_ordered_inputs_past_memory_cost_less_merged_than_hashed() {
        // The case a merge join exists for: both inputs come in key order and the build side
        // outgrows the hash table's memory, so a hash join spills both sides and a merge sorts
        // and spills nothing.
        let params = &DEFAULT_PARAMS;
        let (build, probe) = (1_000_000.0, 1_000_000.0);
        let mem_budget = (build * params.hash_bytes_per_row / 4.0) as usize;
        let hashed = estimate_hash_join_cost(
            build,
            probe,
            probe,
            HashJoinType::Inner,
            mem_budget,
            1.0,
            params,
        );
        let merged = estimate_merge_join_cost(
            input(build, true),
            input(probe, true),
            probe,
            HashJoinType::Inner,
            mem_budget,
            1.0,
            params,
        );
        assert!(merged.0 < hashed.0, "{} {}", merged.0, hashed.0);
    }

    #[test]
    fn qt_5_15_unordered_inputs_that_fit_cost_less_hashed_than_merged() {
        // The other side: neither input is ordered and the build fits, so the merge pays two
        // sorts a hash join doesn't.
        let params = &DEFAULT_PARAMS;
        let (build, probe) = (10_000.0, 1_000_000.0);
        let hashed = estimate_hash_join_cost(
            build,
            probe,
            probe,
            HashJoinType::Inner,
            usize::MAX,
            1.0,
            params,
        );
        let merged = estimate_merge_join_cost(
            input(build, false),
            input(probe, false),
            probe,
            HashJoinType::Inner,
            usize::MAX,
            1.0,
            params,
        );
        assert!(hashed.0 < merged.0, "{} {}", hashed.0, merged.0);
    }

    #[test]
    fn qt_5_15_unmatched_build_rows_are_met_in_the_merge() {
        let params = &DEFAULT_PARAMS;
        let cost_of = |join_type| {
            estimate_merge_join_cost(
                input(100.0, true),
                input(1_000.0, true),
                250.0,
                join_type,
                usize::MAX,
                1.0,
                params,
            )
            .0
        };
        let unmatched = cost_of(HashJoinType::LeftOuter) - cost_of(HashJoinType::Inner);
        let expected = 100.0 * params.cpu_cost_per_row;
        assert!(
            (unmatched - expected).abs() < 1e-9,
            "{unmatched} {expected}"
        );
    }

    #[test]
    fn qt_5_15_empty_inputs_cost_no_sort() {
        let params = &DEFAULT_PARAMS;
        let cost = estimate_merge_join_cost(
            input(0.0, false),
            input(0.0, false),
            0.0,
            HashJoinType::Inner,
            0,
            1.0,
            params,
        );
        assert!(cost.0.is_finite() && cost.0 >= 0.0, "{}", cost.0);
        let scan_only = super::estimate_scan_cost(0.0, 1.0, params).0;
        assert!((cost.0 - scan_only).abs() < 1e-9, "{} {scan_only}", cost.0);
    }
}
