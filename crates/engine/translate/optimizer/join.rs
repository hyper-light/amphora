use crate::{turso_assert_eq, turso_assert_greater_than};
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};

use smallvec::SmallVec;

thread_local! {
    /// The join search's time on this thread, for the baselines' JOB search time (goal 63c98840,
    /// bench/baselines/README.md): its nesting depth and the nanoseconds spent in
    /// [`compute_best_join_order_with_context`], a search inside another counted once, in the
    /// outermost.
    static SEARCH: std::cell::Cell<(u32, u64)> = const { std::cell::Cell::new((0, 0)) };
}

/// The nanoseconds this thread has spent searching for join orders since it started. A statement
/// is planned on the thread that prepares it, so the difference across one `Connection::prepare`
/// is that statement's search time, every query block's together.
pub fn join_search_ns() -> u64 {
    SEARCH.with(|s| s.get().1)
}

/// Counts the time from its making to its drop into [`SEARCH`], when it is the outermost.
struct SearchTimer {
    began: std::time::Instant,
}

impl SearchTimer {
    fn start() -> Self {
        SEARCH.with(|s| {
            let (depth, ns) = s.get();
            s.set((depth.saturating_add(1), ns));
        });
        Self {
            began: std::time::Instant::now(),
        }
    }
}

impl Drop for SearchTimer {
    fn drop(&mut self) {
        let took = u64::try_from(self.began.elapsed().as_nanos()).unwrap_or(u64::MAX);
        SEARCH.with(|s| {
            let (depth, ns) = s.get();
            let depth = depth.saturating_sub(1);
            s.set((
                depth,
                if depth == 0 {
                    ns.saturating_add(took)
                } else {
                    ns
                },
            ));
        });
    }
}

use amphora_engine_parser::ast::{Operator, SubqueryType, TableInternalId};

use super::{
    access_method::{
        add_where_cost, find_best_access_method_for_join_order, reads_whole_table, AccessMethod,
        WholeReads,
    },
    cardinality::JoinedSetRows,
    constraints::{usable_constraints_for_lhs_mask, TableConstraints},
    cost_params::CostModelParams,
    order::OrderTarget,
    AvailableIndexes, IndexMethodCandidate,
};
use crate::alloc::{TryClone, TursoIteratorExt};
use crate::translate::plan::BitSet;
use crate::{
    schema::Schema,
    stats::AnalyzeStats,
    translate::{
        expr::{expr_references_any_subquery, expr_references_subquery_id},
        optimizer::{
            access_method::{
                estimate_hash_join_cost, tables_in_equal_test, try_hash_join_access_method,
                AccessMethodParams,
            },
            cost::{
                constraints_selectivity, estimate_rows_per_seek,
                index_access_is_unique_point_lookup, index_rows_per_page, where_expr_steps,
                AnalyzeCtx, Cost, IndexInfo, RowCountEstimate, RowGoal,
            },
            order::{access_method_is_one_row, plan_satisfies_order_target},
        },
        plan::{
            HashJoinKey, HashJoinType, JoinInfo, JoinOrderMember, JoinOrigin, JoinType,
            JoinedTable, NonFromClauseSubquery, SubqueryOrigin, SubqueryState, TableReferences,
            WhereTerm,
        },
        planner::{expr_reads_an_outer_query, table_mask_from_expr, TableMask},
    },
    LimboError, Result,
};

/// Borrowed view of versioned storage handed into join planning so columnar scans can query
/// live granule counts and measured per-row scan rates without leaking storage internals.
#[derive(Clone, Copy)]
pub(crate) struct ColumnarCatalog<'a>(pub Option<&'a crate::storage::versioned::switch::Storage>);

impl std::fmt::Debug for ColumnarCatalog<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_tuple("ColumnarCatalog")
            .field(&self.0.is_some())
            .finish()
    }
}

impl ColumnarCatalog<'_> {
    pub(crate) fn plan_hint(
        self,
        root_page: i64,
        rowid_alias: Option<usize>,
        reals: &[usize],
        filters: &[crate::storage::versioned::columns::scan::Filter],
    ) -> Option<crate::storage::versioned::columns_sql::ColumnarPlanHint> {
        let storage = self.0?;
        let gen = storage.current_generation();
        gen.copies
            .plan_hint(root_page, &gen.db, rowid_alias, reals, filters)
    }
}

#[derive(Debug, Clone, Copy)]
/// Small bag of planner context that needs to flow through join enumeration.
///
/// Keeping this as a struct avoids threading more ad-hoc parameters through the
/// join planner as we add order-aware access path choices.
pub(crate) struct JoinPlanningContext<'a> {
    pub maybe_order_target: Option<&'a OrderTarget>,
    /// Stop growing a join plan after it costs more than another query form.
    pub cost_limit: Option<Cost>,
    /// Whether this table read may build an automatic index.
    pub allow_automatic_index: bool,
    /// Amphora: the join methods the connection allows (`Connection::set_join_methods`).
    pub join_methods: crate::JoinMethods,
    /// Amphora (QT.5, lane T19): the star filters the connection allows
    /// (`Connection::set_star_filters`), so the search prices those `lip::choose` keeps.
    pub star_filters: crate::StarFilters,
    /// Amphora: whether a sorted fetch may be planned (`Connection::set_sorted_fetches`).
    pub sorted_fetches: bool,
    /// Amphora: the rows a LIMIT (and OFFSET) leaves a one-table read to produce before it stops
    /// (`docs/design/planner.md` decisions 16 and 17), None when it reads to its end.
    pub row_goal: Option<RowGoal>,
    /// Amphora (PL.8): what sizes the exact search before the greedy one takes the join.
    pub search_budget: super::search_budget::SearchBudget,
    /// Amphora (PL.8, lane pl8-16): the order this query block's tables were read in when the
    /// statement was last planned, as positions in `joined_tables` (`JoinOrders`); None for a
    /// statement planned for the first time, or a block whose last plan was bushy.
    pub carried_order: Option<&'a [usize]>,
    /// Amphora (PL.8, lane pl8-16): how much more the carried order may cost than the search's best
    /// and still be kept, as a share of the best's cost: the weights' own error
    /// (`LearnedCosts::cost_margin`). A new plan replaces the cached one only when it is cheaper
    /// past what the weights' noise could explain, so a statement planned again on the same facts
    /// keeps its plan.
    pub carried_margin: f64,
    /// Amphora (PL.8, T-PL.8.14, lane pl8-20): whether a bushy pair's probe may be a LEFT JOIN's
    /// right table (`Connection::set_bushy_left_join_probes`, off by default).
    pub left_join_probes: bool,
    /// Live versioned storage handle for `AccessMethodParams::ColumnarScan` cost estimation.
    pub columnar_catalog: ColumnarCatalog<'a>,
}

impl<'a> JoinPlanningContext<'a> {
    /// Convenience constructor used by the default planner entrypoints and tests.
    #[cfg_attr(not(test), allow(dead_code))]
    fn default_with_order_target(maybe_order_target: Option<&'a OrderTarget>) -> Self {
        Self {
            maybe_order_target,
            cost_limit: None,
            allow_automatic_index: true,
            join_methods: crate::JoinMethods::ByCost,
            star_filters: crate::StarFilters::Off,
            sorted_fetches: false,
            row_goal: None,
            search_budget: super::search_budget::SearchBudget::FIXED,
            carried_order: None,
            carried_margin: 0.0,
            left_join_probes: false,
            columnar_catalog: ColumnarCatalog(None),
        }
    }
}

/// Amphora (PL.8, lane pl8-16): the join orders a statement's plan chose, one for each query block
/// the join search planned, keyed by the block's tables (their identifiers in FROM order). A plan
/// keeps them (`Program::join_orders`) and the statement hands them to its next plan when it plans
/// again (`Statement::reprepare`), so the search can weigh the order it ran before
/// (`JoinPlanningContext::carried_order`). Bounded by the statement's query blocks.
#[derive(Debug, Default)]
pub(crate) struct JoinOrders {
    chosen: parking_lot::Mutex<Vec<(Vec<String>, Vec<usize>)>>,
}

impl JoinOrders {
    /// Notes that the block of `tables` chose `order`; a block planned again within the same
    /// prepare (a cost-limited retry) replaces its earlier order.
    pub(crate) fn record(&self, tables: Vec<String>, order: Vec<usize>) {
        let mut chosen = self.chosen.lock();
        match chosen.iter_mut().find(|(key, _)| *key == tables) {
            Some(entry) => entry.1 = order,
            None => chosen.push((tables, order)),
        }
    }

    /// The order the block of `tables` chose, None if it wasn't planned or was planned bushy.
    pub(crate) fn get(&self, tables: &[String]) -> Option<Vec<usize>> {
        self.chosen
            .lock()
            .iter()
            .find(|(key, _)| key.as_slice() == tables)
            .map(|(_, order)| order.clone())
    }

    /// How many blocks noted an order.
    #[cfg(test)]
    pub(crate) fn len(&self) -> usize {
        self.chosen.lock().len()
    }
}

/// The key a query block's order is kept under (`JoinOrders`): its tables' identifiers in FROM
/// order.
pub(crate) fn join_order_key(joined_tables: &[JoinedTable]) -> Vec<String> {
    joined_tables.iter().map(|t| t.identifier.clone()).collect()
}

/// Amphora (PL.8, lane pl8-16): whether `order` reads every one of `num_tables` tables once, each
/// after the tables the conflict rules keep before it (`can_add_table_to_prefix`): a carried order
/// is planned only if the query block it is carried into can still run in it.
fn order_is_legal(
    order: &[usize],
    num_tables: usize,
    required_lhs_by_table: Option<&[TableMask]>,
    left_join_illegal_map: Option<&HashMap<usize, TableMask>>,
) -> Result<bool> {
    if order.len() != num_tables {
        return Ok(false);
    }
    let mut prefix = TableMask::default();
    for &table in order {
        if table >= num_tables
            || prefix.get(table)
            || !can_add_table_to_prefix(
                &prefix,
                table,
                required_lhs_by_table,
                left_join_illegal_map,
            )
        {
            return Ok(false);
        }
        prefix.set(table)?;
    }
    Ok(true)
}

/// Amphora (PL.8, lane pl8-16): the search's result with the carried plan in the best plan's
/// place where the best is not cheaper past the margin: `carried.cost <= best.cost * (1 + margin)`.
/// A best plan that kept the order target stays as the ordered plan, so the caller still weighs a
/// sort against it; `best_is_ordered` says it kept it (an unordered best is never passed off as
/// ordered, which would weigh a sort the plan still needs against the carried plan).
fn keep_carried(
    result: BestJoinOrderResult,
    carried: Option<JoinN>,
    margin: f64,
    best_is_ordered: bool,
) -> BestJoinOrderResult {
    let Some(carried) = carried else {
        return result;
    };
    let margin = if margin.is_finite() && margin > 0.0 {
        margin
    } else {
        0.0
    };
    // The search found the carried order itself: its own plan stands as it is.
    if result.best_plan.is_left_deep()
        && carried.table_numbers().eq(result.best_plan.table_numbers())
    {
        return result;
    }
    if carried.cost.0 > result.best_plan.cost.0 * (1.0 + margin) {
        return result;
    }
    tracing::debug!(
        target: "amphora::join_search",
        carried = carried.cost.0,
        best = result.best_plan.cost.0,
        margin,
        "the carried join order stands"
    );
    let best_ordered_plan = match (result.best_ordered_plan, best_is_ordered) {
        (Some(ordered), _) => Some(ordered),
        (None, true) => Some(result.best_plan),
        (None, false) => None,
    };
    BestJoinOrderResult {
        best_plan: carried,
        best_ordered_plan,
        filtered_table_rows: result.filtered_table_rows,
    }
}

// Upper bound on rowids to materialize for a hash build input.
// This is a safety limit, not a cost tuning parameter.
const MAX_MATERIALIZED_BUILD_ROWS: f64 = 200_000.0;

/// Estimate how much the remaining `WHERE` terms cut the row count.
///
/// Some callers skip a term because they need the count before that term runs.
fn constraint_output_multipliers(
    rhs_constraints: &TableConstraints,
    lhs_mask: &TableMask,
    rhs_self_mask: TableMask,
    consumed_where_terms: &BitSet<usize>,
    skipped_where_terms: &BitSet<usize>,
    where_clause: &[WhereTerm],
    params: &CostModelParams,
) -> f64 {
    constraints_selectivity(
        rhs_constraints.constraints.iter().filter(|constraint| {
            constraint
                .lhs_mask
                .iter()
                .all(|table| lhs_mask.get(table) || rhs_self_mask.get(table))
                && !consumed_where_terms.get(constraint.where_clause_pos.0)
                && !skipped_where_terms.get(constraint.where_clause_pos.0)
                && !where_clause[constraint.where_clause_pos.0].consumed
        }),
        &[],
        params,
    )
}

/// Count calls to each subquery when all of its outer tables have been read.
#[allow(clippy::too_many_arguments)]
fn count_subquery_calls_after_join(
    subqueries: &[NonFromClauseSubquery],
    joined_tables: &[JoinedTable],
    prior_tables: &TableMask,
    new_table_number: usize,
    outer_rows: f64,
    method: &AccessMethod,
    new_table_constraints: &TableConstraints,
    new_table_mask: TableMask,
    where_clause: &[WhereTerm],
    params: &CostModelParams,
) -> Result<SmallVec<[(TableInternalId, f64); 2]>> {
    let mut current_tables = prior_tables.clone();
    current_tables.set(new_table_number)?;

    let rows_before_filters = outer_rows * method.estimated_rows_per_outer_row;
    let mut subquery_calls = SmallVec::new();

    for subquery in subqueries.iter().filter(|subquery| subquery.correlated) {
        let SubqueryState::Unevaluated {
            plan: Some(inner_plan),
        } = &subquery.state
        else {
            continue;
        };
        let mut required_tables = TableMask::default();
        for table_id in inner_plan.used_outer_query_ref_ids() {
            let Some(table_number) = joined_tables
                .iter()
                .position(|table| table.internal_id == table_id)
            else {
                continue;
            };
            required_tables.set(table_number)?;
        }
        if required_tables.is_empty()
            || !current_tables.contains_all_set_bits_of(&required_tables)
            || prior_tables.contains_all_set_bits_of(&required_tables)
        {
            continue;
        }

        let first_subquery_term = where_clause.iter().enumerate().find_map(|(index, term)| {
            expr_references_subquery_id(&term.expr, subquery.internal_id).then_some(index)
        });
        // A WHERE term cannot cut the call count for a subquery in that term
        // or in an earlier term. Terms before it may cut the count.
        let skipped_where_terms: BitSet<usize> = if let Some(first) = first_subquery_term {
            (first..where_clause.len()).try_collect()?
        } else {
            Default::default()
        };
        let multiplier = constraint_output_multipliers(
            new_table_constraints,
            prior_tables,
            new_table_mask.clone(),
            &method.consumed_where_terms,
            &skipped_where_terms,
            where_clause,
            params,
        );
        let rows = rows_before_filters * multiplier;
        subquery_calls.push((subquery.internal_id, rows.max(1.0)));
    }

    Ok(subquery_calls)
}

#[derive(Clone)]
pub(super) struct CorrelatedSubqueryEstimate {
    pub subquery_id: TableInternalId,
    pub calls: f64,
    pub eval_after_table: Option<TableInternalId>,
}

/// Count subquery calls for the chosen join plan.
#[allow(clippy::too_many_arguments)]
pub(super) fn count_subquery_calls_for_plan(
    plan: &JoinN,
    access_methods: &[AccessMethod],
    constraints: &[TableConstraints],
    table_references: &TableReferences,
    where_clause: &[WhereTerm],
    subqueries: &[NonFromClauseSubquery],
    initial_input_cardinality: f64,
    params: &CostModelParams,
) -> Result<SmallVec<[CorrelatedSubqueryEstimate; 2]>> {
    if !subqueries.iter().any(|subquery| subquery.correlated) {
        return Ok(SmallVec::new());
    }
    let joined_tables = table_references.joined_tables();

    let mut estimates = SmallVec::<[CorrelatedSubqueryEstimate; 2]>::new();
    let mut prior_tables = TableMask::default();
    let mut input_cardinality = initial_input_cardinality;

    for (loop_index, (table_number, access_method_index)) in plan.data.iter().enumerate() {
        let method = &access_methods[*access_method_index];
        let mut table_mask = TableMask::default();
        table_mask.set(*table_number)?;
        let calls = count_subquery_calls_after_join(
            subqueries,
            joined_tables,
            &prior_tables,
            *table_number,
            input_cardinality,
            method,
            &constraints[*table_number],
            table_mask.clone(),
            where_clause,
            params,
        )?;
        for (subquery_id, calls) in calls {
            let mut estimate = CorrelatedSubqueryEstimate {
                subquery_id,
                calls,
                eval_after_table: None,
            };
            if subqueries
                .iter()
                .find(|subquery| subquery.internal_id == subquery_id)
                .is_some_and(|subquery| can_defer_where_subquery(subquery, where_clause))
            {
                let condition_of = semi_or_anti_join_of_terms(
                    plan,
                    table_references,
                    where_clause,
                    subqueries,
                    subquery_id,
                )?;
                for (later_loop, rows) in plan
                    .prefix_cardinalities
                    .iter()
                    .copied()
                    .enumerate()
                    .skip(loop_index + 1)
                {
                    // A loop after a semi or anti join whose condition the filter is cannot host
                    // it: the join's loop would take a row for its match with the filter not yet
                    // read, and leave by its early out whatever the filter then says.
                    if condition_of.is_some_and(|join_loop| later_loop > join_loop) {
                        break;
                    }
                    // A semi/anti join loop cannot host the filter: inside an
                    // anti join loop, a failed filter looks like a missing
                    // match, which emits the outer row instead of rejecting it.
                    let later_table = &joined_tables[plan.data[later_loop].0];
                    // Nor can a RIGHT or FULL JOIN's right table, or a loop after it: its unmatched
                    // rows run those loops again with the tables before it NULL, where the filter
                    // would reject them.
                    if later_table
                        .join_info
                        .as_ref()
                        .is_some_and(|join_info| join_info.keeps_right_rows())
                    {
                        break;
                    }
                    // Nor a table an index seeks by a term holding the subquery, or a loop after
                    // it: the seek's key, read before that table's loop, needs the value.
                    let seeks_by_it = plan
                        .data
                        .get(later_loop)
                        .and_then(|(_, method)| access_methods.get(*method))
                        .is_some_and(|method| {
                            where_clause.iter().enumerate().any(|(index, term)| {
                                method.consumed_where_terms.get(index)
                                    && expr_references_subquery_id(&term.expr, subquery_id)
                            })
                        });
                    if seeks_by_it {
                        break;
                    }
                    if later_table
                        .join_info
                        .as_ref()
                        .is_some_and(|join_info| join_info.is_semi_or_anti())
                    {
                        continue;
                    }
                    if rows < estimate.calls {
                        estimate.calls = rows.max(1.0);
                        estimate.eval_after_table = Some(later_table.internal_id);
                    }
                }
            }
            estimates.push(estimate);
        }
        // The rows the join search estimated after this table, which the calls of a subquery
        // evaluated after it follow.
        input_cardinality = plan
            .prefix_cardinalities
            .get(loop_index)
            .copied()
            .unwrap_or(input_cardinality);
        prior_tables.set(*table_number)?;
    }
    Ok(estimates)
}

/// The first loop whose semi or anti join is decided by a term holding the subquery: the term reads
/// that join's table, so it is the join's condition, unnested from its EXISTS or IN, and not a
/// filter of the rows it joins. None when no such term reads one.
fn semi_or_anti_join_of_terms(
    plan: &JoinN,
    table_references: &TableReferences,
    where_clause: &[WhereTerm],
    subqueries: &[NonFromClauseSubquery],
    subquery_id: TableInternalId,
) -> Result<Option<usize>> {
    let mut read = TableMask::default();
    for term in where_clause
        .iter()
        .filter(|term| expr_references_subquery_id(&term.expr, subquery_id))
    {
        read.union_with(&table_mask_from_expr(
            &term.expr,
            table_references,
            subqueries,
        )?)?;
    }
    Ok(plan.data.iter().position(|(table, _)| {
        read.get(*table)
            && table_references
                .joined_tables()
                .get(*table)
                .and_then(|table| table.join_info.as_ref())
                .is_some_and(JoinInfo::is_semi_or_anti)
    }))
}

fn can_defer_where_subquery(subquery: &NonFromClauseSubquery, where_clause: &[WhereTerm]) -> bool {
    if subquery.origin != SubqueryOrigin::SelectWhere
        || !matches!(subquery.query_type, SubqueryType::Exists { .. })
    {
        return false;
    }
    let mut found = false;
    for term in where_clause
        .iter()
        .filter(|term| expr_references_subquery_id(&term.expr, subquery.internal_id))
    {
        if term.origin.is_outer_join() {
            return false;
        }
        found = true;
    }
    found
}

/// Represents an n-ary join, anywhere from 1 table to N tables.
#[derive(Debug, Clone)]
pub struct JoinN {
    /// Tuple: (table_number, access_method_index)
    pub data: Vec<(usize, usize)>,
    /// The estimated number of rows returned by joining these n tables together.
    pub output_cardinality: f64,
    /// Estimated execution cost of this N-ary join.
    pub cost: Cost,
    /// Estimated output rows after each table access in `data`.
    pub prefix_cardinalities: Vec<f64>,
    /// PL.8: the joins whose inner side is itself a join, so the plan is a bushy tree; empty for a
    /// left-deep plan, where each table joins the tables before it one at a time. `data` lists the
    /// tables in the order their reads run; each `InnerJoin` names a run of them joined among
    /// themselves first, whose result joins the tables before the run.
    pub inner_joins: Vec<InnerJoin>,
}

/// PL.8: one join of a bushy plan whose inner side is a join: `data[start..end]` of a [JoinN] is
/// joined among itself first (with its own runs nested inside it), and its result is joined to
/// `data[..start]`. The runs of a plan nest or are disjoint, as a tree's subtrees do, so the tree is
/// the list of tables and these runs, read without recursion (CLAUDE.md §11).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InnerJoin {
    pub start: usize,
    pub end: usize,
}

/// PL.8: a node of a join tree, in an arena (`JoinN::tree`): a table read by an access method, or
/// the join of an outer node with an inner one.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum JoinTreeNode {
    /// The table at this position of `JoinN::data`.
    Table(usize),
    /// Indexes of the outer and the inner node in the arena.
    Join { outer: usize, inner: usize },
}

struct WhereTermInfo {
    table_mask: TableMask,
    extra_steps: usize,
    equal_tables: Option<(TableInternalId, TableInternalId, Option<TableInternalId>)>,
    /// The table whose constraint for the term is the most selective (ties to the first table by
    /// name; implied bounds and semi and anti joins' tables aside): every set holding the tables
    /// the term reads counts it there and only there; `None` when the term constrains no table.
    home_table: Option<usize>,
}

impl JoinN {
    pub fn table_numbers(&self) -> impl Iterator<Item = usize> + use<'_> {
        self.data.iter().map(|(table_number, _)| *table_number)
    }

    pub fn best_access_methods(&self) -> impl Iterator<Item = usize> + use<'_> {
        self.data
            .iter()
            .map(|(_, access_method_index)| *access_method_index)
    }

    /// PL.8: whether each table joins the tables before it one at a time (no inner side is a join).
    pub fn is_left_deep(&self) -> bool {
        self.inner_joins.is_empty()
    }

    /// PL.8: the plan as a join tree, in an arena whose last node is the root. A left-deep plan is
    /// the chain `((t0 ⋈ t1) ⋈ t2) ⋈ ...`; a run of `inner_joins` is a subtree on the inner side.
    /// Built on an explicit stack, without recursion: each open run keeps the node of the tables
    /// joined so far within it, and a run that ends joins its node as the inner side of the run (or
    /// the plan) around it. Runs that neither nest nor stay apart, or are shorter than two tables or
    /// past the list's end, are a typed error.
    pub fn tree(&self) -> Result<Vec<JoinTreeNode>> {
        let malformed = || LimboError::InternalError("PL.8: malformed bushy join plan".to_string());
        let mut runs: Vec<InnerJoin> = self.inner_joins.clone();
        runs.sort_by_key(|run| run.start);
        let mut nodes: Vec<JoinTreeNode> = Vec::with_capacity(self.data.len().saturating_mul(2));
        // The open runs: each with its start, its end and the node of its tables joined so far
        // (`None` before its first table). The bottom entry is the whole plan.
        let mut open: Vec<(usize, usize, Option<usize>)> = vec![(0, self.data.len(), None)];
        let mut next_run = runs.iter().peekable();
        for position in 0..self.data.len() {
            while let Some(run) = next_run.next_if(|run| run.start == position) {
                // A run starting where the run around it starts is that run's outer side, not
                // an inner one.
                let (enclosing_start, enclosing_end) =
                    open.last().map_or((0, 0), |(start, end, _)| (*start, *end));
                if run.start == enclosing_start
                    || run.end > enclosing_end
                    || run.end < run.start.saturating_add(2)
                {
                    return Err(malformed());
                }
                open.push((run.start, run.end, None));
            }
            nodes.push(JoinTreeNode::Table(position));
            let mut node = nodes.len().saturating_sub(1);
            // Join the table into the innermost run, then close every run that ends after it,
            // its result joining the run around it as an inner side.
            loop {
                let Some((_, end, joined)) = open.last_mut() else {
                    return Err(malformed());
                };
                node = match *joined {
                    None => node,
                    Some(outer) => {
                        nodes.push(JoinTreeNode::Join { outer, inner: node });
                        nodes.len().saturating_sub(1)
                    }
                };
                *joined = Some(node);
                if position.checked_add(1) != Some(*end) || open.len() == 1 {
                    break;
                }
                open.pop();
            }
        }
        if next_run.next().is_some() || open.len() != 1 {
            return Err(malformed());
        }
        Ok(nodes)
    }

    /// PL.8: the plan's tree as text, each table by its number and each join as `(outer inner)`:
    /// `(((0 1) 2) 3)` for a left-deep plan, `((0 1) (2 3))` for a bushy one. Walked on a stack.
    pub fn tree_text(&self) -> Result<String> {
        let nodes = self.tree()?;
        let mut text = String::new();
        let mut stack: Vec<Result<usize, &'static str>> = Vec::new();
        stack.extend(nodes.len().checked_sub(1).map(Ok));
        while let Some(item) = stack.pop() {
            match item.map(|node| nodes.get(node)) {
                Err(close) => text.push_str(close),
                Ok(Some(JoinTreeNode::Table(position))) => {
                    if let Some((table, _)) = self.data.get(*position) {
                        text.push_str(&table.to_string());
                    }
                }
                Ok(Some(JoinTreeNode::Join { outer, inner })) => {
                    text.push('(');
                    stack.extend([Err(")"), Ok(*inner), Err(" "), Ok(*outer)]);
                }
                Ok(None) => {}
            }
        }
        Ok(text)
    }
}

/// Join n-1 tables with the n'th table.
/// Returns None if the plan is worse than the provided cost upper bound or if no valid access method is found.
///
/// Hash-joins:
/// - We only consider hash join once there is a non-empty LHS.
/// - The build side is the most recently joined table (left-deep hash join); the RHS is the probe.
/// - We avoid hash-join shapes that would drop build-side filters unless we can preserve them
///   via materialized build rowids.
/// - Probe->build chaining is only allowed when the build input is materialized from the
///   join prefix; rebuilding from the full table would ignore prior join filters.
#[allow(clippy::too_many_arguments)]
fn join_lhs_and_rhs<'a>(
    lhs: Option<&JoinN>,
    set_rows: &mut JoinedSetRows<'_>,
    initial_input_cardinality: f64,
    rhs_table_reference: &JoinedTable,
    rhs_constraints: &'a TableConstraints,
    all_constraints: &'a [TableConstraints],
    base_table_rows: &[RowCountEstimate],
    join_order: &[JoinOrderMember],
    planning_context: JoinPlanningContext<'_>,
    access_methods_arena: &'a mut Vec<AccessMethod>,
    cost_upper_bound: Cost,
    joined_tables: &[JoinedTable],
    where_clause: &mut [WhereTerm],
    where_terms: &[WhereTermInfo],
    subqueries: &[NonFromClauseSubquery],
    index_method_candidates: &[IndexMethodCandidate],
    params: &CostModelParams,
    analyze_stats: &AnalyzeStats,
    available_indexes: &AvailableIndexes,
    table_references: &TableReferences,
    schema: &Schema,
) -> Result<Option<JoinN>> {
    // The input cardinality for this join is the output cardinality of the previous join.
    // For example, in a 2-way join, if the left table has 1000 rows, and the right table will return 2 rows for each of the left table's rows,
    // then the output cardinality of the join will be 2000.
    let input_cardinality = lhs.map_or(initial_input_cardinality, |l| l.output_cardinality);

    let rhs_table_number = join_order.last().unwrap().original_idx;
    let rhs_base_rows = base_table_rows
        .get(rhs_table_number)
        .copied()
        .unwrap_or_else(|| RowCountEstimate::hardcoded_fallback(params));
    let lhs_mask = match lhs {
        Some(lhs) => lhs.table_numbers().try_collect()?,
        None => TableMask::default(),
    };
    let mut joined_mask = lhs_mask.try_clone()?;
    joined_mask.set(rhs_table_number)?;
    let ready_where = ready_where_work(
        where_clause,
        where_terms,
        &joined_mask,
        rhs_table_number,
        rhs_table_reference.internal_id,
    );

    let Some(method) = find_best_access_method_for_join_order(
        rhs_table_reference,
        rhs_constraints,
        &lhs_mask,
        join_order,
        planning_context,
        where_clause,
        &ready_where,
        available_indexes,
        table_references,
        subqueries,
        schema,
        analyze_stats,
        input_cardinality,
        rhs_base_rows,
        params,
        WholeReads::Allowed,
    )?
    else {
        return Ok(None);
    };

    let lhs_cost = lhs.map_or(Cost(0.0), |l| l.cost);
    // If we have a previous table, consider hash join as an alternative
    let mut best_access_method = method;
    add_where_cost(
        &mut best_access_method,
        &ready_where,
        input_cardinality,
        params,
    );

    let has_join_constraint = lhs.is_some()
        && where_terms.iter().any(|term| {
            term.table_mask.get(rhs_table_number) && term.table_mask.intersects(&lhs_mask)
        });
    // Penalize cross products so we don't introduce a table before it can join.
    let cross_product_cost = (lhs.is_some() && !has_join_constraint).then(|| {
        let rhs_self_constraint_selectivity =
            build_self_constraint_selectivity(rhs_constraints, rhs_table_number);
        let effective_rhs_rows = (*rhs_base_rows) * rhs_self_constraint_selectivity;
        Cost(input_cardinality * effective_rhs_rows)
    });
    if let Some(cross_cost) = cross_product_cost {
        best_access_method.cost = best_access_method.cost + cross_cost;
    }

    // Amphora (PL.6, `docs/design/planner.md`, "Decision (lane pl6)"): the cheapest read of this
    // table reads it whole, and the loops before it can give more than one row, so it would be
    // read again for each of them. Any read that seeks by a key replaces it (an index, an IN seek,
    // an automatic index), and so does a hash join below, at any cost; it stays only where none
    // of them can read this table. A seek and a hash join are weighed by cost alone (QT.5,
    // T-QT.5.8).
    let whole_read_refused = lhs.is_some_and(|lhs| {
        reads_whole_table(&best_access_method)
            && !loops_give_at_most_one_row(lhs, access_methods_arena, None)
    });
    if whole_read_refused {
        if let Some(mut keyed) = find_best_access_method_for_join_order(
            rhs_table_reference,
            rhs_constraints,
            &lhs_mask,
            join_order,
            planning_context,
            where_clause,
            &ready_where,
            available_indexes,
            table_references,
            subqueries,
            schema,
            analyze_stats,
            input_cardinality,
            rhs_base_rows,
            params,
            WholeReads::Refused,
        )? {
            if !reads_whole_table(&keyed) {
                add_where_cost(&mut keyed, &ready_where, input_cardinality, params);
                if let Some(cross_cost) = cross_product_cost {
                    keyed.cost = keyed.cost + cross_cost;
                }
                best_access_method = keyed;
            }
        }
    }
    let best_is_refused_whole_read =
        |best: &AccessMethod| whole_read_refused && reads_whole_table(best);

    // Amphora (QT.5, T-QT.5.3; lane T19): the star filter this read would give a fact table the
    // loops before it read whole, priced as `lip::choose` then keeps it: the read on the fact
    // rows that pass the filter, plus the filter's build and checks.
    if let Some(lhs) = lhs.filter(|_| input_cardinality > 0.0) {
        let pass = set_rows.rows(&joined_mask) / input_cardinality;
        if let Some((cost, price)) = super::lip::price_read(
            planning_context.star_filters,
            joined_tables,
            where_clause,
            lhs,
            access_methods_arena.as_slice(),
            rhs_table_number,
            &best_access_method,
            pass,
            *rhs_base_rows,
            params,
        ) {
            tracing::debug!(target: "amphora::join_search", rhs_table = rhs_table_reference.table.get_name(), lhs_mask = ?lhs_mask, input_cardinality, pass, read_cost = best_access_method.cost.0, filtered_cost = cost.0, price = ?price, "T19: a read priced with the star filter it gives");
            best_access_method.cost = cost;
            best_access_method.star_filter = Some(price);
        }
    }

    // If we already have a non-empty LHS (at least one table has been joined),
    // consider a hash-join alternative for the current RHS. This is a left-deep
    // join: the last table in the LHS becomes the build side, and the new RHS
    // table is the probe side. We only allow hash joins when:
    //
    // - The would-be build table is accessed via a scan, or we can preserve its
    //   filters by materializing rowids.
    // - The probe table is not using a selective index seek we’d prefer to keep.
    // - The build table has no remaining constraints from prior tables that are
    //   not already consumed as hash-join keys in earlier hash joins.
    if let Some(lhs) = lhs {
        let rhs_table_idx = join_order.last().unwrap().original_idx;
        let last_lhs_table_idx = join_order[join_order.len() - 2].original_idx;
        let lhs_table_numbers: TableMask = lhs.table_numbers().try_collect()?;

        let rhs_builds_index = matches!(
            best_access_method.params,
            AccessMethodParams::BTreeTable {
                build_index: true,
                ..
            }
        );
        // The probe table must NOT be the build table of any earlier hash join,
        // otherwise we would need to re-probe a table that is already being
        // produced by a hash build.
        let arena = &access_methods_arena;
        let probe_table_is_prior_build = lhs.data.iter().any(|(_, am_idx)| {
            arena.get(*am_idx).is_some_and(|am| {
                if let AccessMethodParams::HashJoin {
                    build_table_idx, ..
                } = &am.params
                {
                    *build_table_idx == rhs_table_idx
                } else {
                    false
                }
            })
        });

        for build_table_idx in lhs_table_numbers {
            if build_table_idx != last_lhs_table_idx {
                continue;
            }
            let build_table = &joined_tables[build_table_idx];
            let build_has_rowid = build_table.btree().is_some_and(|btree| btree.has_rowid);
            let build_access_method = lhs
                .data
                .iter()
                .find(|(table_no, _)| *table_no == build_table_idx)
                .and_then(|(_, am_idx)| access_methods_arena.get(*am_idx));

            // A constrained build read must keep its selected rows.
            let build_access_method_uses_constraints = build_access_method.is_some_and(|method| {
                matches!(
                    &method.params,
                    AccessMethodParams::BTreeTable {
                        build_index,
                        constraint_refs,
                        ..
                    } if *build_index || !constraint_refs.is_empty()
                ) || matches!(
                    &method.params,
                    AccessMethodParams::ColumnarScan {
                        constraint_refs,
                        ..
                    } if !constraint_refs.is_empty()
                )
            });

            let build_constraints = &all_constraints[build_table_idx];
            let build_base_rows = base_table_rows
                .get(build_table_idx)
                .copied()
                .unwrap_or_else(|| RowCountEstimate::hardcoded_fallback(params));
            let build_self_selectivity =
                build_self_constraint_selectivity(build_constraints, build_table_idx);
            let build_cardinality = (*build_base_rows) * build_self_selectivity;
            let probe_cardinality = *rhs_base_rows;

            let prior_mask = {
                let mut mask = lhs_mask.try_clone()?;
                mask.clear(build_table_idx);
                mask
            };
            let prior_constraint_selectivity =
                build_prior_constraint_selectivity(build_constraints, &prior_mask);
            let probe_multiplier = if lhs.data.len() == 1 && lhs.data[0].0 == build_table_idx {
                1.0
            } else {
                let join_selectivity = prior_constraint_selectivity.clamp(0.0, 1.0);
                let denom = (build_cardinality * join_selectivity).max(1.0);
                (input_cardinality / denom).max(1.0)
            };

            // The build table must NOT have any constraints from prior tables that won't be
            // consumed as hash-join keys. When a table becomes a hash build table, its
            // cursor is exhausted after building. If there are constraints like
            // `prior.x = build.x` that aren't part of the build & probe hash join, they
            // can't be evaluated because the build cursor is no longer positioned.
            //
            // HOWEVER: If the constraint references only tables that are the BUILD side
            // of earlier hash joins where this proposed build table was the PROBE, then
            // that equality is already used as a hash-join key. In that case, when we
            // later SeekRowid into the build table for that earlier join, the cursor is
            // correctly positioned and the constraint is effectively "consumed".
            //
            // Example:
            // `SELECT... items JOIN products ON items.name = products.name JOIN order_items ON products.price = order_items.price`:
            // - First hash join: items(build) - products(probe)
            // - When considering: products(build) - order_items(probe)
            // - products has constraint from items, BUT items is build of an earlier hash join where products was probe
            // - So the constraint IS consumed, and products cursor IS positioned via SeekRowid
            // Get the set of tables that are build tables for hash joins where build_table_idx was probe
            let prior_hash_build_mask: TableMask = {
                let arena = &access_methods_arena;
                lhs.data
                    .iter()
                    .filter_map(|(_, am_idx)| {
                        arena.get(*am_idx).and_then(|am| {
                            if let AccessMethodParams::HashJoin {
                                build_table_idx: prior_build_table_idx,
                                probe_table_idx,
                                ..
                            } = &am.params
                            {
                                if *probe_table_idx == build_table_idx {
                                    Some(*prior_build_table_idx)
                                } else {
                                    None
                                }
                            } else {
                                None
                            }
                        })
                    })
                    .try_collect()?
            };

            let build_has_prior_constraints = {
                build_constraints.constraints.iter().any(|c| {
                    // Check if this constraint references prior tables that are NOT already
                    // handled by a hash join where we were the probe table
                    if !c.lhs_mask.intersects(&prior_mask) {
                        return false; // Constraint doesn't reference prior tables
                    }
                    // Check if ALL referenced prior tables are already hash-joined with us as probe
                    // If so, the constraint is consumed and we're OK
                    for table_idx in 0..64 {
                        if c.lhs_mask.get(table_idx)
                            && prior_mask.get(table_idx)
                            && !prior_hash_build_mask.get(table_idx)
                        {
                            // This prior table is NOT handled by a hash join, constraint not consumed
                            return true;
                        }
                    }
                    false // All referenced prior tables are hash-joined
                })
            };

            // If this build table was already a probe in a prior hash join, scanning it again
            // for a hash build would ignore the prior join filters. The planner disallows
            // probe-to-build chaining, even with materialization.
            let build_table_is_prior_probe = lhs.data.iter().any(|(_, am_idx)| {
                let arena = &access_methods_arena;
                arena.get(*am_idx).is_some_and(|am| {
                    if let AccessMethodParams::HashJoin {
                        probe_table_idx, ..
                    } = &am.params
                    {
                        *probe_table_idx == build_table_idx
                    } else {
                        false
                    }
                })
            });
            // Avoid probe->build chaining across outer-join boundaries.
            let prefix_has_outer = join_order
                .iter()
                .take(join_order.len().saturating_sub(1))
                .any(|member| member.is_outer);
            let chaining_across_outer = build_table_is_prior_probe && prefix_has_outer;

            // Hash joins are safe only if we won't drop build-side filters:
            // - If the build scan is unconstrained, we can build directly.
            // - If there are prior/self constraints, we need materialization to preserve them.
            // Full index scans are treated as unconstrained for hash-join eligibility.
            //
            // We intentionally do NOT (yet) allow a table that is already the probe side of
            // a hash join to become the build side of another hash join; the second hash join
            // would rebuild from ALL rows of the middle table, not just the matching rows from the first.
            let build_am_is_plain_table_scan = build_access_method.is_some_and(|method| {
                matches!(
                    &method.params,
                    AccessMethodParams::BTreeTable {
                        build_index,
                        constraint_refs,
                        ..
                    } if !build_index && constraint_refs.is_empty()
                ) || matches!(
                    &method.params,
                    AccessMethodParams::ColumnarScan {
                        constraint_refs,
                        ..
                    } if constraint_refs.is_empty()
                )
            });
            let build_read_is_in_seek = matches!(
                build_access_method.map(|method| &method.params),
                Some(AccessMethodParams::InSeek { .. })
            );
            let build_read_is_unique_seek = build_access_method.is_some_and(|method| {
                matches!(
                    &method.params,
                    AccessMethodParams::BTreeTable {
                        index,
                        build_index: false,
                        constraint_refs,
                        ..
                    } if index_access_is_unique_point_lookup(index.as_deref(), constraint_refs)
                )
            });
            // Rows from earlier tables can contain the same key many times.
            // Therefore, the number of distinct build keys cannot exceed either input.
            let max_distinct_build_keys = if lhs.data.len() > 1 && build_read_is_unique_seek {
                input_cardinality.min(*build_base_rows)
            } else {
                *build_base_rows
            };

            // The unmatched-right pass can set every earlier table cursor to NULL.
            // Hash materialization makes these values independent of that cursor state.
            let build_is_left_of_right_or_full_join =
                joined_tables.iter().skip(build_table_idx + 1).any(|table| {
                    table
                        .join_info
                        .as_ref()
                        .is_some_and(JoinInfo::keeps_right_rows)
                });

            // Amphora: with no ANALYZE statistics for the build table, its rows are the fallback's
            // guess, so a hash join that reads all of them isn't weighed against a search of that
            // table by a unique key from the probe table, the other order's index nested loop: the
            // search reads one row for each probe row whatever the table holds, as SQLite plans the
            // join (`docs/design/planner.md`, decision 11).
            let build_unique_key_search_without_statistics =
                matches!(build_base_rows, RowCountEstimate::HardcodedFallback(_)) && {
                    let mut probe_side_mask = prior_mask.try_clone()?;
                    probe_side_mask.set(rhs_table_idx)?;
                    build_constraints.candidates.iter().any(|candidate| {
                        let usable = usable_constraints_for_lhs_mask(
                            &build_constraints.constraints,
                            &candidate.refs,
                            &probe_side_mask,
                            build_table_idx,
                        );
                        index_access_is_unique_point_lookup(candidate.index.as_deref(), &usable)
                    })
                };

            // Eligibility gate: prefer nested-loop when uses a selective probe seek.
            // Probe->build chaining is only allowed when the
            // build input is materialized from the join prefix.
            // Amphora: one method only when the connection asks (QT.5);
            // the structural conditions below hold whichever it asks for.
            // PL.8's test hook pins the plan: loops in the FROM order and hash joins at the tables
            // it names, the last one unless it names others (`bushy_test_hook::PIN`).
            #[cfg(test)]
            let pinned = super::bushy_test_hook::PIN.with(std::cell::Cell::get);
            #[cfg(not(test))]
            let pinned = false;
            #[cfg(test)]
            let pinned_hash_here = pinned
                && super::bushy_test_hook::hash_join_pinned_at(rhs_table_idx, joined_tables.len());
            #[cfg(not(test))]
            let pinned_hash_here = false;
            let preferred_over_seek = if pinned {
                pinned_hash_here
            } else {
                match planning_context.join_methods {
                    crate::JoinMethods::ByCost | crate::JoinMethods::ByCostWithMerge => {
                        !build_unique_key_search_without_statistics
                    }
                    crate::JoinMethods::NestedLoopsOnly => false,
                    crate::JoinMethods::HashJoinsOnly | crate::JoinMethods::MergeJoinsOnly => true,
                }
            };
            let allow_hash_join = preferred_over_seek
                && !probe_table_is_prior_build
                && (!build_has_prior_constraints || build_has_rowid)
                && !chaining_across_outer
                && !build_is_left_of_right_or_full_join;

            tracing::debug!(
                lhs_table = build_table.table.get_name(),
                rhs_table = rhs_table_reference.table.get_name(),
                allow_hash_join,
                build_unique_key_search_without_statistics,
                rhs_builds_index,
                build_read_is_unique_seek,
                probe_table_is_prior_build,
                build_table_is_prior_probe,
                chaining_across_outer,
                build_am_is_plain_table_scan,
                build_has_rowid,
                build_is_left_of_right_or_full_join,
                "hash-join eligibility check"
            );
            if allow_hash_join {
                let lhs_constraints = build_constraints;
                // Amphora (PL.7): the probe table's scan costs its own pages; (QT.5, T-QT.5.7) a
                // hash entry holds a row of the build table.
                let hash_params = params
                    .for_table(rhs_table_reference, analyze_stats)
                    .with_hash_build(&params.for_table(build_table, analyze_stats));
                if let Some(hash_join_method) = try_hash_join_access_method(
                    build_table,
                    rhs_table_reference,
                    build_table_idx,
                    rhs_table_idx,
                    lhs_constraints,
                    rhs_constraints,
                    where_clause,
                    where_terms.iter().enumerate().filter_map(|(index, term)| {
                        let (left, right, owner) = term.equal_tables?;
                        // An outer join condition belongs to that join only.
                        owner
                            .is_none_or(|owner| owner == rhs_table_reference.internal_id)
                            .then_some((index, left, right))
                    }),
                    max_distinct_build_keys,
                    build_cardinality,
                    probe_cardinality,
                    probe_multiplier,
                    subqueries,
                    joined_tables,
                    &hash_params,
                )? {
                    let mut hash_join_method = hash_join_method;
                    let mut hash_join_allowed = true;
                    let AccessMethodParams::HashJoin { mem_budget, .. } = hash_join_method.params
                    else {
                        return Err(LimboError::InternalError(
                            "a hash join's access method has no hash join parameters".to_string(),
                        ));
                    };
                    if let AccessMethodParams::HashJoin {
                        materialize_build_input,
                        use_bloom_filter,
                        bloom_fp_per_key,
                        join_keys,
                        join_type,
                        method,
                        ..
                    } = &mut hash_join_method.params
                    {
                        // Amphora (PL.6): unless the build input holds the loops before the
                        // build table, the probe table is read whole once for each of their rows;
                        // it is materialized from them where they can give more than one row,
                        // so the probe is read once.
                        let probe_read_per_outer_row = !loops_give_at_most_one_row(
                            lhs,
                            access_methods_arena,
                            Some(build_table_idx),
                        );
                        let needs_materialization = build_has_uncovered_prior_constraints(
                            lhs_constraints,
                            join_keys,
                            &prior_mask,
                            &prior_hash_build_mask,
                        ) || build_table_is_prior_probe
                            || build_read_is_in_seek
                            || build_access_method_uses_constraints
                            || probe_read_per_outer_row;
                        let estimated_materialized_rows = input_cardinality;

                        let materialization_too_large = needs_materialization
                            && estimated_materialized_rows > MAX_MATERIALIZED_BUILD_ROWS;

                        let build_is_eligible =
                            build_am_is_plain_table_scan || needs_materialization;

                        let materialization_reads_an_outer_query = needs_materialization
                            && materialized_build_input_reads_an_outer_query(
                                where_clause,
                                table_references,
                                subqueries,
                                &lhs_mask,
                            )?;

                        // A materialized input takes the place of the loops of every table it
                        // joins, and a correlated subquery reads its outer columns from the
                        // loops' cursors: as for the build and probe tables
                        // (`should_not_use_hash_join`), no hash join takes such a table's loop.
                        let materialization_drops_a_subquerys_loop = needs_materialization
                            && correlated_subqueries_read_any(subqueries, joined_tables, &lhs_mask);

                        hash_join_allowed = build_is_eligible
                            && (!needs_materialization || build_has_rowid)
                            && (!materialization_too_large
                                || *join_type == HashJoinType::FullOuter)
                            && !materialization_reads_an_outer_query
                            && !materialization_drops_a_subquerys_loop;

                        if hash_join_allowed {
                            let should_materialize = needs_materialization && build_has_rowid;
                            let hash_probe_multiplier = if should_materialize {
                                1.0
                            } else {
                                probe_multiplier
                            };
                            let effective_build_cardinality = if should_materialize {
                                estimated_materialized_rows
                            } else {
                                build_cardinality
                            };
                            // Estimate probe filters that apply only to the probe table itself
                            // (not join predicates) to inform the bloom filter heuristic.
                            let probe_self_selectivity = rhs_constraints
                                .constraints
                                .iter()
                                .filter(|c| c.lhs_mask.is_empty())
                                .map(|c| c.selectivity)
                                .product::<f64>();
                            let probe_filtered_rows =
                                (*rhs_base_rows) * probe_self_selectivity.clamp(0.0, 1.0);
                            // Amphora (PL.5): a filter where it costs less than the probes
                            // it saves, at the rate the learned weights give
                            // (`bloom_filter_rate_per_key`). The probe rows that match are at
                            // most the rows the join visits.
                            let build_filtered_rows = if build_is_eligible {
                                effective_build_cardinality
                            } else {
                                build_cardinality
                            };
                            let probe_rows = probe_filtered_rows * hash_probe_multiplier;
                            let matched_probe_rows = (build_filtered_rows
                                * hash_join_method.estimated_rows_per_outer_row)
                                .min(probe_rows);
                            let rate_per_key = super::access_method::bloom_filter_rate_per_key(
                                build_filtered_rows,
                                probe_rows,
                                matched_probe_rows,
                                &hash_params,
                            );
                            *use_bloom_filter = rate_per_key.is_some();
                            *bloom_fp_per_key = rate_per_key.unwrap_or(0.0);
                            if should_materialize {
                                hash_join_method.cost = estimate_hash_join_cost(
                                    effective_build_cardinality,
                                    probe_cardinality,
                                    effective_build_cardinality
                                        * hash_join_method.estimated_rows_per_outer_row,
                                    *join_type,
                                    mem_budget,
                                    hash_probe_multiplier,
                                    &hash_params,
                                );
                            }
                            if should_materialize {
                                // Materialize build-side rowids so the hash build only includes
                                // rows that already match prior join constraints.
                                *materialize_build_input = true;
                                // A row's visit each, at the row's learned cost (QT.5).
                                let materialize_cost =
                                    effective_build_cardinality * params.cpu_cost_per_row;
                                hash_join_method.cost =
                                    hash_join_method.cost + Cost(materialize_cost);
                                // When two materialized hash-join plans have equal cost,
                                // prefer the one that filters by earlier prior tables.
                                //
                                // This is a deterministic tie-breaker that nudges the planner
                                // toward chaining a more selective prefix without changing
                                // the primary cost model.
                                let tie_breaker =
                                    prior_mask.iter().min().unwrap_or(0) as f64 * 1.0e-6;
                                hash_join_method.cost = hash_join_method.cost + Cost(tie_breaker);
                            } else {
                                *materialize_build_input = false;
                            }
                            // Amphora (QT.5, step 4, lanes qs5-20 and qs5-21, T-QT.5.18): a
                            // sort-merge join of the same pair, costed beside the hash join
                            // (`estimate_merge_join_cost`) and taken where the switch allows it:
                            // always (`MergeJoinsOnly`) or where it costs less (`ByCostWithMerge`).
                            // Off by default (`ByCost`). A materialized build input comes in rowid
                            // order, not its keys'.
                            let merges = matches!(
                                planning_context.join_methods,
                                crate::JoinMethods::MergeJoinsOnly
                                    | crate::JoinMethods::ByCostWithMerge
                            );
                            if merges || tracing::enabled!(tracing::Level::DEBUG) {
                                let build_read =
                                    build_access_method.filter(|_| !*materialize_build_input);
                                let (build_ordered, probe_ordered) =
                                    super::access_method::merge_inputs_in_key_order(
                                        build_table,
                                        build_read,
                                        rhs_table_reference,
                                        join_keys,
                                        where_clause,
                                    );
                                let merge_join_cost =
                                    super::access_method::estimate_merge_join_cost(
                                        super::access_method::MergeInput {
                                            rows: effective_build_cardinality,
                                            rows_per_page: params
                                                .for_table(build_table, analyze_stats)
                                                .rows_per_table_page,
                                            ordered: build_ordered && build_read.is_some(),
                                        },
                                        super::access_method::MergeInput {
                                            rows: probe_cardinality,
                                            rows_per_page: hash_params.rows_per_table_page,
                                            ordered: probe_ordered,
                                        },
                                        effective_build_cardinality
                                            * hash_join_method.estimated_rows_per_outer_row,
                                        *join_type,
                                        mem_budget,
                                        hash_probe_multiplier,
                                        &hash_params,
                                    );
                                // The materialized input's visits are the merge's as well.
                                let merge_join_cost = if *materialize_build_input {
                                    Cost(
                                        merge_join_cost.0
                                            + effective_build_cardinality * params.cpu_cost_per_row,
                                    )
                                } else {
                                    merge_join_cost
                                };
                                let take_merge = match planning_context.join_methods {
                                    crate::JoinMethods::MergeJoinsOnly => true,
                                    crate::JoinMethods::ByCostWithMerge => {
                                        merge_join_cost < hash_join_method.cost
                                    }
                                    _ => false,
                                };
                                tracing::debug!(
                                    lhs_table = build_table.table.get_name(),
                                    rhs_table = rhs_table_reference.table.get_name(),
                                    build_ordered,
                                    probe_ordered,
                                    merge_join_cost = ?merge_join_cost,
                                    hash_join_cost = ?hash_join_method.cost,
                                    take_merge,
                                    "merge-join candidate"
                                );
                                if take_merge {
                                    *method = crate::translate::plan::HashJoinMethod::Merge;
                                    hash_join_method.cost = merge_join_cost;
                                }
                            }
                            tracing::debug!(
                                lhs_table = build_table.table.get_name(),
                                rhs_table = rhs_table_reference.table.get_name(),
                                materialize_build_input = *materialize_build_input,
                                needs_materialization,
                                estimated_materialized_rows,
                                prior_constraint_selectivity,
                                materialization_too_large,
                                build_cardinality,
                                effective_build_cardinality,
                                probe_cardinality,
                                probe_multiplier,
                                hash_probe_multiplier,
                                prior_mask = ?prior_mask,
                                lhs_mask = ?lhs_mask,
                                hash_join_cost = ?hash_join_method.cost,
                                "hash-join candidate"
                            );
                        }
                    }
                    add_where_cost(
                        &mut hash_join_method,
                        &ready_where,
                        input_cardinality,
                        params,
                    );
                    let forced = pinned_hash_here
                        || (!pinned && planning_context.join_methods.hash_shaped_only());
                    tracing::debug!(target: "amphora::join_search", rhs_table = rhs_table_reference.table.get_name(), build_table = build_table.table.get_name(), lhs_mask = ?lhs_mask, input_cardinality, lhs_cost = lhs_cost.0, best_cost = best_access_method.cost.0, best = ?best_access_method.params, best_rows_per_outer_row = best_access_method.estimated_rows_per_outer_row, hash_join_cost = hash_join_method.cost.0, hash_join_allowed, forced, "T18: a read weighed against a hash join");
                    if hash_join_allowed
                        && (forced
                            || hash_join_method.cost < best_access_method.cost
                            || best_is_refused_whole_read(&best_access_method))
                    {
                        best_access_method = hash_join_method;
                    }
                }
            }
        }
    }

    // Check if there's an index method candidate for this table (e.g., FTS)
    // and compare its cost against the current best access method.
    'candidates: for candidate in index_method_candidates
        .iter()
        .filter(|c| c.table_idx == rhs_table_number)
    {
        for argument in &candidate.arguments {
            let argument_tables = table_mask_from_expr(argument, table_references, subqueries)?;
            if !lhs_mask.contains_all_set_bits_of(&argument_tables) {
                continue 'candidates;
            }
        }
        if let Some(cost_estimate) = &candidate.cost_estimate {
            // FTS cost depends on whether it's the outer table (no LHS) or inner table
            let fts_cost = if lhs.is_none() {
                // Outer table: FTS cost is fixed
                Cost(cost_estimate.estimated_cost)
            } else {
                // Inner table: FTS cost is multiplied by input cardinality
                Cost(cost_estimate.estimated_cost * input_cardinality)
            };

            let mut index_method = AccessMethod {
                star_filter: None,
                cost: fts_cost,
                estimated_rows_per_outer_row: cost_estimate.estimated_rows as f64,
                consumed_where_terms: candidate.where_covered.into_iter().try_collect()?,
                params: AccessMethodParams::IndexMethod {
                    query: candidate.to_query(),
                    where_covered: candidate.where_covered,
                },
            };
            add_where_cost(&mut index_method, &ready_where, input_cardinality, params);
            if index_method.cost < best_access_method.cost
                || best_is_refused_whole_read(&best_access_method)
            {
                best_access_method = index_method;
            }
        }
    }

    let cost = lhs_cost + best_access_method.cost;

    if cost > cost_upper_bound {
        return Ok(None);
    }
    // The rows of the set of tables joined so far, the same for every order and access path the
    // search tries for it: an access method changes only the cost (decision 13).
    let output_cardinality = set_rows.rows(&joined_mask);

    access_methods_arena.push(best_access_method);

    let mut best_access_methods = Vec::with_capacity(join_order.len());
    best_access_methods.extend(lhs.map_or(vec![], |l| l.data.clone()));
    best_access_methods.push((rhs_table_number, access_methods_arena.len() - 1));
    let mut prefix_cardinalities = Vec::with_capacity(join_order.len());
    if let Some(lhs) = lhs {
        prefix_cardinalities.extend_from_slice(&lhs.prefix_cardinalities);
    }
    prefix_cardinalities.push(output_cardinality);

    Ok(Some(JoinN {
        data: best_access_methods,
        output_cardinality,
        cost,
        prefix_cardinalities,
        inner_joins: Vec::new(),
    }))
}

/// Amphora (PL.6): whether the loops of `lhs`, leaving out the table `except`, give at most one row
/// in all: each reads its table by every column of a unique key with `=` (the rowid, a primary key
/// or a unique index), so each gives at most one row for each row before it (`order.rs`'s one-row
/// loop). A hash join's build-only table runs no loop of its own: the build is read once, before
/// the loops, and its probe's loop gives its matches.
fn loops_give_at_most_one_row(lhs: &JoinN, arena: &[AccessMethod], except: Option<usize>) -> bool {
    let hash_join = |am_idx: usize| match arena.get(am_idx).map(|am| &am.params) {
        Some(AccessMethodParams::HashJoin {
            build_table_idx,
            probe_table_idx,
            ..
        }) => Some((*build_table_idx, *probe_table_idx)),
        _ => None,
    };
    let builds_only = |table: usize| {
        let mut joins = lhs.data.iter().filter_map(|(_, am_idx)| hash_join(*am_idx));
        joins.clone().any(|(build, _)| build == table) && !joins.any(|(_, probe)| probe == table)
    };
    lhs.data
        .iter()
        .filter(|(table, _)| Some(*table) != except && !builds_only(*table))
        .all(|(_, am_idx)| arena.get(*am_idx).is_some_and(access_method_is_one_row))
}

fn materialized_build_input_reads_an_outer_query(
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
    build_input_mask: &TableMask,
) -> Result<bool> {
    for term in where_clause.iter() {
        let term_mask = table_mask_from_expr(&term.expr, table_references, subqueries)?;
        if build_input_mask.contains_all_set_bits_of(&term_mask)
            && expr_reads_an_outer_query(&term.expr, table_references, subqueries)?
        {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Whether a correlated subquery reads a column of one of `tables`.
fn correlated_subqueries_read_any(
    subqueries: &[NonFromClauseSubquery],
    joined_tables: &[JoinedTable],
    tables: &TableMask,
) -> bool {
    subqueries
        .iter()
        .filter(|subquery| subquery.correlated)
        .filter_map(|subquery| match &subquery.state {
            SubqueryState::Unevaluated { plan } => plan.as_ref(),
            SubqueryState::Evaluated { .. } => None,
        })
        .flat_map(|plan| plan.used_outer_query_ref_ids())
        .any(|outer_ref_id| {
            joined_tables.iter().enumerate().any(|(table_idx, table)| {
                table.internal_id == outer_ref_id && tables.get(table_idx)
            })
        })
}

/// Returns true when build-side constraints reference prior tables in ways that
/// are not already consumed by hash-join keys.
fn build_has_uncovered_prior_constraints(
    build_constraints: &TableConstraints,
    join_keys: &[HashJoinKey],
    prior_mask: &TableMask,
    prior_hash_build_mask: &TableMask,
) -> bool {
    let mut join_key_indices = HashSet::default();
    for join_key in join_keys {
        join_key_indices.insert(join_key.where_clause_idx);
    }

    build_constraints.constraints.iter().any(|constraint| {
        if !constraint.lhs_mask.intersects(prior_mask) {
            return false;
        }
        if join_key_indices.contains(&constraint.where_clause_pos.0) {
            return false;
        }
        if constraint.operator != Operator::Equals.into() {
            return true;
        }
        if !constraint.lhs_mask.intersects(prior_hash_build_mask) {
            return true;
        }
        for table_idx in prior_mask.iter() {
            if constraint.lhs_mask.get(table_idx) && !prior_hash_build_mask.get(table_idx) {
                return true;
            }
        }
        false
    })
}

/// Estimates selectivity from prior equality constraints on the build side.
fn build_prior_constraint_selectivity(
    build_constraints: &TableConstraints,
    prior_mask: &TableMask,
) -> f64 {
    let mut selectivity = 1.0;
    let mut saw_constraint = false;
    for constraint in build_constraints.constraints.iter() {
        if constraint.operator == Operator::Equals.into()
            && constraint.lhs_mask.intersects(prior_mask)
        {
            tracing::debug!(
                where_clause_pos = ?constraint.where_clause_pos,
                lhs_mask = ?constraint.lhs_mask,
                prior_mask = ?prior_mask,
                selectivity = constraint.selectivity,
                "prior constraint selectivity contributor"
            );
            selectivity *= constraint.selectivity;
            saw_constraint = true;
        }
    }
    if !saw_constraint {
        return 1.0;
    }
    selectivity.clamp(0.0, 1.0)
}

/// Estimates selectivity from build-side constraints that reference only the build table.
fn build_self_constraint_selectivity(
    build_constraints: &TableConstraints,
    build_table_idx: usize,
) -> f64 {
    let build_only_mask: TableMask = [build_table_idx]
        .into_iter()
        .try_collect()
        .expect("does not heap allocate with just a single value");
    let mut selectivity = 1.0;
    let mut saw_constraint = false;
    for constraint in build_constraints.constraints.iter() {
        if !build_only_mask.contains_all_set_bits_of(&constraint.lhs_mask) {
            continue;
        }
        selectivity *= constraint.selectivity;
        saw_constraint = true;
    }
    if !saw_constraint {
        return 1.0;
    }
    selectivity.clamp(0.0, 1.0)
}

/// The result of [compute_best_join_order].
#[derive(Debug)]
pub struct BestJoinOrderResult {
    /// The best plan overall.
    pub best_plan: JoinN,
    /// The best plan for the given order target, if it isn't the overall best.
    pub best_ordered_plan: Option<JoinN>,
    /// Single-table locally filtered row estimates from `JoinedSetRows`, indexed by table position
    /// in `joined_tables` (for RPT+ predicate transfer selectivity without picked constants).
    pub filtered_table_rows: Vec<f64>,
}

fn singleton_filtered_rows(
    num_tables: usize,
    set_rows: &mut JoinedSetRows<'_>,
) -> Result<Vec<f64>> {
    let mut rows = Vec::with_capacity(num_tables);
    for idx in 0..num_tables {
        let mut mask = TableMask::default();
        mask.set(idx)?;
        rows.push(set_rows.rows(&mask));
    }
    Ok(rows)
}

/// Compute the best way to join a given set of tables.
/// Returns the best [JoinN] if one exists, otherwise returns None.
#[allow(clippy::too_many_arguments)]
#[cfg_attr(not(test), allow(dead_code))]
pub fn compute_best_join_order<'a>(
    joined_tables: &[JoinedTable],
    initial_input_cardinality: f64,
    maybe_order_target: Option<&OrderTarget>,
    constraints: &'a [TableConstraints],
    base_table_rows: &[RowCountEstimate],
    access_methods_arena: &'a mut Vec<AccessMethod>,
    where_clause: &mut [WhereTerm],
    subqueries: &[NonFromClauseSubquery],
    index_method_candidates: &[IndexMethodCandidate],
    params: &CostModelParams,
    analyze_stats: &AnalyzeStats,
    available_indexes: &AvailableIndexes,
    table_references: &TableReferences,
    schema: &Schema,
) -> Result<Option<BestJoinOrderResult>> {
    compute_best_join_order_with_context(
        joined_tables,
        initial_input_cardinality,
        JoinPlanningContext::default_with_order_target(maybe_order_target),
        constraints,
        base_table_rows,
        access_methods_arena,
        where_clause,
        subqueries,
        index_method_candidates,
        params,
        analyze_stats,
        available_indexes,
        table_references,
        schema,
    )
}

/// Enumerate join orders while carrying a small amount of planner context that
/// influences access-path scoring, such as an order target for sort elimination
/// or simple MIN/MAX planning.
#[expect(clippy::too_many_arguments)]
pub(crate) fn compute_best_join_order_with_context<'a>(
    joined_tables: &[JoinedTable],
    initial_input_cardinality: f64,
    planning_context: JoinPlanningContext<'_>,
    constraints: &'a [TableConstraints],
    base_table_rows: &[RowCountEstimate],
    access_methods_arena: &'a mut Vec<AccessMethod>,
    where_clause: &mut [WhereTerm],
    subqueries: &[NonFromClauseSubquery],
    index_method_candidates: &[IndexMethodCandidate],
    params: &CostModelParams,
    analyze_stats: &AnalyzeStats,
    available_indexes: &AvailableIndexes,
    table_references: &TableReferences,
    schema: &Schema,
) -> Result<Option<BestJoinOrderResult>> {
    let _timer = SearchTimer::start();
    // Skip work if we have no tables to consider.
    if joined_tables.is_empty() {
        return Ok(None);
    }

    let num_tables = joined_tables.len();

    let where_terms =
        build_where_term_info(where_clause, table_references, subqueries, constraints)?;
    let mut set_rows = JoinedSetRows::new(
        joined_tables,
        constraints,
        where_clause,
        |term| where_terms.get(term).and_then(|info| info.home_table),
        |term| {
            where_terms
                .get(term)
                .and_then(|info| crate::alloc::TryClone::try_clone(&info.table_mask).ok())
        },
        base_table_rows,
        initial_input_cardinality,
        params,
        schema,
    );
    let set_rows = &mut set_rows;

    // As mentioned, inner joins are commutative. Outer joins are NOT.
    // Example:
    // "a LEFT JOIN b" can NOT be reordered as "b LEFT JOIN a".
    // If there are outer joins in the plan, ensure correct ordering.
    let (left_join_illegal_map, required_lhs_by_table) = {
        let required_lhs_by_table =
            required_lhs_by_table(joined_tables, where_clause, &where_terms)?;
        if required_lhs_by_table.iter().all(TableMask::is_empty) {
            (None, None)
        } else {
            (
                Some(left_join_illegal_map(&required_lhs_by_table)?),
                Some(required_lhs_by_table),
            )
        }
    };

    // The left-to-right plan: the search's pruning threshold, and (PL.8, decision 19) the bound on
    // the best plan's estimated cost that sizes the search's budget (`search_budget`).
    let search_started = std::time::Instant::now();
    let naive_plan = compute_naive_left_deep_plan(
        set_rows,
        joined_tables,
        initial_input_cardinality,
        planning_context,
        base_table_rows,
        access_methods_arena,
        constraints,
        where_clause,
        &where_terms,
        subqueries,
        index_method_candidates,
        params,
        analyze_stats,
        available_indexes,
        table_references,
        schema,
    )?;
    // PL.8 (lane pl8-16): the order the statement's last plan read this block in, priced as the
    // block now stands, where the block can still run in it (`keep_carried` weighs it last).
    let carried_plan = match planning_context.carried_order {
        Some(order)
            if order_is_legal(
                order,
                num_tables,
                required_lhs_by_table.as_deref(),
                left_join_illegal_map.as_ref(),
            )? =>
        {
            compute_left_deep_plan_in_order(
                order,
                set_rows,
                joined_tables,
                initial_input_cardinality,
                planning_context,
                base_table_rows,
                access_methods_arena,
                constraints,
                where_clause,
                &where_terms,
                subqueries,
                index_method_candidates,
                params,
                analyze_stats,
                available_indexes,
                table_references,
                schema,
            )?
        }
        _ => None,
    };
    let carry = |result: Result<Option<BestJoinOrderResult>>,
                 carried: Option<JoinN>,
                 best_is_ordered: bool| {
        result.map(|result| {
            result.map(|result| {
                keep_carried(
                    result,
                    carried,
                    planning_context.carried_margin,
                    best_is_ordered && planning_context.maybe_order_target.is_some(),
                )
            })
        })
    };
    let budget = planning_context
        .search_budget
        .subsets(naive_plan.as_ref().map(|plan| plan.cost.0), num_tables);
    tracing::debug!(
        target: "amphora::join_search",
        rule = ?planning_context.search_budget.rule,
        budget,
        bound = ?naive_plan.as_ref().map(|plan| plan.cost.0),
        executions = planning_context.search_budget.executions,
        tables = num_tables,
        names = ?joined_tables.iter().map(|t| t.table.get_name()).collect::<Vec<_>>(),
        "join search budget"
    );

    // The subsets the search builds plans for, by size; past the budget, none, and the greedy
    // search orders the join instead (docs/design/planner.md decision 19).
    let Some(subsets) = searchable_subsets(
        num_tables,
        &where_terms,
        required_lhs_by_table.as_deref(),
        left_join_illegal_map.as_ref(),
        budget,
    )?
    else {
        let greedy = compute_greedy_join_order(
            set_rows,
            joined_tables,
            initial_input_cardinality,
            planning_context,
            constraints,
            base_table_rows,
            access_methods_arena,
            where_clause,
            &where_terms,
            subqueries,
            index_method_candidates,
            params,
            analyze_stats,
            available_indexes,
            table_references,
            schema,
        );
        super::search_budget::note_search(
            super::search_budget::Algorithm::Greedy,
            0,
            search_started.elapsed(),
        );
        // The greedy search keeps no ordered plan: its best is not known to be ordered.
        return carry(greedy, carried_plan, false);
    };
    let subsets_built: usize = subsets.iter().map(Vec::len).sum();
    let mut pairs_tried = 0usize;

    // Keep track of both 1. the best plan overall (not considering sorting), and 2. the best ordered plan (which might not be the same).
    // We assign Some Cost (tm) to any required sort operation, so the best ordered plan may end up being
    // the one we choose, if the cost reduction from avoiding sorting brings it below the cost of the overall best one.
    let mut best_ordered_plan: Option<JoinN> = None;
    let mut best_plan_is_also_ordered =
        match (naive_plan.as_ref(), planning_context.maybe_order_target) {
            (Some(plan), Some(order_target)) => plan_satisfies_order_target(
                plan,
                access_methods_arena,
                joined_tables,
                constraints,
                order_target,
                schema,
            ),
            _ => false,
        };

    // PL.8's test hook pins the plan to the FROM order (`bushy_test_hook::PIN`).
    #[cfg(test)]
    if super::bushy_test_hook::PIN.with(std::cell::Cell::get) {
        if let Some(plan) = naive_plan {
            let filtered_table_rows = singleton_filtered_rows(num_tables, set_rows)?;
            return Ok(Some(BestJoinOrderResult {
                best_plan: plan,
                best_ordered_plan: None,
                filtered_table_rows,
            }));
        }
    }

    // If we have one table, then the "naive left-to-right plan" is always the best.
    if joined_tables.len() == 1 {
        let filtered_table_rows = singleton_filtered_rows(num_tables, set_rows)?;
        return match naive_plan {
            Some(plan) => Ok(Some(BestJoinOrderResult {
                best_plan: plan,
                best_ordered_plan: None,
                filtered_table_rows,
            })),
            None => Err(LimboError::PlanningError("no query solution".to_string())),
        };
    }
    let mut best_plan = naive_plan;

    // Reuse a single mutable join order to avoid allocating join orders per permutation.
    let mut join_order = Vec::with_capacity(num_tables);
    join_order.push(JoinOrderMember {
        table_id: TableInternalId::default(),
        original_idx: 0,
        is_outer: false,
    });

    // Keep track of the current best cost so we can short-circuit planning for subplans
    // that already exceed the cost of the current best plan.
    let mut cost_upper_bound = best_plan.as_ref().map_or(Cost(f64::MAX), |plan| plan.cost);
    if let Some(cost_limit) = planning_context.cost_limit {
        if cost_limit < cost_upper_bound {
            cost_upper_bound = cost_limit;
        }
    }

    // Keep track of the best plan for a given subset of tables.
    // Consider this example: we have tables a,b,c,d to join.
    // if we find that 'b JOIN a' is better than 'a JOIN b', then we don't need to even try
    // to do 'a JOIN b JOIN c', because we know 'b JOIN a JOIN c' is going to be better.
    // This is due to the commutativity and associativity of inner joins.
    // Memo table keyed by a subset mask, then by the last table in the join order.
    //
    // We keep multiple plans per subset instead of only the cheapest one. The cheapest
    // subset plan is not always the best foundation for the next join. Keeping variants
    // lets the planner choose a better join order later (e.g. for hash-join chaining).
    let mut best_plan_memo: HashMap<TableMask, HashMap<usize, JoinN>> =
        HashMap::with_capacity_and_hasher(subsets.iter().map(Vec::len).sum(), Default::default());

    // Dynamic programming base case: calculate the best way to access each single table, as if
    // there were no other tables. A table that must follow another (a LEFT JOIN's right table and
    // the tables its ON reads) is the first table of no order, so it is no set of its own: the
    // bushy pairs below take any set as their outer loops, and a LEFT JOIN's right table alone there
    // would be read before the tables its ON reads, its NULL rows lost (T-PL.8.13, lane C6).
    for i in 0..num_tables {
        let must_follow = required_lhs_by_table
            .as_deref()
            .and_then(|required| required.get(i))
            .is_some_and(|required| !required.is_empty());
        if must_follow {
            continue;
        }
        let mut mask = TableMask::default();
        mask.set(i)?;
        let table_ref = &joined_tables[i];
        join_order[0] = JoinOrderMember {
            table_id: table_ref.internal_id,
            original_idx: i,
            is_outer: false,
        };
        turso_assert_eq!(join_order.len(), 1);
        let rel = join_lhs_and_rhs(
            None,
            set_rows,
            initial_input_cardinality,
            table_ref,
            &constraints[i],
            constraints,
            base_table_rows,
            &join_order,
            planning_context,
            access_methods_arena,
            cost_upper_bound,
            joined_tables,
            where_clause,
            &where_terms,
            subqueries,
            index_method_candidates,
            params,
            analyze_stats,
            available_indexes,
            table_references,
            schema,
        )?;
        if let Some(rel) = rel {
            best_plan_memo.entry(mask).or_default().insert(i, rel);
        }
    }
    join_order.clear();

    // Now that we have our single-table base cases, we can start considering join subsets of 2 tables and more:
    // each subset `searchable_subsets` found, a size at a time, holding every table each of its tables must follow.
    for (subset_size, level) in (1usize..).zip(&subsets).skip(1) {
        for mask in level {
            // Keep track of the best way to join this subset of tables per possible last table.
            // This preserves alternative join orders that may be more expensive for the subset
            // but enable cheaper joins when adding more tables.
            let mut best_for_mask_by_last: HashMap<usize, JoinN> = HashMap::default();
            // Also keep track of the best plan for this subset that orders the rows in an
            // Interesting Way (tm), i.e. allows us to eliminate sort operations downstream.
            let mut best_ordered_for_mask: Option<JoinN> = None;

            // Try to join all subsets (masks) with all other tables.
            // In this block, LHS is always (n-1) tables, and RHS is a single table.
            for rhs_idx in 0..num_tables {
                // If the RHS table isn't a member of this join subset, skip.
                if !mask.get(rhs_idx) {
                    continue;
                }

                // If there are no other tables except RHS, skip.
                let lhs_mask = {
                    let mut copy = mask.try_clone()?;
                    copy.clear(rhs_idx);
                    copy
                };
                if lhs_mask.is_empty() {
                    continue;
                }

                if has_connected_legal_candidate(
                    &lhs_mask,
                    num_tables,
                    &where_terms,
                    required_lhs_by_table.as_deref(),
                    left_join_illegal_map.as_ref(),
                ) && !tables_are_connected(&lhs_mask, rhs_idx, &where_terms)
                {
                    continue;
                }

                // If this join ordering would violate LEFT JOIN ordering restrictions, skip.
                if let Some(illegal_lhs) = left_join_illegal_map
                    .as_ref()
                    .and_then(|deps| deps.get(&rhs_idx))
                {
                    let legal = !lhs_mask.intersects(illegal_lhs);
                    if !legal {
                        continue; // Don't allow RHS before its LEFT in LEFT JOIN
                    }
                }

                let Some(lhs_variants) = best_plan_memo.get(&lhs_mask) else {
                    continue;
                };

                // Stable iteration keeps tie-breaks consistent across runs.
                let lhs_keys: TableMask = lhs_variants.keys().copied().try_collect()?;
                for lhs_key in &lhs_keys {
                    let lhs = &lhs_variants[&lhs_key];
                    // Build a JoinOrder out of the table bitmask under consideration.
                    for table_no in lhs.table_numbers() {
                        join_order.push(JoinOrderMember {
                            table_id: joined_tables[table_no].internal_id,
                            original_idx: table_no,
                            is_outer: joined_tables[table_no]
                                .join_info
                                .as_ref()
                                .is_some_and(|j| j.is_outer()),
                        });
                    }
                    join_order.push(JoinOrderMember {
                        table_id: joined_tables[rhs_idx].internal_id,
                        original_idx: rhs_idx,
                        is_outer: joined_tables[rhs_idx]
                            .join_info
                            .as_ref()
                            .is_some_and(|j| j.is_outer()),
                    });
                    turso_assert_eq!(join_order.len(), subset_size);

                    // Calculate the best way to join LHS with RHS.
                    let arena_len = access_methods_arena.len();
                    let rel = join_lhs_and_rhs(
                        Some(lhs),
                        set_rows,
                        initial_input_cardinality,
                        &joined_tables[rhs_idx],
                        &constraints[rhs_idx],
                        constraints,
                        base_table_rows,
                        &join_order,
                        planning_context,
                        access_methods_arena,
                        cost_upper_bound,
                        joined_tables,
                        where_clause,
                        &where_terms,
                        subqueries,
                        index_method_candidates,
                        params,
                        analyze_stats,
                        available_indexes,
                        table_references,
                        schema,
                    )?;
                    join_order.clear();

                    let Some(rel) = rel else {
                        access_methods_arena.truncate(arena_len);
                        continue;
                    };

                    let satisfies_order_target =
                        if let Some(order_target) = planning_context.maybe_order_target {
                            plan_satisfies_order_target(
                                &rel,
                                access_methods_arena,
                                joined_tables,
                                constraints,
                                order_target,
                                schema,
                            )
                        } else {
                            false
                        };

                    // If this plan is worse than our overall best, it might still be the best ordered plan.
                    if rel.cost >= cost_upper_bound {
                        // But if it isn't, skip.
                        if !satisfies_order_target {
                            access_methods_arena.truncate(arena_len);
                            continue;
                        }
                        let existing_ordered_cost: Cost = best_ordered_for_mask
                            .as_ref()
                            .map_or(Cost(f64::MAX), |p: &JoinN| p.cost);
                        if rel.cost < existing_ordered_cost {
                            best_ordered_for_mask = Some(rel);
                        } else {
                            access_methods_arena.truncate(arena_len);
                        }
                        continue;
                    }

                    let should_replace = match best_for_mask_by_last.get(&rhs_idx) {
                        Some(existing) => rel.cost < existing.cost,
                        None => true,
                    };
                    if should_replace {
                        best_for_mask_by_last.insert(rhs_idx, rel);
                    } else {
                        access_methods_arena.truncate(arena_len);
                    }
                }
            }

            let has_all_tables = mask.count() == num_tables;
            if has_all_tables {
                for rel in best_for_mask_by_last.into_values() {
                    tracing::debug!(target: "amphora::join_search", cost = rel.cost.0, plan = ?rel, methods = ?rel.data.iter().map(|&(_, method)| access_methods_arena.get(method).map(|m| &m.params)).collect::<Vec<_>>(), "a whole plan weighed");
                    if cost_upper_bound <= rel.cost {
                        continue;
                    }
                    let satisfies_order_target =
                        if let Some(order_target) = planning_context.maybe_order_target {
                            plan_satisfies_order_target(
                                &rel,
                                access_methods_arena,
                                joined_tables,
                                constraints,
                                order_target,
                                schema,
                            )
                        } else {
                            false
                        };
                    if best_plan.as_ref().is_none_or(|plan| rel.cost < plan.cost) {
                        best_plan = Some(rel);
                        best_plan_is_also_ordered = satisfies_order_target;
                    }
                }
                if let Some(rel) = best_ordered_for_mask.take() {
                    let cost = rel.cost;
                    if cost_upper_bound > cost {
                        best_ordered_plan = Some(rel);
                    }
                }
            } else if !best_for_mask_by_last.is_empty() {
                best_plan_memo.insert(mask.try_clone()?, best_for_mask_by_last);
            }
        }
    }

    // PL.8 piece 2: the bushy plans, each a connected subgraph and its connected complement
    // (DPccp, Moerkotte and Neumann, VLDB 2006), in the shape the emitter runs: the tables of the
    // complement but one as loops (`outer`), then a run (`build`) joined among itself once into the
    // materialized build input of a hash join probed by the last table, read once for each outer
    // row. The pairs are walked on loops over the subsets found, not recursion (CLAUDE.md §11), and
    // counted against what `searchable_subsets` left of `JOIN_SEARCH_BUDGET`: once it runs out, the
    // left-deep plan found so far stands, today's search (decision 19).
    // The semi, anti and LEFT JOINs after the core (`bushy_core`) follow its bushy plan as its
    // last loops, in their order, each read by a loop (lanes pl8-15 and pl8-16).
    if let Some(core) = bushy_core(
        joined_tables,
        table_references,
        planning_context,
        required_lhs_by_table.as_deref(),
    ) {
        let mut pairs_left = budget.saturating_sub(subsets_built);
        let all: TableMask = (0..core).try_collect()?;
        'pairs: for build_mask in subsets.iter().skip(1).flatten() {
            if build_mask.count().saturating_add(2) > core || build_mask.iter().any(|t| t >= core) {
                continue;
            }
            let Some(build_variants) = best_plan_memo.get(build_mask) else {
                continue;
            };
            for probe in 0..core {
                if build_mask.get(probe) || !tables_are_connected(build_mask, probe, &where_terms) {
                    continue;
                }
                // The core's LEFT JOINs keep their NULL rows in this pair (lane pl8-19).
                if !bushy_pair_keeps_left_joins(
                    joined_tables,
                    where_clause,
                    &where_terms,
                    build_mask,
                    probe,
                    planning_context.left_join_probes,
                ) {
                    continue;
                }
                // A LEFT JOIN as the probe (lane pl8-20): its outer hash join keeps the run's rows
                // it didn't match, so every table before it in a left-deep order is the outer
                // loops' or the run's.
                let left_join_probe = joined_tables.get(probe).is_some_and(is_movable_left_join);
                let mut inner_mask = build_mask.try_clone()?;
                inner_mask.set(probe)?;
                let mut outer_mask = all.try_clone()?;
                for table in inner_mask.iter() {
                    outer_mask.clear(table);
                }
                // The complement is one of the connected subsets planned, joined to the run or
                // its probe by a term.
                let connected = outer_mask
                    .iter()
                    .any(|table| tables_are_connected(&inner_mask, table, &where_terms));
                let Some(outer) = best_plan_memo.get(&outer_mask).and_then(|variants| {
                    variants
                        .values()
                        .min_by(|left, right| left.cost.0.total_cmp(&right.cost.0))
                }) else {
                    continue;
                };
                if !connected {
                    continue;
                }
                // The tables before a LEFT JOIN probe: the outer loops and the run, which must
                // hold every table it follows and none that follows it (lane pl8-20).
                let before_probe = {
                    let mut before = outer_mask.try_clone()?;
                    before.union_with(build_mask)?;
                    before
                };
                if left_join_probe
                    && !can_add_table_to_prefix(
                        &before_probe,
                        probe,
                        required_lhs_by_table.as_deref(),
                        left_join_illegal_map.as_ref(),
                    )
                {
                    continue;
                }
                let build_lasts: TableMask = build_variants.keys().copied().try_collect()?;
                for last in &build_lasts {
                    let Some(build) = build_variants.get(&last) else {
                        continue;
                    };
                    let Some(budget_left) = pairs_left.checked_sub(1) else {
                        break 'pairs;
                    };
                    pairs_left = budget_left;
                    pairs_tried = pairs_tried.saturating_add(1);
                    let (Some(probe_table), Some(probe_constraints)) =
                        (joined_tables.get(probe), constraints.get(probe))
                    else {
                        continue;
                    };
                    // The run's reads hold no hash table built from a materialized input: the
                    // emitter joins the run among itself only.
                    let run_reads_materialized = build.data.iter().any(|(_, method)| {
                        matches!(
                            access_methods_arena
                                .get(*method)
                                .map(|method| &method.params),
                            Some(AccessMethodParams::HashJoin {
                                materialize_build_input: true,
                                ..
                            })
                        )
                    });
                    // A LEFT JOIN in the run is read by a loop there, whose NULL row the build
                    // input keeps (lane pl8-19).
                    let run_hashes_left_join = build.data.iter().any(|&(table, method)| {
                        joined_tables.get(table).is_some_and(is_movable_left_join)
                            && matches!(
                                access_methods_arena
                                    .get(method)
                                    .map(|method| &method.params),
                                Some(AccessMethodParams::HashJoin { .. })
                            )
                    });
                    if run_reads_materialized || run_hashes_left_join {
                        continue;
                    }
                    join_order.clear();
                    for table in build.table_numbers().chain([probe]) {
                        let Some(joined) = joined_tables.get(table) else {
                            continue;
                        };
                        join_order.push(JoinOrderMember {
                            table_id: joined.internal_id,
                            original_idx: table,
                            // A LEFT JOIN of the run too (lane pl8-19): the run is materialized,
                            // its NULL rows rows of the build input, so the probe's hash join is
                            // no chain across an outer join (`try_hash_join_access_method`). A
                            // LEFT JOIN probe is the outer join's right table (lane pl8-20).
                            is_outer: left_join_probe && table == probe,
                        });
                    }
                    let arena_len = access_methods_arena.len();
                    let run_joined = join_lhs_and_rhs(
                        Some(build),
                        set_rows,
                        initial_input_cardinality,
                        probe_table,
                        probe_constraints,
                        constraints,
                        base_table_rows,
                        &join_order,
                        // The probe's read is the hash join, whatever a lone join would choose.
                        JoinPlanningContext {
                            join_methods: crate::JoinMethods::HashJoinsOnly,
                            ..planning_context
                        },
                        access_methods_arena,
                        Cost(f64::MAX),
                        joined_tables,
                        where_clause,
                        &where_terms,
                        subqueries,
                        index_method_candidates,
                        params,
                        analyze_stats,
                        available_indexes,
                        table_references,
                        schema,
                    )?;
                    join_order.clear();
                    // The probe reads the run by a hash join built from the run's last table,
                    // materialized from the run's rows.
                    let probe_method = run_joined.as_ref().and_then(|run_joined| {
                        let &(_, method) = run_joined.data.last()?;
                        match access_methods_arena
                            .get(method)
                            .map(|method| &method.params)
                        {
                            // An inner hash join, or for a LEFT JOIN probe the outer one that
                            // keeps the run's unmatched rows (lane pl8-20).
                            Some(AccessMethodParams::HashJoin {
                                build_table_idx,
                                probe_table_idx,
                                materialize_build_input: true,
                                join_type,
                                mem_budget,
                                ..
                            }) if *build_table_idx == last
                                && *probe_table_idx == probe
                                && *join_type
                                    == if left_join_probe {
                                        HashJoinType::LeftOuter
                                    } else {
                                        HashJoinType::Inner
                                    } =>
                            {
                                Some((method, *mem_budget))
                            }
                            _ => None,
                        }
                    });
                    let Some((probe_method, mem_budget)) = probe_method else {
                        access_methods_arena.truncate(arena_len);
                        continue;
                    };
                    // The run is read and built once; the probe table is read once for each outer
                    // row; every row of the join is visited (`estimate_hash_join_cost`), and each
                    // row of the run is materialized at a row's visit, as a left-deep plan's
                    // materialized build input is. A LEFT JOIN probe (lane pl8-20) keeps every row
                    // of the join before it, so the join has at least those rows, and it reads the
                    // hash table's rows again after each outer row's probe pass, for the ones the
                    // pass didn't match.
                    let rows = if left_join_probe {
                        set_rows.rows(&all).max(set_rows.rows(&before_probe))
                    } else {
                        set_rows.rows(&all)
                    };
                    let outer_rows = outer.output_cardinality.max(1.0);
                    let probe_rows = base_table_rows
                        .get(probe)
                        .copied()
                        .unwrap_or_else(|| RowCountEstimate::hardcoded_fallback(params));
                    // Lane T6 (TPC-H q05): the probe's match joins the run to the probe table
                    // alone. A term reading the run and an outer table runs after the match, at
                    // the probe's loop, as the emitter places it (no input's prefix holds it,
                    // `prune_join_order_for_materialized_inputs`), so it cuts the join's rows but
                    // not the rows the match visits: each outer row's probe rows times the run's
                    // rows each of them matches.
                    let after_match = where_terms.iter().any(|term| {
                        term.table_mask.intersects(build_mask)
                            && term.table_mask.intersects(&outer_mask)
                    });
                    let visited = if !after_match {
                        rows
                    } else {
                        let mut outer_and_probe = outer_mask.try_clone()?;
                        outer_and_probe.set(probe)?;
                        let mut run_and_probe = build_mask.try_clone()?;
                        run_and_probe.set(probe)?;
                        let mut probe_alone = TableMask::default();
                        probe_alone.set(probe)?;
                        let probe_kept = set_rows.rows(&probe_alone);
                        let matched = if probe_kept > 0.0 {
                            set_rows.rows(&outer_and_probe) * set_rows.rows(&run_and_probe)
                                / probe_kept
                        } else {
                            0.0
                        };
                        matched.max(rows)
                    };
                    // Lane T7 (TPC-H q05, option i): those late terms are the visit's work too.
                    // Every visited row runs one of them at least, whichever the emitter puts
                    // first, and the others run on no fewer than the join's rows; each step at a
                    // WHERE step's measured cost (`Work::WhereStep`).
                    let late_steps = where_clause
                        .iter()
                        .zip(&where_terms)
                        .filter(|(term, info)| {
                            !term.consumed
                                && info.table_mask.intersects(build_mask)
                                && info.table_mask.intersects(&outer_mask)
                        })
                        .map(|(_, info)| info.extra_steps.saturating_add(1) as f64);
                    let (late_least, late_all) = late_steps
                        .fold((f64::INFINITY, 0.0), |(least, all): (f64, f64), steps| {
                            (least.min(steps), all + steps)
                        });
                    let late_work = if late_all > 0.0 {
                        visited * late_least + rows * (late_all - late_least)
                    } else {
                        0.0
                    };
                    let probe_cost = Cost(
                        estimate_hash_join_cost(
                            build.output_cardinality,
                            *probe_rows,
                            visited,
                            HashJoinType::Inner,
                            mem_budget,
                            outer_rows,
                            // The probe's scan costs its own pages, as a left-deep plan's does (PL.7).
                            &params.for_table(probe_table, analyze_stats),
                        )
                        .0 + late_work * params.cpu_cost_per_where_step
                            + build.output_cardinality * params.cpu_cost_per_row
                            + if left_join_probe {
                                build.output_cardinality * outer_rows * params.cpu_cost_per_row
                            } else {
                                0.0
                            },
                    );
                    let cost = Cost(outer.cost.0 + build.cost.0 + probe_cost.0);
                    let Some(method) = access_methods_arena.get_mut(probe_method) else {
                        access_methods_arena.truncate(arena_len);
                        continue;
                    };
                    method.cost = probe_cost;
                    let mut data = Vec::with_capacity(num_tables);
                    data.extend_from_slice(&outer.data);
                    data.extend_from_slice(&build.data);
                    data.push((probe, probe_method));
                    let mut prefix_cardinalities = Vec::with_capacity(num_tables);
                    prefix_cardinalities.extend_from_slice(&outer.prefix_cardinalities);
                    prefix_cardinalities.extend_from_slice(&build.prefix_cardinalities);
                    prefix_cardinalities.push(rows);
                    let run = InnerJoin {
                        start: outer.data.len(),
                        end: outer.data.len().saturating_add(build.data.len()),
                    };
                    let mut plan = JoinN {
                        data,
                        output_cardinality: rows,
                        cost,
                        prefix_cardinalities,
                        inner_joins: vec![run],
                    };
                    // The semi, anti and LEFT JOINs after the core, each a loop over its table for
                    // each row of the plan so far, as the left-deep search adds a table (lanes
                    // pl8-15 and pl8-16: a LEFT JOIN's table is read as the outer join it is).
                    for tail in core..num_tables {
                        let (Some(tail_table), Some(tail_constraints)) =
                            (joined_tables.get(tail), constraints.get(tail))
                        else {
                            break;
                        };
                        join_order.clear();
                        for table in plan.table_numbers().chain([tail]) {
                            let Some(joined) = joined_tables.get(table) else {
                                continue;
                            };
                            join_order.push(JoinOrderMember {
                                table_id: joined.internal_id,
                                original_idx: table,
                                is_outer: joined.join_info.as_ref().is_some_and(|j| j.is_outer()),
                            });
                        }
                        let joined = join_lhs_and_rhs(
                            Some(&plan),
                            set_rows,
                            initial_input_cardinality,
                            tail_table,
                            tail_constraints,
                            constraints,
                            base_table_rows,
                            &join_order,
                            JoinPlanningContext {
                                join_methods: crate::JoinMethods::NestedLoopsOnly,
                                ..planning_context
                            },
                            access_methods_arena,
                            Cost(f64::MAX),
                            joined_tables,
                            where_clause,
                            &where_terms,
                            subqueries,
                            index_method_candidates,
                            params,
                            analyze_stats,
                            available_indexes,
                            table_references,
                            schema,
                        )?;
                        join_order.clear();
                        // A loop only: a hash join here would build from the bushy run's probe.
                        let looped = joined.filter(|joined| {
                            joined.data.last().is_some_and(|&(_, method)| {
                                !matches!(
                                    access_methods_arena
                                        .get(method)
                                        .map(|method| &method.params),
                                    Some(AccessMethodParams::HashJoin { .. })
                                )
                            })
                        });
                        let Some(mut joined) = looped else {
                            break;
                        };
                        joined.inner_joins = vec![run];
                        plan = joined;
                    }
                    tracing::debug!(target: "amphora::join_search", cost = plan.cost.0, plan = ?plan, "a whole bushy plan weighed");
                    let cheaper = plan.data.len() == num_tables
                        && plan.cost < cost_upper_bound
                        && best_plan.as_ref().is_none_or(|best| plan.cost < best.cost);
                    if !cheaper {
                        access_methods_arena.truncate(arena_len);
                        continue;
                    }
                    best_plan = Some(plan);
                    // A bushy plan's run reads its rows before the loops: it keeps no order.
                    best_plan_is_also_ordered = false;
                }
            }
        }
    }

    super::search_budget::note_search(
        super::search_budget::Algorithm::Exact,
        subsets_built.saturating_add(pairs_tried),
        search_started.elapsed(),
    );
    let filtered_table_rows = singleton_filtered_rows(num_tables, set_rows)?;
    let result = match best_plan {
        Some(best_plan) => Ok(Some(BestJoinOrderResult {
            best_plan,
            best_ordered_plan: if best_plan_is_also_ordered {
                None
            } else {
                best_ordered_plan
            },
            filtered_table_rows,
        })),
        None => Err(LimboError::PlanningError("no query solution".to_string())),
    };
    carry(result, carried_plan, best_plan_is_also_ordered)
}

/// PL.8: the tables the search may plan bushy, `joined_tables[..core]`, None where it tries no
/// bushy plan. The core's tables are inner joins free to move (no conflict rule orders them) and
/// (lane pl8-19) LEFT JOINs the search may move (`is_movable_left_join`), which a bushy pair takes
/// only as `bushy_pair_keeps_left_joins` allows; the rest, `joined_tables[core..]`, the longest run
/// of semi and anti joins (EXISTS, NOT EXISTS) and LEFT JOINs that ends the FROM list, which the
/// emitter runs as the last loops (`required_lhs_by_table`), so a bushy plan of the core is
/// followed by them in their order (lane pl8-15; LEFT JOINs, lane pl8-16: each is a loop over its
/// right table for each row of the plan so far, null-extended where none matches, as in a
/// left-deep plan). None for fewer than three tables in the core, a lateral join or one that keeps
/// its place, a semi or anti join before an inner one, a RIGHT or FULL JOIN, or a connection that
/// asks for nested loops only: the cases the emitter's build groups refuse (`bushy_build_groups`)
/// or the tail can't follow.
fn bushy_core(
    joined_tables: &[JoinedTable],
    table_references: &TableReferences,
    planning_context: JoinPlanningContext<'_>,
    required_lhs_by_table: Option<&[TableMask]>,
) -> Option<usize> {
    if planning_context.join_methods == crate::JoinMethods::NestedLoopsOnly
        || table_references.has_right_or_full_join()
    {
        return None;
    }
    let follows = |table: &JoinedTable| {
        is_movable_left_join(table)
            || table.join_info.as_ref().is_some_and(|info| {
                info.is_semi_or_anti() && !info.is_outer() && !info.no_reorder && !info.lateral
            })
    };
    let core = joined_tables
        .iter()
        .rposition(|table| !follows(table))
        .map_or(0, |last_inner| last_inner.saturating_add(1));
    let inner = joined_tables.get(..core)?;
    let free = inner.iter().all(|table| {
        is_movable_left_join(table)
            || !table
                .join_info
                .as_ref()
                .is_some_and(JoinInfo::is_ordering_constrained)
    });
    let ordered = required_lhs_by_table.is_none_or(|required| {
        required.iter().enumerate().all(|(table, lhs)| {
            let earlier = lhs.iter().all(|before| before < table);
            match inner.get(table) {
                Some(core_table) => lhs.is_empty() || (is_movable_left_join(core_table) && earlier),
                None => earlier,
            }
        })
    });
    if core >= 3 && free && ordered {
        Some(core)
    } else {
        None
    }
}

/// PL.8 (lane pl8-19): whether `table` is the right table of a LEFT JOIN the search may move, one
/// no CROSS or LATERAL join keeps in place: its conflict rule is the tables its ON terms read
/// (`required_lhs_by_table`).
pub(crate) fn is_movable_left_join(table: &JoinedTable) -> bool {
    table.join_info.as_ref().is_some_and(|info| {
        info.join_type == JoinType::LeftOuter && !info.no_reorder && !info.lateral
    })
}

/// PL.8 (lane pl8-19): whether the bushy pair of the run `build_mask` and the probe `probe` keeps
/// the LEFT JOINs of the core as their outer joins are. The run's rows are joined and
/// null-extended in the probe's build input before any table outside the run is read, so a LEFT
/// JOIN's right table may stand in the run only with the tables its ON terms read, all in the run:
/// then `(outer, probe, run's left side) LEFT JOIN t ON p` is `outer JOIN (probe JOIN (run's left
/// side LEFT JOIN t ON p))` by the left-asscom and associativity rules (Moerkotte, Fender and Eich,
/// SIGMOD 2013), each of the run's null-extended rows a row of the tree. A term above the outer
/// join that reads its right table (a WHERE term, or an inner join's ON term) is not one of `p`,
/// so it stays above it: it runs on the run's rows at the probe, NULL rows included, or in the
/// build input after the NULL row is made (`emitter::select`'s materialization), never inside the
/// ON's test, where it would turn a NULL row into none. The right table is never the probe (an
/// inner hash join's probe makes no NULL row), and an ON term holding a subquery keeps it out of
/// the run (the emitter can't place the subquery's tables there). A LEFT JOIN outside the pair is
/// one of the outer loops, where the subsets the search builds hold its ON's tables before it: those
/// grown past one table, and those of one table only where it must follow none (lane C6).
///
/// Lane pl8-20 (T-PL.8.14), with `left_join_probes` (`Connection::set_bushy_left_join_probes`):
/// the right table may be the probe, read by an outer hash join (`HashJoinType::LeftOuter`) whose
/// build side is the run. For each outer row the probe pass marks the run's rows its ON terms
/// matched, and the rows it didn't match come out once, NULL-extended, after the pass (the hash
/// table's matched bits are reset at each pass's start): `(outer JOIN run) LEFT JOIN t ON p`, the
/// order `outer, run, t` a left-deep plan may take, which the caller checks
/// (`can_add_table_to_prefix`). Its ON terms run at the probe, before the match is marked; a term
/// between the outer loops and the run runs after it, and again on each unmatched row, so a run's
/// row that no outer row joins comes out for none. An ON term with a subquery keeps the table from
/// the probe, as from the run.
fn bushy_pair_keeps_left_joins(
    joined_tables: &[JoinedTable],
    where_clause: &[WhereTerm],
    where_terms: &[WhereTermInfo],
    build_mask: &TableMask,
    probe: usize,
    left_join_probes: bool,
) -> bool {
    let keeps = |table: usize| {
        let Some(joined) = joined_tables.get(table) else {
            return false;
        };
        if !is_movable_left_join(joined) {
            return true;
        }
        let on_origin = JoinOrigin::Outer(joined.internal_id);
        let mut on_terms = where_clause
            .iter()
            .zip(where_terms)
            .filter(|(term, _)| term.origin.join_origin() == Some(on_origin));
        if table == probe {
            return left_join_probes
                && on_terms.all(|(term, _)| !expr_references_any_subquery(&term.expr));
        }
        on_terms.all(|(term, info)| {
            build_mask.contains_all_set_bits_of(&info.table_mask)
                && !expr_references_any_subquery(&term.expr)
        })
    };
    keeps(probe) && build_mask.iter().all(keeps)
}

fn has_connected_legal_candidate(
    prefix: &TableMask,
    num_tables: usize,
    where_terms: &[WhereTermInfo],
    required_lhs_by_table: Option<&[TableMask]>,
    left_join_illegal_map: Option<&HashMap<usize, TableMask>>,
) -> bool {
    (0..num_tables).any(|candidate| {
        !prefix.get(candidate)
            && can_add_table_to_prefix(
                prefix,
                candidate,
                required_lhs_by_table,
                left_join_illegal_map,
            )
            && tables_are_connected(prefix, candidate, where_terms)
    })
}

fn can_add_table_to_prefix(
    prefix: &TableMask,
    candidate: usize,
    required_lhs_by_table: Option<&[TableMask]>,
    left_join_illegal_map: Option<&HashMap<usize, TableMask>>,
) -> bool {
    let has_required_tables = required_lhs_by_table
        .and_then(|required| required.get(candidate))
        .is_none_or(|required| prefix.contains_all_set_bits_of(required));
    let keeps_outer_join_order = left_join_illegal_map
        .and_then(|illegal| illegal.get(&candidate))
        .is_none_or(|illegal| !prefix.intersects(illegal));
    has_required_tables && keeps_outer_join_order
}

fn tables_are_connected(
    prefix: &TableMask,
    candidate: usize,
    where_terms: &[WhereTermInfo],
) -> bool {
    where_terms
        .iter()
        .any(|term| term.table_mask.get(candidate) && term.table_mask.intersects(prefix))
}

/// The subsets of two tables or more the search builds plans for before it gives the join to the
/// greedy search (docs/design/planner.md decision 19): Neumann and Radke's budget of 10,000
/// connected subgraphs, within which they solve exactly (SIGMOD 2018), measured on JOB in
/// bench/records/2026-11-06-jupiter-planner-search.md.
pub const JOIN_SEARCH_BUDGET: usize = 10_000;

/// The subsets of tables the search builds a plan for, by size (the first level the single tables,
/// each next one the sets a table larger), in the order found; `None` once they pass `budget`.
///
/// A set is the plan of a smaller one with one more table, which `compute_best_join_order` takes
/// when that table may follow every table of the smaller set (`can_add_table_to_prefix`) and the
/// set holds every table each of its tables must follow, and when it is joined to the smaller set
/// by a term or no table that may follow it is: so the sets are the connected ones, cross products
/// only where no join term is left, as DPccp enumerates (Moerkotte and Neumann, VLDB 2006), on a
/// worklist instead of its recursion (CLAUDE.md §11), each set extended one table at a time; the
/// bushy plans pair these sets afterwards (PL.8). The walk does at most `budget` times the tables' count of checks.
fn searchable_subsets(
    num_tables: usize,
    where_terms: &[WhereTermInfo],
    required_lhs_by_table: Option<&[TableMask]>,
    left_join_illegal_map: Option<&HashMap<usize, TableMask>>,
    budget: usize,
) -> Result<Option<Vec<Vec<TableMask>>>> {
    // The tables each table shares a term with: a set and a table are joined by a term when the
    // table's neighbours meet the set (`tables_are_connected`).
    let mut neighbours: Vec<TableMask> = Vec::with_capacity(num_tables);
    for table in 0..num_tables {
        let mut mask = TableMask::default();
        for term in where_terms.iter().filter(|term| term.table_mask.get(table)) {
            mask.union_with(&term.table_mask)?;
        }
        mask.clear(table);
        neighbours.push(mask);
    }
    let holds_its_required = |set: &TableMask| {
        required_lhs_by_table.is_none_or(|required| {
            set.iter().all(|table| {
                required
                    .get(table)
                    .is_none_or(|required| set.contains_all_set_bits_of(required))
            })
        })
    };
    let joined = |set: &TableMask, table: usize| {
        neighbours
            .get(table)
            .is_some_and(|neighbours| neighbours.intersects(set))
    };

    let mut singles = Vec::with_capacity(num_tables);
    for table in 0..num_tables {
        let mut mask = TableMask::default();
        mask.set(table)?;
        singles.push(mask);
    }
    let mut levels = vec![singles];
    let mut found = 0usize;
    while let Some(level) = levels.last() {
        let mut next: Vec<TableMask> = Vec::new();
        let mut seen: HashSet<TableMask> = HashSet::default();
        for set in level {
            let legal = |table: usize| {
                !set.get(table)
                    && can_add_table_to_prefix(
                        set,
                        table,
                        required_lhs_by_table,
                        left_join_illegal_map,
                    )
            };
            let must_join = (0..num_tables).any(|table| legal(table) && joined(set, table));
            for table in (0..num_tables).filter(|&table| legal(table)) {
                if must_join && !joined(set, table) {
                    continue;
                }
                let mut grown = set.try_clone()?;
                grown.set(table)?;
                if !holds_its_required(&grown) || seen.contains(&grown) {
                    continue;
                }
                found = found.checked_add(1).ok_or_else(|| {
                    LimboError::PlanningError("join search: subsets overflow".to_string())
                })?;
                if found > budget {
                    return Ok(None);
                }
                seen.insert(grown.try_clone()?);
                next.push(grown);
            }
        }
        if next.is_empty() {
            break;
        }
        levels.push(next);
    }
    Ok(Some(levels))
}

/// The join order past `JOIN_SEARCH_BUDGET`'s subsets (docs/design/planner.md decision 19): a
/// left-deep tree, n² joins tried, O(n) space, built by
/// 1. starting with the table that best balances local filtering and indexed-seek benefits;
/// 2. adding at each step, of the tables that may come next, the one whose joined set has the
///    fewest estimated rows (`JoinedSetRows`), the cheaper plan where they tie: a table's filter
///    counts at the step it is added, for every step after it. This is the step of Greedy Operator
///    Ordering (Fegaras, DEXA 1998), which merges the pair of trees of the smallest result, taken
///    one table at a time.
///
/// Respects outer join ordering constraints.
#[allow(clippy::too_many_arguments)]
fn compute_greedy_join_order<'a>(
    set_rows: &mut JoinedSetRows<'_>,
    joined_tables: &[JoinedTable],
    initial_input_cardinality: f64,
    planning_context: JoinPlanningContext<'_>,
    constraints: &'a [TableConstraints],
    base_table_rows: &[RowCountEstimate],
    access_methods_arena: &'a mut Vec<AccessMethod>,
    where_clause: &mut [WhereTerm],
    where_terms: &[WhereTermInfo],
    subqueries: &[NonFromClauseSubquery],
    index_method_candidates: &[IndexMethodCandidate],
    params: &CostModelParams,
    analyze_stats: &AnalyzeStats,
    available_indexes: &AvailableIndexes,
    table_references: &TableReferences,
    schema: &Schema,
) -> Result<Option<BestJoinOrderResult>> {
    let num_tables = joined_tables.len();
    if num_tables == 0 {
        return Ok(None);
    }

    let left_join_deps: HashMap<usize, TableMask> =
        required_lhs_by_table(joined_tables, where_clause, where_terms)?
            .into_iter()
            .enumerate()
            .filter(|(_, required)| !required.is_empty())
            .collect();

    let mut remaining: TableMask = (0..num_tables).try_collect()?;
    let mut join_order: Vec<JoinOrderMember> = Vec::with_capacity(num_tables);

    // Pick the starting table using local filters and directed indexed-seek benefits.
    let first_idx = find_best_starting_table(
        num_tables,
        joined_tables,
        constraints,
        base_table_rows,
        &left_join_deps,
        analyze_stats,
        params,
    )?;
    let first_table = &joined_tables[first_idx];
    join_order.push(JoinOrderMember {
        table_id: first_table.internal_id,
        original_idx: first_idx,
        is_outer: false, // First table cannot be outer join RHS
    });
    remaining.clear(first_idx);

    let mut current_plan: JoinN = join_lhs_and_rhs(
        None,
        set_rows,
        initial_input_cardinality,
        first_table,
        &constraints[first_idx],
        constraints,
        base_table_rows,
        &join_order,
        planning_context,
        access_methods_arena,
        Cost(f64::MAX),
        joined_tables,
        where_clause,
        where_terms,
        subqueries,
        index_method_candidates,
        params,
        analyze_stats,
        available_indexes,
        table_references,
        schema,
    )?
    .ok_or_else(|| LimboError::PlanningError("no query solution".to_string()))?;

    // Greedily add remaining tables, always picking the fewest rows joined.
    while !remaining.is_empty() {
        let current_mask: TableMask = join_order.iter().map(|m| m.original_idx).try_collect()?;

        // The best next table: its index, its joined set's rows and its plan.
        let mut best: Option<(usize, f64, JoinN)> = None;

        let candidate_is_legal = |candidate| {
            left_join_deps
                .get(&candidate)
                .is_none_or(|required| current_mask.contains_all_set_bits_of(required))
        };
        let must_stay_connected = remaining.iter().any(|candidate| {
            candidate_is_legal(candidate)
                && tables_are_connected(&current_mask, candidate, where_terms)
        });

        for idx in &remaining {
            if !candidate_is_legal(idx)
                || (must_stay_connected && !tables_are_connected(&current_mask, idx, where_terms))
            {
                continue;
            }

            let table = &joined_tables[idx];
            join_order.push(JoinOrderMember {
                table_id: table.internal_id,
                original_idx: idx,
                is_outer: table.join_info.as_ref().is_some_and(|ji| ji.is_outer()),
            });
            let plan = join_lhs_and_rhs(
                Some(&current_plan),
                set_rows,
                initial_input_cardinality,
                table,
                &constraints[idx],
                constraints,
                base_table_rows,
                &join_order,
                planning_context,
                access_methods_arena,
                Cost(f64::MAX),
                joined_tables,
                where_clause,
                where_terms,
                subqueries,
                index_method_candidates,
                params,
                analyze_stats,
                available_indexes,
                table_references,
                schema,
            );
            join_order.pop();
            let Some(plan) = plan? else {
                continue;
            };
            let mut joined = current_mask.try_clone()?;
            joined.set(idx)?;
            let rows = set_rows.rows(&joined);
            if best.as_ref().is_none_or(|(_, best_rows, best_plan)| {
                rows < *best_rows || (rows == *best_rows && plan.cost < best_plan.cost)
            }) {
                best = Some((idx, rows, plan));
            }
        }

        let (next_idx, _, next_plan) = best.ok_or_else(|| {
            LimboError::PlanningError("Greedy join ordering: no valid next table".to_string())
        })?;

        let next_table = &joined_tables[next_idx];
        join_order.push(JoinOrderMember {
            table_id: next_table.internal_id,
            original_idx: next_idx,
            is_outer: next_table
                .join_info
                .as_ref()
                .is_some_and(|ji| ji.is_outer()),
        });
        remaining.clear(next_idx);
        current_plan = next_plan;
    }

    let filtered_table_rows = singleton_filtered_rows(joined_tables.len(), set_rows)?;
    Ok(Some(BestJoinOrderResult {
        best_plan: current_plan,
        best_ordered_plan: None, // Greedy doesn't track ordered variants
        filtered_table_rows,
    }))
}

/// From each table, the tables that must come after it: `required_lhs_by_table` turned around.
fn left_join_illegal_map(required_lhs_by_table: &[TableMask]) -> Result<HashMap<usize, TableMask>> {
    let mut left_join_illegal_map: HashMap<usize, TableMask> = HashMap::default();
    for (rhs, required_lhs) in required_lhs_by_table.iter().enumerate() {
        for lhs in required_lhs.iter() {
            left_join_illegal_map.entry(lhs).or_default().set(rhs)?;
        }
    }
    Ok(left_join_illegal_map)
}

/// For each table, the tables that must come before it in any join order.
///
/// PL.8, CD-C's conflict rules (Moerkotte, Fender and Eich, SIGMOD 2013) for the left-deep orders
/// the search makes. A LEFT JOIN's right table must follow the tables its ON terms read (its
/// syntactic eligibility set): the left-asscom rule `(e1 LEFT JOIN e2) op e3 = (e1 op e3) LEFT JOIN
/// e2`, which holds for op an inner, left, semi or anti join whose term doesn't read e2, lets every
/// other table of its left side move after it. A later table whose term reads the right table
/// follows it by that term; a WHERE term on it runs after its NULL row, at the later table's loop.
/// When the ON terms read no table of its left side (`ON 1`, `ON b.x = 5`), CD-C's rule keeps its
/// whole left side before it, as it keeps every table before a semi, anti, FULL, CROSS or LATERAL
/// join's: the emitter runs a semi or anti join's table as the last loops (its no-match path enters
/// the row's body), so their order stays as it was.
fn required_lhs_by_table(
    joined_tables: &[JoinedTable],
    where_clause: &[WhereTerm],
    where_terms: &[WhereTermInfo],
) -> Result<Vec<TableMask>> {
    let mut required_lhs_by_table = vec![TableMask::default(); joined_tables.len()];
    for (j, (joined_table, required)) in joined_tables
        .iter()
        .zip(required_lhs_by_table.iter_mut())
        .enumerate()
    {
        let Some(join_info) = joined_table.join_info.as_ref() else {
            continue;
        };
        if !join_info.is_ordering_constrained() {
            continue;
        }
        let left_join_free = join_info.join_type == JoinType::LeftOuter
            && !join_info.no_reorder
            && !join_info.lateral;
        if left_join_free {
            let on_origin = JoinOrigin::Outer(joined_table.internal_id);
            let mut read = TableMask::default();
            for (term, info) in where_clause.iter().zip(where_terms) {
                if term.origin.join_origin() == Some(on_origin) {
                    read.union_with(&info.table_mask)?;
                }
            }
            for table in read.iter().filter(|&table| table < j) {
                required.set(table)?;
            }
        }
        if required.is_empty() {
            *required = (0..j).try_collect()?;
        }
    }
    // A RIGHT or FULL JOIN is a reordering barrier in both directions.
    // A later table cannot move before its right operand because the
    // unmatched-right scan runs after the normal loops.
    for (k, t) in joined_tables.iter().enumerate() {
        if !t.join_info.as_ref().is_some_and(JoinInfo::keeps_right_rows) {
            continue;
        }
        for required_lhs in required_lhs_by_table.iter_mut().skip(k + 1) {
            required_lhs.set(k)?;
        }
    }
    Ok(required_lhs_by_table)
}

/// Select the best starting table for greedy join ordering by evaluating indexed-seek benefits.
///
/// Score = base_rows * filter_selectivity * table's indexed-seek multiplier
///
/// The multiplier is lower (better) for tables that enable indexed seeks on others
/// (e.g., a fact table in a star schema) and higher for tables that are themselves
/// better reached via an index only after a predecessor has been joined.
///
/// Lower score wins. Outer join RHS tables are excluded.
fn find_best_starting_table(
    num_tables: usize,
    joined_tables: &[JoinedTable],
    constraints: &[TableConstraints],
    base_table_rows: &[RowCountEstimate],
    left_join_deps: &HashMap<usize, TableMask>,
    analyze_stats: &AnalyzeStats,
    params: &CostModelParams,
) -> Result<usize> {
    let multipliers = compute_indexed_seek_benefits(
        num_tables,
        joined_tables,
        constraints,
        base_table_rows,
        left_join_deps,
        analyze_stats,
        params,
    )?;

    let mut best: Option<(usize, f64)> = None;
    for t in 0..num_tables {
        if left_join_deps.contains_key(&t) {
            continue; // Outer join RHS - cannot be first
        }

        let base_rows = *base_table_rows[t];

        // Self-constraints compare columns within the same table (e.g., t.col1 < t.col2).
        let self_mask = {
            let mut m = TableMask::default();
            m.set(t)?;
            m
        };

        // Include literal constraints (lhs_mask empty) and self-constraints in selectivity
        let selectivity: f64 = constraints[t]
            .constraints
            .iter()
            .filter(|c| c.lhs_mask.is_empty() || c.lhs_mask == self_mask)
            .map(|c| c.selectivity)
            .product();

        let score = base_rows * selectivity * multipliers[t];

        if best.is_none_or(|(_, s)| score < s) {
            best = Some((t, score));
        }
    }

    // Table 0 is never an outer join's right table, so a query's join has a start; a set of
    // tables without one is refused.
    best.map(|(table, _)| table).ok_or_else(|| {
        LimboError::PlanningError("Greedy join ordering: no valid starting table".to_string())
    })
}

#[derive(Debug, Default, Clone, Copy)]
struct IndexedSeekBenefit {
    /// measures how much choosing this table first enables indexed seeks on other tables.
    /// Higher is better for a starting table.
    reward: f64,
    /// measures how much this table prefers some other table to be joined first
    /// so it can be reached through an indexed seek.
    /// Higher indicates that it is a poor starting choice.
    penalty: f64,
}

impl IndexedSeekBenefit {
    fn multiplier(&self) -> f64 {
        (1.0 + self.penalty) / (1.0 + self.reward)
    }
}

/// Compute directed indexed-seek benefits for single-table starting choices.
///
/// A table enables a seek on another when its presence in the join prefix allows
/// the second table to use an indexed seek instead of a scan. The returned
/// multiplier is lower for better starting choices.
fn compute_indexed_seek_benefits(
    num_tables: usize,
    joined_tables: &[JoinedTable],
    constraints: &[TableConstraints],
    base_table_rows: &[RowCountEstimate],
    left_join_deps: &HashMap<usize, TableMask>,
    analyze_stats: &AnalyzeStats,
    params: &CostModelParams,
) -> Result<Vec<f64>> {
    let mut benefits = vec![IndexedSeekBenefit::default(); num_tables];

    let mut total_constant_score = 0.0;
    let mut constant_scores = vec![0.0; num_tables];
    let empty_lhs_mask = TableMask::default();

    for rhs in 0..num_tables {
        let rhs_constraints = &constraints[rhs];
        let rhs_table = &joined_tables[rhs];
        let rhs_base_rows = base_table_rows[rhs];

        if let Some(deps) = left_join_deps.get(&rhs) {
            if deps.count() > 1 {
                continue;
            }
            if let Some(dep_t) = deps.iter().next() {
                let mut lhs_mask = TableMask::default();
                lhs_mask.set(dep_t)?;
                let score = get_best_seek_score(
                    rhs_constraints,
                    &lhs_mask,
                    rhs,
                    rhs_table,
                    rhs_base_rows,
                    analyze_stats,
                    params,
                );
                if score > 0.0 {
                    benefits[dep_t].reward += score;
                    benefits[rhs].penalty += score;
                }
                continue;
            }
        }

        let mut potential_predecessors = TableMask::default();
        for candidate in &rhs_constraints.candidates {
            for cref in &candidate.refs {
                // Only the first index column can be enabled for an index
                // seek by joining a single table first.
                if cref.index_col_pos > 0 {
                    break;
                }
                let c = &rhs_constraints.constraints[cref.constraint_vec_pos];
                if c.lhs_mask.count() != 1 {
                    continue;
                }
                let Some(t) = c.lhs_mask.iter().next() else {
                    continue;
                };
                potential_predecessors.set(t)?;
            }
        }

        let constant_score = get_best_seek_score(
            rhs_constraints,
            &empty_lhs_mask,
            rhs,
            rhs_table,
            rhs_base_rows,
            analyze_stats,
            params,
        );
        if constant_score > 0.0 {
            total_constant_score += constant_score;
            constant_scores[rhs] = constant_score;
            benefits[rhs].penalty += constant_score * (num_tables.saturating_sub(1)) as f64;
        }

        for t in potential_predecessors.iter() {
            if t == rhs {
                continue;
            }
            let mut lhs_mask = TableMask::default();
            lhs_mask.set(t)?;
            let specific_score = get_best_seek_score(
                rhs_constraints,
                &lhs_mask,
                rhs,
                rhs_table,
                rhs_base_rows,
                analyze_stats,
                params,
            );
            let delta = specific_score - constant_score;
            if delta != 0.0 {
                benefits[t].reward += delta;
                benefits[rhs].penalty += delta;
            }
        }
    }

    for start in 0..num_tables {
        benefits[start].reward += total_constant_score - constant_scores[start];
    }

    Ok(benefits.into_iter().map(|b| b.multiplier()).collect())
}

/// Estimate how much `lhs_mask` improves indexed access to `rhs`.
///
/// Higher is better, based on estimated row reduction:
///
/// `ln(base_rows / estimated_rows_per_seek)`
fn get_best_seek_score(
    rhs_constraints: &TableConstraints,
    lhs_mask: &TableMask,
    rhs: usize,
    rhs_table: &JoinedTable,
    base_row_count: RowCountEstimate,
    analyze_stats: &AnalyzeStats,
    params: &CostModelParams,
) -> f64 {
    // Amphora (PL.7, T-PL.7.1): the table's reads cost its own pages.
    let params = &params.for_table(rhs_table, analyze_stats);
    let mut best_score = 0.0;
    for candidate in &rhs_constraints.candidates {
        let usable_constraint_refs = usable_constraints_for_lhs_mask(
            &rhs_constraints.constraints,
            &candidate.refs,
            lhs_mask,
            rhs,
        );
        if usable_constraint_refs.is_empty() {
            continue;
        }

        let index_info = match candidate.index.as_ref() {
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
            index: candidate.index.as_ref(),
            stats: analyze_stats,
        };
        let estimated_rows = estimate_rows_per_seek(
            index_info,
            &rhs_constraints.constraints,
            &usable_constraint_refs,
            base_row_count,
            Some(&analyze_ctx),
            params,
        )
        .max(1.0);
        let base_rows = (*base_row_count).max(1.0);
        let score = (base_rows / estimated_rows).ln().max(0.0);
        if score > best_score {
            best_score = score;
        }
    }
    best_score
}

/// Specialized version of [compute_best_join_order] that just joins tables in the order they are given
/// in the SQL query. This is used as an upper bound for any other plans -- we can give up enumerating
/// permutations if they exceed this cost during enumeration.
#[allow(clippy::too_many_arguments)]
fn compute_naive_left_deep_plan<'a>(
    set_rows: &mut JoinedSetRows<'_>,
    joined_tables: &[JoinedTable],
    initial_input_cardinality: f64,
    planning_context: JoinPlanningContext<'_>,
    base_table_rows: &[RowCountEstimate],
    access_methods_arena: &'a mut Vec<AccessMethod>,
    constraints: &'a [TableConstraints],
    where_clause: &mut [WhereTerm],
    where_terms: &[WhereTermInfo],
    subqueries: &[NonFromClauseSubquery],
    index_method_candidates: &[IndexMethodCandidate],
    params: &CostModelParams,
    analyze_stats: &AnalyzeStats,
    available_indexes: &AvailableIndexes,
    table_references: &TableReferences,
    schema: &Schema,
) -> Result<Option<JoinN>> {
    let order: Vec<usize> = (0..joined_tables.len()).collect();
    compute_left_deep_plan_in_order(
        &order,
        set_rows,
        joined_tables,
        initial_input_cardinality,
        planning_context,
        base_table_rows,
        access_methods_arena,
        constraints,
        where_clause,
        where_terms,
        subqueries,
        index_method_candidates,
        params,
        analyze_stats,
        available_indexes,
        table_references,
        schema,
    )
}

/// The left-deep plan that reads `joined_tables` in `order` (positions in it), each table by its
/// cheapest access method given the tables before it; None if a table can't be read there.
/// The naive plan is the FROM order; lane pl8-16's carried order is the last plan's (PL.8).
#[allow(clippy::too_many_arguments)]
fn compute_left_deep_plan_in_order<'a>(
    order: &[usize],
    set_rows: &mut JoinedSetRows<'_>,
    joined_tables: &[JoinedTable],
    initial_input_cardinality: f64,
    planning_context: JoinPlanningContext<'_>,
    base_table_rows: &[RowCountEstimate],
    access_methods_arena: &'a mut Vec<AccessMethod>,
    constraints: &'a [TableConstraints],
    where_clause: &mut [WhereTerm],
    where_terms: &[WhereTermInfo],
    subqueries: &[NonFromClauseSubquery],
    index_method_candidates: &[IndexMethodCandidate],
    params: &CostModelParams,
    analyze_stats: &AnalyzeStats,
    available_indexes: &AvailableIndexes,
    table_references: &TableReferences,
    schema: &Schema,
) -> Result<Option<JoinN>> {
    let n = order.len();
    turso_assert_greater_than!(n, 0);

    let mut join_order = Vec::with_capacity(n);
    for &i in order {
        let (Some(t), Some(_)) = (joined_tables.get(i), constraints.get(i)) else {
            return Ok(None);
        };
        join_order.push(JoinOrderMember {
            table_id: t.internal_id,
            original_idx: i,
            is_outer: t.join_info.as_ref().is_some_and(|j| j.is_outer()),
        });
    }

    // Start with first table
    let Some(&first) = order.first() else {
        return Ok(None);
    };
    let mut best_plan = join_lhs_and_rhs(
        None,
        set_rows,
        initial_input_cardinality,
        &joined_tables[first],
        &constraints[first],
        constraints,
        base_table_rows,
        &join_order[..1],
        planning_context,
        access_methods_arena,
        Cost(f64::MAX),
        joined_tables,
        where_clause,
        where_terms,
        subqueries,
        index_method_candidates,
        params,
        analyze_stats,
        available_indexes,
        table_references,
        schema,
    )?;
    if best_plan.is_none() {
        return Ok(None);
    }

    // Add remaining tables one at a time from left to right
    for (i, &table) in order.iter().enumerate().skip(1) {
        best_plan = join_lhs_and_rhs(
            best_plan.as_ref(),
            set_rows,
            initial_input_cardinality,
            &joined_tables[table],
            &constraints[table],
            constraints,
            base_table_rows,
            &join_order[..=i],
            planning_context,
            access_methods_arena,
            Cost(f64::MAX),
            joined_tables,
            where_clause,
            where_terms,
            subqueries,
            index_method_candidates,
            params,
            analyze_stats,
            available_indexes,
            table_references,
            schema,
        )?;
        if best_plan.is_none() {
            return Ok(None);
        }
    }

    Ok(best_plan)
}

/// Read the table IDs, extra work and selectivity of each `WHERE` term once.
fn build_where_term_info(
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
    constraints: &[TableConstraints],
) -> Result<Vec<WhereTermInfo>> {
    // A term's home is its most selective constraint's table, ties broken by the tables' names in
    // the query, not their places in FROM: the same query with its FROM list in another order
    // counts each term on the same table, and a term's home never depends on the other terms, so
    // adding one never moves another (decision 13). A semi or anti join's table is no home: it adds
    // no rows to count a filter on.
    let joined_tables = table_references.joined_tables();
    let mut homes: Vec<Option<(usize, f64)>> = vec![None; where_clause.len()];
    for (table_idx, table) in constraints.iter().enumerate() {
        let joined = joined_tables.get(table_idx);
        if joined
            .and_then(|t| t.join_info.as_ref())
            .is_some_and(JoinInfo::is_semi_or_anti)
        {
            continue;
        }
        let name = joined.map_or("", |t| t.identifier.as_str());
        for constraint in table.constraints.iter().filter(|c| !c.implied) {
            if let Some(home) = homes.get_mut(constraint.where_clause_pos.0) {
                let better = home.is_none_or(|(home_idx, selectivity)| {
                    let home_name = joined_tables
                        .get(home_idx)
                        .map_or("", |t| t.identifier.as_str());
                    constraint.selectivity < selectivity
                        || (constraint.selectivity == selectivity && name < home_name)
                });
                if better {
                    *home = Some((table_idx, constraint.selectivity));
                }
            }
        }
    }
    let mut semi_or_anti = TableMask::default();
    for (table_idx, table) in joined_tables.iter().enumerate() {
        if table
            .join_info
            .as_ref()
            .is_some_and(JoinInfo::is_semi_or_anti)
        {
            semi_or_anti.set(table_idx)?;
        }
    }
    where_clause
        .iter()
        .zip(homes)
        .map(|(term, home)| {
            let table_mask = table_mask_from_expr(&term.expr, table_references, subqueries)?;
            // A term reading a semi or anti join's table is that join's condition, unnested from
            // its EXISTS: it decides which rows of the other tables are kept, which the join's
            // estimate already says, so it filters none of them on its own.
            let home = home.filter(|_| !table_mask.intersects(&semi_or_anti));
            Ok(WhereTermInfo {
                home_table: home.map(|(table_idx, _)| table_idx),
                table_mask,
                // FIXME: The row cost also includes one simple condition. Give row work
                // and condition work separate costs so this does not need to subtract one.
                extra_steps: where_expr_steps(&term.expr).saturating_sub(1),
                // A correlated subquery's value is a row's of the tables it reads, or of an outer
                // query's: no hash join keys on a side that holds one.
                equal_tables: (!term.consumed
                    && !subqueries.iter().any(|subquery| {
                        subquery.correlated
                            && expr_references_subquery_id(&term.expr, subquery.internal_id)
                    }))
                .then(|| tables_in_equal_test(&term.expr))
                .flatten()
                .map(|(left, right)| {
                    (
                        left,
                        right,
                        term.origin.join_origin().and_then(JoinOrigin::outer_table),
                    )
                }),
            })
        })
        .collect()
}

/// Return the extra `WHERE` work that can run after this table.
fn ready_where_work(
    where_clause: &[WhereTerm],
    where_terms: &[WhereTermInfo],
    joined_mask: &TableMask,
    rhs_table_number: usize,
    rhs_table_id: TableInternalId,
) -> SmallVec<[(usize, usize); 4]> {
    where_clause
        .iter()
        .zip(where_terms)
        .enumerate()
        .filter_map(|(term_idx, (term, info))| {
            if term.consumed || info.extra_steps == 0 {
                return None;
            }
            let ready = match term.origin.join_origin().and_then(JoinOrigin::outer_table) {
                Some(table_id) => table_id == rhs_table_id,
                None => {
                    info.table_mask.get(rhs_table_number)
                        && joined_mask.contains_all_set_bits_of(&info.table_mask)
                }
            };
            ready.then_some((term_idx, info.extra_steps))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::Arc};

    use amphora_engine_parser::ast::{self, Expr, Operator, TableInternalId};

    use super::*;
    use crate::alloc::TursoSliceExt;
    use crate::{
        schema::{
            BTreeCharacteristics, BTreeTable, ColDef, ColDefFlags, Column, Index, IndexColumn,
            Schema, Table, Type,
        },
        stats::AnalyzeStats,
        translate::{
            optimizer::{
                access_method::AccessMethodParams,
                constraints::{constraints_from_where_clause, BinaryExprSide, RangeConstraintRef},
                cost_params::DEFAULT_PARAMS,
            },
            plan::{
                ColumnUsedMask, IterationDirection, JoinInfo, JoinType, Operation, TableReferences,
                WhereTerm, WhereTermOrigin,
            },
        },
        vdbe::builder::TableRefIdCounter,
        MAIN_DB_ID,
    };

    fn plan_of(tables: usize, inner_joins: &[(usize, usize)]) -> JoinN {
        JoinN {
            data: (0..tables).map(|table| (table, table)).collect(),
            output_cardinality: 1.0,
            cost: Cost(1.0),
            prefix_cardinalities: vec![1.0; tables],
            inner_joins: inner_joins
                .iter()
                .map(|&(start, end)| InnerJoin { start, end })
                .collect(),
        }
    }

    /// PL.8 (piece 1): a left-deep plan is the bushy shape's special case, a chain; runs of inner
    /// joins nest as subtrees on the inner side; runs that don't nest are refused.
    #[test]
    fn t_pl_8_bushy_shape_holds_left_deep_and_bushy_trees() {
        let left_deep = plan_of(4, &[]);
        assert!(left_deep.is_left_deep());
        assert_eq!(left_deep.tree_text().unwrap(), "(((0 1) 2) 3)");
        assert_eq!(plan_of(1, &[]).tree_text().unwrap(), "0");

        let bushy = plan_of(4, &[(2, 4)]);
        assert!(!bushy.is_left_deep());
        assert_eq!(bushy.tree_text().unwrap(), "((0 1) (2 3))");
        assert_eq!(
            plan_of(4, &[(2, 4), (1, 4)]).tree_text().unwrap(),
            "(0 (1 (2 3)))"
        );
        assert_eq!(
            plan_of(5, &[(1, 3), (3, 5)]).tree_text().unwrap(),
            "((0 (1 2)) (3 4))"
        );
        assert_eq!(
            plan_of(5, &[(1, 5), (3, 5)]).tree_text().unwrap(),
            "(0 ((1 2) (3 4)))"
        );

        for malformed in [
            &[(0, 2)][..],
            &[(1, 2)],
            &[(1, 5)],
            &[(4, 6)],
            &[(1, 3), (2, 4)],
            &[(1, 4), (1, 3)],
        ] {
            assert!(plan_of(4, malformed).tree().is_err(), "{malformed:?}");
        }
    }

    #[test]
    fn hash_join_cost_includes_probe_scan() {
        let params = &DEFAULT_PARAMS;
        let cost = estimate_hash_join_cost(
            100.0,
            1_000.0,
            250.0,
            HashJoinType::Inner,
            usize::MAX,
            1.0,
            params,
        );
        let expected = 100.0 * (params.hash_cpu_cost + params.hash_insert_cost)
            + 1_000.0 / params.rows_per_table_page
            + 1_000.0 * params.cpu_cost_per_row
            + 1_000.0 * (params.hash_cpu_cost + params.hash_lookup_cost)
            + 250.0 * params.cpu_cost_per_row;
        assert!(
            (cost.0 - expected).abs() < 1e-9 * expected,
            "{} {expected}",
            cost.0
        );
    }

    /// QT.5 step 4 (lane qs5-20, T-QT.5.15): which inputs of a sort-merge join already come in its
    /// key order. Do: join `a` and `b` on their rowids, on `a.k = b.id` and on `a.k = b.k`, `a` read
    /// by a forward scan, a backward one and its index on `k`, `b` by the probe's forward scan, with
    /// one key and two. Expect: a forward scan orders a rowid key, a backward one doesn't, the index
    /// orders its first column, and with two keys the merge leads with the one leaving most
    /// inputs ordered.
    #[test]
    fn qt_5_15_merge_inputs_in_key_order_by_rowid_and_index() {
        use crate::translate::optimizer::access_method::merge_inputs_in_key_order;

        let columns = || {
            vec![
                _create_column_rowid_alias("id"),
                _create_column_of_type("k", Type::Integer),
            ]
        };
        let mut ids = TableRefIdCounter::new();
        let (a_id, b_id) = (ids.next(), ids.next());
        let a = _create_table_reference(_create_btree_table("a", columns()), None, a_id);
        let b = _create_table_reference(_create_btree_table("b", columns()), None, b_id);
        let equal = |left: (TableInternalId, usize, bool),
                     right: (TableInternalId, usize, bool)| {
            _create_binary_expr(
                _create_column_expr(left.0, left.1, left.2),
                Operator::Equals,
                _create_column_expr(right.0, right.1, right.2),
            )
        };
        let where_clause = vec![
            equal((a_id, 0, true), (b_id, 0, true)),
            equal((a_id, 1, false), (b_id, 0, true)),
            equal((a_id, 1, false), (b_id, 1, false)),
        ];
        let scan = |index: Option<Arc<Index>>, iter_dir| AccessMethod {
            star_filter: None,
            cost: Cost(0.0),
            estimated_rows_per_outer_row: 1.0,
            consumed_where_terms: Default::default(),
            params: AccessMethodParams::BTreeTable {
                iter_dir,
                index,
                build_index: false,
                constraint_refs: vec![],
            },
        };
        let forwards = scan(None, IterationDirection::Forwards);
        let backwards = scan(None, IterationDirection::Backwards);
        let by_k = scan(
            Some(_create_index("a_k", "a", &[("k", 1)], false)),
            IterationDirection::Forwards,
        );
        let order = |read: &AccessMethod, keys: &[usize]| {
            let keys: Vec<HashJoinKey> = keys
                .iter()
                .map(|&where_clause_idx| HashJoinKey {
                    where_clause_idx,
                    build_side: BinaryExprSide::Lhs,
                })
                .collect();
            merge_inputs_in_key_order(&a, Some(read), &b, &keys, &where_clause)
        };
        assert_eq!(order(&forwards, &[0]), (true, true));
        assert_eq!(order(&backwards, &[0]), (false, true));
        assert_eq!(order(&forwards, &[1]), (false, true));
        assert_eq!(order(&by_k, &[1]), (true, true));
        assert_eq!(order(&forwards, &[2]), (false, false));
        assert_eq!(order(&by_k, &[2]), (true, false));
        assert_eq!(order(&forwards, &[2, 1]), (false, true));
        assert_eq!(order(&forwards, &[2, 0]), (true, true));
        assert_eq!(order(&forwards, &[]), (false, false));
    }

    fn default_base_rows(n: usize) -> Vec<RowCountEstimate> {
        vec![RowCountEstimate::hardcoded_fallback(&DEFAULT_PARAMS); n]
    }

    fn empty_schema() -> Schema {
        Schema::default()
    }

    fn single_table_plan_cost(where_expr: Expr) -> Cost {
        let table =
            _create_btree_table("test_table", _create_column_list(&["value"], Type::Integer));
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![_create_table_reference(
            table,
            None,
            table_id_counter.next(),
        )];
        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let mut where_clause = vec![WhereTerm::from(where_expr)];
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();
        let mut access_methods = Vec::new();
        let base_rows = default_base_rows(1);
        let schema = empty_schema();
        compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &constraints,
            &base_rows,
            &mut access_methods,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap()
        .unwrap()
        .best_plan
        .cost
    }

    #[test]
    fn automatic_index_puts_equalities_before_ranges() {
        let mut table_id_counter = TableRefIdCounter::new();
        let outer = _create_table_reference(
            _create_btree_table("outer_rows", _create_column_list(&["k"], Type::Integer)),
            None,
            table_id_counter.next(),
        );
        let inner = _create_table_reference(
            _create_btree_table(
                "inner_rows",
                _create_column_list(&["x", "k"], Type::Integer),
            ),
            Some(JoinInfo {
                join_type: JoinType::Inner,
                using: vec![],
                no_reorder: false,
                lateral: false,
            }),
            table_id_counter.next(),
        );
        let inner_id = inner.internal_id;
        let outer_id = outer.internal_id;
        let table_references = TableReferences::new(vec![outer, inner], vec![]);
        let where_clause = vec![
            _create_binary_expr(
                _create_column_expr(inner_id, 0, false),
                Operator::Greater,
                _create_numeric_literal("10"),
            ),
            _create_binary_expr(
                _create_column_expr(inner_id, 1, false),
                Operator::Equals,
                _create_column_expr(outer_id, 0, false),
            ),
        ];
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &AvailableIndexes::default(),
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let operators: Vec<_> = constraints[1]
            .temporary_index_terms
            .iter()
            .map(|term| {
                constraints[1].constraints[term.constraint_vec_pos]
                    .operator
                    .as_ast_operator()
                    .unwrap()
            })
            .collect();

        assert_eq!(operators, vec![Operator::Equals, Operator::Greater]);
    }

    /// `WHERE` work waits for every table it needs.
    #[test]
    fn where_work_runs_after_the_needed_tables() -> Result<()> {
        let mut table_id_counter = TableRefIdCounter::new();
        let first_id = table_id_counter.next();
        let second_id = table_id_counter.next();
        let joined_tables = vec![
            _create_table_reference(
                _create_btree_table("first", _create_column_list(&["value"], Type::Integer)),
                None,
                first_id,
            ),
            _create_table_reference(
                _create_btree_table("second", _create_column_list(&["value"], Type::Integer)),
                None,
                second_id,
            ),
        ];
        let table_references = TableReferences::new(joined_tables, vec![]);
        let check = |table_id| {
            _create_binary_expr(
                _create_column_expr(table_id, 0, false),
                Operator::Equals,
                _create_numeric_literal("1"),
            )
            .expr
        };
        let two_table_where = vec![WhereTerm::from(Expr::Binary(
            Box::new(check(first_id)),
            Operator::Or,
            Box::new(check(second_id)),
        ))];
        let where_terms = build_where_term_info(&two_table_where, &table_references, &[], &[])?;

        let mut joined_mask = TableMask::default();
        joined_mask.set(0)?;
        assert!(
            ready_where_work(&two_table_where, &where_terms, &joined_mask, 0, first_id).is_empty()
        );

        joined_mask.set(1)?;
        let ready = ready_where_work(&two_table_where, &where_terms, &joined_mask, 1, second_id);
        assert_eq!(ready.as_slice(), &[(0, where_terms[0].extra_steps)]);
        let mut term = WhereTerm::from(Expr::Binary(
            Box::new(check(first_id)),
            Operator::Or,
            Box::new(check(first_id)),
        ));
        term.origin = WhereTermOrigin::Join(JoinOrigin::Outer(second_id));
        let outer_join_where = vec![term];
        let where_terms = build_where_term_info(&outer_join_where, &table_references, &[], &[])?;

        let mut joined_mask = TableMask::default();
        joined_mask.set(0)?;
        assert!(
            ready_where_work(&outer_join_where, &where_terms, &joined_mask, 0, first_id).is_empty()
        );

        joined_mask.set(1)?;
        let ready = ready_where_work(&outer_join_where, &where_terms, &joined_mask, 1, second_id);
        assert_eq!(ready.as_slice(), &[(0, where_terms[0].extra_steps)]);
        Ok(())
    }

    #[test]
    fn connected_component_finishes_before_a_cross_join() -> Result<()> {
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = (0..4)
            .map(|index| {
                _create_table_reference(
                    _create_btree_table(
                        &format!("table_{index}"),
                        _create_column_list(&["key"], Type::Integer),
                    ),
                    None,
                    table_id_counter.next(),
                )
            })
            .collect::<Vec<_>>();
        let mut where_clause = vec![
            _create_binary_expr(
                _create_column_expr(joined_tables[0].internal_id, 0, false),
                Operator::Equals,
                _create_column_expr(joined_tables[1].internal_id, 0, false),
            ),
            _create_binary_expr(
                _create_column_expr(joined_tables[2].internal_id, 0, false),
                Operator::Equals,
                _create_column_expr(joined_tables[3].internal_id, 0, false),
            ),
        ];
        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )?;
        let base_table_rows =
            [1.0, 1_000_000.0, 10.0, 10.0].map(RowCountEstimate::HardcodedFallback);
        let mut access_methods = Vec::new();
        let schema = empty_schema();
        let plan = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &constraints,
            &base_table_rows,
            &mut access_methods,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )?
        .unwrap()
        .best_plan;
        let order = plan.table_numbers().collect::<Vec<_>>();
        let component = |table| table / 2;

        assert_eq!(component(order[0]), component(order[1]), "order: {order:?}");
        assert_eq!(component(order[2]), component(order[3]), "order: {order:?}");
        assert_ne!(component(order[1]), component(order[2]), "order: {order:?}");
        Ok(())
    }

    #[test]
    fn equality_class_connects_columns_through_a_third_table() -> Result<()> {
        let (table_references, table_ids) =
            equality_test_tables([Type::Integer, Type::Integer, Type::Integer]);
        let mut where_clause = vec![
            _create_binary_expr(
                _create_column_expr(table_ids[0], 0, false),
                Operator::Equals,
                _create_column_expr(table_ids[1], 0, false),
            ),
            _create_binary_expr(
                _create_column_expr(table_ids[1], 0, false),
                Operator::Equals,
                _create_column_expr(table_ids[2], 0, false),
            ),
        ];

        super::super::constraints::add_implied_column_equalities(
            &mut where_clause,
            &table_references,
        )?;

        assert_eq!(where_clause.len(), 3);
        assert!(where_clause[2].consumed);
        assert_eq!(
            table_mask_from_expr(&where_clause[2].expr, &table_references, &[])?,
            TableMask::try_from(0b101_u128)?
        );
        Ok(())
    }

    #[test]
    fn equality_class_does_not_cross_column_affinities() -> Result<()> {
        let (table_references, table_ids) =
            equality_test_tables([Type::Integer, Type::Integer, Type::Text]);
        let mut where_clause = vec![
            _create_binary_expr(
                _create_column_expr(table_ids[0], 0, false),
                Operator::Equals,
                _create_column_expr(table_ids[1], 0, false),
            ),
            _create_binary_expr(
                _create_column_expr(table_ids[1], 0, false),
                Operator::Equals,
                _create_column_expr(table_ids[2], 0, false),
            ),
        ];

        super::super::constraints::add_implied_column_equalities(
            &mut where_clause,
            &table_references,
        )?;

        assert_eq!(where_clause.len(), 2);
        Ok(())
    }

    #[test]
    fn equality_class_does_not_link_rowid_aliases() -> Result<()> {
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = (0..3)
            .map(|index| {
                _create_table_reference(
                    _create_btree_table(
                        &format!("table_{index}"),
                        vec![_create_column_rowid_alias("id")],
                    ),
                    None,
                    table_id_counter.next(),
                )
            })
            .collect::<Vec<_>>();
        let table_references = TableReferences::new(joined_tables, vec![]);
        let table_ids: [TableInternalId; 3] =
            std::array::from_fn(|index| table_references.joined_tables()[index].internal_id);
        let mut where_clause = vec![
            _create_binary_expr(
                _create_column_expr(table_ids[0], 0, true),
                Operator::Equals,
                _create_column_expr(table_ids[1], 0, true),
            ),
            _create_binary_expr(
                _create_column_expr(table_ids[1], 0, true),
                Operator::Equals,
                _create_column_expr(table_ids[2], 0, true),
            ),
        ];

        super::super::constraints::add_implied_column_equalities(
            &mut where_clause,
            &table_references,
        )?;

        assert_eq!(where_clause.len(), 2);
        Ok(())
    }

    fn equality_test_tables(column_types: [Type; 3]) -> (TableReferences, [TableInternalId; 3]) {
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = column_types
            .into_iter()
            .enumerate()
            .map(|(index, column_type)| {
                _create_table_reference(
                    _create_btree_table(
                        &format!("table_{index}"),
                        _create_column_list(&["key"], column_type),
                    ),
                    None,
                    table_id_counter.next(),
                )
            })
            .collect::<Vec<_>>();
        let table_references = TableReferences::new(joined_tables, vec![]);
        let table_ids =
            std::array::from_fn(|index| table_references.joined_tables()[index].internal_id);
        (table_references, table_ids)
    }

    /// A join graph's terms as the search sees them: each term the tables it reads.
    fn graph_terms(terms: &[&[usize]]) -> Vec<WhereTermInfo> {
        terms
            .iter()
            .map(|tables| WhereTermInfo {
                table_mask: tables.iter().copied().try_collect().unwrap(),
                extra_steps: 0,
                equal_tables: None,
                home_table: None,
            })
            .collect()
    }

    /// The subsets the search built plans for before decision 19: every subset of each size, kept
    /// where some table of it may follow the rest, already kept, by the same rule.
    fn every_subset_walk(
        num_tables: usize,
        where_terms: &[WhereTermInfo],
        required: Option<&[TableMask]>,
        illegal: Option<&HashMap<usize, TableMask>>,
    ) -> Vec<HashSet<u64>> {
        let mut levels: Vec<HashSet<u64>> = vec![(0..num_tables).map(|t| 1u64 << t).collect()];
        for size in 2..=num_tables {
            let mut level = HashSet::default();
            for bits in (1u64..1 << num_tables).filter(|b| b.count_ones() as usize == size) {
                let mask = TableMask::try_from(u128::from(bits)).unwrap();
                if required.is_some_and(|required| {
                    required
                        .iter()
                        .enumerate()
                        .any(|(t, r)| mask.get(t) && !mask.contains_all_set_bits_of(r))
                }) {
                    continue;
                }
                let kept = mask.iter().any(|rhs| {
                    let lhs_bits = bits & !(1 << rhs);
                    let lhs = TableMask::try_from(u128::from(lhs_bits)).unwrap();
                    levels[size - 2].contains(&lhs_bits)
                        && can_add_table_to_prefix(&lhs, rhs, required, illegal)
                        && (!has_connected_legal_candidate(
                            &lhs,
                            num_tables,
                            where_terms,
                            required,
                            illegal,
                        ) || tables_are_connected(&lhs, rhs, where_terms))
                });
                if kept {
                    level.insert(bits);
                }
            }
            if level.is_empty() {
                break;
            }
            levels.push(level);
        }
        levels
    }

    /// Do: find the subsets of random join graphs of up to 9 tables, with random outer and
    /// semi joins (tables that must follow every table before them) and RIGHT or FULL joins
    /// (barriers), by the connected walk and by the walk of every subset. Expect: the same subsets
    /// at every size, so the search keeps every plan it kept (planner rank 3's falsifier).
    #[test]
    fn the_connected_walk_finds_the_subsets_the_walk_of_every_subset_keeps() {
        let mut state = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move |bound: u64| {
            state ^= state << 13;
            state ^= state >> 7;
            state ^= state << 17;
            state % bound
        };
        let mut constrained_graphs = 0;
        let mut cross_products = 0;
        for _ in 0..400 {
            let num_tables = 2 + next(8) as usize;
            let mut terms: Vec<Vec<usize>> = Vec::new();
            for _ in 0..next(num_tables as u64 + 3) {
                let mut term = vec![next(num_tables as u64) as usize];
                for _ in 0..next(3) {
                    term.push(next(num_tables as u64) as usize);
                }
                terms.push(term);
            }
            let term_refs: Vec<&[usize]> = terms.iter().map(Vec::as_slice).collect();
            let where_terms = graph_terms(&term_refs);
            let mut required = vec![TableMask::default(); num_tables];
            for j in 1..num_tables {
                match next(6) {
                    0 => (0..j).for_each(|i| required[j].set(i).unwrap()),
                    1 => required
                        .iter_mut()
                        .skip(j + 1)
                        .for_each(|r| r.set(j).unwrap()),
                    _ => {}
                }
            }
            let required = (!required.iter().all(TableMask::is_empty)).then_some(required);
            let illegal = required
                .as_deref()
                .map(|required| left_join_illegal_map(required).unwrap());
            constrained_graphs += usize::from(required.is_some());

            let expected = every_subset_walk(
                num_tables,
                &where_terms,
                required.as_deref(),
                illegal.as_ref(),
            );
            let found = searchable_subsets(
                num_tables,
                &where_terms,
                required.as_deref(),
                illegal.as_ref(),
                usize::MAX,
            )
            .unwrap()
            .unwrap();
            let found: Vec<HashSet<u64>> = found
                .iter()
                .map(|level| {
                    level
                        .iter()
                        .map(|mask| mask.iter().map(|t| 1u64 << t).sum())
                        .collect()
                })
                .collect();
            assert_eq!(
                found, expected,
                "{num_tables} tables, terms {terms:?}, {required:?}"
            );
            cross_products += usize::from(
                expected
                    .last()
                    .is_some_and(|l| l.contains(&((1u64 << num_tables) - 1)))
                    && !where_terms.iter().any(|t| t.table_mask.count() > 1),
            );
        }
        // Non-vacuity: graphs with ordering constraints and graphs joined by cross products only.
        assert!(constrained_graphs > 50, "{constrained_graphs}");
        assert!(cross_products > 5, "{cross_products}");
    }

    /// Do: count a chain of 4 tables' subsets (6 of two tables or more) under budgets of 5 and 6.
    /// Expect: none past the budget of 5, every one within 6 (T-PL.3.1).
    #[test]
    fn subsets_past_the_budget_are_refused() {
        let where_terms = graph_terms(&[&[0, 1], &[1, 2], &[2, 3]]);
        assert!(searchable_subsets(4, &where_terms, None, None, 5)
            .unwrap()
            .is_none());
        let levels = searchable_subsets(4, &where_terms, None, None, 6)
            .unwrap()
            .unwrap();
        let sizes: Vec<usize> = levels.iter().map(Vec::len).collect();
        assert_eq!(sizes, [4, 3, 2, 1]);
    }

    /// Do: count the subsets of a chain of 63 tables, the most a query joins, and of a star of 40.
    /// Expect: the chain's 1,953 within the budget, so it is searched exactly; the star's 2^39 past
    /// it, refused (T-PL.3.1).
    #[test]
    fn a_long_chain_is_searched_and_a_wide_star_refused() {
        let chain: Vec<[usize; 2]> = (0..62).map(|t| [t, t + 1]).collect();
        let chain: Vec<&[usize]> = chain.iter().map(|t| t.as_slice()).collect();
        let levels = searchable_subsets(63, &graph_terms(&chain), None, None, JOIN_SEARCH_BUDGET)
            .unwrap()
            .unwrap();
        assert_eq!(levels.iter().skip(1).map(Vec::len).sum::<usize>(), 1_953);
        let star: Vec<[usize; 2]> = (1..40).map(|t| [0, t]).collect();
        let star: Vec<&[usize]> = star.iter().map(|t| t.as_slice()).collect();
        assert!(
            searchable_subsets(40, &graph_terms(&star), None, None, JOIN_SEARCH_BUDGET)
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn test_seek_score_accounts_for_composite_index_prefix() {
        let mut table_id_counter = TableRefIdCounter::new();
        let t1 = _create_btree_table("table1", _create_column_list(&["x"], Type::Integer));
        let t2 = _create_btree_table(
            "table2",
            _create_column_list(&["x", "y", "z"], Type::Integer),
        );
        let joined_tables = vec![
            _create_table_reference(t1, None, table_id_counter.next()),
            _create_table_reference(
                t2,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const TABLE1: usize = 0;
        const TABLE2: usize = 1;

        let where_clause = vec![
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE2].internal_id, 0, false),
                ast::Operator::Equals,
                _create_column_expr(joined_tables[TABLE1].internal_id, 0, false),
            ),
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE2].internal_id, 1, false),
                ast::Operator::Equals,
                _create_numeric_literal("1"),
            ),
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE2].internal_id, 2, false),
                ast::Operator::Equals,
                _create_numeric_literal("2"),
            ),
        ];

        let single_col_index = _create_index("idx_table2_x", "table2", &[("x", 0)], false);
        let composite_index = _create_index(
            "idx_table2_xyz",
            "table2",
            &[("x", 0), ("y", 1), ("z", 2)],
            false,
        );

        let single_col_score = seek_score_for_indexes(
            &joined_tables,
            &where_clause,
            VecDeque::from([single_col_index]),
        );
        let composite_score = seek_score_for_indexes(
            &joined_tables,
            &where_clause,
            VecDeque::from([composite_index]),
        );

        assert!(composite_score > single_col_score);
    }

    #[test]
    fn plan_cost_counts_long_where_condition() {
        let table_id = TableInternalId::default();
        let check = |value| {
            Expr::Binary(
                Box::new(_create_column_expr(table_id, 0, false)),
                Operator::Equals,
                Box::new(_create_numeric_literal(value)),
            )
        };
        let simple_cost = single_table_plan_cost(check("1"));
        let long_cost = single_table_plan_cost(Expr::Binary(
            Box::new(check("1")),
            Operator::Or,
            Box::new(check("2")),
        ));

        assert!(
            long_cost > simple_cost,
            "simple cost: {simple_cost:?}, long cost: {long_cost:?}"
        );
    }

    #[test]
    /// Test that [compute_best_join_order] returns None when there are no table references.
    fn test_compute_best_join_order_empty() {
        let table_references = TableReferences::new(vec![], vec![]);
        let available_indexes = AvailableIndexes::default();
        let mut where_clause = vec![];

        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap();
        assert!(result.is_none());
    }

    #[test]
    /// Test that [compute_best_join_order] returns a table scan access method when the where clause is empty.
    fn test_compute_best_join_order_single_table_no_indexes() {
        let t1 = _create_btree_table("test_table", _create_column_list(&["id"], Type::Integer));
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![_create_table_reference(t1, None, table_id_counter.next())];
        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let mut where_clause = vec![];

        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        // SELECT * from test_table
        // expecting best_best_plan() not to do any work due to empty where clause.
        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let BestJoinOrderResult { best_plan, .. } = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap()
        .unwrap();
        // Should just be a table scan access method
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, _, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
    }

    #[test]
    /// Test that [compute_best_join_order] returns a RowidEq access method when the where clause has an EQ constraint on the rowid alias.
    fn test_compute_best_join_order_single_table_rowid_eq() {
        let t1 = _create_btree_table("test_table", vec![_create_column_rowid_alias("id")]);
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![_create_table_reference(t1, None, table_id_counter.next())];

        let mut where_clause = vec![_create_binary_expr(
            _create_column_expr(joined_tables[0].internal_id, 0, true), // table 0, column 0 (rowid)
            ast::Operator::Equals,
            _create_numeric_literal("42"),
        )];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let available_indexes = AvailableIndexes::default();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        // SELECT * FROM test_table WHERE id = 42
        // expecting a RowidEq access method because id is a rowid alias.
        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap();
        assert!(result.is_some());
        let BestJoinOrderResult { best_plan, .. } = result.unwrap();
        assert_eq!(best_plan.table_numbers().collect::<Vec<_>>(), vec![0]);
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, _, constraint_refs) = _as_btree(access_method);
        assert!(!constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(constraint_refs.len() == 1);
        assert!(
            table_constraints[0].constraints
                [constraint_refs[0].eq.as_ref().unwrap().constraint_pos]
                .where_clause_pos
                == (0, BinaryExprSide::Rhs)
        );
    }

    #[test]
    /// Test that [compute_best_join_order] returns an IndexScan access method when the where clause has an EQ constraint on a primary key.
    fn test_compute_best_join_order_single_table_pk_eq() {
        let t1 = _create_btree_table(
            "test_table",
            vec![_create_column_of_type("id", Type::Integer)],
        );
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![_create_table_reference(t1, None, table_id_counter.next())];

        let mut where_clause = vec![_create_binary_expr(
            _create_column_expr(joined_tables[0].internal_id, 0, false), // table 0, column 0 (id)
            ast::Operator::Equals,
            _create_numeric_literal("42"),
        )];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let mut available_indexes = AvailableIndexes::default();
        let index = Arc::new(Index {
            name: "sqlite_autoindex_test_table_1".to_string(),
            table_name: "test_table".to_string(),
            where_clause: None,
            columns: crate::alloc::vec![IndexColumn::new("id", 0)],
            unique: true,
            ephemeral: false,
            root_page: 1,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            state: crate::schema::IndexState::Public,
        });
        available_indexes.insert_for_table_name(
            table_references.joined_tables(),
            "test_table",
            VecDeque::from([index]),
        );

        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();
        // SELECT * FROM test_table WHERE id = 42
        // expecting an IndexScan access method because id is a primary key with an index
        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap();
        assert!(result.is_some());
        let BestJoinOrderResult { best_plan, .. } = result.unwrap();
        assert_eq!(best_plan.table_numbers().collect::<Vec<_>>(), vec![0]);
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(!constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.as_ref().unwrap().name == "sqlite_autoindex_test_table_1");
        assert!(constraint_refs.len() == 1);
        assert!(
            table_constraints[0].constraints
                [constraint_refs[0].eq.as_ref().unwrap().constraint_pos]
                .where_clause_pos
                == (0, BinaryExprSide::Rhs)
        );
    }

    #[test]
    /// Test that [compute_best_join_order] moves the outer table to the inner position when an index can be used on it, but not the original inner table.
    fn test_compute_best_join_order_two_tables() {
        let t1 = _create_btree_table("table1", _create_column_list(&["id"], Type::Integer));
        let t2 = _create_btree_table("table2", _create_column_list(&["id"], Type::Integer));

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            _create_table_reference(t1, None, table_id_counter.next()),
            _create_table_reference(
                t2,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const TABLE1: usize = 0;
        const TABLE2: usize = 1;

        let mut available_indexes = AvailableIndexes::default();
        // Index on the outer table (table1)
        let index1 = Arc::new(Index {
            name: "index1".to_string(),
            table_name: "table1".to_string(),
            where_clause: None,
            columns: crate::alloc::vec![IndexColumn::new("id", 0)],
            unique: true,
            ephemeral: false,
            root_page: 1,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            state: crate::schema::IndexState::Public,
        });
        available_indexes.insert_for_table_name(&joined_tables, "table1", VecDeque::from([index1]));

        // SELECT * FROM table1 JOIN table2 WHERE table1.id = table2.id
        // expecting table2 to be chosen first due to the index on table1.id
        let mut where_clause = vec![_create_binary_expr(
            _create_column_expr(joined_tables[TABLE1].internal_id, 0, false), // table1.id
            ast::Operator::Equals,
            _create_column_expr(joined_tables[TABLE2].internal_id, 0, false), // table2.id
        )];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap();
        assert!(result.is_some());
        let BestJoinOrderResult { best_plan, .. } = result.unwrap();
        assert_eq!(best_plan.table_numbers().collect::<Vec<_>>(), vec![1, 0]);
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, _, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        let access_method = &access_methods_arena[best_plan.data[1].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(!constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.as_ref().unwrap().name == "index1");
        assert!(constraint_refs.len() == 1);
        assert!(
            table_constraints[TABLE1].constraints
                [constraint_refs[0].eq.as_ref().unwrap().constraint_pos]
                .where_clause_pos
                == (0, BinaryExprSide::Rhs)
        );
    }

    #[test]
    /// Test that [compute_best_join_order] returns a sensible order and plan for three tables, each with indexes.
    fn test_compute_best_join_order_three_tables_indexed() {
        let table_orders = _create_btree_table(
            "orders",
            vec![
                _create_column_of_type("id", Type::Integer),
                _create_column_of_type("customer_id", Type::Integer),
                _create_column_of_type("total", Type::Integer),
            ],
        );
        let table_customers = _create_btree_table(
            "customers",
            vec![
                _create_column_of_type("id", Type::Integer),
                _create_column_of_type("name", Type::Integer),
            ],
        );
        let table_order_items = _create_btree_table(
            "order_items",
            vec![
                _create_column_of_type("id", Type::Integer),
                _create_column_of_type("order_id", Type::Integer),
                _create_column_of_type("product_id", Type::Integer),
                _create_column_of_type("quantity", Type::Integer),
            ],
        );

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            _create_table_reference(table_orders, None, table_id_counter.next()),
            _create_table_reference(
                table_customers,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
            _create_table_reference(
                table_order_items,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const TABLE_NO_ORDERS: usize = 0;
        const TABLE_NO_CUSTOMERS: usize = 1;
        const TABLE_NO_ORDER_ITEMS: usize = 2;

        let mut available_indexes = AvailableIndexes::default();
        ["orders", "customers", "order_items"]
            .iter()
            .for_each(|table_name| {
                // add primary key index called sqlite_autoindex_<tablename>_1
                let index_name = format!("sqlite_autoindex_{table_name}_1");
                let index = Arc::new(Index {
                    name: index_name,
                    where_clause: None,
                    table_name: table_name.to_string(),
                    columns: crate::alloc::vec![IndexColumn::new("id", 0)],
                    unique: true,
                    ephemeral: false,
                    root_page: 1,
                    has_rowid: true,
                    index_method: None,
                    on_conflict: None,
                    state: crate::schema::IndexState::Public,
                });
                available_indexes.insert_for_table_name(
                    &joined_tables,
                    table_name,
                    VecDeque::from([index]),
                );
            });
        let customer_id_idx = Arc::new(Index {
            name: "orders_customer_id_idx".to_string(),
            table_name: "orders".to_string(),
            where_clause: None,
            columns: crate::alloc::vec![IndexColumn::new("customer_id", 1)],
            unique: false,
            ephemeral: false,
            root_page: 1,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            state: crate::schema::IndexState::Public,
        });
        let order_id_idx = Arc::new(Index {
            name: "order_items_order_id_idx".to_string(),
            table_name: "order_items".to_string(),
            where_clause: None,
            columns: crate::alloc::vec![IndexColumn::new("order_id", 1)],
            unique: false,
            ephemeral: false,
            root_page: 1,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            state: crate::schema::IndexState::Public,
        });

        available_indexes.push_front_for_table_name(&joined_tables, "orders", customer_id_idx);
        available_indexes.push_front_for_table_name(&joined_tables, "order_items", order_id_idx);

        // SELECT * FROM orders JOIN customers JOIN order_items
        // WHERE orders.customer_id = customers.id AND orders.id = order_items.order_id AND customers.id = 42
        // expecting customers to be chosen first due to the index on customers.id and it having a selective filter (=42)
        // then orders to be chosen next due to the index on orders.customer_id
        // then order_items to be chosen last due to the index on order_items.order_id
        let mut where_clause = vec![
            // orders.customer_id = customers.id
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE_NO_ORDERS].internal_id, 1, false), // orders.customer_id
                ast::Operator::Equals,
                _create_column_expr(joined_tables[TABLE_NO_CUSTOMERS].internal_id, 0, false), // customers.id
            ),
            // orders.id = order_items.order_id
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE_NO_ORDERS].internal_id, 0, false), // orders.id
                ast::Operator::Equals,
                _create_column_expr(joined_tables[TABLE_NO_ORDER_ITEMS].internal_id, 1, false), // order_items.order_id
            ),
            // customers.id = 42
            _create_binary_expr(
                _create_column_expr(joined_tables[TABLE_NO_CUSTOMERS].internal_id, 0, false), // customers.id
                ast::Operator::Equals,
                _create_numeric_literal("42"),
            ),
        ];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap();
        assert!(result.is_some());
        let BestJoinOrderResult { best_plan, .. } = result.unwrap();

        // Customers (due to =42 filter) -> Orders (due to index on customer_id) -> Order_items (due to index on order_id)
        assert_eq!(
            best_plan.table_numbers().collect::<Vec<_>>(),
            vec![TABLE_NO_CUSTOMERS, TABLE_NO_ORDERS, TABLE_NO_ORDER_ITEMS]
        );

        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.as_ref().unwrap().name == "sqlite_autoindex_customers_1");
        assert!(constraint_refs.len() == 1);
        let constraint = &table_constraints[TABLE_NO_CUSTOMERS].constraints
            [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
        assert!(constraint.lhs_mask.is_empty());

        let access_method = &access_methods_arena[best_plan.data[1].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.as_ref().unwrap().name == "orders_customer_id_idx");
        assert!(constraint_refs.len() == 1);
        let constraint = &table_constraints[TABLE_NO_ORDERS].constraints
            [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
        assert!(constraint.lhs_mask.get(TABLE_NO_CUSTOMERS));

        let access_method = &access_methods_arena[best_plan.data[2].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.as_ref().unwrap().name == "order_items_order_id_idx");
        assert!(constraint_refs.len() == 1);
        let constraint = &table_constraints[TABLE_NO_ORDER_ITEMS].constraints
            [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
        assert!(constraint.lhs_mask.get(TABLE_NO_ORDERS));
    }

    struct TestColumn {
        name: String,
        ty: Type,
        is_rowid_alias: bool,
    }

    impl Default for TestColumn {
        fn default() -> Self {
            Self {
                name: "a".to_string(),
                ty: Type::Integer,
                is_rowid_alias: false,
            }
        }
    }

    #[test]
    fn test_join_order_three_tables_no_indexes() {
        let t1 = _create_btree_table("t1", _create_column_list(&["id", "foo"], Type::Integer));
        let t2 = _create_btree_table("t2", _create_column_list(&["id", "foo"], Type::Integer));
        let t3 = _create_btree_table("t3", _create_column_list(&["id", "foo"], Type::Integer));

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            _create_table_reference(t1, None, table_id_counter.next()),
            _create_table_reference(
                t2,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
            _create_table_reference(
                t3,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        let mut where_clause = vec![
            // t2.foo = 42 (equality filter, more selective)
            _create_binary_expr(
                _create_column_expr(joined_tables[1].internal_id, 1, false), // table 1, column 1 (foo)
                ast::Operator::Equals,
                _create_numeric_literal("42"),
            ),
            // t1.foo > 10 (inequality filter, less selective)
            _create_binary_expr(
                _create_column_expr(joined_tables[0].internal_id, 1, false), // table 0, column 1 (foo)
                ast::Operator::Greater,
                _create_numeric_literal("10"),
            ),
        ];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let BestJoinOrderResult { best_plan, .. } = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap()
        .unwrap();

        // Put the table with no filter first. The two inner tables can then
        // build an automatic index once instead of scanning once per outer row.
        assert_eq!(best_plan.table_numbers().collect::<Vec<_>>(), vec![2, 1, 0]);

        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.is_none());

        let access_method = &access_methods_arena[best_plan.data[1].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.is_none());
        assert!(matches!(
            access_method.params,
            AccessMethodParams::BTreeTable {
                build_index: true,
                ..
            }
        ));

        let access_method = &access_methods_arena[best_plan.data[2].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.is_none());
        assert!(matches!(
            access_method.params,
            AccessMethodParams::BTreeTable {
                build_index: true,
                ..
            }
        ));
    }

    #[test]
    /// Test that [compute_best_join_order] chooses a "fact table" as the outer table,
    /// when it has a foreign key to all dimension tables.
    fn test_compute_best_join_order_star_schema() {
        const NUM_DIM_TABLES: usize = 9;
        const FACT_TABLE_IDX: usize = 9;

        // Create fact table with foreign keys to all dimension tables
        let mut fact_columns = vec![_create_column_rowid_alias("id")];
        for i in 0..NUM_DIM_TABLES {
            fact_columns.push(_create_column_of_type(&format!("dim{i}_id"), Type::Integer));
        }
        let fact_table = _create_btree_table("fact", fact_columns);

        // Create dimension tables, each with an id and value column
        let dim_tables: Vec<_> = (0..NUM_DIM_TABLES)
            .map(|i| {
                _create_btree_table(
                    &format!("dim{i}"),
                    vec![
                        _create_column_rowid_alias("id"),
                        _create_column_of_type("value", Type::Integer),
                    ],
                )
            })
            .collect();

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = {
            let mut refs = vec![_create_table_reference(
                dim_tables[0].clone(),
                None,
                table_id_counter.next(),
            )];
            refs.extend(dim_tables.iter().skip(1).map(|t| {
                _create_table_reference(
                    t.clone(),
                    Some(JoinInfo {
                        join_type: JoinType::Inner,
                        using: vec![],
                        no_reorder: false,
                        lateral: false,
                    }),
                    table_id_counter.next(),
                )
            }));
            refs.push(_create_table_reference(
                fact_table,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ));
            refs
        };

        let mut where_clause = vec![];

        // Add join conditions between fact and each dimension table
        for i in 0..NUM_DIM_TABLES {
            let internal_id_fact = joined_tables[FACT_TABLE_IDX].internal_id;
            let internal_id_other = joined_tables[i].internal_id;
            where_clause.push(_create_binary_expr(
                _create_column_expr(internal_id_fact, i + 1, false), // fact.dimX_id
                ast::Operator::Equals,
                _create_column_expr(internal_id_other, 0, true), // dimX.id
            ));
        }

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let available_indexes = AvailableIndexes::default();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap();
        assert!(result.is_some());
        let BestJoinOrderResult { best_plan, .. } = result.unwrap();

        // Expected optimal order: fact table as outer, with rowid seeks in any order on each dimension table
        // Verify fact table is selected as the outer table as all the other tables can use SeekRowid
        assert_eq!(
            best_plan.table_numbers().next().unwrap(),
            FACT_TABLE_IDX,
            "First table should be fact (table {}) due to available index, got table {} instead",
            FACT_TABLE_IDX,
            best_plan.table_numbers().next().unwrap()
        );

        // Verify access methods
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.is_none());
        assert!(constraint_refs.is_empty());

        for (table_number, access_method_index) in best_plan.data.iter().skip(1) {
            let access_method = &access_methods_arena[*access_method_index];
            let (iter_dir, index, constraint_refs) = _as_btree(access_method);
            assert!(iter_dir == IterationDirection::Forwards);
            assert!(index.is_none());
            assert!(constraint_refs.len() == 1);
            let constraint = &table_constraints[*table_number].constraints
                [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
            assert!(constraint.lhs_mask.get(FACT_TABLE_IDX));
            assert!(constraint.operator.as_ast_operator() == Some(ast::Operator::Equals));
        }
    }

    /// The five-table chain of [test_compute_best_join_order_linked_list] planned with `carried`
    /// as the order its last plan ran in, kept at `margin`: the plan's order and its cost.
    fn linked_list_plan_with_carried(carried: Option<&[usize]>, margin: f64) -> (Vec<usize>, f64) {
        const NUM_TABLES: usize = 5;
        let mut tables = Vec::with_capacity(NUM_TABLES);
        for i in 0..NUM_TABLES {
            let mut columns = vec![_create_column_rowid_alias("id")];
            if i < NUM_TABLES - 1 {
                columns.push(_create_column_of_type("next_id", Type::Integer));
            }
            tables.push(_create_btree_table(&format!("t{}", i + 1), columns));
        }
        let available_indexes = AvailableIndexes::default();
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables: Vec<_> = tables
            .iter()
            .map(|t| _create_table_reference(t.clone(), None, table_id_counter.next()))
            .collect();
        let mut where_clause = Vec::new();
        for i in 0..NUM_TABLES - 1 {
            where_clause.push(_create_binary_expr(
                _create_column_expr(joined_tables[i].internal_id, 1, false),
                ast::Operator::Equals,
                _create_column_expr(joined_tables[i + 1].internal_id, 0, true),
            ));
        }
        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();
        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let BestJoinOrderResult { best_plan, .. } = compute_best_join_order_with_context(
            table_references.joined_tables(),
            1.0,
            JoinPlanningContext {
                carried_order: carried,
                carried_margin: margin,
                ..JoinPlanningContext::default_with_order_target(None)
            },
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap()
        .unwrap();
        (best_plan.table_numbers().collect(), best_plan.cost.0)
    }

    /// Do: plan the five-table chain with no carried order, then carry in its reverse at no margin
    /// and at margins just under and just past the reverse's extra cost, then an order that is not
    /// one of the tables each once. Expect: the chain's order wherever the reverse costs more than
    /// the margin allows, the reverse where it costs no more, and a carried order that isn't a
    /// permutation ignored (T-PL.8.9, lane pl8-16: a statement planned again keeps its plan unless
    /// the new best is cheaper past the weights' error).
    #[test]
    fn t_pl_8_a_carried_join_order_stands_within_its_margin() {
        let chain: Vec<usize> = (0..5).collect();
        let reverse: Vec<usize> = (0..5).rev().collect();
        let (order, best) = linked_list_plan_with_carried(None, 0.0);
        assert_eq!(order, chain);
        // The reverse priced alone: carried at a margin past any cost, it is the plan.
        let (order, reverse_cost) = linked_list_plan_with_carried(Some(&reverse), 1e9);
        assert_eq!(order, reverse);
        assert!(reverse_cost > best, "{reverse_cost} vs {best}");
        let extra = reverse_cost / best - 1.0;
        let (order, _) = linked_list_plan_with_carried(Some(&reverse), 0.0);
        assert_eq!(order, chain);
        let (order, _) = linked_list_plan_with_carried(Some(&reverse), extra * 0.99);
        assert_eq!(order, chain);
        let (order, _) = linked_list_plan_with_carried(Some(&reverse), extra * 1.01);
        assert_eq!(order, reverse);
        for wrong in [&[0, 1, 2][..], &[0, 0, 1, 2, 3], &[0, 1, 2, 3, 9]] {
            let (order, _) = linked_list_plan_with_carried(Some(wrong), 1e9);
            assert_eq!(order, chain, "{wrong:?}");
        }
    }

    /// Do: plan the conflict rules of `a, b LEFT JOIN l ON l.id = b.x, e`, with `a.id = b.x` and
    /// `e.x = b.id`, and ask which pairs of a run and a probe keep the LEFT JOIN. Expect: the bushy
    /// core holds all four tables (a LEFT JOIN with an inner join after it), a pair keeps the LEFT
    /// JOIN where its run holds it with `b`, the table its ON reads, or where it stays one of the
    /// outer loops, and refuses it in a run without `b` or as the probe; with nested loops only,
    /// no core (T-PL.8.13, lane pl8-19). With LEFT JOIN probes allowed (T-PL.8.14, lane pl8-20):
    /// `l` as the probe kept, and the order before it legal only with `b` in it.
    #[test]
    fn t_pl_8_13_a_left_join_stands_in_a_bushy_run_only_with_its_on_tables() {
        let mut ids = TableRefIdCounter::new();
        let table = |name: &str| {
            _create_btree_table(
                name,
                vec![
                    _create_column_rowid_alias("id"),
                    _create_column_of_type("x", Type::Integer),
                ],
            )
        };
        let join = |join_type| {
            Some(JoinInfo {
                join_type,
                using: vec![],
                no_reorder: false,
                lateral: false,
            })
        };
        let a = _create_table_reference(table("a"), None, ids.next());
        let b = _create_table_reference(table("b"), join(JoinType::Inner), ids.next());
        let l = _create_table_reference(table("l"), join(JoinType::LeftOuter), ids.next());
        let e = _create_table_reference(table("e"), join(JoinType::Inner), ids.next());
        let (a_id, b_id, l_id, e_id) = (a.internal_id, b.internal_id, l.internal_id, e.internal_id);
        let mut on = _create_binary_expr(
            _create_column_expr(l_id, 0, true),
            Operator::Equals,
            _create_column_expr(b_id, 1, false),
        );
        on.origin = WhereTermOrigin::Join(JoinOrigin::Outer(l_id));
        let where_clause = vec![
            _create_binary_expr(
                _create_column_expr(a_id, 0, true),
                Operator::Equals,
                _create_column_expr(b_id, 1, false),
            ),
            on,
            _create_binary_expr(
                _create_column_expr(e_id, 1, false),
                Operator::Equals,
                _create_column_expr(b_id, 0, true),
            ),
        ];
        let table_references = TableReferences::new(vec![a, b, l, e], vec![]);
        let available_indexes = AvailableIndexes::default();
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();
        let where_terms =
            build_where_term_info(&where_clause, &table_references, &[], &constraints).unwrap();
        let joined = table_references.joined_tables();
        let required = required_lhs_by_table(joined, &where_clause, &where_terms).unwrap();
        let context = JoinPlanningContext::default_with_order_target(None);
        assert_eq!(
            bushy_core(
                joined,
                &table_references,
                context,
                Some(required.as_slice())
            ),
            Some(4)
        );
        let nested_loops = JoinPlanningContext {
            join_methods: crate::JoinMethods::NestedLoopsOnly,
            ..context
        };
        assert_eq!(
            bushy_core(
                joined,
                &table_references,
                nested_loops,
                Some(required.as_slice())
            ),
            None
        );
        let keeps = |run: &[usize], probe: usize| {
            let mut mask = TableMask::default();
            for &table in run {
                mask.set(table).unwrap();
            }
            bushy_pair_keeps_left_joins(joined, &where_clause, &where_terms, &mask, probe, false)
        };
        // `a JOIN (b LEFT JOIN l)` and `a JOIN ((b LEFT JOIN l) JOIN e)`.
        assert!(keeps(&[1, 2], 0));
        assert!(keeps(&[1, 2, 3], 0));
        // `l` one of the outer loops.
        assert!(keeps(&[0, 1], 3));
        // `l` in a run without `b`, and `l` as the probe.
        assert!(!keeps(&[2, 3], 1));
        assert!(!keeps(&[1, 3], 2));

        // T-PL.8.14 (lane pl8-20): with the switch on, `l` may be the probe of a run, its outer
        // hash join keeping the run's unmatched rows; the caller then asks that the outer loops
        // and the run hold every table `l` follows (`b`) and none that follows it. With the
        // switch off, today's rule above, unchanged.
        let keeps_probe = |run: &[usize], probe: usize| {
            let mut mask = TableMask::default();
            for &table in run {
                mask.set(table).unwrap();
            }
            bushy_pair_keeps_left_joins(joined, &where_clause, &where_terms, &mask, probe, true)
        };
        assert!(keeps_probe(&[1, 3], 2));
        assert!(keeps_probe(&[0, 1], 2));
        // Still never in a run without `b`.
        assert!(!keeps_probe(&[2, 3], 1));
        let illegal = left_join_illegal_map(&required).unwrap();
        let before = |tables: &[usize]| {
            let mut mask = TableMask::default();
            for &table in tables {
                mask.set(table).unwrap();
            }
            mask
        };
        // `a` outer, run `(b e)`, probe `l`: `b` is before it.
        assert!(can_add_table_to_prefix(
            &before(&[0, 1, 3]),
            2,
            Some(required.as_slice()),
            Some(&illegal)
        ));
        // Without `b` before it, no order is legal: `l` follows the table its ON reads.
        assert!(!can_add_table_to_prefix(
            &before(&[0, 3]),
            2,
            Some(required.as_slice()),
            Some(&illegal)
        ));
    }

    /// Do: note two blocks' orders, one twice. Expect: each block's latest order, under its own
    /// tables only (T-PL.8.9, lane pl8-16).
    #[test]
    fn t_pl_8_join_orders_keep_each_blocks_latest() {
        let orders = JoinOrders::default();
        let key = |names: &[&str]| names.iter().map(|n| n.to_string()).collect::<Vec<_>>();
        orders.record(key(&["a", "b"]), vec![1, 0]);
        orders.record(key(&["c", "d", "e"]), vec![2, 0, 1]);
        orders.record(key(&["a", "b"]), vec![0, 1]);
        assert_eq!(orders.len(), 2);
        assert_eq!(orders.get(&key(&["a", "b"])), Some(vec![0, 1]));
        assert_eq!(orders.get(&key(&["c", "d", "e"])), Some(vec![2, 0, 1]));
        assert_eq!(orders.get(&key(&["b", "a"])), None);
    }

    #[test]
    /// Test that [compute_best_join_order] figures out that the tables form a "linked list" pattern
    /// where a column in each table points to an indexed column in the next table,
    /// and chooses the best order based on that.
    fn test_compute_best_join_order_linked_list() {
        const NUM_TABLES: usize = 5;

        // Create tables t1 -> t2 -> t3 -> t4 -> t5 where there is a foreign key from each table to the next
        let mut tables = Vec::with_capacity(NUM_TABLES);
        for i in 0..NUM_TABLES {
            let mut columns = vec![_create_column_rowid_alias("id")];
            if i < NUM_TABLES - 1 {
                columns.push(_create_column_of_type("next_id", Type::Integer));
            }
            tables.push(_create_btree_table(&format!("t{}", i + 1), columns));
        }

        let available_indexes = AvailableIndexes::default();

        let mut table_id_counter = TableRefIdCounter::new();
        // Create table references
        let joined_tables: Vec<_> = tables
            .iter()
            .map(|t| _create_table_reference(t.clone(), None, table_id_counter.next()))
            .collect();

        // Create where clause linking each table to the next
        let mut where_clause = Vec::new();
        for i in 0..NUM_TABLES - 1 {
            let internal_id_left = joined_tables[i].internal_id;
            let internal_id_right = joined_tables[i + 1].internal_id;
            where_clause.push(_create_binary_expr(
                _create_column_expr(internal_id_left, 1, false), // ti.next_id
                ast::Operator::Equals,
                _create_column_expr(internal_id_right, 0, true), // t(i+1).id
            ));
        }

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        // Run the optimizer
        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let BestJoinOrderResult { best_plan, .. } = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap()
        .unwrap();

        // Verify the join order is exactly t1 -> t2 -> t3 -> t4 -> t5
        for i in 0..NUM_TABLES {
            assert_eq!(
                best_plan.table_numbers().nth(i).unwrap(),
                i,
                "Expected table {} at position {}, got table {} instead",
                i,
                i,
                best_plan.table_numbers().nth(i).unwrap()
            );
        }

        // Verify access methods:
        // - First table should use Table scan
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (iter_dir, index, constraint_refs) = _as_btree(access_method);
        assert!(iter_dir == IterationDirection::Forwards);
        assert!(index.is_none());
        assert!(constraint_refs.is_empty());

        // all of the rest should use rowid equality
        for (i, table_constraints) in table_constraints
            .iter()
            .enumerate()
            .take(NUM_TABLES)
            .skip(1)
        {
            let access_method = &access_methods_arena[best_plan.data[i].1];
            let (iter_dir, index, constraint_refs) = _as_btree(access_method);
            assert!(iter_dir == IterationDirection::Forwards);
            assert!(index.is_none());
            assert!(constraint_refs.len() == 1);
            let constraint = &table_constraints.constraints
                [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
            assert!(constraint.lhs_mask.get(i - 1));
            assert!(constraint.operator.as_ast_operator() == Some(ast::Operator::Equals));
        }
    }

    #[test]
    /// Test that [compute_best_join_order] figures out that the index can't be used when only the second column is referenced
    fn test_index_second_column_only() {
        let mut joined_tables = Vec::new();

        let mut table_id_counter = TableRefIdCounter::new();

        // Create a table with two columns
        let table = _create_btree_table("t1", _create_column_list(&["x", "y"], Type::Integer));

        // Create a two-column index on (x,y)
        let index = Arc::new(Index {
            name: "idx_xy".to_string(),
            table_name: "t1".to_string(),
            where_clause: None,
            columns: crate::alloc::vec![IndexColumn::new("x", 0), IndexColumn::new("y", 1),],
            unique: false,
            root_page: 2,
            ephemeral: false,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            state: crate::schema::IndexState::Public,
        });

        let mut available_indexes = AvailableIndexes::default();

        let table = Table::BTree(table);
        joined_tables.push(JoinedTable {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            internal_id: table_id_counter.next(),
            identifier: "t1".to_string(),
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            database_id: MAIN_DB_ID,
            plan_estimate: None,
            indexed: None,
        });
        available_indexes.insert_for_table_name(&joined_tables, "t1", VecDeque::from([index]));

        // Create where clause that only references second column
        let mut where_clause = vec![WhereTerm {
            expr: Expr::Binary(
                Box::new(Expr::Column {
                    database: None,
                    table: joined_tables[0].internal_id,
                    column: 1,
                    is_rowid_alias: false,
                }),
                ast::Operator::Equals,
                Box::new(Expr::Literal(ast::Literal::Numeric(5.to_string()))),
            ),
            origin: WhereTermOrigin::Where,
            consumed: false,
        }];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let BestJoinOrderResult { best_plan, .. } = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap()
        .unwrap();

        // Verify access method is a scan, not a seek, because the index can't be used when only the second column is referenced
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (_, _, constraint_refs) = _as_btree(access_method);
        assert!(constraint_refs.is_empty());
    }

    #[test]
    /// Test that an index with a gap in referenced columns (e.g. index on (a,b,c), where clause on a and c)
    /// only uses the prefix before the gap.
    fn test_index_skips_middle_column() {
        let mut table_id_counter = TableRefIdCounter::new();
        let mut joined_tables = Vec::new();
        let mut available_indexes = AvailableIndexes::default();

        let columns = _create_column_list(&["c1", "c2", "c3"], Type::Integer);
        let table = _create_btree_table("t1", columns);
        let index = Arc::new(Index {
            name: "idx1".to_string(),
            table_name: "t1".to_string(),
            where_clause: None,
            columns: crate::alloc::vec![
                IndexColumn::new("c1", 0),
                IndexColumn::new("c2", 1),
                IndexColumn::new("c3", 2),
            ],
            unique: false,
            root_page: 2,
            ephemeral: false,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            state: crate::schema::IndexState::Public,
        });
        let table = Table::BTree(table);
        joined_tables.push(JoinedTable {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            internal_id: table_id_counter.next(),
            identifier: "t1".to_string(),
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            database_id: MAIN_DB_ID,
            plan_estimate: None,
            indexed: None,
        });
        available_indexes.insert_for_table_name(&joined_tables, "t1", VecDeque::from([index]));

        // Create where clause that references first and third columns
        let mut where_clause = vec![
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(Expr::Column {
                        database: None,
                        table: joined_tables[0].internal_id,
                        column: 0, // c1
                        is_rowid_alias: false,
                    }),
                    ast::Operator::Equals,
                    Box::new(Expr::Literal(ast::Literal::Numeric(5.to_string()))),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(Expr::Column {
                        database: None,
                        table: joined_tables[0].internal_id,
                        column: 2, // c3
                        is_rowid_alias: false,
                    }),
                    ast::Operator::Equals,
                    Box::new(Expr::Literal(ast::Literal::Numeric(7.to_string()))),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
        ];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let BestJoinOrderResult { best_plan, .. } = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap()
        .unwrap();

        // Verify access method is a seek, and only uses the first column of the index
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (_, index, constraint_refs) = _as_btree(access_method);
        assert!(index.as_ref().is_some_and(|i| i.name == "idx1"));
        assert!(constraint_refs.len() == 1);
        let constraint = &table_constraints[0].constraints
            [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
        assert!(constraint.operator.as_ast_operator() == Some(ast::Operator::Equals));
        assert!(constraint.table_col_pos == Some(0)); // c1
    }

    #[test]
    /// Test that an index seek stops after a range operator.
    /// e.g. index on (a,b,c), where clause a=1, b>2, c=3. Only a and b should be used for seek.
    fn test_index_stops_at_range_operator() {
        let mut table_id_counter = TableRefIdCounter::new();
        let mut joined_tables = Vec::new();
        let mut available_indexes = AvailableIndexes::default();

        let columns = _create_column_list(&["c1", "c2", "c3"], Type::Integer);
        let table = _create_btree_table("t1", columns);
        let index = Arc::new(Index {
            name: "idx1".to_string(),
            table_name: "t1".to_string(),
            where_clause: None,
            columns: IndexColumn::new_many(vec!["c1", "c2", "c3"]),
            root_page: 2,
            ephemeral: false,
            has_rowid: true,
            unique: false,
            index_method: None,
            on_conflict: None,
            state: crate::schema::IndexState::Public,
        });
        let table = Table::BTree(table);
        joined_tables.push(JoinedTable {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            internal_id: table_id_counter.next(),
            identifier: "t1".to_string(),
            join_info: None,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            database_id: MAIN_DB_ID,
            plan_estimate: None,
            indexed: None,
        });
        available_indexes.insert_for_table_name(&joined_tables, "t1", VecDeque::from([index]));

        // Create where clause: c1 = 5 AND c2 > 10 AND c3 = 7
        let mut where_clause = vec![
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(Expr::Column {
                        database: None,
                        table: joined_tables[0].internal_id,
                        column: 0, // c1
                        is_rowid_alias: false,
                    }),
                    ast::Operator::Equals,
                    Box::new(Expr::Literal(ast::Literal::Numeric(5.to_string()))),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(Expr::Column {
                        database: None,
                        table: joined_tables[0].internal_id,
                        column: 1, // c2
                        is_rowid_alias: false,
                    }),
                    ast::Operator::Greater,
                    Box::new(Expr::Literal(ast::Literal::Numeric(10.to_string()))),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
            WhereTerm {
                expr: Expr::Binary(
                    Box::new(Expr::Column {
                        database: None,
                        table: joined_tables[0].internal_id,
                        column: 2, // c3
                        is_rowid_alias: false,
                    }),
                    ast::Operator::Equals,
                    Box::new(Expr::Literal(ast::Literal::Numeric(7.to_string()))),
                ),
                origin: WhereTermOrigin::Where,
                consumed: false,
            },
        ];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let BestJoinOrderResult { best_plan, .. } = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap()
        .unwrap();

        // Verify access method is a seek, and uses the first two columns of the index.
        // The third column can't be used because the second is a range query.
        let access_method = &access_methods_arena[best_plan.data[0].1];
        let (_, index, constraint_refs) = _as_btree(access_method);
        assert!(index.as_ref().is_some_and(|i| i.name == "idx1"));
        assert!(constraint_refs.len() == 2);
        let constraint = &table_constraints[0].constraints
            [constraint_refs[0].eq.as_ref().unwrap().constraint_pos];
        assert!(constraint.operator.as_ast_operator() == Some(ast::Operator::Equals));
        assert!(constraint.table_col_pos == Some(0)); // c1
        let constraint = &table_constraints[0].constraints[constraint_refs[1].lower_bound.unwrap()];
        assert!(constraint.operator.as_ast_operator() == Some(ast::Operator::Greater));
        assert!(constraint.table_col_pos == Some(1)); // c2
    }

    fn _create_column(c: &TestColumn) -> Column {
        Column::new(
            Some(c.name.clone()),
            c.ty.to_string(),
            None,
            None,
            c.ty,
            None,
            ColDef {
                flags: ColDefFlags::empty().with(ColDefFlags::RowIdAlias, c.is_rowid_alias),
                ..Default::default()
            },
        )
    }
    fn _create_column_of_type(name: &str, ty: Type) -> Column {
        _create_column(&TestColumn {
            name: name.to_string(),
            ty,
            is_rowid_alias: false,
        })
    }

    fn _create_column_list(names: &[&str], ty: Type) -> Vec<Column> {
        names
            .iter()
            .map(|name| _create_column_of_type(name, ty))
            .collect()
    }

    fn _create_column_rowid_alias(name: &str) -> Column {
        _create_column(&TestColumn {
            name: name.to_string(),
            ty: Type::Integer,
            is_rowid_alias: true,
        })
    }

    /// Creates a BTreeTable with the given name and columns
    fn _create_btree_table(name: &str, columns: Vec<Column>) -> Arc<BTreeTable> {
        Arc::new(BTreeTable::new(
            1, // root_page, doesn't matter for tests
            name.to_string(),
            crate::alloc::vec![],
            columns.try_to_vec().expect(crate::alloc::ALLOC_ERR_MSG),
            BTreeCharacteristics::HAS_ROWID,
            crate::alloc::vec![],
            crate::alloc::vec![],
            crate::alloc::vec![],
            None,
        ))
    }

    fn _create_index(
        name: &str,
        table_name: &str,
        columns: &[(&str, usize)],
        unique: bool,
    ) -> Arc<Index> {
        Arc::new(Index {
            name: name.to_string(),
            table_name: table_name.to_string(),
            where_clause: None,
            columns: columns
                .iter()
                .map(|(name, pos_in_table)| IndexColumn::new((*name).to_string(), *pos_in_table))
                .try_collect()
                .unwrap(),
            unique,
            ephemeral: false,
            root_page: 1,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            state: crate::schema::IndexState::Public,
        })
    }

    /// Creates a TableReference for a BTreeTable
    fn _create_table_reference(
        table: Arc<BTreeTable>,
        join_info: Option<JoinInfo>,
        internal_id: TableInternalId,
    ) -> JoinedTable {
        let name = table.name.clone();
        let table = Table::BTree(table);
        JoinedTable {
            op: Operation::default_scan_for(&table),
            unmatched_right_rows_plan: None,
            table,
            identifier: name,
            internal_id,
            join_info,
            col_used_mask: ColumnUsedMask::default(),
            column_use_counts: Vec::new(),
            expression_index_usages: Vec::new(),
            database_id: MAIN_DB_ID,
            plan_estimate: None,
            indexed: None,
        }
    }

    /// Creates a column expression
    fn _create_column_expr(table: TableInternalId, column: usize, is_rowid_alias: bool) -> Expr {
        Expr::Column {
            database: None,
            table,
            column,
            is_rowid_alias,
        }
    }

    /// Creates a binary expression for a WHERE clause
    fn _create_binary_expr(lhs: Expr, op: Operator, rhs: Expr) -> WhereTerm {
        WhereTerm {
            expr: Expr::Binary(Box::new(lhs), op, Box::new(rhs)),
            origin: WhereTermOrigin::Where,
            consumed: false,
        }
    }

    /// Creates a numeric literal expression
    fn _create_numeric_literal(value: &str) -> Expr {
        Expr::Literal(ast::Literal::Numeric(value.to_string()))
    }

    fn seek_score_for_indexes(
        joined_tables: &[JoinedTable],
        where_clause: &[WhereTerm],
        indexes: VecDeque<Arc<Index>>,
    ) -> f64 {
        let mut available_indexes = AvailableIndexes::default();
        available_indexes.insert_for_table_name(joined_tables, "table2", indexes);
        let table_references = TableReferences::new(joined_tables.to_vec(), vec![]);
        let constraints = constraints_from_where_clause(
            where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let mut lhs_mask = TableMask::default();
        lhs_mask.set(0).unwrap();
        get_best_seek_score(
            &constraints[1],
            &lhs_mask,
            1,
            &joined_tables[1],
            RowCountEstimate::hardcoded_fallback(&DEFAULT_PARAMS),
            &AnalyzeStats::default(),
            &DEFAULT_PARAMS,
        )
    }

    fn _as_btree(
        access_method: &AccessMethod,
    ) -> (
        IterationDirection,
        Option<Arc<Index>>,
        &'_ [RangeConstraintRef],
    ) {
        match &access_method.params {
            AccessMethodParams::BTreeTable {
                iter_dir,
                index,
                constraint_refs,
                ..
            } => (*iter_dir, index.clone(), constraint_refs),
            _ => panic!("expected BTreeTable access method"),
        }
    }

    #[test]
    /// Test that when an index is available on the join column, the optimizer prefers
    /// index lookup over hash join.
    fn test_prefer_index_lookup_over_hash_join() {
        // CREATE TABLE t1(a,b,c);
        // CREATE TABLE t2(a,b,c);
        // CREATE INDEX idx_t2_a ON t2(a);
        // SELECT * FROM t1 JOIN t2 ON t1.a = t2.a;
        // Expected: SCAN t1, SEARCH t2 USING INDEX idx_t2_a (a=?)
        // Not: HASH JOIN

        let t1 = _create_btree_table("t1", _create_column_list(&["a", "b", "c"], Type::Integer));
        let t2 = _create_btree_table("t2", _create_column_list(&["a", "b", "c"], Type::Integer));

        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            _create_table_reference(t1, None, table_id_counter.next()),
            _create_table_reference(
                t2,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];

        const TABLE1: usize = 0;
        const TABLE2: usize = 1;

        // Index on t2.a
        let mut available_indexes = AvailableIndexes::default();
        let index_t2_a = Arc::new(Index {
            name: "idx_t2_a".to_string(),
            table_name: "t2".to_string(),
            where_clause: None,
            columns: crate::alloc::vec![IndexColumn::new("a", 0)],
            unique: false, // Non-unique index
            ephemeral: false,
            root_page: 2,
            has_rowid: true,
            index_method: None,
            on_conflict: None,
            state: crate::schema::IndexState::Public,
        });
        available_indexes.insert_for_table_name(&joined_tables, "t2", VecDeque::from([index_t2_a]));

        // WHERE t1.a = t2.a
        let mut where_clause = vec![_create_binary_expr(
            _create_column_expr(joined_tables[TABLE1].internal_id, 0, false), // t1.a
            ast::Operator::Equals,
            _create_column_expr(joined_tables[TABLE2].internal_id, 0, false), // t2.a
        )];

        let table_references = TableReferences::new(joined_tables, vec![]);
        let mut access_methods_arena = Vec::new();
        let table_constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();

        let base_table_rows = default_base_rows(table_references.joined_tables().len());
        let schema = empty_schema();
        let result = compute_best_join_order(
            table_references.joined_tables(),
            1.0,
            None,
            &table_constraints,
            &base_table_rows,
            &mut access_methods_arena,
            &mut where_clause,
            &[],
            &[],
            &DEFAULT_PARAMS,
            &AnalyzeStats::default(),
            &available_indexes,
            &table_references,
            &schema,
        )
        .unwrap();
        assert!(result.is_some());
        let BestJoinOrderResult { best_plan, .. } = result.unwrap();

        // Expected: t1 first (scan), t2 second (index seek)
        assert_eq!(
            best_plan.table_numbers().collect::<Vec<_>>(),
            vec![TABLE1, TABLE2],
            "Expected join order [t1, t2] to use index on t2.a"
        );

        // t1 should use table scan (no constraints)
        let access_method_t1 = &access_methods_arena[best_plan.data[0].1];
        let (_, _, constraint_refs_t1) = _as_btree(access_method_t1);
        assert!(
            constraint_refs_t1.is_empty(),
            "t1 should use table scan with no constraints"
        );

        // t2 should use index seek, NOT hash join
        let access_method_t2 = &access_methods_arena[best_plan.data[1].1];
        match &access_method_t2.params {
            AccessMethodParams::BTreeTable {
                index,
                constraint_refs,
                ..
            } => {
                assert!(
                    index.is_some(),
                    "t2 should use index idx_t2_a, not a hash join"
                );
                assert_eq!(
                    index.as_ref().unwrap().name,
                    "idx_t2_a",
                    "t2 should use index idx_t2_a"
                );
                assert!(
                    !constraint_refs.is_empty(),
                    "t2 should have constraints for index seek"
                );
            }
            AccessMethodParams::HashJoin { .. } => {
                panic!("Expected index lookup on t2, but got hash join instead");
            }
            _ => panic!("Unexpected access method for t2"),
        }
    }

    /// Do: join t1 to the whole composite unique key of t2 (t1.a = t2.a AND t1.b = t2.b), the
    /// tables on root pages of their own, first without statistics (each at the fallback's million
    /// rows), then with ANALYZE's million rows each, fifty to a counted page (PL.7). Expect: without statistics, t1 scanned and t2
    /// searched by its unique key, not a hash join whose cost rests on the fallback (decision 11);
    /// with statistics the costs decide, and a hash join of a million rows each beats a million
    /// searches of pages the cache can't hold (AC-T1.5.4, AC-T1.13.4).
    #[test]
    fn a_unique_key_join_is_searched_without_statistics() {
        fn best_plan(
            base_table_rows: &[RowCountEstimate],
            stats: &AnalyzeStats,
        ) -> (Vec<usize>, Vec<String>) {
            let table = |name: &str, root_page: i64| {
                Arc::new(BTreeTable::new(
                    root_page,
                    name.to_string(),
                    crate::alloc::vec![],
                    _create_column_list(&["a", "b", "c"], Type::Integer)
                        .try_to_vec()
                        .expect(crate::alloc::ALLOC_ERR_MSG),
                    BTreeCharacteristics::HAS_ROWID,
                    crate::alloc::vec![],
                    crate::alloc::vec![],
                    crate::alloc::vec![],
                    None,
                ))
            };
            let mut table_id_counter = TableRefIdCounter::new();
            let joined_tables = vec![
                _create_table_reference(table("t1", 2), None, table_id_counter.next()),
                _create_table_reference(
                    table("t2", 3),
                    Some(JoinInfo {
                        join_type: JoinType::Inner,
                        using: vec![],
                        no_reorder: false,
                        lateral: false,
                    }),
                    table_id_counter.next(),
                ),
            ];
            let mut available_indexes = AvailableIndexes::default();
            let key = Arc::new(Index {
                name: "t2_ab".to_string(),
                table_name: "t2".to_string(),
                where_clause: None,
                columns: crate::alloc::vec![IndexColumn::new("a", 0), IndexColumn::new("b", 1)],
                unique: true,
                ephemeral: false,
                root_page: 4,
                has_rowid: true,
                index_method: None,
                on_conflict: None,
                state: crate::schema::IndexState::Public,
            });
            available_indexes.insert_for_table_name(&joined_tables, "t2", VecDeque::from([key]));
            let equal = |column| {
                _create_binary_expr(
                    _create_column_expr(joined_tables[0].internal_id, column, false),
                    ast::Operator::Equals,
                    _create_column_expr(joined_tables[1].internal_id, column, false),
                )
            };
            let mut where_clause = vec![equal(0), equal(1)];
            let table_references = TableReferences::new(joined_tables, vec![]);
            let mut access_methods_arena = Vec::new();
            let table_constraints = constraints_from_where_clause(
                &where_clause,
                &table_references,
                &available_indexes,
                &[],
                &empty_schema(),
                &DEFAULT_PARAMS,
            )
            .unwrap();
            let schema = empty_schema();
            let BestJoinOrderResult { best_plan, .. } = compute_best_join_order(
                table_references.joined_tables(),
                1.0,
                None,
                &table_constraints,
                base_table_rows,
                &mut access_methods_arena,
                &mut where_clause,
                &[],
                &[],
                &DEFAULT_PARAMS,
                stats,
                &available_indexes,
                &table_references,
                &schema,
            )
            .unwrap()
            .unwrap();
            let loops = best_plan
                .data
                .iter()
                .map(|(_, method)| match &access_methods_arena[*method].params {
                    AccessMethodParams::HashJoin { .. } => "hash join".to_owned(),
                    AccessMethodParams::BTreeTable {
                        index: Some(index),
                        constraint_refs,
                        ..
                    } if !constraint_refs.is_empty() => format!("search {}", index.name),
                    AccessMethodParams::BTreeTable {
                        constraint_refs, ..
                    } if constraint_refs.is_empty() => "scan".to_owned(),
                    other => format!("{other:?}"),
                })
                .collect();
            (best_plan.table_numbers().collect(), loops)
        }

        assert_eq!(
            best_plan(&default_base_rows(2), &AnalyzeStats::default()),
            (
                vec![0, 1],
                vec!["scan".to_owned(), "search t2_ab".to_owned()]
            )
        );
        // PL.7: the trees' pages as ANALYZE would count them, fifty rows a page, so their index
        // passes the cache.
        let mut stats = AnalyzeStats::default();
        for name in ["t1", "t2"] {
            let table = stats.table_stats_mut(name);
            table.row_count = Some(1_000_000);
            table.pages = Some(20_000);
        }
        let (_, loops) = best_plan(
            &[
                RowCountEstimate::AnalyzeStats(1_000_000.0),
                RowCountEstimate::AnalyzeStats(1_000_000.0),
            ],
            &stats,
        );
        assert!(loops.iter().any(|step| step == "hash join"), "{loops:?}");
    }

    #[test]
    fn indexed_hash_build_requires_unfiltered_probe_or_in_seek() {
        let t1 = _create_btree_table("t1", vec![_create_column_rowid_alias("value")]);
        let mut t2 = _create_btree_table("t2", _create_column_list(&["value"], Type::Integer));
        Arc::get_mut(&mut t2).unwrap().root_page = 2;
        let mut table_id_counter = TableRefIdCounter::new();
        let joined_tables = vec![
            _create_table_reference(t1, None, table_id_counter.next()),
            _create_table_reference(
                t2,
                Some(JoinInfo {
                    join_type: JoinType::Inner,
                    using: vec![],
                    no_reorder: false,
                    lateral: false,
                }),
                table_id_counter.next(),
            ),
        ];
        let mut where_clause = vec![_create_binary_expr(
            _create_column_expr(joined_tables[0].internal_id, 0, true),
            Operator::Equals,
            _create_column_expr(joined_tables[1].internal_id, 0, false),
        )];
        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let constraints = constraints_from_where_clause(
            &where_clause,
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();
        let method = try_hash_join_access_method(
            &table_references.joined_tables()[0],
            &table_references.joined_tables()[1],
            0,
            1,
            &constraints[0],
            &constraints[1],
            &mut where_clause,
            std::iter::once((
                0,
                table_references.joined_tables()[0].internal_id,
                table_references.joined_tables()[1].internal_id,
            )),
            1_000.0,
            1_000.0,
            1_000.0,
            1.0,
            &[],
            table_references.joined_tables(),
            &DEFAULT_PARAMS,
        )
        .unwrap()
        .unwrap();

        assert_eq!(method.estimated_rows_per_outer_row, 1.0);
    }

    /// Do: ask for the greedy search's starting table when every table must follow another (an
    /// outer join's right table each). Expect: a typed planning error, not a panic (CLAUDE.md §1;
    /// planner audit row 16; T-PL.3.1).
    #[test]
    fn no_starting_table_is_a_typed_error() {
        let mut ids = TableRefIdCounter::new();
        let joined_tables: Vec<JoinedTable> = (0..2)
            .map(|n| {
                let table = _create_btree_table(
                    &format!("t{n}"),
                    _create_column_list(&["id"], Type::Integer),
                );
                _create_table_reference(table, None, ids.next())
            })
            .collect();
        let table_references = TableReferences::new(joined_tables, vec![]);
        let available_indexes = AvailableIndexes::default();
        let constraints = constraints_from_where_clause(
            &[],
            &table_references,
            &available_indexes,
            &[],
            &empty_schema(),
            &DEFAULT_PARAMS,
        )
        .unwrap();
        let mut deps: HashMap<usize, TableMask> = HashMap::default();
        for (table, other) in [(0, 1), (1, 0)] {
            let mut mask = TableMask::default();
            mask.set(other).unwrap();
            deps.insert(table, mask);
        }
        let start = find_best_starting_table(
            2,
            table_references.joined_tables(),
            &constraints,
            &default_base_rows(2),
            &deps,
            &AnalyzeStats::default(),
            &DEFAULT_PARAMS,
        );
        assert!(
            matches!(start, Err(LimboError::PlanningError(_))),
            "{start:?}"
        );
    }

    /// Lane T19 (TPC-H q03 at SF1 settled on the hash join, 2.2 times the seeks' time): q03's
    /// shape with statistics, at T17's S weights pinned (the set S's settled prepare read on
    /// adacachy2). Customer gives orders' scan a star filter that drops 4 in 5 orders rows; the
    /// join search prices it, customer's seeks on the orders rows that pass, so the planner reads
    /// orders and seeks customer and lineitem by their keys, the filter the search priced runs,
    /// and the answer is the nested loops'.
    #[test]
    fn t19_q03_star_filter_priced_in_the_search_seeks_customer() {
        use crate::translate::optimizer::learned_costs::LearnedWeights;
        let io = crate::sync::Arc::new(crate::io::MemoryIO::new());
        let db =
            crate::Database::open_file(io, ":memory:", crate::sync::Arc::new(crate::SqliteDialect))
                .unwrap();
        let conn = db.connect(crate::ConnectOpts::new()).unwrap();
        let pad = "x".repeat(100);
        for sql in [
            "CREATE TABLE customer(c_custkey INTEGER PRIMARY KEY, c_mktsegment TEXT, c_pad TEXT)"
                .to_string(),
            "CREATE TABLE orders(o_orderkey INTEGER PRIMARY KEY, o_custkey INT, o_orderdate INT, \
             o_shippriority INT, o_pad TEXT)"
                .to_string(),
            "CREATE TABLE lineitem(l_orderkey INT, l_linenumber INT, l_extendedprice REAL, \
             l_discount REAL, l_shipdate INT, l_pad TEXT, PRIMARY KEY (l_orderkey, l_linenumber))"
                .to_string(),
            format!(
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 1500) \
                 INSERT INTO customer SELECT i, CASE i % 5 WHEN 0 THEN 'BUILDING' \
                 WHEN 1 THEN 'AUTOMOBILE' WHEN 2 THEN 'MACHINERY' WHEN 3 THEN 'HOUSEHOLD' \
                 ELSE 'FURNITURE' END, '{pad}' FROM x"
            ),
            format!(
                "WITH RECURSIVE x(i) AS (VALUES(1) UNION ALL SELECT i + 1 FROM x WHERE i < 15000) \
                 INSERT INTO orders SELECT i, i * 7919 % 1500 + 1, i * 31 % 100, 0, '{pad}' FROM x"
            ),
            format!(
                "WITH RECURSIVE x(i) AS (VALUES(0) UNION ALL SELECT i + 1 FROM x WHERE i < 59999) \
                 INSERT INTO lineitem SELECT i / 4 + 1, i % 4, i % 1000 + 1.0, i % 10 / 100.0, \
                 i * 37 % 100, '{pad}' FROM x"
            ),
            "ANALYZE".to_string(),
        ] {
            conn.execute(sql).unwrap();
        }
        let sql = "SELECT l_orderkey, sum(l_extendedprice * (1 - l_discount)) AS revenue, \
                   o_orderdate, o_shippriority FROM customer, orders, lineitem \
                   WHERE c_mktsegment = 'BUILDING' AND c_custkey = o_custkey \
                   AND l_orderkey = o_orderkey AND o_orderdate < 48 AND l_shipdate > 52 \
                   GROUP BY l_orderkey, o_orderdate, o_shippriority \
                   ORDER BY revenue DESC, o_orderdate, l_orderkey LIMIT 10";
        let lines = |sql: &str| -> Vec<String> {
            let mut stmt = conn.prepare(sql).unwrap();
            stmt.run_collect_rows()
                .unwrap()
                .into_iter()
                .map(|row| {
                    row.iter()
                        .map(|value| value.to_string())
                        .collect::<Vec<_>>()
                        .join(",")
                })
                .collect()
        };
        conn.set_join_methods(crate::JoinMethods::NestedLoopsOnly);
        let nested_loops = lines(sql);
        conn.set_join_methods(crate::JoinMethods::ByCost);
        conn.pin_cost_weights(Some(LearnedWeights {
            row_in_pages: Some(2.771e-4),
            seek: 1274.07,
            hash_build: 399.51,
            hash_probe: 1393.33,
            sort: 0.7174,
            bloom_probe: 6.3695,
            where_step: 11.0479,
            page_miss: Some(0.2943),
        }));
        let plan = lines(&format!("EXPLAIN QUERY PLAN {sql}"));
        let mut stmt = conn.prepare(sql).unwrap();
        let chosen: Vec<String> = stmt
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
        let metrics = stmt.metrics();
        conn.pin_cost_weights(None);
        let at = |step: &str| plan.iter().position(|line| line.contains(step));
        let (orders, customer, lineitem) = (
            at("SCAN orders"),
            at("SEARCH customer USING INTEGER PRIMARY KEY"),
            at("SEARCH lineitem USING INDEX"),
        );
        assert!(
            orders.is_some() && orders < customer && customer < lineitem,
            "{plan:?}"
        );
        assert!(
            metrics.star_filter_rejects > 0,
            "the filter the search priced did not run: {metrics:?} {plan:?}"
        );
        assert!(!nested_loops.is_empty());
        assert_eq!(chosen, nested_loops, "{plan:?}");
    }
}
