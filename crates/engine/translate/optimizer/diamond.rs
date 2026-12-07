//! Amphora (W3-6A): Diamond-Hardened `Lookup`/`Expand` (Birler, Kemper & Neumann, PVLDB 2024)
//! and Free Join Lazy `COLT` multi-way worst-case-optimal join planner (Wang, Willsey & Suciu,
//! SIGMOD 2023).
//!
//! Recognizes eligible cyclic inner equi-join subgraphs (triangles, 4-cycles, 4-cliques, diamonds)
//! via exact iterative GYO hypergraph reduction and multi-branch hash-join diamonds, compiling
//! them into one unified `HashJoinOp::diamond_plan` without materializing $O(N^2)$ binary wedges.
//!
//! Invariants:
//! - Zero runtime recursion (`CLAUDE.md §11`): Union-Find, GYO reduction, and step scheduling
//!   are strictly iterative over bounded table/term counts.
//! - Zero picked constants (`no-picked-constants`): lazy `COLT` thresholds are passed straight
//!   from `CostModelParams` (`hash_insert_cost`, `hash_lookup_cost`, `cpu_cost_per_where_step`)
//!   and bounded by `table_share(statement_memory, tables)`.
//! - Exact SQLite 3.54.1 & PostgreSQL 19.0 semantics (`never-trade-functionality`): respects
//!   `LEFT`/`RIGHT`/`FULL`/`SEMI`/`ANTI` barriers, comparison affinities, collations (rejecting
//!   only custom collations unsupported by `HashTable`), `NULL != NULL` (`=` only, never `IS`),
//!   residual non-equi predicates, and multiset multiplicity.

use super::constraints::{BinaryExprSide, ConstraintOperator};
use super::cost_params::CostModelParams;
use crate::alloc::TursoIteratorExt;
use crate::schema::Table;
use crate::translate::collate::{resolve_comparison_collseq_with_symbols, CollationSeq};
use crate::translate::emitter::Resolver;
use crate::translate::expr::{
    as_binary_components, comparison_affinity, expr_references_any_subquery, walk_expr, WalkControl,
};
use crate::translate::plan::{
    ColtIntersectMember, DiamondBuildTable, DiamondColtPlan, DiamondKeyRef, DiamondStep,
    HashJoinKey, HashJoinMethod, HashJoinOp, HashJoinType, IterationDirection, JoinOrderMember,
    JoinOrigin, JoinType, Operation, Scan, Search, SelectPlan, SimpleAggregate, TableReferences,
    WhereTerm, WhereTermOrigin,
};
use crate::translate::planner::{expr_reads_an_outer_query, table_mask_from_expr, TableMask};
use crate::util::exprs_are_equivalent;
use crate::vdbe::affinity::Affinity;
use crate::vdbe::hash_table::{table_share, ColtCostParams};
use crate::{JoinMethods, Result};
use amphora_engine_parser::ast::{self, Expr};

#[derive(Debug, Clone)]
struct AttrNode {
    table_idx: usize,
    expr: Expr,
}

#[derive(Debug, Clone)]
struct EquiEdge {
    term_idx: usize,
    left_table: usize,
    right_table: usize,
    left_node: usize,
    right_node: usize,
    affinity: Affinity,
    collation: CollationSeq,
}

#[derive(Debug, Clone)]
struct EquivClass {
    var_id: usize,
    affinity: Affinity,
    collation: CollationSeq,
    /// `(table_idx, attr_node_idx)` members belonging to this variable equivalence class.
    members: Vec<(usize, usize)>,
}

struct UnionFind {
    parent: Vec<usize>,
    /// `(affinity, collation)` pinned on first merge so differing semantics never mix.
    spec: Vec<Option<(Affinity, CollationSeq)>>,
}

impl UnionFind {
    fn new(len: usize) -> Self {
        Self {
            parent: (0..len).collect(),
            spec: vec![None; len],
        }
    }

    fn find(&mut self, mut x: usize) -> usize {
        let mut root = x;
        while let Some(&p) = self.parent.get(root) {
            if p == root {
                break;
            }
            root = p;
        }
        while let Some(&p) = self.parent.get(x) {
            if p == root {
                break;
            }
            if let Some(slot) = self.parent.get_mut(x) {
                *slot = root;
            }
            x = p;
        }
        root
    }

    fn try_union(
        &mut self,
        a: usize,
        b: usize,
        affinity: Affinity,
        collation: CollationSeq,
    ) -> bool {
        let ra = self.find(a);
        let rb = self.find(b);
        let spec_a = self.spec.get(ra).copied().flatten();
        let spec_b = self.spec.get(rb).copied().flatten();
        let wanted = (affinity, collation);
        if spec_a.is_some_and(|s| s != wanted) || spec_b.is_some_and(|s| s != wanted) {
            return false;
        }
        if ra != rb {
            if let Some(slot) = self.parent.get_mut(rb) {
                *slot = ra;
            }
        }
        if let Some(slot) = self.spec.get_mut(ra) {
            *slot = Some(wanted);
        }
        true
    }
}

pub(crate) struct DiamondPlanInput<'a> {
    pub base_rows: &'a [f64],
    pub filtered_rows: &'a [f64],
    pub params: &'a CostModelParams,
    pub dp_plan_cost: f64,
    pub sort_was_eliminated: bool,
    pub dp_sort_penalty: f64,
}

/// Plan and apply a unified Diamond `Lookup`/`Expand` + Free Join Lazy `COLT` multi-way join
/// directly onto `plan` when a cyclic equi-join subgraph or multi-branch hash-join diamond is
/// present. Returns `true` when `plan` was upgraded.
pub(crate) fn apply_diamond_colt_plan(
    plan: &mut SelectPlan,
    resolver: &Resolver,
    input: &DiamondPlanInput<'_>,
) -> Result<bool> {
    let DiamondPlanInput {
        base_rows,
        filtered_rows,
        params,
        dp_plan_cost,
        sort_was_eliminated,
        dp_sort_penalty: _,
    } = *input;
    #[cfg(test)]
    if super::bushy_test_hook::is_active() {
        return Ok(false);
    }
    if !allows_diamond_colt(plan, resolver) {
        return Ok(false);
    }
    if matches!(plan.simple_aggregate, Some(SimpleAggregate::MinMax(_))) {
        return Ok(false);
    }
    if !sort_was_eliminated
        && (!plan.loop_order.is_empty()
            || plan
                .group_by
                .as_ref()
                .is_some_and(|group| group.sort_elided))
    {
        return Ok(false);
    }

    let inner_tables = leading_inner_btree_tables(plan);
    if inner_tables.len() < 3 {
        return Ok(false);
    }

    let graph = extract_join_graph(plan, resolver, &inner_tables)?;
    let components = connected_components(&inner_tables, &graph.edges);

    // Pick the best eligible connected component: prefer cyclic WCOJ cores first, then
    // multi-branch hash-join diamonds.
    let mut chosen: Option<(Vec<usize>, bool)> = None;
    for comp in components {
        if comp.len() < 3 {
            continue;
        }
        if outside_hash_join_reads_component(plan, &comp) {
            continue;
        }
        let cyclic = component_is_cyclic(&comp, &graph.classes);
        let acyclic_diamond = !cyclic && is_eligible_acyclic_diamond(plan, &comp, &graph.edges);
        if !cyclic && !acyclic_diamond {
            continue;
        }
        let replace = match &chosen {
            None => true,
            Some((prev_comp, prev_cyclic)) => {
                (cyclic && !*prev_cyclic)
                    || (cyclic == *prev_cyclic && comp.len() > prev_comp.len())
            }
        };
        if replace {
            chosen = Some((comp, cyclic));
        }
    }

    let Some((comp, is_cyclic)) = chosen else {
        return Ok(false);
    };

    let diamond_plan =
        match build_diamond_colt_plan(plan, &comp, &graph, base_rows, filtered_rows, params) {
            Some(dp) => dp,
            None => return Ok(false),
        };

    if is_cyclic && !diamond_plan.has_colt_intersection {
        // Still allow pure hoisted Lookup/Expand when a cycle has a multi-branch diamond,
        // otherwise require either COLT intersection or >=2 hoisted lookups.
        let lookup_count = diamond_plan
            .steps
            .iter()
            .filter(|s| matches!(s, DiamondStep::Lookup { .. }))
            .count();
        if lookup_count < 2 {
            return Ok(false);
        }
    }

    // Under cost-based join selection, respect CostModelParams: do not force hash builds when
    // host-calibrated or pinned scan + build + spill + step fanout + sort-restoration costs
    // exceed the DP plan's cost.
    if resolver.join_methods() != JoinMethods::HashJoinsOnly
        && dp_plan_cost.is_finite()
        && dp_plan_cost > 0.0
    {
        let diamond_cost = estimate_diamond_cost(plan, resolver, &diamond_plan, input);
        if diamond_cost > dp_plan_cost {
            return Ok(false);
        }
    }

    install_diamond_colt_plan(plan, &comp, diamond_plan, params)?;
    Ok(true)
}

fn diamond_key_build_expr<'a>(
    key: &DiamondKeyRef,
    where_clause: &'a [WhereTerm],
) -> Option<&'a Expr> {
    let term = where_clause.get(key.where_clause_idx)?;
    let Ok(Some((lhs, _, rhs))) = as_binary_components(&term.expr) else {
        return None;
    };
    Some(if key.build_side == BinaryExprSide::Lhs {
        lhs
    } else {
        rhs
    })
}

/// Equality selectivity of one build-side key expression derived from PK uniqueness, `ANALYZE`
/// index statistics, or `CostModelParams::sel_eq_indexed` (matching DP's indexed/hash equi-join
/// selectivity scale, zero picked constants).
fn expr_join_selectivity(
    expr: &Expr,
    table: Option<&crate::translate::plan::JoinedTable>,
    base_rows: f64,
    resolver: &Resolver,
    params: &CostModelParams,
) -> f64 {
    let min_sel = 1.0 / base_rows.max(1.0);
    match expr {
        Expr::RowId { .. } => return min_sel,
        Expr::Column {
            is_rowid_alias: true,
            ..
        } => return min_sel,
        Expr::Column { column, .. } => {
            if let Some(Table::BTree(btree)) = table.map(|t| &t.table) {
                let stats = resolver.schema().analyze_stats.table_stats(&btree.name);
                if let Some(table_stat) = stats {
                    for index in resolver.schema().get_indices(&btree.name) {
                        let leading_matches = index
                            .columns
                            .first()
                            .is_some_and(|c| c.expr.is_none() && c.pos_in_table == *column);
                        if !leading_matches {
                            continue;
                        }
                        if let Some(idx_stat) = table_stat.index_stats.get(&index.name) {
                            let total = idx_stat
                                .total_rows
                                .or(table_stat.row_count)
                                .map_or(base_rows, |r| r as f64)
                                .max(1.0);
                            if let Some(&avg_rows) = idx_stat.avg_rows_per_distinct_prefix.first() {
                                if avg_rows > 0 {
                                    return (avg_rows as f64 / total).clamp(min_sel, 1.0);
                                }
                            }
                        }
                    }
                }
            }
        }
        _ => {}
    }
    params.sel_eq_indexed.clamp(min_sel, 1.0)
}

fn keys_join_selectivity(
    keys: &[DiamondKeyRef],
    table: Option<&crate::translate::plan::JoinedTable>,
    base_rows: f64,
    where_clause: &[WhereTerm],
    resolver: &Resolver,
    params: &CostModelParams,
) -> f64 {
    let min_sel = 1.0 / base_rows.max(1.0);
    let mut sel = 1.0;
    for key in keys {
        let key_sel = diamond_key_build_expr(key, where_clause)
            .map(|e| expr_join_selectivity(e, table, base_rows, resolver, params))
            .unwrap_or(params.sel_eq_indexed);
        sel *= key_sel;
    }
    sel.clamp(min_sel, 1.0)
}

fn estimate_diamond_cost(
    plan: &SelectPlan,
    resolver: &Resolver,
    diamond_plan: &DiamondColtPlan,
    input: &DiamondPlanInput<'_>,
) -> f64 {
    let DiamondPlanInput {
        base_rows,
        filtered_rows,
        params,
        dp_sort_penalty,
        ..
    } = *input;
    let analyze_stats = &resolver.schema().analyze_stats;
    let joined = plan.table_references.joined_tables();
    let mem_budget = table_share(params.statement_memory, diamond_plan.build_tables.len());
    let driving_filt = table_eff_rows(
        diamond_plan.driving_table_idx,
        base_rows,
        filtered_rows,
        params,
    );
    let driving_base = base_rows
        .get(diamond_plan.driving_table_idx)
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(params.rows_per_table_fallback)
        .max(1.0);
    let driving_params = joined
        .get(diamond_plan.driving_table_idx)
        .map(|t| params.for_table(t, analyze_stats))
        .unwrap_or_else(|| params.clone());
    let mut diamond_cost =
        super::cost::estimate_scan_cost(driving_base, 1.0, &driving_params).0 + dp_sort_penalty;

    let mut build_filt: Vec<f64> = Vec::with_capacity(diamond_plan.build_tables.len());
    let mut build_base: Vec<f64> = Vec::with_capacity(diamond_plan.build_tables.len());
    for bt in &diamond_plan.build_tables {
        let base = base_rows
            .get(bt.table_idx)
            .copied()
            .filter(|v| v.is_finite() && *v > 0.0)
            .unwrap_or(params.rows_per_table_fallback)
            .max(1.0);
        let filt = table_eff_rows(bt.table_idx, base_rows, filtered_rows, params);
        build_base.push(base);
        build_filt.push(filt);
        let bt_params = joined
            .get(bt.table_idx)
            .map(|t| params.for_table(t, analyze_stats))
            .unwrap_or_else(|| params.clone());
        let hash_params = bt_params.clone().with_hash_build(&bt_params);
        let scan_cost = super::cost::estimate_scan_cost(base, 1.0, &bt_params).0;
        let build_cost = filt * (params.hash_cpu_cost.max(0.0) + params.hash_insert_cost.max(0.0));
        let spill_cost = if params.statement_memory > 0
            && filt * hash_params.hash_bytes_per_row > mem_budget as f64
        {
            // External grace-spill I/O pass factor: 1 pass to write spilled partitions plus 1 pass
            // to read them back (matching `cost::estimate_hash_join_cost`'s two-pass spill model).
            2.0 * (filt / bt_params.rows_per_table_page.max(1.0)).ceil()
        } else {
            0.0
        };
        diamond_cost += scan_cost + build_cost + spill_cost;
    }

    // Price intermediate Lookup, Expand, and ColtIntersect fanout step-by-step.
    let lookup_unit = params.hash_cpu_cost.max(0.0) + params.hash_lookup_cost.max(0.0);
    let row_unit = params.cpu_cost_per_row.max(0.0);
    let mut bucket_fanout = vec![1.0_f64; diamond_plan.build_tables.len()];
    let mut stream_rows = driving_filt;
    for step in &diamond_plan.steps {
        match step {
            DiamondStep::Lookup { build_idx } => {
                diamond_cost += stream_rows * lookup_unit;
                if let (Some(bt), Some(&base), Some(&filt)) = (
                    diamond_plan.build_tables.get(*build_idx),
                    build_base.get(*build_idx),
                    build_filt.get(*build_idx),
                ) {
                    let sel = keys_join_selectivity(
                        &bt.lookup_keys,
                        joined.get(bt.table_idx),
                        base,
                        &plan.where_clause,
                        resolver,
                        params,
                    );
                    if let Some(slot) = bucket_fanout.get_mut(*build_idx) {
                        *slot = (filt * sel).max(0.0);
                    }
                }
            }
            DiamondStep::Expand { build_idx } => {
                let fanout = bucket_fanout.get(*build_idx).copied().unwrap_or(1.0);
                stream_rows *= fanout;
                diamond_cost += stream_rows * row_unit;
            }
            DiamondStep::ColtIntersect { members, .. } => {
                let mut driver_pos = 0usize;
                let mut driver_fanout = f64::INFINITY;
                for (pos, member) in members.iter().enumerate() {
                    let f = bucket_fanout.get(member.build_idx).copied().unwrap_or(1.0);
                    if f < driver_fanout {
                        driver_fanout = f;
                        driver_pos = pos;
                    }
                }
                if !driver_fanout.is_finite() {
                    driver_fanout = 0.0;
                }
                let other_count = members.len().saturating_sub(1) as f64;
                diamond_cost += stream_rows * driver_fanout * other_count * lookup_unit;
                let mut intersect_fanout = driver_fanout;
                for (pos, member) in members.iter().enumerate() {
                    if pos == driver_pos {
                        continue;
                    }
                    let f = bucket_fanout.get(member.build_idx).copied().unwrap_or(1.0);
                    let colt_sel = diamond_plan
                        .build_tables
                        .get(member.build_idx)
                        .and_then(|bt| {
                            let key = bt.colt_keys.get(member.colt_key_slot)?;
                            let expr = diamond_key_build_expr(key, &plan.where_clause)?;
                            let base = build_base.get(member.build_idx).copied().unwrap_or(1.0);
                            Some(expr_join_selectivity(
                                expr,
                                joined.get(bt.table_idx),
                                base,
                                resolver,
                                params,
                            ))
                        })
                        .unwrap_or(params.sel_eq_indexed);
                    intersect_fanout *= (f * colt_sel).min(f);
                }
                stream_rows *= intersect_fanout;
                diamond_cost += stream_rows * row_unit;
            }
        }
    }

    diamond_cost
}

fn allows_diamond_colt(plan: &SelectPlan, resolver: &Resolver) -> bool {
    if plan.contains_constant_false_condition {
        return false;
    }
    if !matches!(
        resolver.join_methods(),
        JoinMethods::ByCost | JoinMethods::HashJoinsOnly | JoinMethods::ByCostWithMerge
    ) {
        return false;
    }
    if plan.table_references.joined_tables().len() < 3 {
        return false;
    }
    if plan.table_references.has_right_or_full_join() {
        return false;
    }
    if !plan.table_references.outer_query_refs().is_empty() {
        return false;
    }
    if plan
        .non_from_clause_subqueries
        .iter()
        .any(|sq| sq.correlated)
    {
        return false;
    }
    true
}

/// Maximal leading prefix of plain inner rowid B-tree tables before any `LEFT`/`SEMI`/`ANTI`
/// join barrier. Trailing `LEFT JOIN`s stay intact after the Diamond/COLT component.
fn leading_inner_btree_tables(plan: &SelectPlan) -> Vec<usize> {
    let mut out = Vec::new();
    for (idx, table) in plan.table_references.joined_tables().iter().enumerate() {
        let is_barrier = table
            .join_info
            .as_ref()
            .is_some_and(|ji| !matches!(ji.join_type, JoinType::Inner) || ji.lateral)
            || plan
                .table_references
                .outer_join_may_null_extend(table.internal_id)
            || matches!(
                &table.op,
                Operation::HashJoin(hj) if hj.join_type != HashJoinType::Inner
            );
        if is_barrier {
            break;
        }
        if table.indexed.is_some() {
            continue;
        }
        if matches!(&table.table, Table::BTree(bt) if bt.has_rowid) {
            out.push(idx);
        }
    }
    out
}

fn outside_hash_join_reads_component(plan: &SelectPlan, comp: &[usize]) -> bool {
    for (idx, table) in plan.table_references.joined_tables().iter().enumerate() {
        if let Operation::HashJoin(hj) = &table.op {
            if comp.contains(&idx) {
                if hj.join_type != HashJoinType::Inner
                    || !comp.contains(&hj.build_table_idx)
                    || hj.build_group.iter().any(|b_idx| !comp.contains(&b_idx))
                {
                    return true;
                }
            } else if comp.contains(&hj.build_table_idx)
                || comp.iter().any(|&c_idx| hj.build_group.get(c_idx))
            {
                return true;
            }
        }
    }
    false
}

/// An acyclic component qualifies for Diamond `Lookup`/`Expand` splitting only when the planner
/// already chose `>= 2` hash joins inside it (never overriding PK/FK index-seek plans!), respects
/// explicit `CROSS JOIN` ordering, and benefits from hoisted lookups or avoiding materialization.
fn is_eligible_acyclic_diamond(plan: &SelectPlan, comp: &[usize], edges: &[EquiEdge]) -> bool {
    let joined = plan.table_references.joined_tables();
    if comp.iter().any(|&idx| {
        joined
            .get(idx)
            .and_then(|t| t.join_info.as_ref())
            .is_some_and(|ji| ji.no_reorder)
    }) {
        return false;
    }
    let mut runtime_built_joins: usize = 0;
    let mut has_hash_join = false;
    let mut has_materialized_prefix = false;
    for &idx in comp {
        match joined.get(idx).map(|t| &t.op) {
            Some(Operation::HashJoin(hj)) => {
                if !hj.build_group.is_empty() {
                    return false;
                }
                if hj.join_type == HashJoinType::Inner && comp.contains(&hj.build_table_idx) {
                    runtime_built_joins = runtime_built_joins.saturating_add(1);
                    has_hash_join = true;
                    if hj.materialize_build_input {
                        has_materialized_prefix = true;
                    }
                }
            }
            Some(Operation::Search(Search::Seek {
                index: Some(index), ..
            })) if index.ephemeral => {
                runtime_built_joins = runtime_built_joins.saturating_add(1);
            }
            _ => {}
        }
    }
    if runtime_built_joins < 2 || !has_hash_join {
        return false;
    }
    // Either eliminates a materialized intermediate prefix or has a hub node with >=2 distinct
    // neighbor tables so Lookup hoisting rejects before Expand.
    if has_materialized_prefix {
        return true;
    }
    for &idx in comp {
        let mut neighbors: Vec<usize> = Vec::new();
        for edge in edges {
            let other = if edge.left_table == idx {
                edge.right_table
            } else if edge.right_table == idx {
                edge.left_table
            } else {
                continue;
            };
            if comp.contains(&other) && !neighbors.contains(&other) {
                neighbors.push(other);
            }
        }
        if neighbors.len() >= 2 {
            return true;
        }
    }
    false
}

struct JoinGraph {
    edges: Vec<EquiEdge>,
    classes: Vec<EquivClass>,
}

fn expr_is_pure_single_table(
    expr: &Expr,
    tables: &TableReferences,
    subqueries: &[crate::translate::plan::NonFromClauseSubquery],
    allowed_tables: &[usize],
) -> Result<Option<usize>> {
    if expr_references_any_subquery(expr) {
        return Ok(None);
    }
    if expr_reads_an_outer_query(expr, tables, subqueries)? {
        return Ok(None);
    }
    let mask = table_mask_from_expr(expr, tables, subqueries)?;
    if mask.count() != 1 {
        return Ok(None);
    }
    let Some(table_idx) = mask.iter().next() else {
        return Ok(None);
    };
    if !allowed_tables.contains(&table_idx) {
        return Ok(None);
    }
    // Accept only deterministic pure scalar expressions (no subqueries, no function calls
    // that could be volatile such as random() or clock functions).
    let mut pure_ok = true;
    walk_expr(expr, &mut |e: &Expr| -> Result<WalkControl> {
        match e {
            Expr::Column { .. }
            | Expr::RowId { .. }
            | Expr::Literal(_)
            | Expr::Variable(_)
            | Expr::Binary(..)
            | Expr::Unary(..)
            | Expr::Collate(..)
            | Expr::Parenthesized(_)
            | Expr::Cast { .. } => Ok(WalkControl::Continue),
            _ => {
                pure_ok = false;
                Ok(WalkControl::SkipChildren)
            }
        }
    })?;
    if !pure_ok {
        return Ok(None);
    }
    Ok(Some(table_idx))
}

fn intern_attr_node(nodes: &mut Vec<AttrNode>, table_idx: usize, expr: &Expr) -> usize {
    if let Some(pos) = nodes
        .iter()
        .position(|n| n.table_idx == table_idx && exprs_are_equivalent(&n.expr, expr))
    {
        return pos;
    }
    let idx = nodes.len();
    nodes.push(AttrNode {
        table_idx,
        expr: expr.clone(),
    });
    idx
}

fn extract_join_graph(
    plan: &SelectPlan,
    resolver: &Resolver,
    inner_tables: &[usize],
) -> Result<JoinGraph> {
    let mut nodes: Vec<AttrNode> = Vec::new();
    let mut edges: Vec<EquiEdge> = Vec::new();

    for (term_idx, term) in plan.where_clause.iter().enumerate() {
        let valid_origin = matches!(
            term.origin,
            WhereTermOrigin::Where
                | WhereTermOrigin::Implied
                | WhereTermOrigin::Join(JoinOrigin::Inner(_))
        );
        if !valid_origin {
            continue;
        }
        let Ok(Some((lhs, op, rhs))) = as_binary_components(&term.expr) else {
            continue;
        };
        if op != ConstraintOperator::AstNativeOperator(ast::Operator::Equals) {
            continue;
        }
        let Some(left_table) = expr_is_pure_single_table(
            lhs,
            &plan.table_references,
            &plan.non_from_clause_subqueries,
            inner_tables,
        )?
        else {
            continue;
        };
        let Some(right_table) = expr_is_pure_single_table(
            rhs,
            &plan.table_references,
            &plan.non_from_clause_subqueries,
            inner_tables,
        )?
        else {
            continue;
        };
        if left_table == right_table {
            continue;
        }
        let collation = resolve_comparison_collseq_with_symbols(
            lhs,
            rhs,
            &plan.table_references,
            Some(resolver.symbol_table),
        )?;
        if collation.is_custom() {
            continue;
        }
        let affinity = comparison_affinity(lhs, rhs, Some(&plan.table_references), None);
        let left_node = intern_attr_node(&mut nodes, left_table, lhs);
        let right_node = intern_attr_node(&mut nodes, right_table, rhs);
        edges.push(EquiEdge {
            term_idx,
            left_table,
            right_table,
            left_node,
            right_node,
            affinity,
            collation,
        });
    }

    let mut uf = UnionFind::new(nodes.len());
    for edge in &edges {
        let _ = uf.try_union(
            edge.left_node,
            edge.right_node,
            edge.affinity,
            edge.collation,
        );
    }

    let mut root_to_var: Vec<(usize, usize)> = Vec::new();
    let mut classes: Vec<EquivClass> = Vec::new();

    for node_idx in 0..nodes.len() {
        let root = uf.find(node_idx);
        let Some((affinity, collation)) = uf.spec.get(root).copied().flatten() else {
            continue;
        };
        let var_id = if let Some((_, existing)) = root_to_var.iter().find(|&&(r, _)| r == root) {
            *existing
        } else {
            let new_id = classes.len();
            root_to_var.push((root, new_id));
            classes.push(EquivClass {
                var_id: new_id,
                affinity,
                collation,
                members: Vec::new(),
            });
            new_id
        };
        if let (Some(class), Some(node)) = (classes.get_mut(var_id), nodes.get(node_idx)) {
            class.members.push((node.table_idx, node_idx));
        }
    }

    Ok(JoinGraph { edges, classes })
}

/// Iterative BFS connected components over `inner_tables` (zero runtime recursion).
fn connected_components(inner_tables: &[usize], edges: &[EquiEdge]) -> Vec<Vec<usize>> {
    let mut visited: Vec<usize> = Vec::new();
    let mut components: Vec<Vec<usize>> = Vec::new();

    for &start in inner_tables {
        if visited.contains(&start) {
            continue;
        }
        let mut comp: Vec<usize> = Vec::new();
        let mut queue: Vec<usize> = vec![start];
        visited.push(start);

        let mut head = 0usize;
        while let Some(&curr) = queue.get(head) {
            head = head.saturating_add(1);
            comp.push(curr);
            for edge in edges {
                let next = if edge.left_table == curr {
                    edge.right_table
                } else if edge.right_table == curr {
                    edge.left_table
                } else {
                    continue;
                };
                if inner_tables.contains(&next) && !visited.contains(&next) {
                    visited.push(next);
                    queue.push(next);
                }
            }
        }
        comp.sort_unstable();
        components.push(comp);
    }

    components
}

/// Exact iterative GYO hypergraph reduction: returns `true` iff the hypergraph over `comp`
/// contains a genuine cycle (e.g., triangle, 4-cycle, 4-clique, cyclic diamond), cleanly
/// distinguishing true cycles from acyclic stars/chains sharing one equivalence class.
fn component_is_cyclic(comp: &[usize], classes: &[EquivClass]) -> bool {
    let k = comp.len();
    if k < 3 {
        return false;
    }
    let mut rel_vars: Vec<Vec<usize>> = vec![Vec::new(); k];
    for class in classes {
        let mut tables_in_var: Vec<usize> = Vec::new();
        for &(t_idx, _) in &class.members {
            if let Some(local) = comp.iter().position(|&c| c == t_idx) {
                if !tables_in_var.contains(&local) {
                    tables_in_var.push(local);
                }
            }
        }
        if tables_in_var.len() >= 2 {
            for local in tables_in_var {
                if let Some(vars) = rel_vars.get_mut(local) {
                    if !vars.contains(&class.var_id) {
                        vars.push(class.var_id);
                    }
                }
            }
        }
    }

    let mut alive = vec![true; k];
    let mut changed = true;
    while changed {
        changed = false;
        // Step 1: Remove any ear variable appearing in <= 1 alive relation.
        let mut all_vars: Vec<usize> = Vec::new();
        for (i, vars) in rel_vars.iter().enumerate() {
            if !alive.get(i).copied().unwrap_or(false) {
                continue;
            }
            for &v in vars {
                if !all_vars.contains(&v) {
                    all_vars.push(v);
                }
            }
        }
        for v in all_vars {
            let mut count = 0usize;
            for (i, vars) in rel_vars.iter().enumerate() {
                if alive.get(i).copied().unwrap_or(false) && vars.contains(&v) {
                    count = count.saturating_add(1);
                }
            }
            if count <= 1 {
                for (i, vars) in rel_vars.iter_mut().enumerate() {
                    if alive.get(i).copied().unwrap_or(false) {
                        let before = vars.len();
                        vars.retain(|&x| x != v);
                        if vars.len() != before {
                            changed = true;
                        }
                    }
                }
            }
        }

        // Step 2: Remove any ear relation whose remaining vars are a subset of another alive relation.
        for i in 0..k {
            if !alive.get(i).copied().unwrap_or(false) {
                continue;
            }
            let Some(vars_i) = rel_vars.get(i) else {
                continue;
            };
            let is_ear = (0..k).any(|j| {
                j != i
                    && alive.get(j).copied().unwrap_or(false)
                    && rel_vars
                        .get(j)
                        .is_some_and(|vars_j| vars_i.iter().all(|v| vars_j.contains(v)))
            });
            if is_ear {
                if let Some(slot) = alive.get_mut(i) {
                    *slot = false;
                    changed = true;
                }
            }
        }
    }

    alive.iter().filter(|&&a| a).count() >= 3
}

fn table_eff_rows(
    table_idx: usize,
    base_rows: &[f64],
    filtered_rows: &[f64],
    params: &CostModelParams,
) -> f64 {
    let base = base_rows
        .get(table_idx)
        .copied()
        .filter(|v| v.is_finite() && *v > 0.0)
        .unwrap_or(params.rows_per_table_fallback)
        .max(1.0);
    filtered_rows
        .get(table_idx)
        .copied()
        .filter(|v| v.is_finite() && *v >= 0.0)
        .unwrap_or(base)
}

fn table_vars_in_component(table_idx: usize, comp: &[usize], classes: &[EquivClass]) -> Vec<usize> {
    let mut vars = Vec::new();
    for class in classes {
        let touches_table = class.members.iter().any(|&(t, _)| t == table_idx);
        let touches_other = class
            .members
            .iter()
            .any(|&(t, _)| t != table_idx && comp.contains(&t));
        if touches_table && touches_other && !vars.contains(&class.var_id) {
            vars.push(class.var_id);
        }
    }
    vars
}

fn find_edge_between(
    edges: &[EquiEdge],
    build_table: usize,
    bound_tables: &[usize],
    used_build_nodes: &[usize],
) -> Vec<(usize, BinaryExprSide, usize)> {
    let mut out: Vec<(usize, BinaryExprSide, usize)> = Vec::new();
    let mut seen_nodes: Vec<usize> = used_build_nodes.to_vec();
    for edge in edges {
        let (side, build_node, other_table) = if edge.left_table == build_table {
            (BinaryExprSide::Lhs, edge.left_node, edge.right_table)
        } else if edge.right_table == build_table {
            (BinaryExprSide::Rhs, edge.right_node, edge.left_table)
        } else {
            continue;
        };
        if !bound_tables.contains(&other_table) || seen_nodes.contains(&build_node) {
            continue;
        }
        seen_nodes.push(build_node);
        out.push((edge.term_idx, side, build_node));
    }
    out
}

fn build_diamond_colt_plan(
    plan: &SelectPlan,
    comp: &[usize],
    graph: &JoinGraph,
    base_rows: &[f64],
    filtered_rows: &[f64],
    params: &CostModelParams,
) -> Option<DiamondColtPlan> {
    let joined = plan.table_references.joined_tables();
    let eff: Vec<(usize, f64, usize)> = comp
        .iter()
        .map(|&t| {
            let r = table_eff_rows(t, base_rows, filtered_rows, params);
            let deg = table_vars_in_component(t, comp, &graph.classes).len();
            (t, r, deg)
        })
        .collect();

    // Choose driving table:
    // - Prefer smallest filtered row estimate when a selective filter shrinks one table sharply,
    // - On equal cardinalities (e.g., self-join graph queries), prefer highest variable degree
    //   so the anchor immediately binds the most join variables, breaking ties deterministically.
    let &(driving_table_idx, _, _) = eff.iter().min_by(|a, b| {
        a.1.total_cmp(&b.1)
            .then_with(|| b.2.cmp(&a.2))
            .then_with(|| a.0.cmp(&b.0))
    })?;

    let mut bound_tables: Vec<usize> = vec![driving_table_idx];
    let mut bound_vars: Vec<usize> =
        table_vars_in_component(driving_table_idx, comp, &graph.classes);
    let mut remaining: Vec<usize> = comp
        .iter()
        .copied()
        .filter(|&t| t != driving_table_idx)
        .collect();

    let mut build_tables: Vec<DiamondBuildTable> = Vec::new();
    let mut table_to_build_idx: Vec<(usize, usize)> = Vec::new();
    let mut steps: Vec<DiamondStep> = Vec::new();
    let mut consumed_terms: Vec<usize> = Vec::new();
    let mut has_colt_intersection = false;

    let max_iters = comp.len().saturating_mul(2).saturating_add(1);
    for _ in 0..max_iters {
        if remaining.is_empty() {
            break;
        }

        // Substep A: Eagerly hoist ALL ready `Lookup`s whose lookup keys are bound now.
        type ReadyLookup = (usize, Vec<(usize, BinaryExprSide, usize)>, f64);
        let mut ready_lookups: Vec<ReadyLookup> = Vec::new();
        for &t in &remaining {
            if table_to_build_idx.iter().any(|&(tbl, _)| tbl == t) {
                continue;
            }
            let keys = find_edge_between(&graph.edges, t, &bound_tables, &[]);
            if keys.is_empty() {
                continue;
            }
            let r = table_eff_rows(t, base_rows, filtered_rows, params);
            ready_lookups.push((t, keys, r));
        }
        // Probe most constrained / smallest tables first so misses short-circuit immediately.
        ready_lookups.sort_by(|a, b| {
            b.1.len()
                .cmp(&a.1.len())
                .then_with(|| a.2.total_cmp(&b.2))
                .then_with(|| a.0.cmp(&b.0))
        });
        for (t, keys, _) in ready_lookups {
            let table_id = joined.get(t)?.internal_id;
            let build_idx = build_tables.len();
            let mut lookup_keys = Vec::with_capacity(keys.len());
            for (term_idx, build_side, _) in keys {
                lookup_keys.push(DiamondKeyRef {
                    where_clause_idx: term_idx,
                    build_side,
                });
                if !consumed_terms.contains(&term_idx) {
                    consumed_terms.push(term_idx);
                }
            }
            build_tables.push(DiamondBuildTable {
                table_idx: t,
                table_id,
                lookup_keys,
                colt_keys: Vec::new(),
            });
            table_to_build_idx.push((t, build_idx));
            steps.push(DiamondStep::Lookup { build_idx });
        }

        // Substep B: If >= 2 already-looked-up remaining tables share an unbound variable with
        // compatible (affinity, collation), emit a worst-case-optimal `ColtIntersect` step!
        type ColtCandidate = (usize, Vec<(usize, usize, usize)>, usize, f64);
        let mut best_colt: Option<ColtCandidate> = None;
        for class in &graph.classes {
            if bound_vars.contains(&class.var_id) {
                continue;
            }
            // Collect looked-up remaining tables participating in `class`.
            let mut members_raw: Vec<(usize, usize, usize)> = Vec::new();
            for &(t_idx, node_idx) in &class.members {
                if !remaining.contains(&t_idx) {
                    continue;
                }
                let Some(&(_, build_idx)) =
                    table_to_build_idx.iter().find(|&&(tbl, _)| tbl == t_idx)
                else {
                    continue;
                };
                if members_raw.iter().any(|&(tbl, _, _)| tbl == t_idx) {
                    continue;
                }
                members_raw.push((t_idx, build_idx, node_idx));
            }
            if members_raw.len() < 2 {
                continue;
            }
            // Verify there is at least one direct equality edge among these members on `class`.
            let rep_term = graph.edges.iter().find_map(|edge| {
                let in_l = members_raw
                    .iter()
                    .any(|&(t, _, n)| t == edge.left_table && n == edge.left_node);
                let in_r = members_raw
                    .iter()
                    .any(|&(t, _, n)| t == edge.right_table && n == edge.right_node);
                if in_l
                    && in_r
                    && edge.affinity == class.affinity
                    && edge.collation == class.collation
                {
                    Some(edge.term_idx)
                } else {
                    None
                }
            });
            let Some(rep_term_idx) = rep_term else {
                continue;
            };
            // Ensure EVERY member has a direct equality edge in `class` (so `colt_key` has an
            // exact `(term_idx, build_side)` expression with matching affinity & collation).
            let all_have_edge = members_raw.iter().all(|&(t_idx, _, node_idx)| {
                graph.edges.iter().any(|edge| {
                    edge.affinity == class.affinity
                        && edge.collation == class.collation
                        && ((edge.left_table == t_idx
                            && edge.left_node == node_idx
                            && members_raw.iter().any(|&(ot, _, on)| {
                                ot == edge.right_table && on == edge.right_node
                            }))
                            || (edge.right_table == t_idx
                                && edge.right_node == node_idx
                                && members_raw.iter().any(|&(ot, _, on)| {
                                    ot == edge.left_table && on == edge.left_node
                                })))
                })
            });
            if !all_have_edge {
                continue;
            }

            let min_eff = members_raw
                .iter()
                .map(|&(t, _, _)| table_eff_rows(t, base_rows, filtered_rows, params))
                .fold(f64::INFINITY, f64::min);
            let replace = match &best_colt {
                None => true,
                Some((prev_var, prev_members, _, prev_eff)) => {
                    members_raw.len() > prev_members.len()
                        || (members_raw.len() == prev_members.len()
                            && (min_eff < *prev_eff
                                || (min_eff == *prev_eff && class.var_id < *prev_var)))
                }
            };
            if replace {
                best_colt = Some((class.var_id, members_raw, rep_term_idx, min_eff));
            }
        }

        if let Some((var_id, members_raw, rep_term_idx, _)) = best_colt {
            let class = graph.classes.get(var_id)?;
            let mut colt_members: Vec<ColtIntersectMember> = Vec::with_capacity(members_raw.len());
            for &(t_idx, build_idx, node_idx) in &members_raw {
                let (key_term_idx, key_side) = graph.edges.iter().find_map(|edge| {
                    if edge.affinity != class.affinity || edge.collation != class.collation {
                        return None;
                    }
                    if edge.left_table == t_idx
                        && edge.left_node == node_idx
                        && members_raw
                            .iter()
                            .any(|&(ot, _, on)| ot == edge.right_table && on == edge.right_node)
                    {
                        Some((edge.term_idx, BinaryExprSide::Lhs))
                    } else if edge.right_table == t_idx
                        && edge.right_node == node_idx
                        && members_raw
                            .iter()
                            .any(|&(ot, _, on)| ot == edge.left_table && on == edge.left_node)
                    {
                        Some((edge.term_idx, BinaryExprSide::Rhs))
                    } else {
                        None
                    }
                })?;
                let bt = build_tables.get_mut(build_idx)?;
                let colt_key_slot = bt.colt_keys.len();
                bt.colt_keys.push(DiamondKeyRef {
                    where_clause_idx: key_term_idx,
                    build_side: key_side,
                });
                colt_members.push(ColtIntersectMember {
                    build_idx,
                    colt_key_slot,
                });
            }

            // Mark all equality edges strictly among `members_raw` on `class` as consumed.
            for edge in &graph.edges {
                if edge.affinity != class.affinity || edge.collation != class.collation {
                    continue;
                }
                let in_l = members_raw
                    .iter()
                    .any(|&(t, _, n)| t == edge.left_table && n == edge.left_node);
                let in_r = members_raw
                    .iter()
                    .any(|&(t, _, n)| t == edge.right_table && n == edge.right_node);
                if in_l && in_r && !consumed_terms.contains(&edge.term_idx) {
                    consumed_terms.push(edge.term_idx);
                }
            }

            steps.push(DiamondStep::ColtIntersect {
                members: colt_members,
                collation_term_idx: rep_term_idx,
            });
            has_colt_intersection = true;

            for &(t_idx, _, _) in &members_raw {
                if !bound_tables.contains(&t_idx) {
                    bound_tables.push(t_idx);
                }
                for v in table_vars_in_component(t_idx, comp, &graph.classes) {
                    if !bound_vars.contains(&v) {
                        bound_vars.push(v);
                    }
                }
                remaining.retain(|&x| x != t_idx);
            }
            continue;
        }

        // Substep C: Expand one already-looked-up table, preferring one that unlocks a
        // downstream `ColtIntersect` on the next iteration (e.g., 4-cycle / cyclic diamond).
        let looked_up_remaining: Vec<(usize, usize)> = remaining
            .iter()
            .filter_map(|&t| {
                table_to_build_idx
                    .iter()
                    .find(|&&(tbl, _)| tbl == t)
                    .map(|&(_, bidx)| (t, bidx))
            })
            .collect();
        if looked_up_remaining.is_empty() {
            return None;
        }

        let unlocks_colt = |candidate_t: usize| -> bool {
            let cand_vars = table_vars_in_component(candidate_t, comp, &graph.classes);
            let mut next_vars = bound_vars.clone();
            for v in cand_vars {
                if !next_vars.contains(&v) {
                    next_vars.push(v);
                }
            }
            // Any un-looked-up remaining table `u` unlocked by `candidate_t` that shares an
            // unbound variable with another already-looked-up remaining table `w`!
            remaining.iter().any(|&u| {
                if u == candidate_t || table_to_build_idx.iter().any(|&(tbl, _)| tbl == u) {
                    return false;
                }
                let u_vars = table_vars_in_component(u, comp, &graph.classes);
                let u_becomes_ready = u_vars.iter().any(|v| next_vars.contains(v));
                if !u_becomes_ready {
                    return false;
                }
                u_vars.iter().any(|v| {
                    !next_vars.contains(v)
                        && looked_up_remaining.iter().any(|&(w, _)| {
                            w != candidate_t
                                && table_vars_in_component(w, comp, &graph.classes).contains(v)
                        })
                })
            })
        };

        let &(expand_t, expand_bidx) =
            looked_up_remaining.iter().min_by(|&&(ta, _), &&(tb, _)| {
                let ua = unlocks_colt(ta);
                let ub = unlocks_colt(tb);
                ub.cmp(&ua)
                    .then_with(|| {
                        table_eff_rows(ta, base_rows, filtered_rows, params)
                            .total_cmp(&table_eff_rows(tb, base_rows, filtered_rows, params))
                    })
                    .then_with(|| ta.cmp(&tb))
            })?;

        steps.push(DiamondStep::Expand {
            build_idx: expand_bidx,
        });
        bound_tables.push(expand_t);
        for v in table_vars_in_component(expand_t, comp, &graph.classes) {
            if !bound_vars.contains(&v) {
                bound_vars.push(v);
            }
        }
        remaining.retain(|&x| x != expand_t);
    }

    if !remaining.is_empty() || build_tables.len() < 2 {
        return None;
    }

    Some(DiamondColtPlan {
        driving_table_idx,
        build_tables,
        steps,
        consumed_terms,
        colt_cost: ColtCostParams {
            hash_insert_cost: params.hash_insert_cost,
            hash_lookup_cost: params.hash_lookup_cost,
            cpu_cost_per_where_step: params.cpu_cost_per_where_step,
        },
        has_colt_intersection,
    })
}

fn install_diamond_colt_plan(
    plan: &mut SelectPlan,
    comp: &[usize],
    diamond_plan: DiamondColtPlan,
    params: &CostModelParams,
) -> Result<()> {
    let comp_mask: TableMask = comp.iter().copied().try_collect()?;

    // 1. Reset `consumed` for every non-outer WHERE term touching `comp` (unless owned by an
    //    outside `HashJoin`'s `join_keys`) so overwriting component seeks/scans never drops
    //    local filters, residual predicates, or cross-component constraints.
    let outside_hj_keys: Vec<usize> = plan
        .table_references
        .joined_tables()
        .iter()
        .enumerate()
        .filter(|(idx, _)| !comp_mask.get(*idx))
        .filter_map(|(_, t)| match &t.op {
            Operation::HashJoin(hj) => Some(hj.join_keys.iter().map(|k| k.where_clause_idx)),
            _ => None,
        })
        .flatten()
        .collect();
    for (term_idx, term) in plan.where_clause.iter_mut().enumerate() {
        if term.origin.is_outer_join() || outside_hj_keys.contains(&term_idx) {
            continue;
        }
        let mask = table_mask_from_expr(
            &term.expr,
            &plan.table_references,
            &plan.non_from_clause_subqueries,
        )?;
        if !mask.is_empty() && mask.iter().any(|idx| comp_mask.get(idx)) {
            term.consumed = false;
        }
    }

    // 2. Mark ONLY the exact equality terms enforced by `Lookup` and `ColtIntersect` as consumed.
    for &term_idx in &diamond_plan.consumed_terms {
        if let Some(term) = plan.where_clause.get_mut(term_idx) {
            term.consumed = true;
        }
    }

    // 3. Populate `HashJoinOp::join_keys` with every consumed equality term so `emitter/select.rs`'s
    //    `build_group` term check never un-consumes them.
    let mut join_keys: Vec<HashJoinKey> = Vec::with_capacity(diamond_plan.consumed_terms.len());
    for bt in &diamond_plan.build_tables {
        for key in &bt.lookup_keys {
            if !join_keys
                .iter()
                .any(|k| k.where_clause_idx == key.where_clause_idx)
            {
                join_keys.push(HashJoinKey {
                    where_clause_idx: key.where_clause_idx,
                    build_side: key.build_side,
                });
            }
        }
        for key in &bt.colt_keys {
            if !join_keys
                .iter()
                .any(|k| k.where_clause_idx == key.where_clause_idx)
            {
                join_keys.push(HashJoinKey {
                    where_clause_idx: key.where_clause_idx,
                    build_side: key.build_side,
                });
            }
        }
    }
    for &term_idx in &diamond_plan.consumed_terms {
        if !join_keys.iter().any(|k| k.where_clause_idx == term_idx) {
            join_keys.push(HashJoinKey {
                where_clause_idx: term_idx,
                build_side: BinaryExprSide::Lhs,
            });
        }
    }

    let driving_idx = diamond_plan.driving_table_idx;
    let primary_build_idx = diamond_plan
        .build_tables
        .first()
        .map(|bt| bt.table_idx)
        .ok_or_else(|| {
            crate::LimboError::InternalError("diamond plan missing build tables".to_string())
        })?;
    let build_group: TableMask = diamond_plan
        .build_tables
        .iter()
        .map(|bt| bt.table_idx)
        .try_collect()?;
    let mem_budget = table_share(params.statement_memory, diamond_plan.build_tables.len());

    // 4. Reset build tables to clean full scans and install the unified `HashJoinOp` on `driving_idx`.
    for bt in &diamond_plan.build_tables {
        if let Some(table) = plan
            .table_references
            .joined_tables_mut()
            .get_mut(bt.table_idx)
        {
            table.op = Operation::Scan(Scan::BTreeTable {
                iter_dir: IterationDirection::Forwards,
                index: None,
            });
            table.clear_expression_index_usages();
        }
    }
    let driving_table_id = plan
        .table_references
        .joined_tables()
        .get(driving_idx)
        .map(|t| t.internal_id)
        .ok_or_else(|| {
            crate::LimboError::InternalError("diamond driving table index out of range".to_string())
        })?;

    if let Some(driving_table) = plan
        .table_references
        .joined_tables_mut()
        .get_mut(driving_idx)
    {
        driving_table.clear_expression_index_usages();
        driving_table.op = Operation::HashJoin(HashJoinOp {
            build_table_idx: primary_build_idx,
            probe_table_idx: driving_idx,
            join_keys,
            mem_budget,
            materialize_build_input: false,
            use_bloom_filter: false,
            bloom_fp_per_key: 0.0,
            join_type: HashJoinType::Inner,
            method: HashJoinMethod::Hash,
            build_group,
            diamond_plan: Some(Box::new(diamond_plan)),
        });
    }

    // 5. Collapse `comp` into one `JoinOrderMember` for `driving_idx` at the earliest position of
    //    any member of `comp`, preserving all non-`comp` loops (e.g. trailing `LEFT JOIN`s).
    let insert_pos = plan
        .join_order
        .iter()
        .position(|m| comp.contains(&m.original_idx))
        .unwrap_or(0);
    let mut new_join_order: Vec<JoinOrderMember> = Vec::with_capacity(plan.join_order.len());
    let mut inserted = false;
    for (pos, member) in plan.join_order.iter().enumerate() {
        if pos == insert_pos && !inserted {
            new_join_order.push(JoinOrderMember {
                table_id: driving_table_id,
                original_idx: driving_idx,
                is_outer: false,
            });
            inserted = true;
        }
        if !comp.contains(&member.original_idx) {
            new_join_order.push(*member);
        }
    }
    if !inserted {
        new_join_order.push(JoinOrderMember {
            table_id: driving_table_id,
            original_idx: driving_idx,
            is_outer: false,
        });
    }
    plan.join_order = new_join_order;

    Ok(())
}

/// Pure single-table check helper exposed for unit testing.
#[cfg(test)]
pub(crate) fn gyo_is_cyclic_for_test(table_count: usize, var_tables: &[&[usize]]) -> bool {
    let comp: Vec<usize> = (0..table_count).collect();
    let classes: Vec<EquivClass> = var_tables
        .iter()
        .enumerate()
        .map(|(var_id, tbls)| EquivClass {
            var_id,
            affinity: Affinity::Integer,
            collation: CollationSeq::Binary,
            members: tbls.iter().map(|&t| (t, t)).collect(),
        })
        .collect();
    component_is_cyclic(&comp, &classes)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn gyo_detects_triangle_four_cycle_four_clique_and_rejects_acyclic_chains_and_stars() {
        // Triangle: R0(x,y), R1(y,z), R2(z,x)
        assert!(gyo_is_cyclic_for_test(3, &[&[0, 2], &[0, 1], &[1, 2]]));
        // 4-cycle / cyclic diamond: R0(w,x), R1(x,y), R2(y,z), R3(z,w)
        assert!(gyo_is_cyclic_for_test(
            4,
            &[&[0, 3], &[0, 1], &[1, 2], &[2, 3]]
        ));
        // 4-clique K4: 6 edge relations over 4 vertices
        assert!(gyo_is_cyclic_for_test(
            6,
            &[&[0, 2, 4], &[0, 1, 5], &[1, 2, 3], &[3, 4, 5]]
        ));
        // 3-table star sharing ONE equivalence class: acyclic!
        assert!(!gyo_is_cyclic_for_test(3, &[&[0, 1, 2]]));
        // 4-table chain nation-customer-orders-lineitem: acyclic!
        assert!(!gyo_is_cyclic_for_test(4, &[&[0, 1], &[1, 2], &[2, 3]]));
    }
}
