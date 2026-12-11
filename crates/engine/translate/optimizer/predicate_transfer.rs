//! Amphora (QT.5, PL.5, W3-5): generalized multi-hop and cyclic RPT+ cascade predicate transfer
//! (Yang et al., CIDR 2024; Qiao, Boncz & Zhang, "RPT+", PVLDB 2025; generalizing 1-hop LIP of
//! Zhu et al., VLDB 2017).
//!
//! Builds an acyclic spanning transfer DAG over plain inner `rowid` B-tree tables, seeded from
//! selective relations (ordered by estimated filtered cardinality, selectivity, hop distance, and
//! reverse join-order position). Each directed edge carries an inline `[min, max]` integer cascade
//! tracker alongside a sized blocked Bloom filter (`vdbe/bloom_filter.rs`). All profitability
//! thresholds and false-positive rates are derived strictly from `CostModelParams` via
//! `access_method::bloom_filter_costs` and bounded by `CostModelParams::statement_memory`.
//!
//! Semantic invariants:
//! - Only plain inner `rowid` B-tree tables participate; outer, semi, and anti join tables
//!   neither emit nor consume transfer filters, and plans containing `RIGHT` or `FULL OUTER`
//!   joins emit none.
//! - Only `=` (`ast::Operator::Equals`) predicates from `WHERE`, `Implied`, or `INNER JOIN ON`
//!   origins form transfer edges (never `IS` / `IS NOT DISTINCT FROM` or outer-join `ON` terms),
//!   and both columns must use binary/unset collation.
//! - Zero runtime recursion: DAG construction, ancestor collection, and topological stage assembly
//!   are strictly iterative over bounded table counts.

use super::access_method::{bloom_filter_costs, BloomFilterCosts};
use super::constraints::BinaryExprSide;
use super::cost_params::CostModelParams;
use crate::schema::Table;
use crate::translate::collate::CollationSeq;
use crate::translate::expr::{as_binary_components, walk_expr, WalkControl};
use crate::translate::plan::{
    HashJoinKey, HashJoinType, JoinOrderMember, JoinOrigin, JoinedTable, Operation,
    PredicateTransferPlan, Scan, StarFilterPrice, TableReferences, TransferFilter, TransferStage,
    WhereTerm, WhereTermOrigin,
};
use crate::translate::planner::TableMask;
use crate::StarFilters;
use amphora_engine_parser::ast::{self, Expr};
use std::cmp::Ordering;

#[derive(Debug, Clone)]
struct DagEdge {
    from: usize,
    to: usize,
    keys: Vec<HashJoinKey>,
    pass: f64,
    hops: usize,
    priced: Option<StarFilterPrice>,
}

#[derive(Debug, Clone, Copy)]
struct TargetInfo {
    table_idx: usize,
    plan_pos: usize,
    is_plain_scan: bool,
    needs_build_materialization: bool,
}

/// Inputs to [`plan_transfer_graph`].
pub(crate) struct TransferPlanInput<'a> {
    pub(crate) rule: StarFilters,
    pub(crate) tables: &'a TableReferences,
    pub(crate) where_clause: &'a [WhereTerm],
    pub(crate) join_order: &'a [JoinOrderMember],
    pub(crate) base_rows: &'a [f64],
    pub(crate) filtered_rows: &'a [f64],
    pub(crate) allow_build_materialization: bool,
    pub(crate) params: &'a CostModelParams,
}

/// Plan a unified RPT+ cascade predicate transfer DAG for `SelectPlan`.
///
/// Covers 1-hop star joins (honoring `StarFilterPrice` from DP join search), multi-hop acyclic
/// chains/trees/snowflakes, and cyclic join graphs oriented into a cycle-free spanning DAG.
pub(crate) fn plan_transfer_graph(input: &TransferPlanInput<'_>) -> PredicateTransferPlan {
    let TransferPlanInput {
        rule,
        tables,
        where_clause,
        join_order,
        base_rows,
        filtered_rows,
        allow_build_materialization,
        params,
    } = *input;
    if rule == StarFilters::Off {
        return PredicateTransferPlan::empty();
    }
    let joined = tables.joined_tables();
    let n = joined.len();
    if n < 2
        || joined
            .iter()
            .any(|t| t.join_info.as_ref().is_some_and(|ji| ji.keeps_right_rows()))
    {
        return PredicateTransferPlan::empty();
    }

    let eligible: Vec<bool> = joined
        .iter()
        .map(|t| plain_inner(t) && rowid_btree(t))
        .collect();
    let plan_pos: Vec<usize> = joined
        .iter()
        .enumerate()
        .map(|(i, t)| t.plan_estimate.map_or(i, |e| e.position))
        .collect();
    let base: Vec<f64> = (0..n)
        .map(|i| {
            base_rows
                .get(i)
                .copied()
                .filter(|v| v.is_finite() && *v > 0.0)
                .unwrap_or(params.rows_per_table_fallback)
                .max(1.0)
        })
        .collect();
    let table_local_terms: Vec<Vec<usize>> = joined
        .iter()
        .map(|t| local_terms(where_clause, t))
        .collect();
    let local_sel: Vec<f64> = (0..n)
        .map(|i| {
            let has_terms = table_local_terms
                .get(i)
                .is_some_and(|terms| !terms.is_empty());
            if !has_terms {
                return 1.0;
            }
            let b = base.get(i).copied().unwrap_or(1.0);
            match filtered_rows.get(i).copied() {
                Some(fr) if fr.is_finite() && fr >= 0.0 => (fr / b).clamp(0.0, 1.0),
                _ => params.sel_other.clamp(0.0, 1.0),
            }
        })
        .collect();

    let has_priced_filter: Vec<bool> = joined
        .iter()
        .map(|t| t.plan_estimate.and_then(|e| e.star_filter).is_some())
        .collect();
    let is_selective_root: Vec<bool> = (0..n)
        .map(|i| {
            let elig = eligible.get(i).copied().unwrap_or(false);
            let has_terms = table_local_terms
                .get(i)
                .is_some_and(|terms| !terms.is_empty());
            let sel = local_sel.get(i).copied().unwrap_or(1.0);
            let priced = has_priced_filter.get(i).copied().unwrap_or(false);
            elig && has_terms && (sel < 1.0 || priced || rule == StarFilters::Always)
        })
        .collect();

    if !is_selective_root.iter().any(|&r| r) {
        return PredicateTransferPlan::empty();
    }

    // Build undirected equality join graph among eligible inner rowid B-tree tables.
    let mut adj: Vec<Vec<(usize, Vec<HashJoinKey>)>> = vec![Vec::new(); n];
    for u in 0..n {
        if !eligible.get(u).copied().unwrap_or(false) {
            continue;
        }
        let Some(tu) = joined.get(u) else {
            continue;
        };
        for v in u.saturating_add(1)..n {
            if !eligible.get(v).copied().unwrap_or(false) {
                continue;
            }
            let Some(tv) = joined.get(v) else {
                continue;
            };
            let keys_u_to_v = keys_between(where_clause, tv, tu);
            if keys_u_to_v.is_empty() {
                continue;
            }
            let keys_v_to_u = keys_between(where_clause, tu, tv);
            if let Some(list) = adj.get_mut(u) {
                list.push((v, keys_u_to_v));
            }
            if let Some(list) = adj.get_mut(v) {
                list.push((u, keys_v_to_u));
            }
        }
    }

    // Phase 2: Iterative selective-root wave constructing an acyclic spanning transfer DAG.
    // Every directed edge `(u -> v)` satisfies `dag_rank[u] < dag_rank[v]`, guaranteeing zero
    // cycles on arbitrary cyclic join graphs (triangles, diamonds, cliques).
    let mut settled = vec![false; n];
    let mut dag_rank: Vec<Option<usize>> = vec![None; n];
    let mut eff_sel = local_sel.clone();
    let mut eff_rows: Vec<f64> = (0..n)
        .map(|i| base.get(i).copied().unwrap_or(1.0) * eff_sel.get(i).copied().unwrap_or(1.0))
        .collect();
    let mut hop_dist: Vec<usize> = (0..n)
        .map(|i| {
            if is_selective_root.get(i).copied().unwrap_or(false) {
                0
            } else {
                usize::MAX
            }
        })
        .collect();
    let mut dag_in_edges: Vec<Vec<DagEdge>> = vec![Vec::new(); n];
    let mut rank_order: Vec<usize> = Vec::with_capacity(n);

    for rank in 0..n {
        let mut best: Option<usize> = None;
        for u in 0..n {
            if settled.get(u).copied().unwrap_or(true)
                || !eligible.get(u).copied().unwrap_or(false)
                || hop_dist.get(u).copied().unwrap_or(usize::MAX) == usize::MAX
            {
                continue;
            }
            let replace = match best {
                None => true,
                Some(b) => {
                    compare_wave_node(u, b, &eff_rows, &eff_sel, &hop_dist, &plan_pos)
                        == Ordering::Less
                }
            };
            if replace {
                best = Some(u);
            }
        }
        let Some(u) = best else {
            break;
        };
        if let Some(slot) = settled.get_mut(u) {
            *slot = true;
        }
        if let Some(slot) = dag_rank.get_mut(u) {
            *slot = Some(rank);
        }
        rank_order.push(u);

        let u_hop = hop_dist.get(u).copied().unwrap_or(usize::MAX);
        let u_sel = eff_sel.get(u).copied().unwrap_or(1.0);
        let u_pos = plan_pos.get(u).copied().unwrap_or(u);
        let u_est = joined.get(u).and_then(|t| t.plan_estimate);
        let Some(neighbors) = adj.get(u) else {
            continue;
        };

        for (v_ref, keys) in neighbors {
            let v = *v_ref;
            if settled.get(v).copied().unwrap_or(true) {
                continue;
            }
            let v_pos = plan_pos.get(v).copied().unwrap_or(v);
            let priced = u_est
                .and_then(|e| e.star_filter)
                .filter(|price| price.fact_idx == v);
            let edge_pass = if u_hop == 0 && u_pos > v_pos {
                let est_pass = u_est.map_or(u_sel, |e| e.rows_per_input.clamp(0.0, 1.0));
                if rule == StarFilters::Always {
                    est_pass
                } else {
                    est_pass.min(u_sel)
                }
            } else {
                u_sel.clamp(0.0, 1.0)
            };
            let hops = u_hop.saturating_add(1);
            if let Some(edges) = dag_in_edges.get_mut(v) {
                edges.push(DagEdge {
                    from: u,
                    to: v,
                    keys: keys.clone(),
                    pass: edge_pass,
                    hops,
                    priced,
                });
            }
            if let Some(v_sel) = eff_sel.get_mut(v) {
                *v_sel = (*v_sel * edge_pass).clamp(0.0, 1.0);
                if let Some(v_rows) = eff_rows.get_mut(v) {
                    *v_rows = base.get(v).copied().unwrap_or(1.0) * *v_sel;
                }
            }
            if let Some(v_hop) = hop_dist.get_mut(v) {
                *v_hop = (*v_hop).min(hops);
            }
        }
    }

    // Track which selective roots reach each node in our spanning DAG (strictly iterative,
    // ascending `rank_order`).
    let mut reachable_roots: Vec<Vec<bool>> = vec![vec![false; n]; n];
    for &u in &rank_order {
        if is_selective_root.get(u).copied().unwrap_or(false) {
            if let Some(row) = reachable_roots.get_mut(u) {
                if let Some(bit) = row.get_mut(u) {
                    *bit = true;
                }
            }
        }
        let incoming: Vec<usize> = dag_in_edges
            .get(u)
            .map(|edges| edges.iter().map(|e| e.from).collect())
            .unwrap_or_default();
        for from in incoming {
            let from_roots = reachable_roots.get(from).cloned().unwrap_or_default();
            if let Some(u_roots) = reachable_roots.get_mut(u) {
                for (dst, src) in u_roots.iter_mut().zip(from_roots.iter()) {
                    *dst |= *src;
                }
            }
        }
    }

    // Identify filterable targets in the physical plan (scans, inner hash-join probes, and inner
    // hash-join build tables that can be materialized to filter before HashBuild) and any bushy
    // build group each table belongs to.
    let in_join_order: Vec<bool> = {
        let mut flags = vec![false; n];
        for member in join_order {
            if let Some(slot) = flags.get_mut(member.original_idx) {
                *slot = true;
            }
        }
        flags
    };
    let mut bushy_group_of: Vec<Option<TableMask>> = vec![None; n];
    let mut hash_build_for_inner: Vec<Option<bool>> = vec![None; n];
    for t in joined {
        if let Operation::HashJoin(hj) = &t.op {
            if hj.join_type == HashJoinType::Inner {
                if let Some(slot) = hash_build_for_inner.get_mut(hj.build_table_idx) {
                    // Record whether the build input is already materialized.
                    *slot = Some(hj.materialize_build_input);
                }
            }
            if !hj.build_group.is_empty() {
                for idx in hj.build_group.iter() {
                    if let Some(slot) = bushy_group_of.get_mut(idx) {
                        *slot = Some(hj.build_group.clone());
                    }
                }
            }
        }
    }

    let mut targets: Vec<TargetInfo> = Vec::new();
    for table_idx in 0..n {
        if !eligible.get(table_idx).copied().unwrap_or(false) {
            continue;
        }
        let Some(table) = joined.get(table_idx) else {
            continue;
        };
        let pos = plan_pos.get(table_idx).copied().unwrap_or(table_idx);
        let is_in_order = in_join_order.get(table_idx).copied().unwrap_or(false);
        let is_plain_scan =
            is_in_order && matches!(table.op, Operation::Scan(Scan::BTreeTable { .. }));
        let is_inner_hash_probe = is_in_order
            && matches!(
                table.op,
                Operation::HashJoin(ref hj) if hj.join_type == HashJoinType::Inner
            );
        let hash_build_mat = hash_build_for_inner.get(table_idx).copied().flatten();

        if is_plain_scan || is_inner_hash_probe {
            targets.push(TargetInfo {
                table_idx,
                plan_pos: pos,
                is_plain_scan,
                needs_build_materialization: false,
            });
        } else if let Some(already_materialized) = hash_build_mat {
            let build_is_plain_scan = matches!(table.op, Operation::Scan(Scan::BTreeTable { .. }));
            if (build_is_plain_scan || rule == StarFilters::Always)
                && (already_materialized || allow_build_materialization)
            {
                targets.push(TargetInfo {
                    table_idx,
                    plan_pos: pos,
                    is_plain_scan: false,
                    needs_build_materialization: !already_materialized,
                });
            }
        }
    }
    targets.sort_by_key(|t| (t.plan_pos, t.table_idx));

    let end_cost = joined
        .iter()
        .filter_map(|t| t.plan_estimate.map(|e| e.total_cost))
        .fold(0.0, f64::max);

    let is_lookahead_root = |root: usize, target: usize| -> bool {
        let r_pos = plan_pos.get(root).copied().unwrap_or(root);
        let t_pos = plan_pos.get(target).copied().unwrap_or(target);
        if r_pos > t_pos {
            return true;
        }
        bushy_group_of
            .get(target)
            .and_then(|g| g.as_ref())
            .is_some_and(|group| !group.get(root))
    };

    let has_lookahead_root = |node: usize, target: usize| -> bool {
        reachable_roots.get(node).is_some_and(|roots| {
            roots
                .iter()
                .enumerate()
                .any(|(r, &active)| active && is_lookahead_root(r, target))
        })
    };

    // Admitted filters keyed by `(from, to) -> filter_id`.
    let mut filters: Vec<TransferFilter> = Vec::new();
    let mut edge_to_filter: Vec<((usize, usize), usize)> = Vec::new();
    let mut paid_sources = vec![false; n];
    let mut target_probes: Vec<(usize, Vec<usize>)> = Vec::new();

    for target_info in &targets {
        let target = target_info.table_idx;
        let Some(target_table) = joined.get(target) else {
            continue;
        };
        let Some(target_est) = target_table.plan_estimate else {
            continue;
        };
        let mut candidates: Vec<&DagEdge> = dag_in_edges
            .get(target)
            .map(|edges| {
                edges
                    .iter()
                    .filter(|e| has_lookahead_root(e.from, target))
                    .collect()
            })
            .unwrap_or_default();
        if candidates.is_empty() {
            continue;
        }
        candidates.sort_by(|a, b| {
            a.pass
                .total_cmp(&b.pass)
                .then_with(|| a.hops.cmp(&b.hops))
                .then_with(|| a.from.cmp(&b.from))
        });

        let probe_rows = target_est.output_rows.max(0.0);
        let saved_per_miss = if probe_rows > 0.0 {
            (end_cost - target_est.total_cost).max(0.0) / probe_rows
        } else {
            0.0
        };
        let mut reaching = probe_rows;
        let mut probes_for_target: Vec<usize> = Vec::new();

        for cand in candidates {
            let source_is_hash_join = joined
                .get(cand.from)
                .is_some_and(|t| matches!(t.op, Operation::HashJoin(_)));
            // Lane T20: for a 1-hop non-HashJoin read targeting a plain scan that DP `price_read`
            // already evaluated and declined, preserve DP's decision under `ByCost`.
            if rule == StarFilters::ByCost
                && cand.hops == 1
                && cand.priced.is_none()
                && target_info.is_plain_scan
                && !source_is_hash_join
            {
                continue;
            }

            // Iteratively collect all ancestor DAG edges feeding `cand.from` that carry a
            // lookahead root for `target`.
            let ancestor_edges = collect_lookahead_ancestors(
                cand.from,
                target,
                n,
                &dag_in_edges,
                &dag_rank,
                &has_lookahead_root,
            );

            // Compute incremental scan + upstream probe + intermediate bit costs strictly from
            // `CostModelParams` (zero picked constants).
            let mut chain_build_cost = 0.0;
            let mut counted_sources = paid_sources.clone();
            let mut new_sources: Vec<usize> = Vec::new();

            // Include `cand.from` and every ancestor edge's source.
            for edge in &ancestor_edges {
                if !counted_sources.get(edge.from).copied().unwrap_or(true) {
                    if let Some(slot) = counted_sources.get_mut(edge.from) {
                        *slot = true;
                    }
                    new_sources.push(edge.from);
                }
            }
            if !counted_sources.get(cand.from).copied().unwrap_or(true) {
                if let Some(slot) = counted_sources.get_mut(cand.from) {
                    *slot = true;
                }
                new_sources.push(cand.from);
            }

            for &src in &new_sources {
                let src_rows = base.get(src).copied().unwrap_or(1.0);
                let src_terms = table_local_terms.get(src).map_or(0, Vec::len);
                let incoming_count = ancestor_edges.iter().filter(|edge| edge.to == src).count();
                let local_surviving = src_rows * local_sel.get(src).copied().unwrap_or(1.0);
                chain_build_cost += build_cost(src_rows, src_terms, params)
                    + local_surviving * params.bloom_lookup_cost * incoming_count as f64;
            }

            // Account for RowidOnly materialization overhead if this is the first filter admitted
            // for a non-materialized inner HashJoin build table.
            if target_info.needs_build_materialization && probes_for_target.is_empty() {
                let surviving = reaching * cand.pass;
                chain_build_cost +=
                    surviving * (params.cpu_cost_per_row + params.cpu_cost_per_rowid_seek);
            }

            // Size each newly needed intermediate ancestor edge and include its Bloom bit cost.
            let mut intermediate_rates: Vec<((usize, usize), f64)> =
                Vec::with_capacity(ancestor_edges.len());
            for edge in &ancestor_edges {
                if find_filter_id(&edge_to_filter, edge.from, edge.to).is_some() {
                    continue;
                }
                let inter_costs = size_intermediate_edge(
                    edge,
                    &base,
                    &local_sel,
                    &eff_rows,
                    reaching,
                    saved_per_miss,
                    params,
                );
                let rate_per_key = inter_costs.map_or(0.0, |c| c.rate_per_key);
                if let Some(c) = inter_costs {
                    let bits_and_probes = c.with_filter;
                    if bits_and_probes.is_finite() && bits_and_probes > 0.0 {
                        chain_build_cost += bits_and_probes;
                    }
                }
                intermediate_rates.push(((edge.from, edge.to), rate_per_key));
            }

            let final_fp_per_key = if let Some(price) = cand.priced {
                price.fp_per_key
            } else {
                let build_keys = eff_rows.get(cand.from).copied().unwrap_or(1.0).max(1.0);
                let sized = bloom_filter_costs(
                    build_keys,
                    reaching,
                    reaching * cand.pass,
                    saved_per_miss,
                    chain_build_cost,
                    params,
                );
                match rule {
                    StarFilters::ByCost => {
                        let Some(costs) = sized else {
                            continue;
                        };
                        if costs.with_filter >= costs.without {
                            continue;
                        }
                        costs.rate_per_key
                    }
                    StarFilters::Always => sized
                        .or_else(|| {
                            bloom_filter_costs(
                                build_keys,
                                reaching,
                                reaching * cand.pass,
                                saved_per_miss.max(params.hash_cpu_cost + params.hash_lookup_cost),
                                0.0,
                                params,
                            )
                        })
                        .map_or(0.0, |c| c.rate_per_key),
                    StarFilters::Off => continue,
                }
            };

            // Admit all newly needed ancestor edges in topological order, then the final edge.
            for edge in &ancestor_edges {
                if find_filter_id(&edge_to_filter, edge.from, edge.to).is_some() {
                    continue;
                }
                let rate = intermediate_rates
                    .iter()
                    .find(|((u, v), _)| *u == edge.from && *v == edge.to)
                    .map_or(0.0, |(_, r)| *r);
                let id = filters.len();
                filters.push(TransferFilter {
                    id,
                    source_idx: edge.from,
                    target_idx: edge.to,
                    keys: edge.keys.clone(),
                    fp_per_key: rate,
                    max_bytes: 0,
                    pass: edge.pass,
                });
                edge_to_filter.push(((edge.from, edge.to), id));
            }

            let final_id = match find_filter_id(&edge_to_filter, cand.from, cand.to) {
                Some(id) => id,
                None => {
                    let id = filters.len();
                    filters.push(TransferFilter {
                        id,
                        source_idx: cand.from,
                        target_idx: cand.to,
                        keys: cand.keys.clone(),
                        fp_per_key: final_fp_per_key,
                        max_bytes: 0,
                        pass: cand.pass,
                    });
                    edge_to_filter.push(((cand.from, cand.to), id));
                    id
                }
            };

            for src in new_sources {
                if let Some(slot) = paid_sources.get_mut(src) {
                    *slot = true;
                }
            }
            if !probes_for_target.contains(&final_id) {
                probes_for_target.push(final_id);
            }
            reaching *= cand.pass;
        }

        if !probes_for_target.is_empty() {
            target_probes.push((target, probes_for_target));
        }
    }

    if filters.is_empty() {
        return PredicateTransferPlan::empty();
    }

    // Divide statement memory evenly across all cascade filters so simultaneous peak memory never
    // exceeds `CostModelParams::statement_memory`.
    let share = params
        .statement_memory
        .checked_div(filters.len())
        .unwrap_or(params.statement_memory);
    for filter in &mut filters {
        filter.max_bytes = share;
    }

    // Assemble build stages in strict topological (`rank_order`) order: every `incoming_filter_ids`
    // entry is guaranteed to be produced by a strictly earlier stage.
    let mut stages: Vec<TransferStage> = Vec::new();
    for &source_idx in &rank_order {
        let output_filter_ids: Vec<usize> = filters
            .iter()
            .filter(|f| f.source_idx == source_idx)
            .map(|f| f.id)
            .collect();
        if output_filter_ids.is_empty() {
            continue;
        }
        let mut incoming_filter_ids: Vec<usize> = filters
            .iter()
            .filter(|f| f.target_idx == source_idx)
            .map(|f| f.id)
            .collect();
        incoming_filter_ids.sort_by(|&a, &b| {
            let pa = filters.get(a).map_or(1.0, |f| f.pass);
            let pb = filters.get(b).map_or(1.0, |f| f.pass);
            pa.total_cmp(&pb).then_with(|| a.cmp(&b))
        });
        let terms = table_local_terms
            .get(source_idx)
            .cloned()
            .unwrap_or_default();
        stages.push(TransferStage {
            source_idx,
            local_terms: terms,
            incoming_filter_ids,
            output_filter_ids,
        });
    }

    PredicateTransferPlan {
        filters,
        stages,
        target_probes,
    }
}

fn compare_wave_node(
    a: usize,
    b: usize,
    eff_rows: &[f64],
    eff_sel: &[f64],
    hop_dist: &[usize],
    plan_pos: &[usize],
) -> Ordering {
    let ra = eff_rows.get(a).copied().unwrap_or(f64::INFINITY);
    let rb = eff_rows.get(b).copied().unwrap_or(f64::INFINITY);
    let sa = eff_sel.get(a).copied().unwrap_or(1.0);
    let sb = eff_sel.get(b).copied().unwrap_or(1.0);
    let ha = hop_dist.get(a).copied().unwrap_or(usize::MAX);
    let hb = hop_dist.get(b).copied().unwrap_or(usize::MAX);
    let pa = plan_pos.get(a).copied().unwrap_or(a);
    let pb = plan_pos.get(b).copied().unwrap_or(b);
    ra.total_cmp(&rb)
        .then_with(|| sa.total_cmp(&sb))
        .then_with(|| ha.cmp(&hb))
        .then_with(|| pb.cmp(&pa))
        .then_with(|| a.cmp(&b))
}

/// Iteratively collect all DAG ancestor edges feeding `start` that carry at least one lookahead
/// root for `target`, returned in ascending `dag_rank` topological order.
fn collect_lookahead_ancestors(
    start: usize,
    target: usize,
    num_tables: usize,
    dag_in_edges: &[Vec<DagEdge>],
    dag_rank: &[Option<usize>],
    has_lookahead_root: &impl Fn(usize, usize) -> bool,
) -> Vec<DagEdge> {
    let mut visited = vec![false; num_tables];
    let mut worklist = Vec::with_capacity(num_tables);
    let mut collected: Vec<DagEdge> = Vec::new();
    if let Some(slot) = visited.get_mut(start) {
        *slot = true;
    }
    worklist.push(start);

    while let Some(node) = worklist.pop() {
        let Some(edges) = dag_in_edges.get(node) else {
            continue;
        };
        for edge in edges {
            if !has_lookahead_root(edge.from, target) {
                continue;
            }
            collected.push(edge.clone());
            if !visited.get(edge.from).copied().unwrap_or(true) {
                if let Some(slot) = visited.get_mut(edge.from) {
                    *slot = true;
                }
                worklist.push(edge.from);
            }
        }
    }

    collected.sort_by_key(|edge| {
        (
            dag_rank
                .get(edge.from)
                .copied()
                .flatten()
                .unwrap_or(usize::MAX),
            dag_rank
                .get(edge.to)
                .copied()
                .flatten()
                .unwrap_or(usize::MAX),
            edge.from,
            edge.to,
        )
    });
    collected
}

fn size_intermediate_edge(
    edge: &DagEdge,
    base: &[f64],
    local_sel: &[f64],
    eff_rows: &[f64],
    target_reaching: f64,
    target_saved_per_miss: f64,
    params: &CostModelParams,
) -> Option<BloomFilterCosts> {
    let build_keys = eff_rows.get(edge.from).copied().unwrap_or(1.0).max(1.0);
    let probe_rows = (base.get(edge.to).copied().unwrap_or(1.0)
        * local_sel.get(edge.to).copied().unwrap_or(1.0))
    .max(1.0);
    let matched = probe_rows * edge.pass;
    let downstream_per_row = target_saved_per_miss * (target_reaching / probe_rows);
    let probe_cost = downstream_per_row.max(params.hash_cpu_cost + params.hash_insert_cost);
    bloom_filter_costs(build_keys, probe_rows, matched, probe_cost, 0.0, params)
}

fn find_filter_id(
    edge_to_filter: &[((usize, usize), usize)],
    from: usize,
    to: usize,
) -> Option<usize> {
    edge_to_filter
        .iter()
        .find(|((u, v), _)| *u == from && *v == to)
        .map(|(_, id)| *id)
}

/// The cost of scanning a table once into its cascade filter(s): its rows, its local terms on
/// each, and its pages at the connection's measured page-miss ratio.
pub(super) fn build_cost(rows: f64, num_terms: usize, params: &CostModelParams) -> f64 {
    rows * (params.cpu_cost_per_row + params.cpu_cost_per_where_step * num_terms as f64)
        + rows / params.rows_per_table_page.max(1.0) * params.page_miss
}

/// A table joined plainly: not an outer, semi, or anti join's table.
pub(super) fn plain_inner(table: &JoinedTable) -> bool {
    table
        .join_info
        .as_ref()
        .is_none_or(|ji| !ji.is_outer() && !ji.is_semi_or_anti() && !ji.keeps_right_rows())
}

pub(super) fn rowid_btree(table: &JoinedTable) -> bool {
    matches!(&table.table, Table::BTree(btree) if btree.has_rowid)
}

fn is_inner_term_origin(origin: WhereTermOrigin) -> bool {
    matches!(
        origin,
        WhereTermOrigin::Where
            | WhereTermOrigin::Implied
            | WhereTermOrigin::Join(JoinOrigin::Inner(_))
    )
}

/// Equality predicates (`=`) between a column of `probe` and one of `build`, both of binary/unset
/// collation, from `WHERE`, `Implied`, or `INNER JOIN ON` origins. Each key's `build_side` points
/// to `build`.
pub(super) fn keys_between(
    where_clause: &[WhereTerm],
    probe: &JoinedTable,
    build: &JoinedTable,
) -> Vec<HashJoinKey> {
    let mut keys = Vec::new();
    for (idx, term) in where_clause.iter().enumerate() {
        if !is_inner_term_origin(term.origin) {
            continue;
        }
        let Ok(Some((lhs, op, rhs))) = as_binary_components(&term.expr) else {
            continue;
        };
        if !matches!(
            op,
            super::constraints::ConstraintOperator::AstNativeOperator(ast::Operator::Equals)
        ) {
            continue;
        }
        let side = match (column_of(lhs), column_of(rhs)) {
            (Some((l, lc)), Some((r, rc))) if l == probe.internal_id && r == build.internal_id => {
                if binary_collation(probe, lc) && binary_collation(build, rc) {
                    Some(BinaryExprSide::Rhs)
                } else {
                    None
                }
            }
            (Some((l, lc)), Some((r, rc))) if l == build.internal_id && r == probe.internal_id => {
                if binary_collation(build, lc) && binary_collation(probe, rc) {
                    Some(BinaryExprSide::Lhs)
                } else {
                    None
                }
            }
            _ => None,
        };
        if let Some(build_side) = side {
            keys.push(HashJoinKey {
                where_clause_idx: idx,
                build_side,
            });
        }
    }
    keys
}

fn column_of(expr: &Expr) -> Option<(ast::TableInternalId, usize)> {
    match expr {
        Expr::Column { table, column, .. } => Some((*table, *column)),
        _ => None,
    }
}

fn binary_collation(table: &JoinedTable, column: usize) -> bool {
    table.columns().get(column).is_some_and(|c| {
        matches!(
            c.collation_opt(),
            None | Some(CollationSeq::Binary | CollationSeq::Unset)
        )
    })
}

/// Inner-join / `WHERE` terms that read only `table`, composed of columns, constants, bind
/// parameters, and pure operators.
pub(super) fn local_terms(where_clause: &[WhereTerm], table: &JoinedTable) -> Vec<usize> {
    where_clause
        .iter()
        .enumerate()
        .filter(|(_, term)| is_inner_term_origin(term.origin) && reads_only(&term.expr, table))
        .map(|(idx, _)| idx)
        .collect()
}

fn reads_only(expr: &Expr, table: &JoinedTable) -> bool {
    let mut only = true;
    let mut reads = false;
    let walked = walk_expr(expr, &mut |e: &Expr| -> crate::Result<WalkControl> {
        match e {
            Expr::Column { table: t, .. } | Expr::RowId { table: t, .. } => {
                reads = true;
                only &= *t == table.internal_id;
            }
            Expr::Literal(_)
            | Expr::Variable(_)
            | Expr::Binary(..)
            | Expr::Unary(..)
            | Expr::Between { .. }
            | Expr::InList { .. }
            | Expr::Like { .. }
            | Expr::IsNull(_)
            | Expr::NotNull(_)
            | Expr::Parenthesized(_)
            | Expr::Cast { .. } => {}
            _ => only = false,
        }
        Ok(WalkControl::Continue)
    });
    walked.is_ok() && only && reads
}
