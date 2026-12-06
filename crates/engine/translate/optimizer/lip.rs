//! Amphora (QT.5, T-QT.5.3; PL.5, W3-5): 1-hop DP join-search pricing for lookahead star filters
//! (`price_read`), paired with the unified multi-hop and cyclic RPT+ cascade predicate transfer
//! planner in [`super::predicate_transfer`].

use super::access_method::{
    bloom_filter_costs, reads_whole_table, AccessMethod, AccessMethodParams,
};
use super::cost::Cost;
use super::cost_params::CostModelParams;
use super::join::JoinN;
use super::predicate_transfer::{build_cost, keys_between, local_terms, plain_inner, rowid_btree};
use crate::translate::plan::{JoinedTable, StarFilterPrice, WhereTerm};
use crate::StarFilters;

/// Lane T19: `read`, the dimension `dim_idx`'s read after `lhs`'s loops giving it `pass` rows
/// each, priced with the star filter it would give a fact table `lhs` reads whole, as
/// `predicate_transfer::plan_transfer_graph` then keeps it: the read on the fact rows the filter
/// passes, plus the filter's build, bits and a lookup a fact row. None: no filter this read can
/// give, or none that pays under `rule`.
#[allow(clippy::too_many_arguments)]
pub(super) fn price_read(
    rule: StarFilters,
    joined: &[JoinedTable],
    where_clause: &[WhereTerm],
    lhs: &JoinN,
    arena: &[AccessMethod],
    dim_idx: usize,
    read: &AccessMethod,
    pass: f64,
    dim_rows: f64,
    params: &CostModelParams,
) -> Option<(Cost, StarFilterPrice)> {
    if rule == StarFilters::Off
        || matches!(read.params, AccessMethodParams::HashJoin { .. })
        || joined
            .iter()
            .any(|t| t.join_info.as_ref().is_some_and(|ji| ji.keeps_right_rows()))
    {
        return None;
    }
    let dim = joined.get(dim_idx)?;
    if !plain_inner(dim) || !rowid_btree(dim) {
        return None;
    }
    let dim_terms = local_terms(where_clause, dim);
    if dim_terms.is_empty() {
        return None;
    }
    let pass = pass.clamp(0.0, 1.0);
    let lhs_reads = || lhs.data.iter().filter_map(|&(_, am_idx)| arena.get(am_idx));
    for (position, &(fact_idx, am_idx)) in lhs.data.iter().enumerate() {
        let (Some(fact), Some(fact_read)) = (joined.get(fact_idx), arena.get(am_idx)) else {
            continue;
        };
        // A hash join's build table is read by its build, not a loop whose scan checks filters.
        let hash_built = lhs_reads().any(|am| {
            matches!(am.params, AccessMethodParams::HashJoin { build_table_idx, .. } if build_table_idx == fact_idx)
        });
        if !plain_inner(fact)
            || !rowid_btree(fact)
            || !reads_whole_table(fact_read)
            || hash_built
            || keys_between(where_clause, fact, dim).is_empty()
        {
            continue;
        }
        // The fact rows the filter checks: the fact table's, less the filters priced before it.
        let passed_before: f64 = lhs_reads()
            .filter_map(|am| am.star_filter)
            .filter(|price| price.fact_idx == fact_idx)
            .map(|price| price.passed)
            .product();
        let Some(reaching) = lhs
            .prefix_cardinalities
            .get(position)
            .map(|rows| rows * passed_before)
            .filter(|rows| *rows > 0.0)
        else {
            continue;
        };
        let Some(costs) = bloom_filter_costs(
            (dim_rows * pass).max(1.0),
            reaching,
            reaching * pass,
            read.cost.0 / reaching,
            build_cost(dim_rows, dim_terms.len(), params),
            params,
        ) else {
            continue;
        };
        if costs.with_filter >= costs.without && rule != StarFilters::Always {
            continue;
        }
        let price = StarFilterPrice {
            fact_idx,
            fp_per_key: costs.rate_per_key,
            passed: pass + (1.0 - pass) * costs.rate,
        };
        return Some((Cost(read.cost.0 - costs.without + costs.with_filter), price));
    }
    None
}
