use super::{cost_params::CostModelParams, AvailableIndexes};
use crate::alloc::TursoIteratorExt;
use crate::translate::expr::comparison_affinity;
use crate::{
    schema::{Column, Index, Schema},
    translate::{
        collate::{get_collseq_from_expr, resolve_comparison_collseq, CollationSeq},
        expr::{
            as_binary_components, get_expr_affinity, truth_test_rhs, unwrap_parens, walk_expr,
            walk_expr_mut, WalkControl,
        },
        expression_index::normalize_expr_for_index_matching,
        plan::{
            is_non_null_literal, JoinInfo, JoinOrderMember, JoinOrigin, JoinedTable,
            NonFromClauseSubquery, Plan, SubqueryState, TableReferences, WhereTerm,
            WhereTermOrigin,
        },
        planner::{
            break_predicate_at_and_boundaries, rewrite_between_exprs, table_mask_from_expr,
            TableMask, ROWID_STRS,
        },
        Resolver,
    },
    util::exprs_are_equivalent,
    vdbe::affinity::Affinity,
    Result,
};
use crate::{turso_assert, turso_debug_assert};
use amphora_engine_ext::{ConstraintInfo, ConstraintOp};
use amphora_engine_parser::ast::{self, SortOrder, TableInternalId};
use smallvec::SmallVec;
use std::{collections::VecDeque, sync::Arc};

/// Represents a single condition derived from a `WHERE` clause term
/// that constrains a specific column of a table.
///
/// Constraints are precomputed for each table involved in a query. They are used
/// during query optimization to estimate the cost of different access paths (e.g., using an index)
/// and to determine the optimal join order. A constraint can only be applied if all tables
/// referenced in its expression (other than the constrained table itself) are already
/// available in the current join context, i.e. on the left side in the join order
/// relative to the table. Expression indexes are represented by leaving `table_col_pos` empty
/// and storing the indexed expression in `expr`.
#[derive(Debug, Clone)]
pub struct Constraint {
    /// The position of the original `WHERE` clause term this constraint derives from,
    /// and which side of the [ast::Expr::Binary] comparison contains the expression
    /// that constrains the column.
    /// E.g. in SELECT * FROM t WHERE t.x = 10, the constraint is (0, BinaryExprSide::Rhs)
    /// because the RHS '10' is the constraining expression.
    ///
    /// This is tracked so we can:
    ///
    /// 1. Extract the constraining expression for use in an index seek key, and
    /// 2. Remove the relevant binary expression from the WHERE clause, if used as an index seek key.
    pub where_clause_pos: (usize, BinaryExprSide),
    /// The comparison operator (e.g., `=`, `>`, `<`) used in the constraint.
    pub operator: ConstraintOperator,
    /// The zero-based index of the constrained column within the table's schema.
    /// None for expression-index constraints.
    pub table_col_pos: Option<usize>,
    /// The expression constrained by this constraint, if it is not a simple column reference.
    pub expr: Option<ast::Expr>,
    /// For multi-index scan branches: the constraining expression and its affinity.
    /// When set, `get_constraining_expr` uses this instead of looking up in where_clause.
    /// This is needed because multi-index branches come from sub-expressions of an OR/AND,
    /// not directly from a top-level WHERE term.
    pub constraining_expr: Option<(ast::Operator, ast::Expr, Affinity)>,
    /// A bitmask representing the set of tables that appear on the *constraining* side
    /// of the comparison expression. For example, in SELECT * FROM t1,t2,t3 WHERE t1.x = t2.x + t3.x,
    /// the lhs_mask contains t2 and t3. Thus, this constraint can only be used if t2 and t3
    /// have already been joined (i.e. are on the left side of the join order relative to t1).
    pub lhs_mask: TableMask,
    /// An estimated selectivity factor (0.0 to 1.0) indicating the fraction of rows
    /// expected to satisfy this constraint. Used for cost and cardinality estimation.
    pub selectivity: f64,
    /// Whether the constraint can participate in range-seek index matching
    /// (the eq/lower_bound/upper_bound model in RangeConstraintRef).
    /// False for IN constraints (which use a separate multi-value seek path)
    /// and for collation mismatches.
    pub usable: bool,
    /// Whether this term can constrain the table before an outer join adds NULL rows.
    ///
    /// For `a LEFT JOIN b ON true WHERE b.x IS NULL`, this is false.
    /// The join must test `b.x IS NULL` after it creates the NULL row.
    pub outer_join_compatible: bool,
    /// Whether this constraint references the implicit rowid (tables without an INTEGER PRIMARY KEY alias).
    /// When true and `table_col_pos` is None, this constraint targets the rowid pseudo-column.
    pub is_rowid: bool,
    /// The constraint's resolved comparison affinity, as defined by SQLite's
    /// `comparisonAffinity` in `expr.c`. Cached at construction time so the
    /// `sqlite3IndexAffinityOk` check can run without re-resolving the
    /// WhereTerm at every index-selection callsite.
    ///
    /// `None` for forms whose comparison affinity has no single resolved value:
    /// FTS MATCH and virtual-table push-downs (operators outside SQLite's
    /// comparison set), and row-value IN (`(a,b) IN (...)`, which SQLite
    /// handles per-LHS-column via `sqlite3VectorFieldSubexpr` — Turso does
    /// not yet plumb per-column affinity into the index-selection path, so
    /// such constraints fall through to scans).
    pub comparison_affinity: Option<Affinity>,
    /// Whether this constraint's seek key can be NULL and still match rows.
    /// True only for `IS` whose constraining value is not known to be
    /// non-NULL. `a IS 5` gets false: a literal 5 is never NULL, so the
    /// constraint filters exactly like `a = 5`. `a IS NULL`, `a IS ?` and
    /// `a IS other.col` get true — an index (even a UNIQUE one) can store
    /// many NULL keys, so such a constraint can match many rows and its cost
    /// and row estimates must not be taken from equality statistics.
    pub null_matching: bool,
    /// Amphora: implied by its WHERE term rather than all it says (a GLOB's prefix bounds,
    /// [glob_bound_constraints]): a seek may use it, but the term still filters, so using it never
    /// consumes the term, and as a filter of its own it counts for nothing, the term counting
    /// (`docs/design/planner.md`, decision 3).
    pub implied: bool,
}

/// Amphora: the index range a GLOB with a constant pattern implies on a text column of
/// `table_reference`: `col >= glob_lower_bound(p)` and `col < glob_upper_bound(p)`, implied
/// constraints of the GLOB's WHERE term at `pos` (`docs/design/planner.md`, decision 3). Only
/// where the range holds every match: a column of TEXT affinity (its values text, BLOB or NULL,
/// and neither a BLOB nor NULL matches a GLOB) in BINARY order (GLOB's), and a pattern that is a
/// literal or a bound parameter.
fn glob_bound_constraints(
    pos: usize,
    expr: &ast::Expr,
    table_reference: &JoinedTable,
    outer_join_compatible: bool,
    params: &CostModelParams,
) -> Option<[Constraint; 2]> {
    let ast::Expr::Like {
        lhs,
        not: false,
        op: ast::LikeOperator::Glob,
        rhs,
        escape: None,
    } = unwrap_parens(expr).ok()?
    else {
        return None;
    };
    let ast::Expr::Column { table, column, .. } = unwrap_parens(lhs).ok()? else {
        return None;
    };
    if *table != table_reference.internal_id {
        return None;
    }
    let col = table_reference.table.columns().get(*column)?;
    if col.affinity() != Affinity::Text || col.collation() != CollationSeq::Binary {
        return None;
    }
    let pattern = unwrap_parens(rhs).ok()?;
    if !matches!(pattern, ast::Expr::Literal(_) | ast::Expr::Variable(_)) {
        return None;
    }
    let bound = |name: &str, op: ast::Operator| Constraint {
        where_clause_pos: (pos, BinaryExprSide::Rhs),
        operator: op.into(),
        table_col_pos: Some(*column),
        expr: None,
        constraining_expr: Some((
            op,
            ast::Expr::FunctionCall {
                name: ast::Name::exact(name.to_owned()),
                distinctness: None,
                args: vec![Box::new(pattern.clone())],
                order_by: vec![],
                within_group: vec![],
                filter_over: ast::FunctionTail {
                    filter_clause: None,
                    over_clause: None,
                },
            },
            Affinity::Text,
        )),
        lhs_mask: TableMask::default(),
        selectivity: params.sel_range,
        usable: true,
        outer_join_compatible,
        is_rowid: false,
        comparison_affinity: Some(Affinity::Text),
        null_matching: false,
        implied: true,
    };
    Some([
        bound("glob_lower_bound", ast::Operator::GreaterEquals),
        bound("glob_upper_bound", ast::Operator::Less),
    ])
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum ConstraintOperator {
    AstNativeOperator(ast::Operator),
    Like { not: bool },
    In { not: bool, estimated_values: f64 },
}

impl ConstraintOperator {
    pub fn as_ast_operator(&self) -> Option<ast::Operator> {
        let ConstraintOperator::AstNativeOperator(op) = self else {
            return None;
        };
        Some(*op)
    }
}

impl From<ast::Operator> for ConstraintOperator {
    fn from(op: ast::Operator) -> Self {
        ConstraintOperator::AstNativeOperator(op)
    }
}

#[derive(Debug, Clone, Copy, PartialEq)]
pub enum BinaryExprSide {
    Lhs,
    Rhs,
}

impl Constraint {
    /// Get the constraining expression and operator, e.g. ('>=', '2+3') from 't.x >= 2+3'
    pub fn get_constraining_expr(
        &self,
        where_clause: &[WhereTerm],
        referenced_tables: Option<&TableReferences>,
        resolver: Option<&Resolver>,
    ) -> (ast::Operator, ast::Expr, Affinity) {
        // For multi-index branches, use the pre-computed constraining expression
        if let Some(constraining) = &self.constraining_expr {
            return constraining.clone();
        }

        let (idx, side) = self.where_clause_pos;
        let where_term = &where_clause[idx];
        let Ok(Some((lhs, op, rhs))) = as_binary_components(&where_term.expr) else {
            panic!("Expected a valid binary expression");
        };
        let mut affinity = Affinity::Blob;
        if op.as_ast_operator().is_some_and(|op| op.is_comparison()) {
            // The resolver matters here: a scalar subquery's affinity is only
            // known through it. Without it, `text_col < (SELECT int_col ...)`
            // would take the TEXT side's affinity and the seek would compare
            // the integer as text.
            affinity = comparison_affinity(lhs, rhs, referenced_tables, resolver);
        }

        if side == BinaryExprSide::Lhs {
            if affinity.expr_needs_no_affinity_change(lhs) {
                affinity = Affinity::Blob;
            }
            (
                self.operator
                    .as_ast_operator()
                    .expect("expected an ast operator because as_binary_components returned Some"),
                lhs.clone(),
                affinity,
            )
        } else {
            if affinity.expr_needs_no_affinity_change(rhs) {
                affinity = Affinity::Blob;
            }
            (
                self.operator
                    .as_ast_operator()
                    .expect("expected an ast operator because as_binary_components returned Some"),
                rhs.clone(),
                affinity,
            )
        }
    }

    pub fn get_constraining_expr_ref<'a>(&self, where_clause: &'a [WhereTerm]) -> &'a ast::Expr {
        let (idx, side) = self.where_clause_pos;
        let where_term = &where_clause[idx];
        let Ok(Some((lhs, _, rhs))) = as_binary_components(&where_term.expr) else {
            panic!("Expected a valid binary expression");
        };
        if side == BinaryExprSide::Lhs {
            lhs
        } else {
            rhs
        }
    }

    /// Returns true when an index column with affinity `idx_aff` can satisfy
    /// this constraint per SQLite's `sqlite3IndexAffinityOk`. Constraints
    /// whose form has no SQLite-defined comparison affinity (FTS MATCH,
    /// virtual-table push-downs, row-value IN) carry `None` and bypass the
    /// check — those paths handle types themselves.
    pub fn satisfies_index_affinity(&self, idx_aff: Affinity) -> bool {
        match self.comparison_affinity {
            Some(comparison_aff) => idx_aff.index_affinity_ok(comparison_aff),
            None => true,
        }
    }

    /// Whether this constraint can drive an index seek on its target column.
    pub fn can_drive_index_seek(&self, columns: &[Column]) -> bool {
        if !self.usable || !self.outer_join_compatible {
            return false;
        }
        let Some(pos) = self.table_col_pos else {
            return false;
        };
        let col = columns.get(pos).unwrap_or_else(|| {
            unreachable!("constraint table_col_pos {pos} out of bounds for {columns:?}")
        });
        self.satisfies_index_affinity(col.affinity())
    }
}

#[derive(Debug, Clone)]
/// A reference to a [Constraint] in a [TableConstraints].
///
/// This is used to track which constraints may be used as an index seek key.
pub struct ConstraintRef {
    /// The position of the constraint in the [TableConstraints::constraints] vector.
    pub constraint_vec_pos: usize,
    /// The position of the constrained column in the index. Always 0 for rowid indices.
    pub index_col_pos: usize,
    /// The sort order of the constrained column in the index. Always ascending for rowid indices.
    pub sort_order: SortOrder,
    /// Where the constrained index column stores NULLs in its forward layout.
    pub nulls_order: ast::NullsOrder,
}

/// A collection of [ConstraintRef]s for a given index, or if index is None, for the table's rowid index.
/// For example, given a table `T (x,y,z)` with an index `T_I (y desc,z)`, take the following query:
/// ```sql
/// SELECT * FROM T WHERE y = 10 AND z = 20;
/// ```
///
/// This will produce the following [ConstraintUseCandidate]:
///
/// ConstraintUseCandidate {
///     index: Some(T_I)
///     refs: [
///         ConstraintRef {
///             constraint_vec_pos: 0, // y = 10
///             index_col_pos: 0, // y
///             sort_order: SortOrder::Desc,
///         },
///         ConstraintRef {
///             constraint_vec_pos: 1, // z = 20
///             index_col_pos: 1, // z
///             sort_order: SortOrder::Asc,
///         },
///     ],
/// }
///
#[derive(Debug)]
pub struct ConstraintUseCandidate {
    /// The index that may be used to satisfy the constraints. If none, the table's rowid index is used.
    pub index: Option<Arc<Index>>,
    /// References to the constraints that may be used as an access path for the index.
    /// Refs are sorted by [ConstraintRef::index_col_pos]
    pub refs: Vec<ConstraintRef>,
}

#[derive(Debug)]
/// A collection of [Constraint]s and their potential [ConstraintUseCandidate]s for a given table.
pub struct TableConstraints {
    /// The internal ID of the [TableReference] that these constraints are for.
    pub table_id: TableInternalId,
    /// The constraints for the table, i.e. any [WhereTerm]s that reference columns from this table.
    pub constraints: Vec<Constraint>,
    /// Candidates for indexes that may use the constraints to perform a lookup.
    pub candidates: Vec<ConstraintUseCandidate>,
    /// Conditions that a temporary index may use for a lookup.
    pub temporary_index_terms: SmallVec<[ConstraintRef; 4]>,
    /// The constraints of a later outer join's ON terms on this table (`y.c = 3` in `y LEFT JOIN
    /// x ON y.c = 3`): they decide which of this table's rows match that join, not which rows it
    /// reads, so no access path uses them; only the estimate of that join's matches reads them
    /// (PL.8, `cardinality.rs`).
    pub on_elsewhere: Vec<Constraint>,
}

/// Build the search terms for an automatic index.
///
/// Terms for the same table column use the same index column.
pub(super) fn automatic_index_terms(
    table: &JoinedTable,
    constraints: &TableConstraints,
    schema: &Schema,
) -> SmallVec<[ConstraintRef; 4]> {
    let columns = table.columns();
    let can_use_term = |term: &Constraint| {
        if !term.can_drive_index_seek(columns) {
            return false;
        }
        let column = &columns[term
            .table_col_pos
            .expect("a term that can drive an index seek has a column")];
        let has_custom_type = schema
            .get_type_def(&column.ty_str, table.table.is_strict())
            .is_some();
        !has_custom_type || term.operator == ast::Operator::Equals.into()
    };
    let usable_constraints: SmallVec<[&Constraint; 4]> = constraints
        .constraints
        .iter()
        .filter(|term| can_use_term(term))
        .collect();
    let index_columns = ordered_ephemeral_key_columns(&usable_constraints);

    let mut terms: SmallVec<[ConstraintRef; 4]> = constraints
        .constraints
        .iter()
        .enumerate()
        .filter(|(_, term)| can_use_term(term))
        .filter_map(|(term_index, term)| {
            let table_col_pos = term.table_col_pos?;
            Some(ConstraintRef {
                constraint_vec_pos: term_index,
                index_col_pos: index_columns
                    .iter()
                    .position(|column| *column == table_col_pos)?,
                sort_order: SortOrder::Asc,
                nulls_order: ast::NullsOrder::First,
            })
        })
        .collect();
    terms.sort_by_key(|term| term.index_col_pos);
    terms
}

/// Return true when an expression names a custom text order.
pub(super) fn expr_uses_custom_collation(expr: &ast::Expr) -> bool {
    let mut uses_custom = false;
    walk_expr(expr, &mut |expr| -> Result<WalkControl> {
        if let ast::Expr::Collate(_, collation_name) = expr {
            uses_custom = CollationSeq::known_custom(collation_name.as_str()).is_some();
            if uses_custom {
                return Ok(WalkControl::SkipChildren);
            }
        }
        Ok(WalkControl::Continue)
    })
    .expect("reading a constraint cannot fail");
    uses_custom
}

/// Estimate selectivity for IN expressions given the number of values and table row count.
fn estimate_in_selectivity(in_list_len: f64, row_count: f64, not: bool) -> f64 {
    if not {
        // NOT IN: each value in the list excludes roughly 1/ndv of the rows.
        // Without ANALYZE stats we don't know ndv, so we use the equality
        // selectivity heuristic (sel_eq_unindexed = 0.1) per excluded value.
        // This gives NOT IN (v1,v2,v3) ≈ (1 - 0.1)^3 ≈ 0.729, which is a
        // reasonable estimate that the filter does meaningful work.
        let per_value_sel = 0.1_f64; // matches sel_eq_unindexed default
        (1.0 - per_value_sel).powf(in_list_len).max(0.01)
    } else {
        (in_list_len / row_count).min(1.0)
    }
}

/// Amphora (PL.13, lane replan-10; docs/design/planner.md, decision PL.13, "IN subqueries"): the
/// distinct values an uncorrelated `x IN (SELECT y ...)` looks up, with the distinct values of `x`
/// they are drawn against and the share of `x`'s rows that are not NULL.
///
/// The subquery's values are at most its rows (its own estimate, `estimated_output_rows`) and at
/// most the distinct values of `y` where `y` is a column ANALYZE's column statistics counted
/// (decision 20). Where every table the subquery reads has statistics, the values are noted as
/// read under the subquery's identity (`SelectPlan::in_identity`), and a count its ephemeral index
/// stored past them is read in their place (`PlanValues::subquery_rows`): its fill checks them
/// (`main_loop::subquery_count_check`). The values looked up are at most `x`'s distinct values:
/// the containment assumption, that the fewer distinct values are among the more (PostgreSQL's
/// `eqjoinsel_semi`), so the share kept is `values / distinct(x)` of `x`'s non-NULL rows. `x`'s
/// distinct values are its column statistics' count, or the table's rows for a key or a column
/// without them (one row a value, the assumption the IN list's estimate makes). A plan with no
/// estimate takes SQLite's 25 rows (`in_subquery_rows`) as before.
fn in_subquery_values(
    schema: &Schema,
    table_reference: &JoinedTable,
    lhs_column: Option<usize>,
    inner_plan: Option<&crate::translate::plan::SelectPlan>,
    row_count: f64,
    params: &CostModelParams,
) -> (f64, f64, f64) {
    let (lhs_distinct, lhs_non_null) = lhs_column
        .filter(|pos| {
            let single_key = table_reference
                .table
                .btree()
                .is_some_and(|t| t.primary_key_columns.len() == 1);
            table_reference
                .table
                .get_column_at(*pos)
                .is_some_and(|column| {
                    !(column.is_rowid_alias()
                        || (column.primary_key() && single_key)
                        || column.unique())
                })
        })
        .and_then(|pos| column_distinct(schema, table_reference, pos))
        .map_or_else(
            || (row_count.max(1.0), 1.0),
            |(distinct, non_null)| (distinct.min(row_count).max(1.0), non_null),
        );
    let Some(inner) = inner_plan else {
        return (
            params.in_subquery_rows.min(lhs_distinct),
            lhs_distinct,
            lhs_non_null,
        );
    };
    let Some(rows) = inner.estimated_output_rows else {
        return (
            params.in_subquery_rows.min(lhs_distinct),
            lhs_distinct,
            lhs_non_null,
        );
    };
    let result_distinct = match inner.result_columns.as_slice() {
        [column] => match &column.expr {
            ast::Expr::Column { table, column, .. } => inner
                .joined_tables()
                .iter()
                .find(|joined| joined.internal_id == *table)
                .and_then(|joined| column_distinct(schema, joined, *column))
                .map(|(distinct, _)| distinct),
            _ => None,
        },
        _ => None,
    };
    let mut values = result_distinct
        .map_or(rows, |distinct| rows.min(distinct))
        .max(0.0);
    let tables = inner.joined_tables();
    let analyzed = !tables.is_empty()
        && tables.iter().all(|joined| {
            joined
                .btree()
                .is_some_and(|btree| schema.analyze_stats.table_stats(&btree.name).is_some())
        });
    if let (true, Some(identity), Some(plan_values)) =
        (analyzed, inner.in_identity, params.plan_values.as_deref())
    {
        values = plan_values.subquery_rows(identity, values);
    }
    (values.min(lhs_distinct), lhs_distinct, lhs_non_null)
}

/// A column's distinct non-NULL values and its share of non-NULL rows, as ANALYZE's column
/// statistics counted them (decision 20); `None` without them.
fn column_distinct(schema: &Schema, table: &JoinedTable, pos: usize) -> Option<(f64, f64)> {
    let column = table.table.get_column_at(pos)?;
    let name = crate::util::normalize_ident(column.name.as_deref()?);
    let counted = schema
        .analyze_stats
        .table_stats(table.table.get_name())?
        .columns
        .get(&name)?;
    let rows = counted.non_null.saturating_add(counted.nulls);
    (rows > 0).then(|| {
        (
            counted.distinct.max(1.0),
            counted.non_null as f64 / rows as f64,
        )
    })
}

/// Estimate the selectivity of a constraint based on the operator, column type, and ANALYZE stats.
///
/// When ANALYZE stats are available, we use:
/// - For unique/PK columns: 1 / row_count (one row expected per lookup)
/// - For non-unique indexed columns: uses index stats to find avg rows per distinct value
///
/// The sqlite_stat1 format stores: total_rows, avg_rows_per_key_col1, avg_rows_per_key_col1_col2, ...
/// So selectivity = avg_rows_per_key / total_rows
///
/// Falls back to hardcoded estimates when stats are unavailable.
#[allow(clippy::too_many_arguments)]
fn estimate_selectivity(
    schema: &Schema,
    table_name: &str,
    column: Option<&Column>,
    index: Option<&Index>,
    op: ConstraintOperator,
    params: &CostModelParams,
    is_rowid: bool,
    whole_key: bool,
) -> f64 {
    // Get ANALYZE stats for this table if available
    let table_stats = schema.analyze_stats.table_stats(table_name);
    let row_count = table_stats.and_then(|s| s.row_count).unwrap_or(0);

    match op {
        ConstraintOperator::AstNativeOperator(ast::Operator::Equals) => {
            // A primary key's column is a unique key only when it is the whole key: a column of a
            // composite key is matched by as many rows as any indexed column.
            let is_pk_or_rowid_alias = is_rowid
                || column.is_some_and(|c| c.is_rowid_alias() || (c.primary_key() && whole_key));

            let selectivity_when_unique = if row_count > 0 {
                1.0 / row_count as f64
            } else {
                // Fallback: use hardcoded estimate based on expected table size
                1.0 / params.rows_per_table_fallback
            };

            if is_pk_or_rowid_alias {
                selectivity_when_unique
            } else if let Some(index) = index {
                // Only use unique selectivity for single-column unique indexes.
                // For composite unique indexes like tpc-h (l_orderkey, l_linenumber),
                // the first column alone is NOT unique.
                if index.unique && index.columns.len() == 1 {
                    return selectivity_when_unique;
                }
                if let Some(stats) = table_stats {
                    if let Some(idx_stat) = stats.index_stats.get(&index.name) {
                        if let (Some(total), Some(&avg_rows)) = (
                            idx_stat.total_rows,
                            idx_stat.avg_rows_per_distinct_prefix.first(),
                        ) {
                            if total > 0 && avg_rows > 0 {
                                // selectivity = avg_rows_per_key / total_rows
                                return avg_rows as f64 / total as f64;
                            }
                        }
                    }
                } else {
                    return params.sel_eq_indexed;
                }
                // Fallback: use hardcoded selectivity for non-indexed columns
                // Don't scale by row_count - keep it distinct from PK selectivity
                params.sel_eq_unindexed
            } else {
                params.sel_eq_unindexed
            }
        }
        ConstraintOperator::AstNativeOperator(ast::Operator::Greater)
        | ConstraintOperator::AstNativeOperator(ast::Operator::GreaterEquals)
        | ConstraintOperator::AstNativeOperator(ast::Operator::Less)
        | ConstraintOperator::AstNativeOperator(ast::Operator::LessEquals) => params.sel_range,
        ConstraintOperator::AstNativeOperator(ast::Operator::Is) => params.sel_is_null,
        ConstraintOperator::AstNativeOperator(ast::Operator::IsNot) => params.sel_is_not_null,
        ConstraintOperator::Like { not: false } => params.sel_like,
        ConstraintOperator::Like { not: true } => params.sel_not_like,
        ConstraintOperator::In {
            not,
            estimated_values,
        } => estimate_in_selectivity(estimated_values, row_count as f64, not),
        _ => params.sel_other,
    }
}

/// Amphora (QT.5, lane qs5-18): what an `IS` estimate knows of its value.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IsValue {
    /// Never NULL (a non-NULL literal, or a parameter a custom plan binds to one): the `IS` filters
    /// exactly like `=`.
    NotNull,
    /// NULL: the literal, or a parameter a custom plan binds to NULL.
    Null,
    /// Planning doesn't know: a parameter of a generic plan, or another table's column.
    Unknown,
}

/// Amphora (QT.5, lane qs5-18): what is known of the value `value` an `IS` compares its column
/// with; `null_matching` false means it is a non-NULL literal ([Constraint::null_matching]).
fn is_value(null_matching: bool, value: Option<&ast::Expr>, params: &CostModelParams) -> IsValue {
    if !null_matching {
        return IsValue::NotNull;
    }
    match value.and_then(|value| params.value_is_null(value)) {
        Some(true) => IsValue::Null,
        Some(false) => IsValue::NotNull,
        None => IsValue::Unknown,
    }
}

/// AUDIT 5.1: the share of `table_name`'s rows whose `column` is NULL, as ANALYZE's sketch counted
/// every row's, `None` where it counted none. A column it saw no NULL in counts half a row, the
/// continuity correction the sample's shares take ([sampled_filters]), so a plan never rests on
/// none at all.
///
/// [sampled_filters]: super::cardinality
fn null_share(schema: &Schema, table_name: &str, column: Option<&Column>) -> Option<f64> {
    let name = crate::util::normalize_ident(column?.name.as_deref()?);
    let counted = schema
        .analyze_stats
        .table_stats(table_name)?
        .columns
        .get(&name)?;
    let rows = counted.non_null.saturating_add(counted.nulls);
    if rows == 0 {
        return None;
    }
    Some(((counted.nulls as f64).max(0.5) / rows as f64).min(1.0))
}

#[allow(clippy::too_many_arguments)]
/// Estimate selectivity for a single WHERE/ON constraint applied to `table_reference`. `value` is
/// the expression the constrained column is compared with, where there is one.
fn estimate_constraint_selectivity(
    schema: &Schema,
    table_reference: &JoinedTable,
    column: Option<&Column>,
    operator: ConstraintOperator,
    null_matching: bool,
    value: Option<&ast::Expr>,
    index: Option<&Index>,
    params: &CostModelParams,
    is_rowid: bool,
) -> f64 {
    let estimate = |operator| {
        estimate_selectivity(
            schema,
            table_reference.table.get_name(),
            column,
            index,
            operator,
            params,
            is_rowid,
            table_reference
                .table
                .btree()
                .is_some_and(|table| table.primary_key_columns.len() == 1),
        )
    };
    // AUDIT 5.1: `IS NULL` and `IS NOT NULL` take the column's NULLs as ANALYZE counted them
    // ([null_share]), the fixed shares only where it counted none.
    let null_value = || is_value(true, value, params) == IsValue::Null;
    let nulls = || null_share(schema, table_reference.table.get_name(), column);
    if operator.as_ast_operator() == Some(ast::Operator::IsNot) {
        return match nulls().filter(|_| null_value()) {
            Some(share) => 1.0 - share,
            None => estimate(operator),
        };
    }
    if operator.as_ast_operator() != Some(ast::Operator::Is) {
        return estimate(operator);
    }
    // QT.5 (lane qs5-18): an `IS` takes the `=` estimate unless its value is NULL, as SQLite's
    // `whereLoopAddBtreeIndex` gives it, `IS NULL` alone keeping its own. A value planning doesn't
    // know takes the connection's rule (`IsValueEstimate`). However estimated, a NULL-matching
    // `IS` still never counts as one row ([Constraint::null_matching]).
    let equality = || estimate(ConstraintOperator::from(ast::Operator::Equals));
    let known = is_value(null_matching, value, params);
    let selectivity = match (known, params.is_value_estimate) {
        (IsValue::NotNull, _) | (IsValue::Unknown, crate::IsValueEstimate::Equality) => equality(),
        (IsValue::Null, _) => nulls().unwrap_or_else(|| estimate(operator)),
        (IsValue::Unknown, crate::IsValueEstimate::WorstCase) => equality().max(estimate(operator)),
    };
    tracing::trace!(
        table = table_reference.table.get_name(),
        value = ?known,
        rule = ?params.is_value_estimate,
        selectivity,
        "IS estimate"
    );
    selectivity
}

fn selectivity_index_for_column<'a>(
    schema: &Schema,
    table_reference: &JoinedTable,
    available_indexes: &'a AvailableIndexes,
    column_pos: usize,
) -> Option<&'a Index> {
    let table_stats = schema
        .analyze_stats
        .table_stats(table_reference.table.get_name());
    available_indexes
        .btree_indexes_for_column(table_reference.internal_id, column_pos)
        .find(|index| {
            if index.unique && index.columns.len() == 1 {
                return true;
            }
            let Some(table_stats) = table_stats else {
                return true;
            };
            table_stats
                .index_stats
                .get(&index.name)
                .is_some_and(|idx_stat| {
                    matches!(
                        (
                            idx_stat.total_rows,
                            idx_stat.avg_rows_per_distinct_prefix.first()
                        ),
                        (Some(total), Some(&avg_rows)) if total > 0 && avg_rows > 0
                    )
                })
        })
}

fn expression_matches_table(
    expr: &ast::Expr,
    table_reference: &JoinedTable,
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
) -> bool {
    match table_mask_from_expr(expr, table_references, subqueries) {
        Ok(mask) => table_references
            .joined_tables()
            .iter()
            .position(|t| t.internal_id == table_reference.internal_id)
            .is_some_and(|idx| mask.get(idx) && mask.count() == 1),
        Err(_) => false,
    }
}

pub(super) fn add_implied_column_equalities(
    where_clause: &mut Vec<WhereTerm>,
    table_references: &TableReferences,
) -> Result<()> {
    let mut columns = Vec::new();
    let mut parents = Vec::new();
    let mut direct_pairs = Vec::new();

    for term in where_clause
        .iter()
        .filter(|term| !term.origin.is_outer_join())
    {
        let Some((left, operator, right)) = as_binary_components(&term.expr)? else {
            continue;
        };
        if operator.as_ast_operator() != Some(ast::Operator::Equals) {
            continue;
        }
        let (Some((left_table, left_column)), Some((right_table, right_column))) =
            (plain_column(left), plain_column(right))
        else {
            continue;
        };
        if left_table == right_table
            || table_is_anti_joined(table_references, left_table)
            || table_is_anti_joined(table_references, right_table)
        {
            continue;
        }

        let left_affinity = get_expr_affinity(left, Some(table_references), None);
        let right_affinity = get_expr_affinity(right, Some(table_references), None);
        let left_collation = get_collseq_from_expr(left, table_references)?.unwrap_or_default();
        let right_collation = get_collseq_from_expr(right, table_references)?.unwrap_or_default();
        if left_affinity != right_affinity
            || left_collation != right_collation
            || !matches!(
                left_collation,
                CollationSeq::Binary | CollationSeq::NoCase | CollationSeq::Rtrim
            )
        {
            continue;
        }

        let left_index = find_or_add_equal_column(
            &mut columns,
            &mut parents,
            left_table,
            left_column,
            left.clone(),
        );
        let right_index = find_or_add_equal_column(
            &mut columns,
            &mut parents,
            right_table,
            right_column,
            right.clone(),
        );
        direct_pairs.push(ordered_pair(left_index, right_index));
        union_equal_columns(&mut parents, left_index, right_index);
    }

    let mut inferred = Vec::new();
    for member in 0..columns.len() {
        let representative = equal_column_root(&mut parents, member);
        if representative == member
            || columns[representative].table == columns[member].table
            || direct_pairs.contains(&ordered_pair(representative, member))
            || both_columns_are_rowid_aliases(&columns[representative].expr, &columns[member].expr)
        {
            continue;
        }
        inferred.push(WhereTerm {
            expr: ast::Expr::Binary(
                Box::new(columns[representative].expr.clone()),
                ast::Operator::Equals,
                Box::new(columns[member].expr.clone()),
            ),
            origin: WhereTermOrigin::Implied,
            // The inferred term can select an access path. The original
            // equalities still verify the result during execution.
            consumed: true,
        });
    }

    where_clause.extend(inferred);
    Ok(())
}

fn both_columns_are_rowid_aliases(left: &ast::Expr, right: &ast::Expr) -> bool {
    matches!(
        left,
        ast::Expr::Column {
            is_rowid_alias: true,
            ..
        }
    ) && matches!(
        right,
        ast::Expr::Column {
            is_rowid_alias: true,
            ..
        }
    )
}

struct EqualColumn {
    table: TableInternalId,
    column: usize,
    expr: ast::Expr,
}

fn plain_column(expr: &ast::Expr) -> Option<(TableInternalId, usize)> {
    let ast::Expr::Column { table, column, .. } = expr else {
        return None;
    };
    Some((*table, *column))
}

fn table_is_anti_joined(table_references: &TableReferences, table: TableInternalId) -> bool {
    table_references
        .find_joined_table_by_internal_id(table)
        .and_then(|table| table.join_info.as_ref())
        .is_some_and(JoinInfo::is_anti)
}

fn find_or_add_equal_column(
    columns: &mut Vec<EqualColumn>,
    parents: &mut Vec<usize>,
    table: TableInternalId,
    column: usize,
    expr: ast::Expr,
) -> usize {
    if let Some(index) = columns
        .iter()
        .position(|item| item.table == table && item.column == column)
    {
        return index;
    }
    let index = columns.len();
    columns.push(EqualColumn {
        table,
        column,
        expr,
    });
    parents.push(index);
    index
}

fn ordered_pair(left: usize, right: usize) -> (usize, usize) {
    (left.min(right), left.max(right))
}

fn union_equal_columns(parents: &mut [usize], left: usize, right: usize) {
    let left_root = equal_column_root(parents, left);
    let right_root = equal_column_root(parents, right);
    if left_root != right_root {
        let representative = left_root.min(right_root);
        parents[left_root] = representative;
        parents[right_root] = representative;
    }
}

fn equal_column_root(parents: &mut [usize], column: usize) -> usize {
    let parent = parents[column];
    if parent == column {
        return column;
    }
    let root = equal_column_root(parents, parent);
    parents[column] = root;
    root
}

/// Precompute all potentially usable [Constraints] from a WHERE clause.
/// The resulting list of [TableConstraints] is then used to evaluate the best access methods for various join orders.
///
/// This method do not perform much filtering of constraints and delegate this tasks to the consumers of the method
/// Consumers must inspect [TableConstraints] and its candidates and pick best constraints for optimized access
pub fn constraints_from_where_clause(
    where_clause: &[WhereTerm],
    table_references: &TableReferences,
    available_indexes: &AvailableIndexes,
    subqueries: &[NonFromClauseSubquery],
    schema: &Schema,
    params: &CostModelParams,
) -> Result<Vec<TableConstraints>> {
    let mut constraints = Vec::new();

    // For each table, collect all the Constraints and all potential index candidates that may use them.
    for table_reference in table_references.joined_tables() {
        let rowid_alias_column = table_reference
            .columns()
            .iter()
            .position(|c| c.is_rowid_alias());

        let mut cs = TableConstraints {
            table_id: table_reference.internal_id,
            constraints: Vec::new(),
            temporary_index_terms: SmallVec::new(),
            on_elsewhere: Vec::new(),
            candidates: available_indexes
                .indexes_for_table(table_reference.internal_id)
                .map_or(Vec::new(), |indexes| {
                    indexes
                        .iter()
                        // Skip IndexMethod-based indexes (FTS, vector, etc.) - they use
                        // pattern matching rather than btree index scans
                        .filter(|index| index.index_method.is_none())
                        // A partial index can omit rows that a later RIGHT JOIN
                        // or FULL JOIN must keep.
                        .filter(|index| {
                            index.where_clause.is_none()
                                || !table_references
                                    .is_left_of_right_or_full_join(table_reference.internal_id)
                        })
                        .map(|index| ConstraintUseCandidate {
                            index: Some(index.clone()),
                            refs: Vec::new(),
                        })
                        .collect()
                }),
        };
        // Add a candidate for the rowid index, which is always available when the table has a rowid alias.
        cs.candidates.push(ConstraintUseCandidate {
            index: None,
            refs: Vec::new(),
        });

        let index_for_column = |column_pos| {
            selectivity_index_for_column(schema, table_reference, available_indexes, column_pos)
        };

        for (i, term) in where_clause.iter().enumerate() {
            let join_origin = term.origin.join_origin();
            // Constraints originating from an outer JOIN must always be evaluated in that join's RHS table's loop,
            // regardless of which tables the constraint references: on another table they go to
            // `on_elsewhere`, below, which only the join's estimate reads.

            // A term must not constrain the loop of a table that an outer join
            // can null-extend, except in the three cases below. Consuming the
            // term into the access path filters that table's rows, which
            // changes which rows of the other side count as unmatched. The
            // join then emits NULL rows that never see the term.
            //
            // Exception 1: terms from this table's own ON clause define what
            // counts as a match, so they are always fine.
            //
            // Exception 2: on the right side of a plain LEFT JOIN, the engine
            // re-checks consumed WHERE terms when it emits the NULL row. Any
            // operator except `IS` is never true on a NULL row, so the
            // re-check removes that row. This does not apply to `IS`, to an ON
            // term of a later join, or to a table at or left of a RIGHT JOIN or
            // FULL JOIN, whose unmatched-row pass can bypass the access path.
            //
            // Exception 3: a table-function argument defines its source.
            // It is not a post-join filter on that source.
            let can_use_before_null_extension = |is_op: bool| {
                let table = table_reference.internal_id;
                term.origin.table_function_table() == Some(table)
                    || join_origin.is_some_and(|origin| origin.right_table() == table)
                    || (!table_references.is_at_or_left_of_right_or_full_join(table)
                        && ((join_origin.is_none() && !is_op)
                            || !table_references.outer_join_may_null_extend(table)))
            };

            // Try to extract as binary expression first
            if let Some((lhs, operator, rhs)) = as_binary_components(&term.expr)? {
                // `x IS TRUE` checks whether x is true; it does not compare x
                // with 1. For example, `2 IS TRUE` is true, so an index lookup
                // for 1 would miss that row. The same rule applies to FALSE,
                // and it holds through parentheses and COLLATE: `x IS (TRUE)`
                // is still a truth test (see [truth_test_rhs]).
                if matches!(operator.as_ast_operator(), Some(ast::Operator::Is))
                    && truth_test_rhs(rhs).is_some()
                {
                    continue;
                }
                // Resolve the comparison affinity once per term per SQLite's
                // `comparisonAffinity` (see `Constraint::comparison_affinity`)
                // and propagate it to every constraint derived from this term.
                let cmp_aff = operator
                    .as_ast_operator()
                    .filter(|op| op.is_comparison())
                    .map(|_| comparison_affinity(lhs, rhs, Some(table_references), None));
                let is_op = matches!(operator.as_ast_operator(), Some(ast::Operator::Is));
                let outer_join_compatible = can_use_before_null_extension(is_op);
                // See [Constraint::null_matching]. The constraining value sits
                // on the opposite side of the constrained column.
                let null_matching = |constraining_expr: &ast::Expr| {
                    is_op && !is_non_null_literal(constraining_expr)
                };
                // Amphora: a GLOB with a constant pattern bounds a text column: an index on it seeks
                // the range, the GLOB still filters (decision 3).
                if let Some(bounds) = glob_bound_constraints(
                    i,
                    &term.expr,
                    table_reference,
                    outer_join_compatible,
                    params,
                ) {
                    cs.constraints.extend(bounds);
                }
                // If either the LHS or RHS of the constraint is a column from the table, add the constraint.
                match lhs {
                    ast::Expr::Column { table, column, .. } => {
                        if *table == table_reference.internal_id {
                            let table_column = &table_reference.table.columns()[*column];
                            cs.constraints.push(Constraint {
                                where_clause_pos: (i, BinaryExprSide::Rhs),
                                operator,
                                table_col_pos: Some(*column),
                                expr: None,
                                constraining_expr: None,
                                lhs_mask: table_mask_from_expr(rhs, table_references, subqueries)?,
                                selectivity: estimate_constraint_selectivity(
                                    schema,
                                    table_reference,
                                    Some(table_column),
                                    operator,
                                    null_matching(rhs),
                                    Some(rhs),
                                    index_for_column(*column),
                                    params,
                                    false,
                                ),
                                usable: true,
                                outer_join_compatible,
                                is_rowid: false,
                                comparison_affinity: cmp_aff,
                                null_matching: null_matching(rhs),
                                implied: false,
                            });
                        }
                    }
                    ast::Expr::RowId { table, .. } => {
                        if *table == table_reference.internal_id {
                            let (col, col_pos) = if let Some(alias) = rowid_alias_column {
                                (Some(&table_reference.table.columns()[alias]), Some(alias))
                            } else {
                                (None, None)
                            };
                            cs.constraints.push(Constraint {
                                where_clause_pos: (i, BinaryExprSide::Rhs),
                                operator,
                                table_col_pos: col_pos,
                                expr: None,
                                constraining_expr: None,
                                lhs_mask: table_mask_from_expr(rhs, table_references, subqueries)?,
                                selectivity: estimate_constraint_selectivity(
                                    schema,
                                    table_reference,
                                    col,
                                    operator,
                                    null_matching(rhs),
                                    Some(rhs),
                                    None,
                                    params,
                                    true,
                                ),
                                usable: true,
                                outer_join_compatible,
                                is_rowid: true,
                                comparison_affinity: cmp_aff,
                                null_matching: null_matching(rhs),
                                implied: false,
                            });
                        }
                    }
                    _ if expression_matches_table(
                        lhs,
                        table_reference,
                        table_references,
                        subqueries,
                    ) =>
                    {
                        let selectivity = estimate_constraint_selectivity(
                            schema,
                            table_reference,
                            None,
                            operator,
                            null_matching(rhs),
                            Some(rhs),
                            None,
                            params,
                            false,
                        );
                        tracing::debug!(
                            table = table_reference.table.get_name(),
                            where_clause_pos = i,
                            operator = ?operator,
                            lhs_mask = ?table_mask_from_expr(rhs, table_references, subqueries)?,
                            selectivity,
                            "expr constraint (lhs matches table)"
                        );
                        cs.constraints.push(Constraint {
                            where_clause_pos: (i, BinaryExprSide::Rhs),
                            operator,
                            table_col_pos: None,
                            expr: Some(lhs.clone()),
                            constraining_expr: None,
                            lhs_mask: table_mask_from_expr(rhs, table_references, subqueries)?,
                            selectivity,
                            usable: true,
                            outer_join_compatible,
                            is_rowid: false,
                            comparison_affinity: cmp_aff,
                            null_matching: null_matching(rhs),
                            implied: false,
                        });
                    }
                    _ => {}
                };
                match rhs {
                    ast::Expr::Column { table, column, .. } => {
                        if *table == table_reference.internal_id {
                            let table_column = &table_reference.table.columns()[*column];
                            cs.constraints.push(Constraint {
                                where_clause_pos: (i, BinaryExprSide::Lhs),
                                operator: opposite_cmp_op(operator),
                                table_col_pos: Some(*column),
                                expr: None,
                                constraining_expr: None,
                                lhs_mask: table_mask_from_expr(lhs, table_references, subqueries)?,
                                selectivity: estimate_constraint_selectivity(
                                    schema,
                                    table_reference,
                                    Some(table_column),
                                    operator,
                                    null_matching(lhs),
                                    Some(lhs),
                                    index_for_column(*column),
                                    params,
                                    false,
                                ),
                                usable: true,
                                outer_join_compatible,
                                is_rowid: false,
                                comparison_affinity: cmp_aff,
                                null_matching: null_matching(lhs),
                                implied: false,
                            });
                        }
                    }
                    ast::Expr::RowId { table, .. } => {
                        if *table == table_reference.internal_id {
                            let (col, col_pos) = if let Some(alias) = rowid_alias_column {
                                (Some(&table_reference.table.columns()[alias]), Some(alias))
                            } else {
                                (None, None)
                            };
                            cs.constraints.push(Constraint {
                                where_clause_pos: (i, BinaryExprSide::Lhs),
                                operator: opposite_cmp_op(operator),
                                table_col_pos: col_pos,
                                expr: None,
                                constraining_expr: None,
                                lhs_mask: table_mask_from_expr(lhs, table_references, subqueries)?,
                                selectivity: estimate_constraint_selectivity(
                                    schema,
                                    table_reference,
                                    col,
                                    operator,
                                    null_matching(lhs),
                                    Some(lhs),
                                    None,
                                    params,
                                    true,
                                ),
                                usable: true,
                                outer_join_compatible,
                                is_rowid: true,
                                comparison_affinity: cmp_aff,
                                null_matching: null_matching(lhs),
                                implied: false,
                            });
                        }
                    }
                    _ if expression_matches_table(
                        rhs,
                        table_reference,
                        table_references,
                        subqueries,
                    ) =>
                    {
                        let selectivity = estimate_constraint_selectivity(
                            schema,
                            table_reference,
                            None,
                            operator,
                            null_matching(lhs),
                            Some(lhs),
                            None,
                            params,
                            false,
                        );
                        tracing::debug!(
                            table = table_reference.table.get_name(),
                            where_clause_pos = i,
                            operator = ?operator,
                            lhs_mask = ?table_mask_from_expr(lhs, table_references, subqueries)?,
                            selectivity,
                            "expr constraint (rhs matches table)"
                        );
                        cs.constraints.push(Constraint {
                            where_clause_pos: (i, BinaryExprSide::Lhs),
                            operator: opposite_cmp_op(operator),
                            table_col_pos: None,
                            expr: Some(rhs.clone()),
                            constraining_expr: None,
                            lhs_mask: table_mask_from_expr(lhs, table_references, subqueries)?,
                            selectivity,
                            usable: true,
                            outer_join_compatible,
                            is_rowid: false,
                            comparison_affinity: cmp_aff,
                            null_matching: null_matching(lhs),
                            implied: false,
                        });
                    }
                    _ => {}
                };
            }

            // Amphora: a row-value range bounds its first column (`docs/design/planner.md`,
            // decision 14).
            if let Some(constraint) = super::row_value::constraint(
                i,
                term,
                table_reference,
                table_references,
                subqueries,
                can_use_before_null_extension(false),
                params,
            )? {
                cs.constraints.push(constraint);
            }

            // IN expressions are handled separately from binary expressions above because:
            // - as_binary_components returns (&Expr, ConstraintOperator, &Expr) - a single RHS
            // - InList has Vec<Expr> as RHS, SubqueryResult has a different structure entirely
            // - They don't fit the binary expression abstraction without a more complex return type

            // Handle IN list: col IN (val1, val2, ...)
            if let ast::Expr::InList { lhs, not, rhs } = &term.expr {
                let estimated_values = rhs.len() as f64;
                let mut rhs_mask = TableMask::default();
                for rhs_expr in rhs.iter() {
                    rhs_mask.union_with(&table_mask_from_expr(
                        rhs_expr,
                        table_references,
                        subqueries,
                    )?)?;
                }
                let table_stats = schema
                    .analyze_stats
                    .table_stats(table_reference.table.get_name());
                let row_count = table_stats
                    .and_then(|s| s.row_count)
                    .unwrap_or(params.rows_per_table_fallback as u64)
                    as f64;
                let selectivity = estimate_in_selectivity(estimated_values, row_count, *not);
                // SQLite's `comparisonAffinity` for IN-list (`x IN (lit, ...)`)
                // is the LHS column's affinity; the RHS literals are not folded.
                let cmp_aff = Some(get_expr_affinity(lhs, Some(table_references), None));

                match lhs.as_ref() {
                    ast::Expr::Column { table, column, .. }
                        if *table == table_reference.internal_id =>
                    {
                        let is_rowid = rowid_alias_column == Some(*column);
                        cs.constraints.push(Constraint {
                            where_clause_pos: (i, BinaryExprSide::Rhs),
                            operator: ConstraintOperator::In {
                                not: *not,
                                estimated_values,
                            },
                            table_col_pos: Some(*column),
                            expr: None,
                            constraining_expr: None,
                            lhs_mask: rhs_mask,
                            selectivity,
                            usable: false, // IN uses a separate seek path, not the range-seek model
                            outer_join_compatible: can_use_before_null_extension(false),
                            is_rowid,
                            comparison_affinity: cmp_aff,
                            null_matching: false,
                            implied: false,
                        });
                    }
                    ast::Expr::RowId { table, .. } if *table == table_reference.internal_id => {
                        cs.constraints.push(Constraint {
                            where_clause_pos: (i, BinaryExprSide::Rhs),
                            operator: ConstraintOperator::In {
                                not: *not,
                                estimated_values,
                            },
                            table_col_pos: rowid_alias_column,
                            expr: None,
                            constraining_expr: None,
                            lhs_mask: rhs_mask,
                            selectivity,
                            usable: false,
                            outer_join_compatible: can_use_before_null_extension(false),
                            is_rowid: true,
                            comparison_affinity: cmp_aff,
                            null_matching: false,
                            implied: false,
                        });
                    }
                    _ => {}
                }
            }

            // Handle IN subquery: col IN (SELECT ...)
            if let ast::Expr::SubqueryResult {
                subquery_id,
                lhs: Some(lhs_expr),
                not_in,
                query_type: ast::SubqueryType::In { affinity_str, .. },
            } = &term.expr
            {
                // Find the subquery to check if it's correlated
                let subquery = subqueries
                    .iter()
                    .find(|s| s.internal_id == *subquery_id)
                    .expect("subquery not found");
                // Only use as constraint if NOT correlated
                if !subquery.correlated {
                    let table_stats = schema
                        .analyze_stats
                        .table_stats(table_reference.table.get_name());
                    let row_count = table_stats
                        .and_then(|s| s.row_count)
                        .unwrap_or(params.rows_per_table_fallback as u64)
                        as f64;
                    let inner_plan = match &subquery.state {
                        SubqueryState::Unevaluated {
                            plan: Some(inner_plan),
                        } => match inner_plan.as_ref() {
                            Plan::Select(plan) => Some(&**plan),
                            _ => None,
                        },
                        _ => None,
                    };
                    let lhs_column = match lhs_expr.as_ref() {
                        ast::Expr::Column { table, column, .. }
                            if *table == table_reference.internal_id =>
                        {
                            Some(*column)
                        }
                        _ => None,
                    };
                    let (estimated_values, lhs_distinct, lhs_non_null) = in_subquery_values(
                        schema,
                        table_reference,
                        lhs_column,
                        inner_plan,
                        row_count,
                        params,
                    );
                    let selectivity = if *not_in {
                        estimate_in_selectivity(estimated_values, row_count, true)
                    } else {
                        (estimated_values / lhs_distinct).min(1.0) * lhs_non_null
                    };
                    // SQLite's `comparisonAffinity` for IN-subquery combines the
                    // LHS column affinity with each result column via
                    // `sqlite3CompareAffinity` — that result is already cached on
                    // `SubqueryType::In::affinity_str`. For a single-LHS-column
                    // IN it is the first character; row-value IN has no single
                    // resolved affinity and is left as `None`.
                    let is_row_value = matches!(
                        unwrap_parens(lhs_expr.as_ref()).ok(),
                        Some(ast::Expr::Parenthesized(exprs)) if exprs.len() != 1
                    );
                    let cmp_aff = (!is_row_value)
                        .then(|| affinity_str.chars().next().map(Affinity::from_char))
                        .flatten();

                    match lhs_expr.as_ref() {
                        ast::Expr::Column { table, column, .. }
                            if *table == table_reference.internal_id =>
                        {
                            let is_rowid = rowid_alias_column == Some(*column);
                            cs.constraints.push(Constraint {
                                where_clause_pos: (i, BinaryExprSide::Rhs),
                                operator: ConstraintOperator::In {
                                    not: *not_in,
                                    estimated_values,
                                },
                                table_col_pos: Some(*column),
                                expr: None,
                                constraining_expr: None,
                                lhs_mask: TableMask::default(), // non-correlated = no dependencies
                                selectivity,
                                usable: false, // IN uses a separate seek path (consider_in_list_seek)
                                outer_join_compatible: can_use_before_null_extension(false),
                                is_rowid,
                                comparison_affinity: cmp_aff,
                                null_matching: false,
                                implied: false,
                            });
                        }
                        ast::Expr::RowId { table, .. } if *table == table_reference.internal_id => {
                            cs.constraints.push(Constraint {
                                where_clause_pos: (i, BinaryExprSide::Rhs),
                                operator: ConstraintOperator::In {
                                    not: *not_in,
                                    estimated_values,
                                },
                                table_col_pos: rowid_alias_column,
                                expr: None,
                                constraining_expr: None,
                                lhs_mask: TableMask::default(),
                                selectivity,
                                usable: false,
                                outer_join_compatible: can_use_before_null_extension(false),
                                is_rowid: true,
                                comparison_affinity: cmp_aff,
                                null_matching: false,
                                implied: false,
                            });
                        }
                        _ => {}
                    }
                }
            }
        }
        let (own, elsewhere): (Vec<Constraint>, Vec<Constraint>) =
            std::mem::take(&mut cs.constraints)
                .into_iter()
                .partition(|c| {
                    where_clause
                        .get(c.where_clause_pos.0)
                        .and_then(|term| term.origin.join_origin())
                        .and_then(JoinOrigin::outer_table)
                        .is_none_or(|outer| outer == table_reference.internal_id)
                });
        cs.constraints = own;
        cs.on_elsewhere = elsewhere;
        apply_column_stats(
            &mut cs.on_elsewhere,
            table_reference,
            where_clause,
            schema,
            params,
        );
        // sort equalities first so that index keys will be properly constructed.
        // see e.g.: https://www.solarwinds.com/blog/the-left-prefix-index-rule
        // A stable partition, not a comparison: comparing two equalities as
        // "less" in both directions is not a valid ordering, and now that `IS`
        // counts as an equality there are more pairs that would hit it.
        cs.constraints
            .sort_by_key(|c| !is_equality_operator(c.operator));

        // For each constraint we found, add a reference to it for each index that may be able to use it.
        for (i, constraint) in cs.constraints.iter_mut().enumerate() {
            // Skip constraints that don't participate in range-seek matching (IN, collation mismatches)
            if !constraint.usable || !constraint.outer_join_compatible {
                continue;
            }
            let term_expr = &where_clause[constraint.where_clause_pos.0].expr;
            if expr_uses_custom_collation(term_expr)
                || constraint
                    .constraining_expr
                    .as_ref()
                    .is_some_and(|(_, expr, _)| expr_uses_custom_collation(expr))
            {
                constraint.usable = false;
                continue;
            }

            let constrained_column = constraint
                .table_col_pos
                .and_then(|pos| table_reference.table.columns().get(pos));
            let column_collation = constrained_column.map(|c| c.collation());
            // Index seek keys compare with the index's collation, so the seek is
            // only valid when the comparison itself uses that collation. The
            // comparison collation follows the left operand, so a plain BINARY
            // column on the left disqualifies an index on a NOCASE column even
            // though neither side declares a collation explicitly.
            // Amphora: a row-value range compares its first elements (decision 14).
            let row_collation =
                super::row_value::first_collation(constraint, where_clause, table_references)?;
            let comparison_collation = if row_collation.is_some() {
                row_collation
            } else if constraint.constraining_expr.is_some() {
                get_collseq_from_expr(
                    constraint.get_constraining_expr_ref(where_clause),
                    table_references,
                )?
            } else {
                let term_expr = &where_clause[constraint.where_clause_pos.0].expr;
                match as_binary_components(term_expr)? {
                    Some((lhs, op, rhs))
                        if op.as_ast_operator().is_some_and(|op| op.is_comparison()) =>
                    {
                        Some(resolve_comparison_collseq(lhs, rhs, table_references)?)
                    }
                    _ => get_collseq_from_expr(
                        constraint.get_constraining_expr_ref(where_clause),
                        table_references,
                    )?,
                }
            };
            match (comparison_collation, column_collation) {
                (Some(collation), Some(column_collation)) if collation != column_collation => {
                    constraint.usable = false;
                    continue;
                }
                _ => {}
            }

            let targets_rowid = constraint.is_rowid
                || rowid_alias_column.is_some_and(|p| constraint.table_col_pos == Some(p));
            if targets_rowid {
                let rowid_candidate = cs
                    .candidates
                    .iter_mut()
                    .find_map(|candidate| {
                        if candidate.index.is_none() {
                            Some(candidate)
                        } else {
                            None
                        }
                    })
                    .unwrap();
                rowid_candidate.refs.push(ConstraintRef {
                    constraint_vec_pos: i,
                    index_col_pos: 0,
                    sort_order: SortOrder::Asc,
                    nulls_order: ast::NullsOrder::First,
                });
            }
            for index in available_indexes
                .indexes_for_table(table_reference.internal_id)
                .into_iter()
                .flat_map(|indexes| indexes.iter())
                .filter(|idx| idx.index_method.is_none())
            {
                let declared_position = match constraint.table_col_pos {
                    Some(pos) => index.column_table_pos_to_index_pos(pos),
                    None => constraint.expr.as_ref().and_then(|e| {
                        let normalized =
                            normalize_expr_for_index_matching(e, table_reference, table_references);
                        index.expression_to_index_pos(&normalized)
                    }),
                };
                // Rowid is physically the final ASC/BINARY field, but is not a
                // declared column (and must not change uniqueness or encoding).
                // Binding, rather than the spelling "rowid", identifies aliases
                // and leaves real columns that shadow rowid on the normal path.
                let suffix_position = (targets_rowid
                    && index.has_rowid
                    && !index.ephemeral
                    && !index.is_backing_btree_index()
                    && table_reference
                        .table
                        .btree()
                        .is_some_and(|table| table.has_rowid)
                    && constraint.satisfies_index_affinity(Affinity::Integer))
                .then(|| index.columns.len());
                if let Some(position_in_index) = declared_position.or(suffix_position) {
                    let declared_column = index.columns.get(position_in_index);
                    if let (Some(table_col_pos), Some(index_column)) =
                        (constraint.table_col_pos, declared_column)
                    {
                        let constrained_column = table_reference
                            .table
                            .columns()
                            .get(table_col_pos)
                            .ok_or_else(|| {
                                crate::LimboError::InternalError(
                                    "index constraint column missing".into(),
                                )
                            })?;
                        let table_collation = constrained_column.collation();
                        let index_collation = index_column.collation.unwrap_or_default();
                        if table_collation != index_collation {
                            continue;
                        }
                        // Custom type columns encode values as blobs. Blob ordering (memcmp)
                        // doesn't necessarily match the custom type's semantic ordering, so
                        // range constraints (>, <, >=, <=) can't use the index. Equality (=)
                        // still works because encoded(A) == encoded(B) iff A == B.
                        if schema
                            .get_type_def(
                                &constrained_column.ty_str,
                                table_reference.table.is_strict(),
                            )
                            .is_some()
                            && constraint.operator != ast::Operator::Equals.into()
                        {
                            continue;
                        }
                        let idx_col_aff = constrained_column.affinity();
                        if !constraint.satisfies_index_affinity(idx_col_aff) {
                            continue;
                        }
                    }
                    if let Some(index_candidate) = cs.candidates.iter_mut().find_map(|candidate| {
                        if candidate.index.as_ref().is_some_and(|i| {
                            Arc::ptr_eq(index, i)
                                && (index.where_clause.is_none()
                                    || can_use_partial_index(index, table_reference, where_clause))
                        }) {
                            Some(candidate)
                        } else {
                            None
                        }
                    }) {
                        index_candidate.refs.push(ConstraintRef {
                            constraint_vec_pos: i,
                            index_col_pos: position_in_index,
                            sort_order: declared_column
                                .map_or(SortOrder::Asc, |column| column.order),
                            nulls_order: declared_column.map_or(ast::NullsOrder::First, |column| {
                                column.effective_nulls_order()
                            }),
                        });
                    }
                }
            }
        }

        apply_column_stats(
            &mut cs.constraints,
            table_reference,
            where_clause,
            schema,
            params,
        );
        for candidate in cs.candidates.iter_mut() {
            // Sort by index_col_pos, ascending -- index columns must be consumed in contiguous order.
            candidate.refs.sort_by_key(|cref| cref.index_col_pos);
        }
        cs.candidates.retain(|c| {
            if let Some(idx) = &c.index {
                if idx.where_clause.is_some()
                    && c.refs.is_empty()
                    && !can_use_partial_index(idx, table_reference, where_clause)
                {
                    // A partial index with no column constraints can still drive a
                    // scan, but only if every conjunct of its WHERE clause is implied
                    // by the query's WHERE. Otherwise it would skip rows the query
                    // needs.
                    return false;
                }
            }
            true
        });
        cs.temporary_index_terms = automatic_index_terms(table_reference, &cs, schema)
            .into_iter()
            .filter(|term| {
                let constraint = &cs.constraints[term.constraint_vec_pos];
                let where_term = &where_clause[constraint.where_clause_pos.0];
                !expr_uses_custom_collation(&where_term.expr)
            })
            .collect();
        constraints.push(cs);
    }

    Ok(constraints)
}

/// A reference to a [Constraint]s in a [TableConstraints] for single column.
///
/// This is specialized version of [ConstraintRef] which specifically holds range-like constraints:
/// - x = 10 (eq is set)
/// - x >= 10, x > 10 (lower_bound is set)
/// - x <= 10, x < 10 (upper_bound is set)
/// - x > 10 AND x < 20 (both lower_bound and upper_bound are set)
///
/// eq, lower_bound and upper_bound holds None or position of the constraint in the [Constraint] array

#[derive(Debug, Clone)]
pub struct EqConstraintRef {
    /// Position of the constraint in the [Constraint] array.
    pub constraint_pos: usize,
    /// Whether this equality constrains the column to a single value for the
    /// entire query (true for `col = 5`, false for `t2.x = t1.b` where the
    /// value changes per outer row in a nested-loop join).
    pub is_const: bool,
    /// Whether this equality comes from `IS` instead of `=`. An `IS` equality
    /// matches NULL keys, and an index (even a UNIQUE one) can store many NULL
    /// keys, so an `IS` equality does not pin the column to at most one row.
    pub null_matching: bool,
}

#[derive(Debug, Clone)]
pub struct RangeConstraintRef {
    /// position of the column in the table definition
    pub table_col_pos: Option<usize>,
    /// position of the column in the index definition
    pub index_col_pos: usize,
    /// sort order for the column in the index definition
    pub sort_order: SortOrder,
    /// where the index column stores NULLs in its forward layout
    pub nulls_order: ast::NullsOrder,
    /// equality constraint
    pub eq: Option<EqConstraintRef>,
    /// lower bound constraint (either > or >=)
    pub lower_bound: Option<usize>,
    /// upper bound constraint (either < or <=)
    pub upper_bound: Option<usize>,
}

#[derive(Debug, Clone)]
/// Represent seek range which can be used in query planning to emit range scan over table or index
pub struct SeekRangeConstraint {
    pub sort_order: SortOrder,
    pub nulls_order: ast::NullsOrder,
    pub eq: Option<(ast::Operator, ast::Expr, Affinity)>,
    pub lower_bound: Option<(ast::Operator, ast::Expr, Affinity)>,
    pub upper_bound: Option<(ast::Operator, ast::Expr, Affinity)>,
}

impl SeekRangeConstraint {
    pub fn new_eq(
        sort_order: SortOrder,
        nulls_order: ast::NullsOrder,
        eq: (ast::Operator, ast::Expr, Affinity),
    ) -> Self {
        Self {
            sort_order,
            nulls_order,
            eq: Some(eq),
            lower_bound: None,
            upper_bound: None,
        }
    }
    pub fn new_range(
        sort_order: SortOrder,
        nulls_order: ast::NullsOrder,
        lower_bound: Option<(ast::Operator, ast::Expr, Affinity)>,
        upper_bound: Option<(ast::Operator, ast::Expr, Affinity)>,
    ) -> Self {
        turso_assert!(lower_bound.is_some() || upper_bound.is_some());
        Self {
            sort_order,
            nulls_order,
            eq: None,
            lower_bound,
            upper_bound,
        }
    }
}

impl RangeConstraintRef {
    /// Convert the [RangeConstraintRef] to a [SeekRangeConstraint] usable in a [crate::translate::plan::SeekDef::key].
    pub fn as_seek_range_constraint(
        &self,
        constraints: &[Constraint],
        where_clause: &[WhereTerm],
        referenced_tables: Option<&TableReferences>,
        resolver: Option<&Resolver>,
    ) -> SeekRangeConstraint {
        if let Some(ref eq) = self.eq {
            return SeekRangeConstraint::new_eq(
                self.sort_order,
                self.nulls_order,
                constraints[eq.constraint_pos].get_constraining_expr(
                    where_clause,
                    referenced_tables,
                    resolver,
                ),
            );
        }
        SeekRangeConstraint::new_range(
            self.sort_order,
            self.nulls_order,
            self.lower_bound.map(|x| {
                constraints[x].get_constraining_expr(where_clause, referenced_tables, resolver)
            }),
            self.upper_bound.map(|x| {
                constraints[x].get_constraining_expr(where_clause, referenced_tables, resolver)
            }),
        )
    }
}

/// Find which [Constraint]s are usable for a given join order.
/// Returns a slice of the references to the constraints that are usable.
/// A constraint is considered usable for a given table if all of the other tables referenced by the constraint
/// are on the left side in the join order relative to the table.
///
/// This enforces the normal B-tree prefix rules:
/// - usable index columns must form a contiguous prefix starting at column 0
/// - once a prefix column has no usable constraint, later columns cannot be used
/// - once a prefix column uses a range constraint, later columns cannot be used
///
/// Multiple constraints on the same index column are merged into a single
/// [RangeConstraintRef]. Equality wins over range constraints; otherwise we keep
/// at most one lower bound and one upper bound for that column.
pub fn usable_constraints_for_lhs_mask(
    constraints: &[Constraint],
    refs: &[ConstraintRef],
    lhs_mask: &TableMask,
    table_idx: usize,
) -> SmallVec<[RangeConstraintRef; 2]> {
    turso_debug_assert!(refs.is_sorted_by_key(|x| x.index_col_pos));

    let mut usable: SmallVec<[RangeConstraintRef; 2]> = SmallVec::new();
    let mut current_required_column_pos = 0;
    for cref in refs.iter() {
        let constraint = &constraints[cref.constraint_vec_pos];
        let other_side_refers_to_self = constraint.lhs_mask.get(table_idx);
        if other_side_refers_to_self {
            // Self-referential constraints cannot seed a lookup, but if they are
            // on a later index column they also terminate the usable prefix.
            if cref.index_col_pos > current_required_column_pos {
                break;
            }
            continue;
        }
        if !lhs_mask.contains_all_set_bits_of(&constraint.lhs_mask) {
            // Join-dependent constraints are only usable when every referenced
            // outer table is already on the left side of the join order. As
            // above, a missing earlier prefix column terminates the prefix.
            if cref.index_col_pos > current_required_column_pos {
                break;
            }
            continue;
        }
        if Some(cref.index_col_pos) == usable.last().map(|x| x.index_col_pos) {
            // Merge multiple usable constraints for the same index column into a
            // single equality-or-range group.
            assert_eq!(cref.sort_order, usable.last().unwrap().sort_order);
            assert_eq!(cref.index_col_pos, usable.last().unwrap().index_col_pos);
            assert_eq!(
                constraints[cref.constraint_vec_pos].table_col_pos,
                usable.last().unwrap().table_col_pos
            );
            if usable.last().unwrap().eq.is_some() {
                // An equality already fixes this column exactly, so extra
                // constraints on the same column do not change the seek shape.
                continue;
            }
            match constraints[cref.constraint_vec_pos]
                .operator
                .as_ast_operator()
            {
                Some(ast::Operator::Greater) | Some(ast::Operator::GreaterEquals) => {
                    usable.last_mut().unwrap().lower_bound = Some(cref.constraint_vec_pos);
                }
                Some(ast::Operator::Less) | Some(ast::Operator::LessEquals) => {
                    usable.last_mut().unwrap().upper_bound = Some(cref.constraint_vec_pos);
                }
                _ => {}
            }
            continue;
        }
        if cref.index_col_pos != current_required_column_pos {
            // We found a gap in the usable prefix, so later index columns are
            // not usable for the lookup.
            break;
        }
        if usable.last().is_some_and(|x| x.eq.is_none()) {
            // The previous prefix column is already a range, so no later column
            // can participate in the seek key.
            break;
        }
        let operator = constraints[cref.constraint_vec_pos].operator;
        let table_col_pos = constraints[cref.constraint_vec_pos].table_col_pos;
        if is_equality_operator(operator)
            && table_col_pos.is_some()
            && usable
                .last()
                .is_some_and(|x| x.table_col_pos == table_col_pos)
        {
            // Duplicate equalities on the same column do not expand the usable
            // prefix or change the seek shape.
            continue;
        }
        let constraint_group = match operator.as_ast_operator() {
            Some(ast::Operator::Equals | ast::Operator::Is) => RangeConstraintRef {
                table_col_pos,
                index_col_pos: cref.index_col_pos,
                sort_order: cref.sort_order,
                nulls_order: cref.nulls_order,
                eq: Some(EqConstraintRef {
                    constraint_pos: cref.constraint_vec_pos,
                    is_const: constraints[cref.constraint_vec_pos].lhs_mask.is_empty(),
                    null_matching: constraints[cref.constraint_vec_pos].null_matching,
                }),
                lower_bound: None,
                upper_bound: None,
            },
            Some(ast::Operator::Greater) | Some(ast::Operator::GreaterEquals) => {
                RangeConstraintRef {
                    table_col_pos,
                    index_col_pos: cref.index_col_pos,
                    sort_order: cref.sort_order,
                    nulls_order: cref.nulls_order,
                    eq: None,
                    lower_bound: Some(cref.constraint_vec_pos),
                    upper_bound: None,
                }
            }
            Some(ast::Operator::Less) | Some(ast::Operator::LessEquals) => RangeConstraintRef {
                table_col_pos,
                index_col_pos: cref.index_col_pos,
                sort_order: cref.sort_order,
                nulls_order: cref.nulls_order,
                eq: None,
                lower_bound: None,
                upper_bound: Some(cref.constraint_vec_pos),
            },
            _ => continue,
        };
        usable.push(constraint_group);
        current_required_column_pos += 1;
    }
    usable
}

pub fn usable_constraints_for_join_order<'a>(
    constraints: &'a [Constraint],
    refs: &'a [ConstraintRef],
    join_order: &[JoinOrderMember],
) -> Result<Vec<RangeConstraintRef>> {
    turso_debug_assert!(refs.is_sorted_by_key(|x| x.index_col_pos));

    let table_idx = join_order.last().unwrap().original_idx;
    let lhs_mask = join_order
        .iter()
        .take(join_order.len() - 1)
        .map(|j| j.original_idx)
        .try_collect()?;
    Ok(usable_constraints_for_lhs_mask(constraints, refs, &lhs_mask, table_idx).into_vec())
}

/// Order key columns for a temporary index.
///
/// Equalities come first because an index cannot use a column after a range.
/// A column with both an equality and a range stays in the equality part.
pub fn ordered_ephemeral_key_columns(constraints: &[&Constraint]) -> SmallVec<[usize; 4]> {
    let mut equality_cols = SmallVec::<[usize; 4]>::new();
    let mut range_only_cols = SmallVec::<[usize; 4]>::new();

    for constraint in constraints {
        let Some(col_pos) = constraint.table_col_pos else {
            continue;
        };
        match constraint.operator.as_ast_operator() {
            Some(ast::Operator::Equals | ast::Operator::Is) => equality_cols.push(col_pos),
            Some(
                ast::Operator::Greater
                | ast::Operator::GreaterEquals
                | ast::Operator::Less
                | ast::Operator::LessEquals,
            ) => range_only_cols.push(col_pos),
            _ => {}
        }
    }

    equality_cols.sort_unstable();
    equality_cols.dedup();
    range_only_cols.sort_unstable();
    range_only_cols.dedup();
    range_only_cols.retain(|col_pos| !equality_cols.contains(col_pos));

    let mut ordered = equality_cols;
    ordered.extend(range_only_cols);
    ordered
}

fn query_term_implies_predicate(query: &ast::Expr, predicate: &ast::Expr) -> bool {
    if exprs_are_equivalent(query, predicate) {
        return true;
    }
    match unwrap_parens(predicate).unwrap_or(predicate) {
        ast::Expr::Binary(left, ast::Operator::Or, right) => {
            query_term_implies_predicate(query, left) || query_term_implies_predicate(query, right)
        }
        _ => false,
    }
}

/// Returns `None` if the query WHERE does not prove every conjunct in the
/// index WHERE.
///
/// Otherwise, it returns the positions of query terms that exactly match an
/// index conjunct and can be consumed. A term that proves one side of an OR
/// makes the index usable but is not returned because it must remain a filter.
///
/// For example, using this partial index:
///
/// CREATE INDEX idx on t(a) WHERE length(a) < 5 AND substr(a, 1, 1) == 'B';
///
/// this will return 1 and 2:
///
/// SELECT a FROM t WHERE substr(a, 2, 2) == 'C' AND length(a) < 5 AND substr(a, 1, 1) == 'B';
///
/// And this will return `None`:
///
/// CREATE INDEX idx on t(a) WHERE length(a) < 1234 AND substr(a, 1, 1) == 'B';
pub(super) fn partial_index_predicate_terms(
    index: &Index,
    table_reference: &JoinedTable,
    query_where_clause: &[WhereTerm],
) -> Option<SmallVec<[usize; 4]>> {
    let index_where = index
        .where_clause
        .as_ref()
        .expect("partial_index_predicate_terms requires a partial index");
    let can_use_query_term = |term: &WhereTerm| -> bool {
        match &table_reference.join_info {
            Some(join_info) if join_info.is_full_outer() => false,
            Some(join_info) if join_info.is_outer() => {
                term.origin.join_origin() == Some(JoinOrigin::Outer(table_reference.internal_id))
            }
            // Another table's outer join keeps the rows of this one its ON refuses, so its ON
            // proves nothing of them (whereUsablePartialIndex's EP_OuterON test, where.c).
            _ => !term.origin.is_outer_join(),
        }
    };
    // Bind the index WHERE expression's column references to this query's
    // table reference so it can be compared symmetrically against bound query
    // WHERE terms. Each conjunct of the index WHERE must be implied by some
    // query WHERE term for the partial index to be safe to use.
    let mut bound = (**index_where).clone();
    bind_partial_index_columns(&mut bound, table_reference);
    rewrite_between_exprs(&mut bound).ok()?;
    let mut index_conjuncts: Vec<ast::Expr> = Vec::new();
    break_predicate_at_and_boundaries(&bound, &mut index_conjuncts);
    // A WHERE term had its BETWEENs rewritten when it was parsed (`parse_where`), as `bound` has;
    // an ON term keeps them. Each term is compared in the rewritten form, or an automatic index's
    // filter, copied from an ON term, would not match the term it was copied from.
    let query_exprs: Vec<Option<ast::Expr>> = query_where_clause
        .iter()
        .map(|term| between_rewritten(&term.expr))
        .collect();
    let mut matched_terms = SmallVec::<[usize; 4]>::new();
    for index_conjunct in index_conjuncts.iter() {
        let (term_idx, term_expr) = query_where_clause
            .iter()
            .zip(&query_exprs)
            .enumerate()
            .map(|(term_idx, (term, rewritten))| {
                (term_idx, term, rewritten.as_ref().unwrap_or(&term.expr))
            })
            .find(|(_, term, term_expr)| {
                can_use_query_term(term) && query_term_implies_predicate(term_expr, index_conjunct)
            })
            .map(|(term_idx, _, term_expr)| (term_idx, term_expr))?;
        // A query term that proves one branch of an OR makes the partial index
        // usable, but does not make that term true for every row in the index.
        // Keep it as a residual filter unless the whole conjunct matched.
        if exprs_are_equivalent(index_conjunct, term_expr) && !matched_terms.contains(&term_idx) {
            matched_terms.push(term_idx);
        }
    }
    Some(matched_terms)
    // TODO: recognize implication beyond syntactic equivalence (e.g. `x = 5` implies
    // `x IS NOT NULL`, `x > 10` implies `x > 5`).
}

/// `expr` with its BETWEENs rewritten to comparisons, as `parse_where` leaves a WHERE term, or
/// `None` when it has none or can't be rewritten (the term is then compared as it is).
fn between_rewritten(expr: &ast::Expr) -> Option<ast::Expr> {
    let mut has_between = false;
    walk_expr(expr, &mut |e: &ast::Expr| -> Result<WalkControl> {
        has_between |= matches!(e, ast::Expr::Between { .. });
        Ok(if has_between {
            WalkControl::SkipChildren
        } else {
            WalkControl::Continue
        })
    })
    .ok()?;
    if !has_between {
        return None;
    }
    let mut rewritten = expr.clone();
    rewrite_between_exprs(&mut rewritten).ok()?;
    Some(rewritten)
}

pub(crate) fn partial_index(index: Option<&Arc<Index>>) -> Option<&Index> {
    let index = index?;
    index.where_clause.as_ref()?;
    Some(index.as_ref())
}

pub(super) fn can_use_partial_index(
    index: &Index,
    table_reference: &JoinedTable,
    query_where_clause: &[WhereTerm],
) -> bool {
    assert!(
        index.where_clause.is_some(),
        "can_use_partial_index requires a partial index"
    );
    partial_index_predicate_terms(index, table_reference, query_where_clause).is_some()
}

/// Rewrite identifier nodes in a partial-index WHERE expression to bound
/// `Expr::Column` / `Expr::RowId` against `table_reference`. Partial-index
/// WHERE clauses are validated to only reference columns of the indexed
/// table (`Index::validate_where_expr`), so this minimal binder is enough
/// to make the expression directly comparable to a bound query expression
/// via `exprs_are_equivalent` — without threading a full `Resolver`.
fn bind_partial_index_columns(expr: &mut ast::Expr, table_reference: &JoinedTable) {
    let column_pos = |name: &str| -> Option<usize> {
        table_reference.columns().iter().position(|c| {
            c.name
                .as_ref()
                .is_some_and(|cn| cn.eq_ignore_ascii_case(name))
        })
    };
    let is_rowid_keyword = |name: &str| ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(name));
    let qualifier_matches = |ns: &str| -> bool {
        ns.eq_ignore_ascii_case(&table_reference.identifier)
            || ns.eq_ignore_ascii_case(table_reference.table.get_name())
    };
    let make_column = |col_idx: usize| -> ast::Expr {
        let col = &table_reference.columns()[col_idx];
        ast::Expr::Column {
            database: None,
            table: table_reference.internal_id,
            column: col_idx,
            is_rowid_alias: col.is_rowid_alias(),
        }
    };
    let make_rowid = || -> ast::Expr {
        ast::Expr::RowId {
            database: None,
            table: table_reference.internal_id,
        }
    };

    let _ = walk_expr_mut(expr, &mut |e: &mut ast::Expr| -> Result<WalkControl> {
        match e {
            ast::Expr::Id(name) => {
                if let Some(idx) = column_pos(name.as_str()) {
                    *e = make_column(idx);
                } else if is_rowid_keyword(name.as_str()) {
                    *e = make_rowid();
                }
            }
            ast::Expr::Qualified(ns, col) | ast::Expr::DoublyQualified(_, ns, col)
                if qualifier_matches(ns.as_str()) =>
            {
                if let Some(idx) = column_pos(col.as_str()) {
                    *e = make_column(idx);
                } else if is_rowid_keyword(col.as_str()) {
                    *e = make_rowid();
                }
            }
            _ => {}
        }
        Ok(WalkControl::Continue)
    });
}

/// Estimate the selectivity of a partial index's WHERE clause, i.e. what
/// fraction of the table's rows pass the predicate (and therefore appear in
/// the partial index). The expression is bound to the table's column space
/// first so that leaf comparisons can dispatch through the standard
/// `estimate_selectivity` path — picking up ANALYZE stats when available.
pub fn estimate_partial_index_where_selectivity(
    where_expr: &ast::Expr,
    table_reference: &JoinedTable,
    schema: &Schema,
    available_indexes: &AvailableIndexes,
    params: &CostModelParams,
) -> f64 {
    let mut bound = where_expr.clone();
    bind_partial_index_columns(&mut bound, table_reference);
    estimate_bound_expr_selectivity(&bound, table_reference, schema, available_indexes, params)
}

fn estimate_bound_expr_selectivity(
    expr: &ast::Expr,
    table_reference: &JoinedTable,
    schema: &Schema,
    available_indexes: &AvailableIndexes,
    params: &CostModelParams,
) -> f64 {
    use ast::Expr;
    let expr = crate::translate::expr::unwrap_parens(expr).unwrap_or(expr);

    // Try to resolve the constrained column from a binary leaf so we can use
    // ANALYZE-aware selectivity. Returns (Column, column_pos, is_rowid).
    let resolve_side = |side: &ast::Expr| -> Option<(Option<&Column>, Option<usize>, bool)> {
        match side {
            Expr::Column { table, column, .. } if *table == table_reference.internal_id => Some((
                Some(&table_reference.table.columns()[*column]),
                Some(*column),
                false,
            )),
            Expr::RowId { table, .. } if *table == table_reference.internal_id => {
                let rowid_alias = table_reference
                    .columns()
                    .iter()
                    .position(|c| c.is_rowid_alias());
                Some((
                    rowid_alias.map(|p| &table_reference.table.columns()[p]),
                    rowid_alias,
                    true,
                ))
            }
            _ => None,
        }
    };
    let leaf_selectivity = |lhs: &ast::Expr, rhs: &ast::Expr, op: ConstraintOperator| -> f64 {
        // The value is the side opposite the constrained column.
        let (resolved, value) = match resolve_side(lhs) {
            Some(side) => (Some(side), rhs),
            None => (resolve_side(rhs), lhs),
        };
        let (col, col_pos, is_rowid) = resolved.unwrap_or((None, None, false));
        let index = col_pos.and_then(|pos| {
            selectivity_index_for_column(schema, table_reference, available_indexes, pos)
        });
        // For `IS`, the key can be NULL unless one side is a non-NULL literal
        // (the constrained column is on the other side).
        let null_matching = op.as_ast_operator() == Some(ast::Operator::Is)
            && !(is_non_null_literal(lhs) || is_non_null_literal(rhs));
        estimate_constraint_selectivity(
            schema,
            table_reference,
            col,
            op,
            null_matching,
            Some(value),
            index,
            params,
            is_rowid,
        )
    };

    // AUDIT 5.1: an operand that is one of this table's columns, its NULLs' share.
    let column_null_share = |operand: &ast::Expr| -> Option<f64> {
        let operand = crate::translate::expr::unwrap_parens(operand).unwrap_or(operand);
        let (column, _, _) = resolve_side(operand)?;
        null_share(schema, table_reference.table.get_name(), column)
    };

    match expr {
        Expr::Binary(lhs, ast::Operator::And, rhs) => {
            let l = estimate_bound_expr_selectivity(
                lhs,
                table_reference,
                schema,
                available_indexes,
                params,
            );
            let r = estimate_bound_expr_selectivity(
                rhs,
                table_reference,
                schema,
                available_indexes,
                params,
            );
            l * r
        }
        Expr::Binary(lhs, ast::Operator::Or, rhs) => {
            let l = estimate_bound_expr_selectivity(
                lhs,
                table_reference,
                schema,
                available_indexes,
                params,
            );
            let r = estimate_bound_expr_selectivity(
                rhs,
                table_reference,
                schema,
                available_indexes,
                params,
            );
            (l + r - l * r).min(1.0)
        }
        Expr::Binary(lhs, ast::Operator::Is, rhs)
            if matches!(rhs.as_ref(), Expr::Literal(ast::Literal::Null)) =>
        {
            column_null_share(lhs).unwrap_or(params.sel_is_null)
        }
        Expr::Binary(lhs, ast::Operator::IsNot, rhs)
            if matches!(rhs.as_ref(), Expr::Literal(ast::Literal::Null)) =>
        {
            column_null_share(lhs).map_or(params.sel_is_not_null, |share| 1.0 - share)
        }
        Expr::Binary(lhs, op, rhs) => leaf_selectivity(lhs, rhs, (*op).into()),
        Expr::IsNull(operand) => column_null_share(operand).unwrap_or(params.sel_is_null),
        Expr::NotNull(operand) => {
            column_null_share(operand).map_or(params.sel_is_not_null, |share| 1.0 - share)
        }
        Expr::Between { not, .. } => {
            if *not {
                1.0 - params.sel_closed_range
            } else {
                params.sel_closed_range
            }
        }
        Expr::InList { lhs, not, rhs } => {
            let resolved = resolve_side(lhs);
            let (col, col_pos, is_rowid) = resolved.unwrap_or((None, None, false));
            let index = col_pos.and_then(|pos| {
                selectivity_index_for_column(schema, table_reference, available_indexes, pos)
            });
            estimate_constraint_selectivity(
                schema,
                table_reference,
                col,
                ConstraintOperator::In {
                    not: *not,
                    estimated_values: rhs.len() as f64,
                },
                false,
                None,
                index,
                params,
                is_rowid,
            )
        }
        Expr::Like { not, .. } => {
            if *not {
                params.sel_not_like
            } else {
                params.sel_like
            }
        }
        Expr::Unary(ast::UnaryOperator::Not, inner) => {
            1.0 - estimate_bound_expr_selectivity(
                inner,
                table_reference,
                schema,
                available_indexes,
                params,
            )
        }
        _ => params.sel_other,
    }
}

pub fn convert_to_vtab_constraint(
    constraints: &[Constraint],
    join_order: &[JoinOrderMember],
) -> Result<Vec<ConstraintInfo>> {
    let table_idx = join_order.last().unwrap().original_idx;
    let lhs_mask: TableMask = join_order
        .iter()
        .take(join_order.len() - 1)
        .map(|j| j.original_idx)
        .try_collect()?;
    let constraints = constraints
        .iter()
        .enumerate()
        .filter_map(|(i, constraint)| {
            // SQLite does not show an outer-join-incompatible term to xBestIndex.
            // Respect `constraint.usable` so collation-mismatched terms are never pushed to
            // virtual tables either.
            if !constraint.outer_join_compatible {
                return None;
            }
            let table_col_pos = constraint.table_col_pos?;
            let other_side_refers_to_self = constraint.lhs_mask.get(table_idx);
            if other_side_refers_to_self {
                return None;
            }
            let all_required_tables_are_on_left_side =
                lhs_mask.contains_all_set_bits_of(&constraint.lhs_mask);
            to_ext_constraint_op(&constraint.operator).map(|op| ConstraintInfo {
                column_index: table_col_pos as u32,
                op,
                usable: constraint.usable && all_required_tables_are_on_left_side,
                index: i,
            })
        })
        .collect();
    Ok(constraints)
}

/// Whether `op` constrains an index column to a single value, making it usable
/// as an index seek key.
///
/// `IS` belongs here next to `=`: SQLite treats it as an index-usable equality
/// that additionally matches NULL (`x IS NULL` seeks the index's NULL entries,
/// and `x IS ?` with a NULL bind finds the rows whose key component is NULL).
/// The only difference is in codegen: an `=` seek can stop early when its key is
/// NULL because `NULL = NULL` is not true, while an `IS` seek must seek with the
/// NULL key. See [`SeekDef::is_null_matching_key_component`].
pub fn is_equality_operator(op: ConstraintOperator) -> bool {
    matches!(
        op.as_ast_operator(),
        Some(ast::Operator::Equals | ast::Operator::Is)
    )
}

fn to_ext_constraint_op(op: &ConstraintOperator) -> Option<ConstraintOp> {
    let ConstraintOperator::AstNativeOperator(op) = op else {
        return None;
    };
    match op {
        ast::Operator::Equals => Some(ConstraintOp::Eq),
        ast::Operator::Less => Some(ConstraintOp::Lt),
        ast::Operator::LessEquals => Some(ConstraintOp::Le),
        ast::Operator::Greater => Some(ConstraintOp::Gt),
        ast::Operator::GreaterEquals => Some(ConstraintOp::Ge),
        ast::Operator::NotEquals => Some(ConstraintOp::Ne),
        _ => None,
    }
}

fn opposite_cmp_op(op: ConstraintOperator) -> ConstraintOperator {
    let ConstraintOperator::AstNativeOperator(op_inner) = &op else {
        return op;
    };
    match op_inner {
        ast::Operator::Equals => ast::Operator::Equals,
        ast::Operator::Greater => ast::Operator::Less,
        ast::Operator::GreaterEquals => ast::Operator::LessEquals,
        ast::Operator::Less => ast::Operator::Greater,
        ast::Operator::LessEquals => ast::Operator::GreaterEquals,
        ast::Operator::NotEquals => ast::Operator::NotEquals,
        ast::Operator::Is => ast::Operator::Is,
        ast::Operator::IsNot => ast::Operator::IsNot,
        _ => panic!("unexpected operator: {op:?}"),
    }
    .into()
}

/// Result of analyzing a single term for multi-index scan potential.
/// This is a shared intermediate structure used by both OR and AND analysis.
#[derive(Debug)]
pub struct AnalyzedTerm {
    /// The constraint derived from this term.
    pub constraint: Constraint,
    /// The best index for this term, if any.
    pub best_index: Option<Arc<Index>>,
    /// Constraint references for this term.
    pub constraint_refs: Vec<RangeConstraintRef>,
}

/// Lightweight prepass result for a binary term that can seed a multi-index branch.
#[derive(Debug, Clone)]
pub struct IndexableTermSummary {
    /// The constrained table column, if any.
    pub table_col_pos: Option<usize>,
    /// The other tables referenced by the constraining expression.
    pub lhs_mask: TableMask,
    /// The chosen index for this term, or `None` for rowid access.
    pub best_index: Option<Arc<Index>>,
}

struct BinaryTermIndexInfo<'a> {
    lhs: &'a ast::Expr,
    rhs: &'a ast::Expr,
    operator: ConstraintOperator,
    table_col_pos: Option<usize>,
    constraining_expr: &'a ast::Expr,
    side: BinaryExprSide,
    is_rowid: bool,
}

/// Amphora: whether an index on the term's column can answer `lhs op rhs`, as a single-index seek
/// requires ([Constraint::satisfies_index_affinity] and the collation check of
/// [constraints_from_where_clause]): the comparison's affinity one the column's affinity serves
/// (SQLite's sqlite3IndexAffinityOk: index order is no numeric order of text), and its collation
/// the column's. An implicit rowid's comparison is numeric, and its collation is no matter.
fn comparison_fits_column(
    lhs: &ast::Expr,
    rhs: &ast::Expr,
    table_col_pos: Option<usize>,
    table_reference: &JoinedTable,
    table_references: &TableReferences,
) -> bool {
    let Some(column) = table_col_pos.and_then(|pos| table_reference.table.columns().get(pos))
    else {
        return true;
    };
    column
        .affinity()
        .index_affinity_ok(comparison_affinity(lhs, rhs, Some(table_references), None))
        && resolve_comparison_collseq(lhs, rhs, table_references)
            .is_ok_and(|collation| collation == column.collation())
}

fn analyze_binary_term_index_info<'a>(
    expr: &'a ast::Expr,
    table_id: TableInternalId,
    rowid_alias_column: Option<usize>,
) -> Option<BinaryTermIndexInfo<'a>> {
    let (lhs, operator, rhs) = as_binary_components(expr).ok().flatten()?;

    // Check if the operator is usable for index seeks
    let is_usable_op = matches!(
        operator.as_ast_operator(),
        Some(
            ast::Operator::Equals
                | ast::Operator::Greater
                | ast::Operator::GreaterEquals
                | ast::Operator::Less
                | ast::Operator::LessEquals
        )
    );

    if !is_usable_op {
        return None;
    }

    // Check if this is an indexable constraint on our table
    let (table_col_pos, constraining_expr, side, is_rowid) = match lhs {
        ast::Expr::Column { table, column, .. } if *table == table_id => {
            (Some(*column), rhs, BinaryExprSide::Rhs, false)
        }
        ast::Expr::RowId { table, .. } if *table == table_id => {
            (rowid_alias_column, rhs, BinaryExprSide::Rhs, true)
        }
        _ => match rhs {
            ast::Expr::Column { table, column, .. } if *table == table_id => {
                (Some(*column), lhs, BinaryExprSide::Lhs, false)
            }
            ast::Expr::RowId { table, .. } if *table == table_id => {
                (rowid_alias_column, lhs, BinaryExprSide::Lhs, true)
            }
            _ => return None, // Doesn't reference our table
        },
    };

    // Normalize operator direction so it matches the constrained table column.
    // Example: `1 > t.b` constrains `t.b < 1`.
    let operator = if side == BinaryExprSide::Lhs {
        opposite_cmp_op(operator)
    } else {
        operator
    };

    Some(BinaryTermIndexInfo {
        lhs,
        rhs,
        operator,
        table_col_pos,
        constraining_expr,
        side,
        is_rowid,
    })
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn summarize_binary_term_for_index(
    expr: &ast::Expr,
    table_id: TableInternalId,
    table_reference: &JoinedTable,
    query_where_clause: &[WhereTerm],
    indexes: Option<&VecDeque<Arc<Index>>>,
    rowid_alias_column: Option<usize>,
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
) -> Option<IndexableTermSummary> {
    let BinaryTermIndexInfo {
        lhs,
        rhs,
        operator,
        table_col_pos,
        constraining_expr,
        is_rowid,
        ..
    } = analyze_binary_term_index_info(expr, table_id, rowid_alias_column)?;
    if !comparison_fits_column(lhs, rhs, table_col_pos, table_reference, table_references) {
        return None;
    }

    let (best_index, constraint_refs) = find_best_index_for_constraint(
        table_col_pos,
        operator,
        indexes,
        rowid_alias_column,
        is_rowid,
        table_reference,
        query_where_clause,
    );
    if constraint_refs.is_empty() {
        return None;
    }

    let lhs_mask = table_mask_from_expr(constraining_expr, table_references, subqueries)
        .unwrap_or_else(|_| TableMask::default());

    let table_pos = table_references
        .joined_tables()
        .iter()
        .position(|t| t.internal_id == table_id)
        .expect("target table must exist in table_references");
    if lhs_mask.get(table_pos) {
        return None;
    }

    Some(IndexableTermSummary {
        table_col_pos,
        lhs_mask,
        best_index,
    })
}

/// Analyzes a single binary expression to determine if it can use an index.
///
/// This is a shared helper for both OR and AND multi-index analysis.
/// Returns `Some(AnalyzedTerm)` if the expression is a usable indexed constraint,
/// `None` otherwise.
#[allow(clippy::too_many_arguments)]
pub(crate) fn analyze_binary_term_for_index(
    expr: &ast::Expr,
    where_term_idx: usize,
    table_id: TableInternalId,
    table_reference: &JoinedTable,
    query_where_clause: &[WhereTerm],
    indexes: Option<&VecDeque<Arc<Index>>>,
    rowid_alias_column: Option<usize>,
    table_references: &TableReferences,
    subqueries: &[NonFromClauseSubquery],
    schema: &Schema,
    params: &CostModelParams,
) -> Option<AnalyzedTerm> {
    let BinaryTermIndexInfo {
        lhs,
        rhs,
        operator,
        table_col_pos,
        constraining_expr,
        side,
        is_rowid,
    } = analyze_binary_term_index_info(expr, table_id, rowid_alias_column)?;
    if !comparison_fits_column(lhs, rhs, table_col_pos, table_reference, table_references) {
        return None;
    }

    // Find the best index for this constraint
    let (best_index, constraint_refs) = find_best_index_for_constraint(
        table_col_pos,
        operator,
        indexes,
        rowid_alias_column,
        is_rowid,
        table_reference,
        query_where_clause,
    );

    // If no index can be used, this term is not indexable
    if constraint_refs.is_empty() {
        return None;
    }

    let table_column = table_col_pos.and_then(|pos| table_reference.table.columns().get(pos));
    // See [Constraint::null_matching].
    let null_matching = operator.as_ast_operator() == Some(ast::Operator::Is)
        && !is_non_null_literal(constraining_expr);
    let selectivity = estimate_constraint_selectivity(
        schema,
        table_reference,
        table_column,
        operator,
        null_matching,
        Some(constraining_expr),
        best_index.as_deref(),
        params,
        is_rowid,
    );

    let lhs_mask = table_mask_from_expr(constraining_expr, table_references, subqueries)
        .unwrap_or_else(|_| TableMask::default());

    // Cannot use index seek if the constraining expression references the same table
    // being scanned, since the expression value varies per row and cannot be evaluated
    // before the scan (e.g. TYPEOF(b) NOT BETWEEN a AND a where both columns are from
    // the same table).
    if let Some(table_pos) = table_references
        .joined_tables()
        .iter()
        .position(|t| t.internal_id == table_id)
    {
        if lhs_mask.get(table_pos) {
            return None;
        }
    }

    // Compute the affinity for the constraining expression
    let affinity = if let Some(ast_op) = operator.as_ast_operator() {
        if ast_op.is_comparison() && table_col_pos.is_some() {
            comparison_affinity(lhs, rhs, Some(table_references), None)
        } else {
            Affinity::Blob
        }
    } else {
        Affinity::Blob
    };

    // Store the pre-computed constraining expression for multi-index branches
    let stored_constraining_expr = operator
        .as_ast_operator()
        .map(|ast_op| (ast_op, constraining_expr.clone(), affinity));

    let constraint = Constraint {
        where_clause_pos: (where_term_idx, side),
        operator,
        table_col_pos,
        expr: None,
        constraining_expr: stored_constraining_expr,
        lhs_mask,
        selectivity,
        usable: true,
        outer_join_compatible: true,
        is_rowid,
        comparison_affinity: Some(affinity),
        null_matching,
        implied: false,
    };

    Some(AnalyzedTerm {
        constraint,
        best_index,
        constraint_refs,
    })
}

/// Find the best index for a single constraint.
fn find_best_index_for_constraint(
    table_col_pos: Option<usize>,
    operator: ConstraintOperator,
    indexes: Option<&VecDeque<Arc<Index>>>,
    rowid_alias_column: Option<usize>,
    is_rowid: bool,
    table_reference: &JoinedTable,
    query_where_clause: &[WhereTerm],
) -> (Option<Arc<Index>>, Vec<RangeConstraintRef>) {
    // Handle implicit rowid (no alias column, table_col_pos is None)
    if is_rowid && table_col_pos.is_none() {
        let constraint_ref = RangeConstraintRef {
            table_col_pos: None,
            index_col_pos: 0,
            sort_order: SortOrder::Asc,
            nulls_order: ast::NullsOrder::First,
            eq: if operator.as_ast_operator() == Some(ast::Operator::Equals) {
                Some(EqConstraintRef {
                    constraint_pos: 0,
                    is_const: false,
                    null_matching: false,
                })
            } else {
                None
            },
            lower_bound: match operator.as_ast_operator() {
                Some(ast::Operator::Greater | ast::Operator::GreaterEquals) => Some(0),
                _ => None,
            },
            upper_bound: match operator.as_ast_operator() {
                Some(ast::Operator::Less | ast::Operator::LessEquals) => Some(0),
                _ => None,
            },
        };
        return (None, vec![constraint_ref]);
    }

    let Some(col_pos) = table_col_pos else {
        return (None, vec![]);
    };

    // Check rowid index first if this is a rowid constraint
    if rowid_alias_column == Some(col_pos) {
        let constraint_ref = RangeConstraintRef {
            table_col_pos: Some(col_pos),
            index_col_pos: 0,
            sort_order: SortOrder::Asc,
            nulls_order: ast::NullsOrder::First,
            eq: if operator.as_ast_operator() == Some(ast::Operator::Equals) {
                Some(EqConstraintRef {
                    constraint_pos: 0,
                    is_const: false,
                    null_matching: false,
                })
            } else {
                None
            },
            lower_bound: match operator.as_ast_operator() {
                Some(ast::Operator::Greater | ast::Operator::GreaterEquals) => Some(0),
                _ => None,
            },
            upper_bound: match operator.as_ast_operator() {
                Some(ast::Operator::Less | ast::Operator::LessEquals) => Some(0),
                _ => None,
            },
        };
        return (None, vec![constraint_ref]);
    }

    // Find the best index that has this column as its first column
    if let Some(indexes) = indexes {
        for index in indexes.iter().filter(|idx| idx.index_method.is_none()) {
            if index.where_clause.is_some()
                && !can_use_partial_index(index.as_ref(), table_reference, query_where_clause)
            {
                continue;
            }
            if let Some(idx_col_pos) = index.column_table_pos_to_index_pos(col_pos) {
                // Amphora: an index whose column collates otherwise than the table's can't serve
                // the comparison (comparison_fits_column held it to the table column's).
                let collates_alike = index
                    .columns
                    .get(idx_col_pos)
                    .zip(table_reference.table.columns().get(col_pos))
                    .is_some_and(|(index_column, column)| {
                        index_column.collation.unwrap_or_default() == column.collation()
                    });
                // For multi-index OR, we prefer indexes where the constraint column
                // is the first column (leftmost prefix)
                if idx_col_pos == 0 && collates_alike {
                    let constraint_ref = RangeConstraintRef {
                        table_col_pos: Some(col_pos),
                        index_col_pos: 0,
                        sort_order: index.columns[0].order,
                        nulls_order: index.columns[0].effective_nulls_order(),
                        eq: if operator.as_ast_operator() == Some(ast::Operator::Equals) {
                            Some(EqConstraintRef {
                                constraint_pos: 0,
                                is_const: false,
                                null_matching: false,
                            })
                        } else {
                            None
                        },
                        lower_bound: match operator.as_ast_operator() {
                            Some(ast::Operator::Greater | ast::Operator::GreaterEquals) => Some(0),
                            _ => None,
                        },
                        upper_bound: match operator.as_ast_operator() {
                            Some(ast::Operator::Less | ast::Operator::LessEquals) => Some(0),
                            _ => None,
                        },
                    };
                    return (Some(index.clone()), vec![constraint_ref]);
                }
            }
        }
    }

    (None, vec![])
}

/// Amphora (docs/design/planner.md, decision 20; PL.2): each `=` and IN list of `table`'s columns
/// against constants takes ANALYZE's column statistics where it kept them. A value the sample
/// holds as a common one ([common_kept]) takes its share of the sample; another takes the share
/// the common values leave of the column's non-NULL rows, over the distinct values they leave
/// (PostgreSQL's `var_eq_const`), at most the least common value's; a parameter the share of the
/// value bound to it where the statement is planned with its run's values (a custom plan, PL.12),
/// and otherwise, as a column of a collation other than BINARY, the share of the non-NULL rows
/// over the distinct count. An IN list takes the sum of its values', at most one. A unique key
/// keeps its one row a value, a join term its equivalence class (decision 18), and every other
/// constraint what it had. Only a column with common values tells one value from another, so only
/// there does a parameter's value count as asked for.
fn apply_column_stats(
    constraints: &mut [Constraint],
    table: &JoinedTable,
    where_clause: &[WhereTerm],
    schema: &Schema,
    params: &CostModelParams,
) {
    let Some(stats) = schema.analyze_stats.table_stats(table.table.get_name()) else {
        return;
    };
    let single_key = table
        .table
        .btree()
        .is_some_and(|t| t.primary_key_columns.len() == 1);
    for constraint in constraints.iter_mut() {
        if constraint.implied || constraint.null_matching || !constraint.lhs_mask.is_empty() {
            continue;
        }
        let Some(column) = constraint
            .table_col_pos
            .and_then(|pos| table.table.get_column_at(pos))
        else {
            continue;
        };
        if column.is_rowid_alias() || (column.primary_key() && single_key) || column.unique() {
            continue;
        }
        let Some(name) = column.name.as_deref().map(crate::util::normalize_ident) else {
            continue;
        };
        let Some(counted) = stats.columns.get(&name) else {
            continue;
        };
        let Some(term) = where_clause.get(constraint.where_clause_pos.0) else {
            continue;
        };
        let rows = counted.non_null.saturating_add(counted.nulls);
        if rows == 0 {
            continue;
        }
        let non_null = counted.non_null as f64 / rows as f64;
        let per_distinct = non_null / counted.distinct.max(1.0);
        let binary = matches!(column.collation(), CollationSeq::Binary);
        let nulls = counted.nulls as f64 / rows as f64;
        let sample = stats
            .sample
            .as_deref()
            .filter(|sample| binary && !sample.rows.is_empty())
            .and_then(|sample| {
                let at = sample.columns.iter().position(|c| *c == name)?;
                let n = sample.rows.len() as f64;
                let common = sample.common.get(at)?;
                let kept = common_kept(common, n, rows as f64, counted.distinct, nulls);
                Some((n, common.get(..kept)?))
            });
        // The share of a value no common one is: what the common values leave, over the
        // distinct values they leave, and never above the least common one's.
        let rare = sample.map_or(per_distinct, |(n, common)| {
            let hits: usize = common.iter().map(|(_, hits)| *hits).sum();
            let left = (non_null - hits as f64 / n).max(0.0);
            let least = common.iter().map(|(_, hits)| *hits).min();
            let share = left / (counted.distinct - common.len() as f64).max(1.0);
            least.map_or(share, |least| share.min(least as f64 / n))
        });
        let share = |operand: &ast::Expr| -> f64 {
            let Some((n, common)) = sample.filter(|(_, common)| !common.is_empty()) else {
                return per_distinct;
            };
            let Some(value) = params.constant_value(operand) else {
                return per_distinct;
            };
            let value = match column
                .affinity()
                .convert_for_compare(&value, crate::numeric::fp::FpDigits::DEFAULT)
            {
                Some(either::Either::Left(converted)) => match converted.to_owned() {
                    Ok(converted) => converted,
                    Err(_) => return per_distinct,
                },
                Some(either::Either::Right(converted)) => converted,
                None => value,
            };
            let Some(h) = crate::column_stats::value_hash(&value) else {
                return 0.0;
            };
            common
                .iter()
                .find(|(hash, _)| *hash == h)
                .map_or(rare, |(_, hits)| *hits as f64 / n)
        };
        let selectivity = match (constraint.operator, &term.expr) {
            (
                ConstraintOperator::AstNativeOperator(ast::Operator::Equals),
                ast::Expr::Binary(lhs, _, rhs),
            ) => {
                // The side the constraint names is the constraining one.
                let other = if constraint.where_clause_pos.1 == BinaryExprSide::Lhs {
                    lhs
                } else {
                    rhs
                };
                share(other)
            }
            (ConstraintOperator::In { not: false, .. }, ast::Expr::InList { rhs, .. }) => {
                rhs.iter().map(|value| share(value)).sum::<f64>().min(1.0)
            }
            _ => continue,
        };
        // PL.13 (lane replan-9): a share a filtered build counted for this one term stands in for
        // the column statistics', and the plan notes the share it read, so a build or sorter
        // filtered by this term alone is checked against it. Its error is the sample's binomial
        // one at the share planned on: the common values are the sample's counts, and the share
        // left to a rare value is what the sample's counts leave (decision 20).
        let selectivity = match (
            params.plan_values.as_deref(),
            sample,
            crate::filter_shares::fingerprint(std::iter::once(&term.expr)),
        ) {
            (Some(values), Some((n, _)), Some(fingerprint)) => values.filter_selectivity(
                table.table.get_name(),
                fingerprint,
                selectivity,
                // A sample's row count, a whole number; `as` saturated past usize, as this does.
                num_traits::ToPrimitive::to_usize(&n).unwrap_or(usize::MAX),
            ),
            _ => selectivity,
        };
        constraint.selectivity = selectivity;
    }
}

/// How many of a column's `common` values, the most common first, stand apart from the rest
/// (PostgreSQL's `analyze_mcv_list`, `src/backend/commands/analyze.c` at 6a3da13d376f): the least
/// common is dropped while its `n`-row sample count is within two standard errors and a half of
/// the count the values left would give it (the hypergeometric distribution's of a `total`-row
/// table), so a column whose values are about equally common keeps none and its estimates its
/// distinct count's, the same for every table that holds those values. The loop is bounded by
/// `common`, at most a tenth of the sample.
fn common_kept(common: &[(u64, usize)], n: f64, total: f64, distinct: f64, nulls: f64) -> usize {
    if n >= total {
        return common.len();
    }
    let mut kept = common.len();
    let mut sum: f64 = common
        .iter()
        .take(kept.saturating_sub(1))
        .map(|(_, hits)| *hits as f64)
        .sum();
    while let Some(last) = kept.checked_sub(1) {
        let Some((_, hits)) = common.get(last) else {
            break;
        };
        let hits = *hits as f64;
        let mut share = (1.0 - sum / n - nulls).clamp(0.0, 1.0);
        let other = distinct - last as f64;
        if other > 1.0 {
            share /= other;
        }
        let k = total * hits / n;
        let variance = n * k * (total - k) * (total - n) / (total * total * (total - 1.0));
        if hits > share * n + 2.0 * variance.max(0.0).sqrt() + 0.5 {
            break;
        }
        kept = last;
        let Some(before) = last.checked_sub(1) else {
            break;
        };
        sum -= common.get(before).map_or(0.0, |(_, hits)| *hits as f64);
    }
    kept
}
