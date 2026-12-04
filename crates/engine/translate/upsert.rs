use rustc_hash::FxHashMap as HashMap;
use std::num::NonZeroUsize;
use std::sync::Arc;

use amphora_engine_parser::ast::{self, TriggerEvent, TriggerTime, Upsert};

use super::emitter::gencol::compute_virtual_columns;
use crate::alloc::TursoIteratorExt;
use crate::error::SQLITE_CONSTRAINT_PRIMARYKEY;
use crate::schema::{BTreeTable, ColumnLayout, IndexColumn, EXPR_INDEX_SENTINEL};
use crate::translate::emitter::{
    check_constraints_of_update, emit_check_constraints, emit_make_record, UpdateRowSource,
};
use crate::translate::expr::{walk_expr, WalkControl};
use crate::translate::fkeys::{
    affected_parent_fks_for_update, emit_fk_row_added, emit_fk_row_removed, fire_fk_update_actions,
    Coming, FkRow,
};
use crate::translate::insert::{
    expr_contains_subquery, format_unique_violation_desc, InsertEmitCtx,
};
use crate::translate::plan::{ColumnMask, NonFromClauseSubquery};
use crate::translate::planner::ROWID_STRS;
use crate::translate::subquery::plan_subqueries_from_row_writes;
use crate::translate::trigger_exec::{
    fire_trigger, get_triggers_including_temp, has_triggers_including_temp, TriggerContext,
};
use crate::translate::update::split_update_set_values;
use crate::vdbe::insn::{to_u32, CmpInsFlags};
use crate::{
    bail_parse_error,
    error::SQLITE_CONSTRAINT_NOTNULL,
    schema::{Index, Schema, Table},
    translate::{
        emitter::{
            emit_cdc_full_record, emit_cdc_insns, emit_cdc_patch_record, OperationMode, Resolver,
        },
        expr::{
            emit_returning_results, emit_table_column, translate_expr,
            translate_expr_no_constant_opt, walk_expr_mut, NoConstantOptReason,
        },
        insert::Insertion,
        plan::{ResultSetColumn, TableReferences},
    },
    util::{exprs_are_equivalent, normalize_ident},
    vdbe::{
        affinity::Affinity,
        builder::{CursorKey, DmlColumnContext, ProgramBuilder},
        insn::{IdxInsertFlags, InsertFlags, Insn},
    },
};
use crate::{CaptureDataChangesExt, Connection};
// The following comment is copied directly from SQLite source and should be used as a guiding light
// whenever we encounter compatibility bugs related to conflict clause handling:

/* UNIQUE and PRIMARY KEY constraints should be handled in the following
** order:
**
**   (1)  OE_Update
**   (2)  OE_Abort, OE_Fail, OE_Rollback, OE_Ignore
**   (3)  OE_Replace
**
** OE_Fail and OE_Ignore must happen before any changes are made.
** OE_Update guarantees that only a single row will change, so it
** must happen before OE_Replace.  Technically, OE_Abort and OE_Rollback
** could happen in any order, but they are grouped up front for
** convenience.
**
** 2018-08-14: Ticket https://www.sqlite.org/src/info/908f001483982c43
** The order of constraints used to have OE_Update as (2) and OE_Abort
** and so forth as (1). But apparently PostgreSQL checks the OE_Update
** constraint before any others, so it had to be moved.
**
** Constraint checking code is generated in this order:
**   (A)  The rowid constraint
**   (B)  Unique index constraints that do not have OE_Replace as their
**        default conflict resolution strategy
**   (C)  Unique index that do use OE_Replace by default.
**
** The ordering of (2) and (3) is accomplished by making sure the linked
** list of indexes attached to a table puts all OE_Replace indexes last
** in the list.  See sqlite3CreateIndex() for where that happens.
*/

/// A ConflictTarget is extracted from each ON CONFLICT target,
// e.g. INSERT INTO x(a) ON CONFLICT  *(a COLLATE nocase)*
#[derive(Debug, Clone)]
pub struct ConflictTarget {
    /// The normalized column name in question
    col_name: String,
    /// Possible collation name, normalized to lowercase
    collate: Option<String>,
}

// Extract `(column, optional_collate)` from an ON CONFLICT target Expr.
// Accepts: Id, Qualified, DoublyQualified, Parenthesized, Collate
fn extract_conflict_target(e: &ast::Expr) -> Option<ConflictTarget> {
    match e {
        ast::Expr::Collate(inner, collation) => {
            let mut conflict_target = extract_conflict_target(inner.as_ref())?;
            let collation_str = collation.as_str();
            conflict_target.collate = Some(collation_str.to_ascii_lowercase());
            Some(conflict_target)
        }
        ast::Expr::Parenthesized(v) if v.len() == 1 => extract_conflict_target(&v[0]),

        ast::Expr::Id(name) => Some(ConflictTarget {
            col_name: normalize_ident(name.as_str()),
            collate: None,
        }),
        // t.a or db.t.a: accept ident or quoted in the column position
        ast::Expr::Qualified(_, col) | ast::Expr::DoublyQualified(_, _, col) => {
            let cname = col.as_str();
            Some(ConflictTarget {
                col_name: normalize_ident(cname),
                collate: None,
            })
        }
        _ => None,
    }
}

/// For an ON CONFLICT target that is an expression (not a simple column),
/// extract the inner expression and an optional COLLATE annotation.
/// E.g. `lower(val) COLLATE nocase` -> (lower(val), Some("nocase"))
fn extract_target_expr(e: &ast::Expr) -> (&ast::Expr, Option<String>) {
    match e {
        ast::Expr::Collate(inner, c) => {
            let (expr, _) = extract_target_expr(inner.as_ref());
            (expr, Some(c.as_str().to_ascii_lowercase()))
        }
        ast::Expr::Parenthesized(v) if v.len() == 1 => extract_target_expr(&v[0]),
        _ => (e, None),
    }
}

// Return the index key’s effective collation.
// If `idx_col.collation` is None, fall back to the column default or "BINARY".
fn effective_collation_for_index_col(idx_col: &IndexColumn, table: &Table) -> String {
    if let Some(c) = idx_col.collation.as_ref() {
        return c.to_string().to_ascii_lowercase();
    }
    // Otherwise use the table default, or default to BINARY
    table
        .get_column_by_name(&idx_col.name)
        .map(|s| s.1.collation().to_string())
        .unwrap_or_else(|| "binary".to_string())
}

/// Match ON CONFLICT target to the PRIMARY KEY/rowid alias.
pub fn upsert_matches_rowid_alias(upsert: &Upsert, table: &Table) -> bool {
    let Some(t) = upsert.index.as_ref() else {
        // omitted target matches everything, CatchAll handled elsewhere
        return false;
    };
    if t.targets.len() != 1 {
        return false;
    }
    // Only treat as PK if the PK is the rowid alias (INTEGER PRIMARY KEY)
    let pk = table.columns().iter().find(|c| c.is_rowid_alias());
    if let Some(pkcol) = pk {
        extract_conflict_target(&t.targets[0].expr).is_some_and(|tk| {
            tk.col_name
                .eq_ignore_ascii_case(pkcol.name.as_ref().unwrap_or(&String::new()))
        })
    } else {
        false
    }
}

/// Returns array of chaned column indicies and whether rowid was changed.
fn collect_changed_cols(
    table: &Table,
    set_pairs: &[(usize, Box<ast::Expr>)],
) -> (ColumnMask, bool) {
    let mut cols_changed = ColumnMask::default();
    let mut rowid_changed = false;
    for (col_idx, _) in set_pairs {
        if let Some(c) = table.columns().get(*col_idx) {
            if c.is_rowid_alias() {
                rowid_changed = true;
            } else {
                cols_changed.set(*col_idx).expect("TODO: alloc error");
            }
        }
    }
    (cols_changed, rowid_changed)
}

#[inline]
fn upsert_index_is_affected(
    table: &Table,
    idx: &Index,
    directly_changed_cols: &ColumnMask,
    rowid_changed: bool,
) -> crate::Result<bool> {
    if rowid_changed {
        return Ok(true);
    }

    for c in referenced_index_cols(idx, table)? {
        if directly_changed_cols.get(c) {
            return Ok(true);
        }
    }
    Ok(false)
}

/// Collect the set of columns referenced by the partial WHERE (empty if none), or
/// by the expression of any IndexColumn on the index. Virtual-column references
/// are expanded to their transitive stored-column dependencies.
fn referenced_index_cols(idx: &Index, table: &Table) -> crate::Result<ColumnMask> {
    let mut referenced_cols = ColumnMask::default();

    if let Some(expr) = &idx.where_clause {
        index_expression_cols(table, &mut referenced_cols, expr);
    }
    for ic in &idx.columns {
        if let Some(expr) = &ic.expr {
            index_expression_cols(table, &mut referenced_cols, expr);
        } else {
            referenced_cols.set(ic.pos_in_table)?;
        }
    }
    match table.btree() {
        Some(btree) => btree.dependencies_of_columns(referenced_cols),
        None => Ok(referenced_cols),
    }
}

/// Columns referenced by any expression index columns on the index.
fn index_expression_cols(table: &Table, out: &mut ColumnMask, expr: &ast::Expr) {
    use ast::Expr;
    let _ = walk_expr(expr, &mut |e: &ast::Expr| -> crate::Result<WalkControl> {
        match e {
            Expr::Id(n) => {
                if let Some((i, _)) = table.get_column_by_name(&normalize_ident(n.as_str())) {
                    out.set(i)?;
                } else if ROWID_STRS
                    .iter()
                    .any(|r| r.eq_ignore_ascii_case(n.as_str()))
                {
                    if let Some(rowid_pos) = table
                        .btree()
                        .and_then(|t| t.get_rowid_alias_column().map(|(p, _)| p))
                    {
                        out.set(rowid_pos)?;
                    }
                }
            }
            Expr::Qualified(ns, c) | Expr::DoublyQualified(_, ns, c) => {
                let nsn = normalize_ident(ns.as_str());
                let tname = normalize_ident(table.get_name());
                if nsn.eq_ignore_ascii_case(&tname) {
                    if let Some((i, _)) = table.get_column_by_name(&normalize_ident(c.as_str())) {
                        out.set(i)?;
                    }
                }
            }
            Expr::Column { column, .. } => out.set(*column)?,
            _ => {}
        }
        Ok(WalkControl::Continue)
    });
}

fn bind_partial_index_where_expr(expr: &mut ast::Expr, table: &Table) {
    let table_name = normalize_ident(table.get_name());

    let _ = walk_expr_mut(
        expr,
        &mut |e: &mut ast::Expr| -> crate::Result<WalkControl> {
            match e {
                ast::Expr::Id(name) => {
                    if let Some((column, col)) =
                        table.get_column_by_name(&normalize_ident(name.as_str()))
                    {
                        *e = ast::Expr::Column {
                            database: None,
                            table: ast::TableInternalId::SELF_TABLE,
                            column,
                            is_rowid_alias: col.is_rowid_alias(),
                        };
                    } else if ROWID_STRS
                        .iter()
                        .any(|rowid| rowid.eq_ignore_ascii_case(name.as_str()))
                    {
                        *e = ast::Expr::RowId {
                            database: None,
                            table: ast::TableInternalId::SELF_TABLE,
                        };
                    }
                }
                ast::Expr::Qualified(ns, col) | ast::Expr::DoublyQualified(_, ns, col)
                    if normalize_ident(ns.as_str()).eq_ignore_ascii_case(&table_name) =>
                {
                    if let Some((column, table_col)) =
                        table.get_column_by_name(&normalize_ident(col.as_str()))
                    {
                        *e = ast::Expr::Column {
                            database: None,
                            table: ast::TableInternalId::SELF_TABLE,
                            column,
                            is_rowid_alias: table_col.is_rowid_alias(),
                        };
                    } else if ROWID_STRS
                        .iter()
                        .any(|rowid| rowid.eq_ignore_ascii_case(col.as_str()))
                    {
                        *e = ast::Expr::RowId {
                            database: None,
                            table: ast::TableInternalId::SELF_TABLE,
                        };
                    }
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        },
    );
}

fn partial_index_where_clauses_match(
    target_where: &ast::Expr,
    index_where: &ast::Expr,
    table: &Table,
) -> bool {
    let mut target_where = target_where.clone();
    let mut index_where = index_where.clone();
    // TODO: ideally we would have a binding step where we wouldn't need to do these ad-hoc bindings just to compare exprs
    bind_partial_index_where_expr(&mut target_where, table);
    bind_partial_index_where_expr(&mut index_where, table);
    exprs_are_equivalent(&target_where, &index_where)
}

/// Match ON CONFLICT target to a UNIQUE index, *ignoring order* but requiring
/// exact coverage (same column multiset). If the target specifies a COLLATED
/// column, the collation must match the index column's effective collation.
/// If the target omits collation, any index collation is accepted.
/// Partial indexes require a matching conflict-target WHERE clause.
pub fn upsert_matches_index(upsert: &Upsert, index: &Index, table: &Table) -> bool {
    let Some(target) = upsert.index.as_ref() else {
        return true;
    };

    let partial_index_predicate_matches = match (&index.where_clause, &target.where_clause) {
        (Some(index_where), Some(target_where)) => {
            partial_index_where_clauses_match(target_where.as_ref(), index_where.as_ref(), table)
        }
        (Some(_), None) => false,
        (None, _) => true,
    };

    if !index.unique
        || !partial_index_predicate_matches
        || target.targets.len() != index.columns.len()
    {
        return false;
    }

    // Track which index columns have been matched (consumed).
    let mut matched = ColumnMask::default();

    for te in &target.targets {
        let mut found = None;

        if let Some(conflict_target) = extract_conflict_target(&te.expr) {
            // Simple column reference target: match by name and collation.
            let tname = &conflict_target.col_name;
            for (i, ic) in index.columns.iter().enumerate() {
                if matched.get(i) || ic.pos_in_table == EXPR_INDEX_SENTINEL {
                    continue;
                }
                let iname = normalize_ident(&ic.name);
                let icoll = effective_collation_for_index_col(ic, table);
                if tname.eq_ignore_ascii_case(&iname)
                    && match conflict_target.collate.as_ref() {
                        Some(c) => c.eq_ignore_ascii_case(&icoll),
                        None => true, // unspecified collation -> accept any
                    }
                {
                    found = Some(i);
                    break;
                }
            }
        } else {
            // Expression target (e.g. lower(val)): match against expression index
            // columns using semantic equivalence.
            let (target_expr, target_collate) = extract_target_expr(&te.expr);
            for (i, ic) in index.columns.iter().enumerate() {
                if matched.get(i) || ic.pos_in_table != EXPR_INDEX_SENTINEL {
                    continue;
                }
                if let Some(idx_expr) = &ic.expr {
                    if exprs_are_equivalent(target_expr, idx_expr) {
                        // If target specifies a collation, it must match the index column's.
                        if let Some(ref tc) = target_collate {
                            let icoll = effective_collation_for_index_col(ic, table);
                            if !tc.eq_ignore_ascii_case(&icoll) {
                                continue;
                            }
                        }
                        found = Some(i);
                        break;
                    }
                }
            }
        }

        if let Some(i) = found {
            matched.set(i).expect("TODO: alloc error");
        } else {
            return false;
        }
    }
    // All target columns matched exactly once, and all index columns consumed
    matched.count() == index.columns.len()
}

#[derive(Clone, Debug)]
pub enum ResolvedUpsertTarget {
    // ON CONFLICT DO
    CatchAll,
    // ON CONFLICT(pk) DO
    PrimaryKey,
    // matched this non-partial UNIQUE index
    Index(Arc<Index>),
}

pub fn resolve_upsert_target(
    schema: &Schema,
    table: &Table,
    upsert: &Upsert,
) -> crate::Result<ResolvedUpsertTarget> {
    // Omitted target, catch-all
    let Some(target) = upsert.index.as_ref() else {
        return Ok(ResolvedUpsertTarget::CatchAll);
    };
    // SQLite rejects explicit NULLS FIRST/LAST in conflict targets
    // (sqlite3UpsertAnalyzeTarget -> sqlite3HasExplicitNulls).
    crate::translate::index::reject_explicit_nulls(&target.targets)?;

    // Targeted: must match PK, only if PK is a rowid alias
    if upsert_matches_rowid_alias(upsert, table) {
        return Ok(ResolvedUpsertTarget::PrimaryKey);
    }

    if let Some(bt) = table.btree().filter(|bt| !bt.has_rowid) {
        let constraint = bt.unique_sets.iter().find(|set| set.is_primary_key);
        let columns = constraint.map_or(&[][..], |set| set.columns.as_slice());
        let primary = Index::automatic_from_primary_key(
            &bt,
            (bt.name.clone(), bt.root_page),
            bt.primary_key_columns.len(),
            constraint.and_then(|set| set.conflict_clause),
            columns,
        )?;
        if upsert_matches_index(upsert, &primary, table) {
            return Ok(ResolvedUpsertTarget::PrimaryKey);
        }
    }

    // Otherwise match a UNIQUE index, also covering non-rowid PRIMARY KEYs
    for idx in schema.get_indices(table.get_name()) {
        if idx.is_public() && idx.unique && upsert_matches_index(upsert, idx, table) {
            return Ok(ResolvedUpsertTarget::Index(Arc::clone(idx)));
        }
    }
    crate::bail_parse_error!(
        "ON CONFLICT clause does not match any PRIMARY KEY or UNIQUE constraint"
    );
}

/// Amphora: the subqueries of a DO UPDATE's WHERE and SET (lang_upsert.html). They read the
/// conflicting row as the target table, outside their own FROM, and `excluded.*` from the registers
/// of the row to insert.
#[derive(Default)]
pub(crate) struct DoUpdateSubqueries {
    target: Option<ast::TableInternalId>,
    predicate: RowSubqueries,
    sets: RowSubqueries,
}

/// Each subquery beside whether it reads the row to insert, which is another at each conflict: what
/// ran once within it then runs again.
#[derive(Default)]
struct RowSubqueries {
    planned: Vec<(NonFromClauseSubquery, bool)>,
}

impl DoUpdateSubqueries {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn plan(
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        connection: &Arc<Connection>,
        ctx: &InsertEmitCtx,
        insertion: &Insertion,
        scope: &TableReferences,
        namespaces: &UpsertNamespaceMode,
        statement_ctes: &[ast::Name],
        sets: &mut [ast::Set],
        predicate: &mut Option<Box<ast::Expr>>,
    ) -> crate::Result<Self> {
        let mut subqueries = Self::default();
        let exprs = sets.iter().map(|set| &set.expr).chain(predicate.iter());
        // A custom type's excluded values are stored ones here, which no subquery can read yet: its
        // subqueries stay unplanned, and are refused where they are translated.
        let encoded = ctx.table.is_strict
            && super::without_rowid::has_encoded_columns(ctx.table, resolver, ctx.database_id);
        if encoded || !exprs.into_iter().any(|expr| expr_contains_subquery(expr)) {
            return Ok(subqueries);
        }
        let mut target_table = scope.joined_tables().first().cloned().ok_or_else(|| {
            crate::LimboError::InternalError("an UPSERT without its target table".into())
        })?;
        let row = program.table_reference_counter.next();
        target_table.internal_id = row;
        TARGET_IN_SUBQUERY.clone_into(&mut target_table.identifier);
        target_table.col_used_mask = Default::default();
        subqueries.target = Some(row);
        let excluded = |name: &str| -> crate::Result<ast::Expr> {
            let name = normalize_ident(name);
            let register = match insertion.get_col_mapping_by_name(&name) {
                Some(mapping) if !mapping.column.is_rowid_alias() => mapping.register,
                None if !(ctx.table.has_rowid
                    && ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&name))) =>
                {
                    bail_parse_error!("no such column: excluded.{}", name)
                }
                _ => insertion.key_register(),
            };
            Ok(ast::Expr::Register(register))
        };
        let target = |qualifier: &str, column: &ast::Name| -> crate::Result<ast::Expr> {
            let name = normalize_ident(column.as_str());
            if ctx.table.get_column(&name).is_none()
                && !(ctx.table.has_rowid
                    && ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&name)))
            {
                bail_parse_error!("no such column: {}.{}", qualifier, column.as_str());
            }
            Ok(ast::Expr::Qualified(
                ast::Name::exact(TARGET_IN_SUBQUERY.to_owned()),
                column.clone(),
            ))
        };
        // A name no database holds is no stored table: the planner refuses it, or reads it as a
        // CTE of the statement around. The resolver falls back to `main` for a name no schema
        // holds, so the schema it picks must hold it.
        let database = |table: &ast::QualifiedName| -> Option<String> {
            let id = resolver
                .resolve_existing_table_database_id_qualified(table)
                .ok()?;
            let name = table.name.as_str();
            let holds = resolver.with_schema(id, |schema| {
                schema.get_table(name).is_some()
                    || schema.get_view(name).is_some()
                    || schema.get_materialized_view(name).is_some()
            });
            holds
                .then(|| connection.get_declared_database_name_by_index(id))
                .flatten()
        };
        // The statement's own WITH, spelled as written: the planner gives its subqueries the CTEs
        // they read, by names it folds.
        let ctes: Vec<ast::Name> = statement_ctes
            .iter()
            .filter(|cte| {
                let identifier = normalize_ident(cte.as_str());
                scope
                    .outer_query_refs()
                    .iter()
                    .any(|outer| outer.cte_scope.is_some() && outer.identifier == identifier)
            })
            .cloned()
            .collect();
        let rows = DoUpdateRows {
            allow_excluded: !namespaces.shadows_excluded(),
            excluded: &excluded,
            target: &target,
            database: &database,
            ctes: &ctes,
        };
        let mut tables =
            TableReferences::new(vec![target_table], scope.outer_query_refs().to_vec());
        for (exprs, RowSubqueries { planned }) in [
            (
                predicate.iter_mut().collect::<Vec<_>>(),
                &mut subqueries.predicate,
            ),
            (
                sets.iter_mut().map(|set| &mut set.expr).collect(),
                &mut subqueries.sets,
            ),
        ] {
            for expr in exprs {
                walk_expr_mut(expr, &mut |node| {
                    if subquery_of(node).is_none() {
                        return Ok(WalkControl::Continue);
                    }
                    let mut reads_excluded = false;
                    // The subquery, and those on the left of its IN, which are planned with it, as
                    // is the row's column that left compares.
                    walk_expr_mut(node, &mut |inner| {
                        if let Some(select) = subquery_of(inner) {
                            namespaces.rewrite_subquery(select, &rows, &mut reads_excluded)?;
                        } else {
                            bind_row_column(inner, ctx.table, row, namespaces, rows.allow_excluded);
                        }
                        Ok(WalkControl::Continue)
                    })?;
                    let mut found = Vec::new();
                    plan_subqueries_from_row_writes(
                        program,
                        &mut found,
                        &mut tables,
                        &mut [node],
                        resolver,
                        connection,
                    )?;
                    // What reads the row to insert runs for each, as what reads the conflicting row.
                    planned.extend(found.into_iter().map(|mut subquery| {
                        subquery.correlated |= reads_excluded;
                        (subquery, reads_excluded)
                    }));
                    Ok(WalkControl::SkipChildren)
                })?;
            }
        }
        for set in sets.iter_mut() {
            let mut value = set.expr.as_ref();
            while let ast::Expr::Parenthesized(inner) = value {
                let [one] = inner.as_slice() else {
                    break;
                };
                value = one;
            }
            if matches!(
                value,
                ast::Expr::SubqueryResult {
                    query_type: ast::SubqueryType::RowValue { .. },
                    ..
                }
            ) {
                let values = split_update_set_values(value.clone(), set.col_names.len())?;
                *set.expr = ast::Expr::Parenthesized(values.into_iter().map(Box::new).collect());
            }
        }
        Ok(subqueries)
    }

    /// Emits `read`, which reads the WHERE's subqueries.
    pub(crate) fn read_predicate<T>(
        &mut self,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        ctx: &InsertEmitCtx,
        read: impl FnOnce(&mut ProgramBuilder) -> crate::Result<T>,
    ) -> crate::Result<T> {
        self.predicate
            .read(self.target, program, resolver, ctx, read)
    }

    /// Emits `read`, which reads the SET's subqueries.
    pub(crate) fn read_sets<T>(
        &mut self,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        ctx: &InsertEmitCtx,
        read: impl FnOnce(&mut ProgramBuilder) -> crate::Result<T>,
    ) -> crate::Result<T> {
        self.sets.read(self.target, program, resolver, ctx, read)
    }
}

impl RowSubqueries {
    fn read<T>(
        &mut self,
        target: Option<ast::TableInternalId>,
        program: &mut ProgramBuilder,
        resolver: &Resolver,
        ctx: &InsertEmitCtx,
        read: impl FnOnce(&mut ProgramBuilder) -> crate::Result<T>,
    ) -> crate::Result<T> {
        let (Some(target), false) = (target, self.planned.is_empty()) else {
            return read(program);
        };
        // The cursor stands on the conflicting row.
        let row = [(CursorKey::table(target), ctx.cursor_id)];
        program.with_cursor_overrides(&row, |program| {
            for (subquery, reads_excluded) in &mut self.planned {
                let end = program.allocate_label();
                if *reads_excluded {
                    program.emit_insn(Insn::ResetOnce { region_end: end });
                }
                super::without_rowid::emit_write_subqueries(
                    program,
                    resolver,
                    std::slice::from_mut(subquery),
                    false,
                    ctx.database_id,
                    &ctx.table.name,
                )?;
                program.preassign_label_to_next_insn(end);
            }
            read(program)
        })
    }
}

/// The name by which a DO UPDATE reads the row that was to be inserted.
const EXCLUDED: &str = "excluded";

fn pg_ambiguous_excluded_err() -> crate::LimboError {
    crate::LimboError::Postgres {
        sqlstate: "42P09",
        message: "table reference \"excluded\" is ambiguous".to_string(),
    }
}

/// Which row a qualifier in a DO UPDATE names.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UpsertNamespace {
    /// The conflicting row.
    Target,
    /// The row that was to be inserted.
    Excluded,
    /// PostgreSQL 19: the target is itself named `excluded` (SQLSTATE 42P09).
    AmbiguousExcluded,
    /// Neither row.
    Other,
}

/// The names by which a DO UPDATE reads its two rows, shared by every UPSERT path (rowid, WITHOUT
/// ROWID, their subqueries, and `Insn::BulkInsert`). SQLite 3.54.1 matches ASCII
/// case-insensitively and lets the target shadow `excluded`; PostgreSQL 19
/// (`scanNameSpaceForRefname`) matches canonical identifiers exactly and refuses a target named
/// `excluded` with SQLSTATE 42P09. Neither lets `excluded` take a schema.
#[derive(Debug)]
pub(crate) struct UpsertNamespaceMode {
    is_postgres: bool,
    /// The target's alias, canonical under PostgreSQL.
    alias: Option<String>,
    /// The target's own name: [`BTreeTable::pg_name`] under PostgreSQL, else [`BTreeTable::name`].
    table: String,
    /// The schema the target lives in: `main`, `temp` or an attached database's name.
    database: String,
}

impl UpsertNamespaceMode {
    pub(crate) fn new(
        is_postgres: bool,
        table: &BTreeTable,
        alias: Option<&ast::Name>,
        database: String,
    ) -> Self {
        let canonical = |name: &ast::Name| {
            if is_postgres {
                crate::schema::pg_canonical_ident(name).into_owned()
            } else {
                name.as_str().to_owned()
            }
        };
        Self {
            is_postgres,
            alias: alias.map(canonical),
            table: if is_postgres {
                table.pg_name.clone()
            } else {
                table.name.clone()
            },
            database,
        }
    }

    fn names(&self, name: &ast::Name, canonical: &str) -> bool {
        if self.is_postgres {
            crate::schema::pg_canonical_ident(name) == canonical
        } else {
            name.as_str().eq_ignore_ascii_case(canonical)
        }
    }

    /// The name the target is read by: its alias, or its own name when it has none.
    fn target(&self) -> &str {
        self.alias.as_deref().unwrap_or(&self.table)
    }

    /// SQLite 3.54.1: a target read by the name `excluded` hides the row to insert.
    fn shadows_excluded(&self) -> bool {
        !self.is_postgres && self.target().eq_ignore_ascii_case(EXCLUDED)
    }

    /// Whether the target's name or alias may be read as `excluded`; `Insn::BulkInsert` leaves
    /// such a statement to this module.
    pub(crate) fn target_may_collide_excluded(&self) -> bool {
        if self.is_postgres {
            self.target() == EXCLUDED
        } else {
            self.target().eq_ignore_ascii_case(EXCLUDED)
        }
    }

    /// What `ns.col` names; `excluded` only where the DO UPDATE can read it.
    pub(crate) fn classify(&self, ns: &ast::Name, allow_excluded: bool) -> UpsertNamespace {
        let is_target = self.names(ns, self.target());
        let is_excluded = allow_excluded && self.names(ns, EXCLUDED);
        match (is_target, is_excluded) {
            (true, true) if self.is_postgres => UpsertNamespace::AmbiguousExcluded,
            (true, _) => UpsertNamespace::Target,
            (false, true) => UpsertNamespace::Excluded,
            (false, false) => UpsertNamespace::Other,
        }
    }

    /// What `schema.ns.col` names: only the target in its own schema (PostgreSQL's `public`
    /// being `main`, and `pg_temp` being `temp`). SQLite 3.54.1 reads it there by its alias, or by
    /// its name when it has none; PostgreSQL 19 only by its own name, as an alias takes no schema
    /// there.
    pub(crate) fn classify_doubly_qualified(
        &self,
        schema: &ast::Name,
        ns: &ast::Name,
    ) -> UpsertNamespace {
        let in_database = self.names_database(schema, &self.database);
        let names_target = if self.is_postgres {
            self.alias.is_none() && self.names(ns, &self.table)
        } else {
            self.names(ns, self.target())
        };
        if in_database && names_target {
            UpsertNamespace::Target
        } else {
            UpsertNamespace::Other
        }
    }

    /// Whether `schema` names `database` (`main`, `temp` or an attached database's name), as
    /// PostgreSQL's `public` names `main` and its `pg_temp` names `temp`.
    fn names_database(&self, schema: &ast::Name, database: &str) -> bool {
        let pg_schema = match database {
            "main" => Some("public"),
            "temp" => Some("pg_temp"),
            _ => None,
        };
        self.names(schema, database)
            || (self.is_postgres && pg_schema.is_some_and(|pg| self.names(schema, pg)))
    }

    /// What a column reference names, when it is qualified.
    pub(crate) fn classify_expr(
        &self,
        expr: &ast::Expr,
        allow_excluded: bool,
    ) -> Option<UpsertNamespace> {
        match expr {
            ast::Expr::Qualified(ns, _) => Some(self.classify(ns, allow_excluded)),
            ast::Expr::DoublyQualified(schema, ns, _) => {
                Some(self.classify_doubly_qualified(schema, ns))
            }
            _ => None,
        }
    }

    /// PostgreSQL 19: `ns` spells the target's name in another case and is not `excluded`, so it
    /// names no table unless something in scope is called so.
    fn misspells_target(&self, ns: &ast::Name) -> bool {
        self.is_postgres
            && !self.names(ns, self.target())
            && !self.names(ns, EXCLUDED)
            && ns.as_str().eq_ignore_ascii_case(self.target())
    }

    /// Whether `a` and `b` are one identifier under the dialect.
    fn same(&self, a: &ast::Name, b: &ast::Name) -> bool {
        if self.is_postgres {
            crate::schema::pg_canonical_ident(a) == crate::schema::pg_canonical_ident(b)
        } else {
            a.as_str().eq_ignore_ascii_case(b.as_str())
        }
    }

    /// Whether `ns`, in any case, spells the target's name, its alias or `excluded`: a schema
    /// before it names no row of the DO UPDATE there but where [`Self::classify_doubly_qualified`]
    /// says so.
    fn spells_a_row(&self, ns: &ast::Name) -> bool {
        [self.table.as_str(), self.target(), EXCLUDED]
            .iter()
            .any(|name| ns.as_str().eq_ignore_ascii_case(name))
    }

    /// Whether a FROM at `scope`, or at a SELECT around it, names `ns` (as a table of `schema`,
    /// where the reference gives one).
    fn in_from(
        &self,
        scopes: &[Scope],
        scope: usize,
        schema: Option<&ast::Name>,
        ns: &ast::Name,
    ) -> bool {
        let mut at = Some(scope);
        while let Some(found) = at.and_then(|index| scopes.get(index)) {
            if let ScopeNames::From(names) = &found.names {
                let names_ns = |table: &FromName| {
                    self.same(&table.name, ns)
                        && match (schema, &table.source) {
                            (None, _) => true,
                            (Some(schema), FromSource::Stored(database)) => {
                                self.names_database(schema, database)
                            }
                            (Some(_), FromSource::SchemaLess) => false,
                        }
                };
                if names.iter().any(names_ns) {
                    return true;
                }
            }
            at = found.parent;
        }
        false
    }

    /// Whether a WITH at `scope`, or around it, defines a CTE named `name`.
    fn names_cte(&self, scopes: &[Scope], scope: usize, name: &ast::Name) -> bool {
        let mut at = Some(scope);
        while let Some(found) = at.and_then(|index| scopes.get(index)) {
            if let ScopeNames::With(ctes) = &found.names {
                if ctes.iter().any(|cte| self.same(cte, name)) {
                    return true;
                }
            }
            at = found.parent;
        }
        false
    }

    /// The names `tables`, of one FROM at `around` as [`from_tables`] gives them, give what they
    /// read. A parenthesized join gives its alias and its own tables' names, which PostgreSQL
    /// 19 hides behind an alias; parentheses around one table give it their alias, or none (as
    /// the planner's `replace_select_table_alias` does).
    fn names_in_from<'t>(
        &self,
        tables: impl Iterator<Item = &'t ast::SelectTable>,
        scopes: &[Scope],
        around: usize,
        rows: &DoUpdateRows<'_>,
    ) -> Vec<FromName> {
        let schema_less = |alias: &ast::As| FromName {
            source: FromSource::SchemaLess,
            name: alias.name().clone(),
        };
        let mut names = Vec::new();
        // Each table beside the alias parentheses around it give it, where they do.
        let mut pending: Vec<(&ast::SelectTable, Option<Option<&ast::As>>)> =
            tables.map(|table| (table, None)).collect();
        while let Some((table, parenthesized)) = pending.pop() {
            match table {
                ast::SelectTable::Table(name, alias, _) => {
                    let alias = parenthesized.unwrap_or(alias.as_ref());
                    let source = match alias {
                        // PostgreSQL 19 (`refnameNamespaceItem`): an alias takes no schema.
                        Some(_) if self.is_postgres => FromSource::SchemaLess,
                        _ if name.db_name.is_none()
                            && self.names_cte(scopes, around, &name.name) =>
                        {
                            FromSource::SchemaLess
                        }
                        _ => {
                            (rows.database)(name).map_or(FromSource::SchemaLess, FromSource::Stored)
                        }
                    };
                    let name = alias.map_or(&name.name, ast::As::name).clone();
                    names.push(FromName { source, name });
                }
                ast::SelectTable::TableCall(name, _, alias) => {
                    let alias = parenthesized.unwrap_or(alias.as_ref());
                    // SQLite 3.54.1 reads a table-valued function from `main`
                    // (`sqlite3VtabEponymousTableInit`), or from the database of the virtual
                    // table it calls; PostgreSQL 19 gives a function's range table entry no
                    // schema.
                    let source = if self.is_postgres {
                        FromSource::SchemaLess
                    } else {
                        FromSource::Stored((rows.database)(name).unwrap_or_else(|| "main".into()))
                    };
                    names.push(FromName {
                        source,
                        name: alias.map_or(&name.name, ast::As::name).clone(),
                    });
                }
                ast::SelectTable::Select { alias, .. } => {
                    names.extend(parenthesized.unwrap_or(alias.as_ref()).map(schema_less));
                }
                ast::SelectTable::Sub(inner, alias) => {
                    let alias = parenthesized.unwrap_or(alias.as_ref());
                    if inner.joins.is_empty() {
                        pending.push((&inner.select, Some(alias)));
                    } else {
                        names.extend(alias.map(schema_less));
                        if !(self.is_postgres && alias.is_some()) {
                            pending.extend(from_tables(inner).map(|table| (table, None)));
                        }
                    }
                }
            }
        }
        names
    }

    /// Puts `excluded`'s registers in the place of `excluded.*` within a DO UPDATE's subquery,
    /// and [`TARGET_IN_SUBQUERY`] in the place of the target's name, but where a FROM in scope
    /// names a table so. As SQLite 3.54.1 and PostgreSQL 19 do, a qualifier names the table of
    /// the innermost SELECT whose own FROM names it; a CTE's body, a parenthesized join and a
    /// derived table see the SELECTs around theirs, never their siblings' FROM, but a LATERAL
    /// derived table, which sees the tables before it, and the tables before the parenthesized
    /// join it is within. SQLite 3.54.1 resolves LIMIT and OFFSET with no name in scope, not
    /// even within their subqueries, so they are left as written; PostgreSQL 19 names their
    /// columns as its ORDER BY's, and refuses those of their own SELECT's FROM
    /// (`checkExprIsVarFree`). Under PostgreSQL 19 an ON sees only the join it ends
    /// (`transformJoinOnClause`), a function's arguments only the tables before it, as a
    /// LATERAL derived table's, and a CTE of a WITH that is not RECURSIVE only the CTEs before
    /// it.
    fn rewrite_subquery(
        &self,
        select: &mut ast::Select,
        rows: &DoUpdateRows<'_>,
        found: &mut bool,
    ) -> crate::Result<()> {
        let mut scopes = vec![Scope {
            parent: None,
            names: ScopeNames::With(rows.ctes.to_vec()),
        }];
        let mut stack = vec![(ScopeNode::Select(select), 0)];
        while let Some((node, scope)) = stack.pop() {
            match node {
                ScopeNode::Select(ast::Select {
                    with,
                    body,
                    order_by,
                    limit,
                }) => {
                    let scope = match with {
                        Some(with) => {
                            // SQLite 3.54.1 and PostgreSQL 19's WITH RECURSIVE: each CTE sees
                            // every CTE of its WITH. PostgreSQL 19's other WITH: each sees those
                            // before it, as each CTE's scope holds its name alone, around the
                            // next one's body.
                            let every = !self.is_postgres || with.recursive;
                            let mut sees = scope;
                            if every {
                                sees = scopes.len();
                                scopes.push(Scope {
                                    parent: Some(scope),
                                    names: ScopeNames::With(
                                        with.ctes.iter().map(|cte| cte.tbl_name.clone()).collect(),
                                    ),
                                });
                            }
                            for cte in &mut with.ctes {
                                let name = (!every).then(|| cte.tbl_name.clone());
                                stack.push((ScopeNode::Select(&mut cte.select), sees));
                                if let Some(name) = name {
                                    let next = scopes.len();
                                    scopes.push(Scope {
                                        parent: Some(sees),
                                        names: ScopeNames::With(vec![name]),
                                    });
                                    sees = next;
                                }
                            }
                            sees
                        }
                        None => scope,
                    };
                    let ast::SelectBody {
                        select: first,
                        compounds,
                    } = body;
                    let compound = !compounds.is_empty();
                    let first = self.push_arm(first, scope, &mut scopes, &mut stack, rows);
                    for arm in compounds {
                        self.push_arm(&mut arm.select, scope, &mut scopes, &mut stack, rows);
                    }
                    let order_scope = if compound { scope } else { first };
                    for term in order_by {
                        stack.push((ScopeNode::Expr(&mut term.expr), order_scope));
                    }
                    // PostgreSQL 19 (`transformLimitClause`) names a LIMIT's columns as its
                    // ORDER BY's, then refuses those of its own SELECT (`checkExprIsVarFree`).
                    if let (true, Some(ast::Limit { expr, offset })) = (self.is_postgres, limit) {
                        let limit = push_scope(&mut scopes, order_scope, ScopeNames::Limit);
                        stack.push((ScopeNode::Expr(expr), limit));
                        stack.extend(offset.as_deref_mut().map(|e| (ScopeNode::Expr(e), limit)));
                    }
                }
                ScopeNode::From(from, lateral_around) => {
                    let around = scopes
                        .get(scope)
                        .and_then(|found| found.parent)
                        .unwrap_or(scope);
                    let lateral = from_tables(from).any(|table| {
                        matches!(table, ast::SelectTable::Select { lateral: true, .. })
                    });
                    // What a LATERAL derived table, and under PostgreSQL 19 a function's
                    // arguments, see: the tables before it, each a scope around the next.
                    let mut before = lateral_around;
                    // PostgreSQL 19: what an ON sees, the tables of the join it ends since the
                    // last comma.
                    let mut join = around;
                    for (operator, table, constraint) in from_tables_mut(from) {
                        let names = if lateral || self.is_postgres {
                            self.names_in_from(std::iter::once(&*table), &scopes, around, rows)
                        } else {
                            Vec::new()
                        };
                        if self.is_postgres {
                            if let Some(ast::JoinOperator::Comma) = operator {
                                join = around;
                            }
                            join = push_scope(&mut scopes, join, ScopeNames::From(names.clone()));
                        }
                        if let Some(ast::JoinConstraint::On(on)) = constraint {
                            let sees = if self.is_postgres { join } else { scope };
                            stack.push((ScopeNode::Expr(on), sees));
                        }
                        match table {
                            ast::SelectTable::Table(..) => {}
                            ast::SelectTable::TableCall(_, args, _) => {
                                // PostgreSQL 19 reads a function in FROM as LATERAL.
                                let sees = if self.is_postgres { before } else { scope };
                                stack.extend(
                                    args.iter_mut().map(|arg| (ScopeNode::Expr(arg), sees)),
                                );
                            }
                            ast::SelectTable::Select {
                                select,
                                lateral: true,
                                ..
                            } => stack.push((ScopeNode::Select(select), before)),
                            ast::SelectTable::Select {
                                select,
                                lateral: false,
                                ..
                            } => stack.push((ScopeNode::Select(select), around)),
                            ast::SelectTable::Sub(inner, _) => {
                                // A parenthesized join is a SELECT of its own, as the planner
                                // makes it: its ON clauses see its own tables and the SELECTs
                                // around, never its siblings; its LATERAL derived tables also
                                // see the tables before it.
                                let at = if holds_join(inner) {
                                    let names = self.names_in_from(
                                        from_tables(inner),
                                        &scopes,
                                        around,
                                        rows,
                                    );
                                    push_scope(&mut scopes, around, ScopeNames::From(names))
                                } else {
                                    scope
                                };
                                stack.push((ScopeNode::From(inner, before), at));
                            }
                        }
                        if !names.is_empty() {
                            before = push_scope(&mut scopes, before, ScopeNames::From(names));
                        }
                    }
                }
                ScopeNode::Window(ast::Window {
                    partition_by,
                    order_by,
                    frame_clause,
                    ..
                }) => {
                    stack.extend(partition_by.iter_mut().map(|e| (ScopeNode::Expr(e), scope)));
                    stack.extend(
                        order_by
                            .iter_mut()
                            .map(|term| (ScopeNode::Expr(&mut term.expr), scope)),
                    );
                    if let Some(ast::FrameClause { start, end, .. }) = frame_clause {
                        for bound in std::iter::once(start).chain(end.as_mut()) {
                            match bound {
                                ast::FrameBound::Following(e) | ast::FrameBound::Preceding(e) => {
                                    stack.push((ScopeNode::Expr(e), scope));
                                }
                                ast::FrameBound::CurrentRow
                                | ast::FrameBound::UnboundedFollowing
                                | ast::FrameBound::UnboundedPreceding => {}
                            }
                        }
                    }
                }
                ScopeNode::Expr(expr) => {
                    self.rewrite_subquery_ref(expr, &scopes, scope, rows, found)?;
                    push_expr_children(expr, scope, &mut stack);
                }
                ScopeNode::Column(expr, alias) => {
                    // SQLite 3.54.1 names the column of `SELECT excluded.v` `v`, where the parser
                    // names an unaliased column by its text and a register has no name.
                    let column = match (&*expr, &*alias) {
                        (
                            ast::Expr::Qualified(_, column),
                            None | Some(ast::As::ImplicitColumnName(_)),
                        ) => Some(column.clone()),
                        _ => None,
                    };
                    self.rewrite_subquery_ref(expr, &scopes, scope, rows, found)?;
                    if let (Some(column), ast::Expr::Register(_)) = (column, &*expr) {
                        *alias = Some(ast::As::ImplicitColumnName(column));
                    }
                    push_expr_children(expr, scope, &mut stack);
                }
            }
        }
        Ok(())
    }

    /// Pushes what `arm` reads, at the scope of its own FROM, which it returns.
    fn push_arm<'a>(
        &self,
        arm: &'a mut ast::OneSelect,
        around: usize,
        scopes: &mut Vec<Scope>,
        stack: &mut Vec<(ScopeNode<'a>, usize)>,
        rows: &DoUpdateRows<'_>,
    ) -> usize {
        match arm {
            ast::OneSelect::Values(values) => {
                stack.extend(
                    values
                        .iter_mut()
                        .flatten()
                        .map(|e| (ScopeNode::Expr(e), around)),
                );
                around
            }
            ast::OneSelect::Select {
                columns,
                from,
                where_clause,
                group_by,
                window_clause,
                ..
            } => {
                let names = match from {
                    Some(from) => self.names_in_from(from_tables(from), scopes, around, rows),
                    None => Vec::new(),
                };
                let scope = scopes.len();
                scopes.push(Scope {
                    parent: Some(around),
                    names: ScopeNames::From(names),
                });
                for column in columns {
                    match column {
                        ast::ResultColumn::Expr(e, alias) => {
                            stack.push((ScopeNode::Column(e, alias), scope));
                        }
                        ast::ResultColumn::Star | ast::ResultColumn::TableStar(_) => {}
                    }
                }
                if let Some(from) = from {
                    stack.push((ScopeNode::From(from, around), scope));
                }
                if let Some(e) = where_clause {
                    stack.push((ScopeNode::Expr(e), scope));
                }
                if let Some(ast::GroupBy { exprs, having }) = group_by {
                    stack.extend(exprs.iter_mut().map(|e| (ScopeNode::Expr(e), scope)));
                    if let Some(e) = having {
                        stack.push((ScopeNode::Expr(e), scope));
                    }
                }
                for def in window_clause {
                    stack.push((ScopeNode::Window(&mut def.window), scope));
                }
                scope
            }
        }
    }

    /// Rewrites `expr` where it is `ns.col` or `schema.ns.col` naming a row of the DO UPDATE from
    /// within its subquery at `scope`.
    fn rewrite_subquery_ref(
        &self,
        expr: &mut ast::Expr,
        scopes: &[Scope],
        scope: usize,
        rows: &DoUpdateRows<'_>,
        found: &mut bool,
    ) -> crate::Result<()> {
        match expr {
            ast::Expr::Qualified(ns, column) => {
                if self.in_from(scopes, scope, None, ns) {
                    return Ok(());
                }
                if self.misspells_target(ns) {
                    bail_parse_error!("no such column: {}.{}", ns.as_str(), column.as_str());
                }
                match self.classify(ns, rows.allow_excluded) {
                    UpsertNamespace::AmbiguousExcluded => return Err(pg_ambiguous_excluded_err()),
                    UpsertNamespace::Excluded => {
                        *expr = (rows.excluded)(column.as_str())?;
                        *found = true;
                    }
                    UpsertNamespace::Target if !in_limit(scopes, scope) => {
                        *expr = (rows.target)(ns.as_str(), column)?;
                    }
                    UpsertNamespace::Target | UpsertNamespace::Other => {}
                }
            }
            ast::Expr::DoublyQualified(schema, ns, column) => {
                if self.in_from(scopes, scope, Some(schema), ns) {
                    return Ok(());
                }
                match self.classify_doubly_qualified(schema, ns) {
                    UpsertNamespace::Target if in_limit(scopes, scope) => {}
                    UpsertNamespace::Target => {
                        let qualifier = format!("{}.{}", schema.as_str(), ns.as_str());
                        *expr = (rows.target)(&qualifier, column)?;
                    }
                    UpsertNamespace::Excluded
                    | UpsertNamespace::AmbiguousExcluded
                    | UpsertNamespace::Other => {
                        if self.spells_a_row(ns) {
                            bail_parse_error!(
                                "no such column: {}.{}.{}",
                                schema.as_str(),
                                ns.as_str(),
                                column.as_str()
                            );
                        }
                    }
                }
            }
            _ => {}
        }
        Ok(())
    }
}

/// The name a DO UPDATE's subqueries read the conflicting row by. No SQL identifier spells it, so
/// no table of a subquery's own FROM is taken for the target, nor the target for one of them.
const TARGET_IN_SUBQUERY: &str = "\u{1}upsert target";

/// How a DO UPDATE's subquery reads its two rows.
struct DoUpdateRows<'r> {
    /// Whether `excluded` names the row to insert: not where SQLite 3.54.1 lets the target hide it.
    allow_excluded: bool,
    /// `excluded.col`: the register holding `col` of the row to insert.
    excluded: &'r dyn Fn(&str) -> crate::Result<ast::Expr>,
    /// `qualifier.col` naming the target: `col` of the conflicting row, refused by `qualifier`
    /// where the target has no such column.
    target: &'r dyn Fn(&str, &ast::Name) -> crate::Result<ast::Expr>,
    /// The database a FROM's table is read from, as the planner resolves it: `main`, `temp` or
    /// an attached database's name; none where no database holds it.
    database: &'r dyn Fn(&ast::QualifiedName) -> Option<String>,
    /// The CTEs of the statement's WITH that the subqueries read, which a FROM names before any
    /// stored table.
    ctes: &'r [ast::Name],
}

/// What one SELECT's FROM, or one WITH, names, and the scope around it.
struct Scope {
    parent: Option<usize>,
    names: ScopeNames,
}

enum ScopeNames {
    /// The tables a SELECT's FROM names.
    From(Vec<FromName>),
    /// The CTEs a WITH defines.
    With(Vec<ast::Name>),
    /// A LIMIT or OFFSET, which the planner's `parse_limit` binds with no table in scope: the
    /// conflicting row is not read within it, so its name is left as written there.
    Limit,
}

/// Whether `scope` lies within a LIMIT or OFFSET.
fn in_limit(scopes: &[Scope], scope: usize) -> bool {
    std::iter::successors(scopes.get(scope), |found| {
        found.parent.and_then(|parent| scopes.get(parent))
    })
    .any(|found| matches!(found.names, ScopeNames::Limit))
}

/// A name a FROM reads one of its tables by.
#[derive(Clone)]
struct FromName {
    source: FromSource,
    name: ast::Name,
}

/// Whether `schema.name.col` may read a FROM's table.
#[derive(Clone)]
enum FromSource {
    /// A table or view of this database: `main`, `temp` or an attached database's name.
    Stored(String),
    /// A CTE, a derived table, a parenthesized join's alias, a table-valued function, or under
    /// PostgreSQL 19 an aliased table: no schema names it.
    SchemaLess,
}

/// Pushes a scope naming `names` around `parent`, and returns it.
fn push_scope(scopes: &mut Vec<Scope>, parent: usize, names: ScopeNames) -> usize {
    let scope = scopes.len();
    scopes.push(Scope {
        parent: Some(parent),
        names,
    });
    scope
}

/// What is left to walk of a DO UPDATE's subquery.
enum ScopeNode<'a> {
    Select(&'a mut ast::Select),
    /// A FROM, beside what its LATERAL derived tables see past its own tables: the tables before
    /// the parenthesized join it is, where it is one.
    From(&'a mut ast::FromClause, usize),
    Window(&'a mut ast::Window),
    Expr(&'a mut ast::Expr),
    /// A result column, beside its alias.
    Column(&'a mut ast::Expr, &'a mut Option<ast::As>),
}

/// The tables of `from`, left to right, as the planner's `parse_from` reads them after SQLite
/// 3.54.1's `parse.y`: parentheses with no alias around its leading tables are dropped, keeping
/// the aliases within, and the joins they held come before the joins after them.
fn from_tables(from: &ast::FromClause) -> impl Iterator<Item = &ast::SelectTable> {
    let mut groups = vec![from];
    let mut first = &*from.select;
    while let ast::SelectTable::Sub(inner, None) = first {
        groups.push(inner);
        first = &*inner.select;
    }
    std::iter::once(first).chain(
        groups
            .into_iter()
            .rev()
            .flat_map(|group| group.joins.iter().map(|join| &*join.table)),
    )
}

/// One table of a FROM, beside the operator and constraint joining it: none for the first.
type FromEntry<'f> = (
    Option<&'f ast::JoinOperator>,
    &'f mut ast::SelectTable,
    Option<&'f mut ast::JoinConstraint>,
);

/// [`from_tables`], each table beside the operator and constraint joining it.
fn from_tables_mut(from: &mut ast::FromClause) -> Vec<FromEntry<'_>> {
    let mut groups = Vec::new();
    let mut from = from;
    let first = loop {
        let ast::FromClause { select, joins } = from;
        groups.push(joins);
        match unaliased_group(select) {
            Ok(inner) => from = inner,
            Err(first) => break first,
        }
    };
    std::iter::once((None, first, None))
        .chain(groups.into_iter().rev().flat_map(|joins| {
            joins.iter_mut().map(|join| {
                (
                    Some(&join.operator),
                    &mut *join.table,
                    join.constraint.as_mut(),
                )
            })
        }))
        .collect()
}

/// Whether `from`, or the FROM within parentheses with no alias that are all it holds, joins
/// tables: a parenthesized join.
fn holds_join(from: &ast::FromClause) -> bool {
    let mut from = from;
    loop {
        if !from.joins.is_empty() {
            return true;
        }
        match &*from.select {
            ast::SelectTable::Sub(inner, None) => from = inner,
            _ => return false,
        }
    }
}

/// The FROM within parentheses with no alias around `table`, or `table` where it is none.
fn unaliased_group(
    table: &mut ast::SelectTable,
) -> Result<&mut ast::FromClause, &mut ast::SelectTable> {
    match table {
        ast::SelectTable::Sub(inner, None) => Ok(inner),
        table => Err(table),
    }
}

/// Pushes the expressions and subqueries directly within `expr`.
fn push_expr_children<'a>(
    expr: &'a mut ast::Expr,
    scope: usize,
    stack: &mut Vec<(ScopeNode<'a>, usize)>,
) {
    use ast::Expr;
    let mut exprs: smallvec::SmallVec<[&'a mut Expr; 4]> = smallvec::SmallVec::new();
    match expr {
        Expr::Between {
            lhs, start, end, ..
        } => exprs.extend([lhs, start, end].map(|e| &mut **e)),
        Expr::Binary(lhs, _, rhs) => exprs.extend([lhs, rhs].map(|e| &mut **e)),
        Expr::Case {
            base,
            when_then_pairs,
            else_expr,
        } => {
            exprs.extend(base.as_deref_mut());
            for (when, then) in when_then_pairs {
                exprs.push(when);
                exprs.push(then);
            }
            exprs.extend(else_expr.as_deref_mut());
        }
        Expr::Cast { expr: e, .. }
        | Expr::Collate(e, _)
        | Expr::IsNull(e)
        | Expr::NotNull(e)
        | Expr::Unary(_, e)
        | Expr::FieldAccess { base: e, .. } => exprs.push(e),
        Expr::Exists(select) | Expr::Subquery(select) => {
            stack.push((ScopeNode::Select(select), scope));
        }
        Expr::InSelect { lhs, rhs, .. } => {
            exprs.push(lhs);
            stack.push((ScopeNode::Select(rhs), scope));
        }
        Expr::FunctionCall {
            args,
            order_by,
            within_group,
            filter_over,
            ..
        } => {
            exprs.extend(args.iter_mut().map(|e| &mut **e));
            exprs.extend(
                order_by
                    .iter_mut()
                    .chain(within_group.iter_mut())
                    .map(|term| &mut *term.expr),
            );
            push_function_tail(filter_over, scope, &mut exprs, stack);
        }
        Expr::FunctionCallStar { filter_over, .. } => {
            push_function_tail(filter_over, scope, &mut exprs, stack);
        }
        Expr::MergedColumn(list) | Expr::Parenthesized(list) | Expr::Array { elements: list } => {
            exprs.extend(list.iter_mut().map(|e| &mut **e));
        }
        Expr::InList { lhs, rhs, .. } => {
            exprs.push(lhs);
            exprs.extend(rhs.iter_mut().map(|e| &mut **e));
        }
        Expr::InTable { lhs, args, .. } => {
            exprs.push(lhs);
            exprs.extend(args.iter_mut().map(|e| &mut **e));
        }
        Expr::Like {
            lhs, rhs, escape, ..
        } => {
            exprs.extend([lhs, rhs].map(|e| &mut **e));
            exprs.extend(escape.as_deref_mut());
        }
        Expr::Raise(_, e) | Expr::SubqueryResult { lhs: e, .. } => exprs.extend(e.as_deref_mut()),
        Expr::Subscript { base, index } => exprs.extend([base, index].map(|e| &mut **e)),
        Expr::Register(_)
        | Expr::TriggerRegister(..)
        | Expr::DoublyQualified(..)
        | Expr::Id(_)
        | Expr::Column { .. }
        | Expr::RowId { .. }
        | Expr::Literal(_)
        | Expr::Name(_)
        | Expr::Qualified(..)
        | Expr::Variable(_)
        | Expr::Default => {}
    }
    stack.extend(exprs.into_iter().map(|e| (ScopeNode::Expr(e), scope)));
}

/// Pushes a function's FILTER and its OVER's window.
fn push_function_tail<'a>(
    tail: &'a mut ast::FunctionTail,
    scope: usize,
    exprs: &mut smallvec::SmallVec<[&'a mut ast::Expr; 4]>,
    stack: &mut Vec<(ScopeNode<'a>, usize)>,
) {
    let ast::FunctionTail {
        filter_clause,
        over_clause,
    } = tail;
    exprs.extend(filter_clause.as_deref_mut());
    if let Some(over) = over_clause {
        match &mut **over {
            ast::Over::Window(window) => stack.push((ScopeNode::Window(window), scope)),
            ast::Over::Name(_) => {}
        }
    }
}

fn subquery_of(expr: &mut ast::Expr) -> Option<&mut ast::Select> {
    match expr {
        ast::Expr::Exists(select)
        | ast::Expr::Subquery(select)
        | ast::Expr::InSelect { rhs: select, .. } => Some(select),
        _ => None,
    }
}

/// Binds a name of the conflicting row's column or rowid on an IN's left to `row`, that row's
/// table where the IN is planned, so the IN compares by the column's affinity and collation as
/// `x IN (SELECT y)` compares `x = y` (datatype3.html §4.2, §7.1). `excluded.*` keeps its name:
/// SQLite 3.54.1 reads it as a register (resolve.c lookupName), which has neither.
/// [`rewrite_expr_to_registers`] reads a bound column from the row's registers.
fn bind_row_column(
    expr: &mut ast::Expr,
    table: &BTreeTable,
    row: ast::TableInternalId,
    namespaces: &UpsertNamespaceMode,
    allow_excluded: bool,
) {
    let names_row = match expr {
        ast::Expr::Id(_) => true,
        ast::Expr::Qualified(..) | ast::Expr::DoublyQualified(..) => {
            namespaces.classify_expr(expr, allow_excluded) == Some(UpsertNamespace::Target)
        }
        _ => false,
    };
    let (
        true,
        ast::Expr::Id(name)
        | ast::Expr::Qualified(_, name)
        | ast::Expr::DoublyQualified(_, _, name),
    ) = (names_row, &*expr)
    else {
        return;
    };
    let name = normalize_ident(name.as_str());
    *expr = match table.get_column(&name) {
        Some((column, def)) => ast::Expr::Column {
            database: None,
            table: row,
            column,
            is_rowid_alias: def.is_rowid_alias(),
        },
        None if table.has_rowid && ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&name)) => {
            ast::Expr::RowId {
                database: None,
                table: row,
            }
        }
        None => return,
    };
}

/// Emit the bytecode to implement the `DO UPDATE` arm of an UPSERT.
///
/// This routine is entered after the caller has determined that an INSERT
/// would violate a UNIQUE/PRIMARY KEY constraint and that the user requested
/// `ON CONFLICT ... DO UPDATE`.
///
/// High-level flow:
/// 1. Seek to the conflicting row by rowid and load the current row snapshot
///    into a contiguous set of registers.
/// 2. Optionally duplicate CURRENT into BEFORE* (for index rebuild and CDC).
/// 3. Copy CURRENT into NEW, then evaluate SET expressions into NEW,
///    with all references to the target table columns rewritten to read from
///    the CURRENT registers (per SQLite semantics).
/// 4. Convert NEW to its columns' types (if STRICT, check them), and run the BEFORE UPDATE
///    triggers, which see it.
/// 5. Enforce NOT NULL and CHECK constraints on the NEW the triggers left.
/// 6. Rebuild indexes (delete keys using BEFORE, insert keys using NEW).
/// 7. Rewrite the table row payload at the same rowid with NEW.
/// 8. Emit CDC rows and RETURNING output if requested.
/// 9. Jump to `row_done_label`.
///
/// Semantics reference: https://sqlite.org/lang_upsert.html
/// Column references in the DO UPDATE expressions refer to the original
/// (unchanged) row. To refer to would-be inserted values, use `excluded.x`.
#[allow(clippy::too_many_arguments)]
pub fn emit_upsert(
    program: &mut ProgramBuilder,
    table: &Table,
    ctx: &InsertEmitCtx,
    insertion: &Insertion,
    set_pairs: &mut [(usize, Box<ast::Expr>)],
    where_clause: &mut Option<Box<ast::Expr>>,
    resolver: &mut Resolver,
    returning: &mut [ResultSetColumn],
    connection: &Arc<Connection>,
    table_references: &mut TableReferences,
    namespaces: &UpsertNamespaceMode,
    subqueries: &mut DoUpdateSubqueries,
) -> crate::Result<()> {
    if !ctx.table.has_rowid {
        if ctx.pg_upsert_tracking == super::insert::PgUpsertTracking::WithoutRowid {
            program.emit_insn(Insn::PgUpsertRowid {
                rowid_reg: ctx.cursor_id,
                op: crate::vdbe::insn::PgUpsertRowidOp::CheckWithoutRowidCursor,
            });
        }
        return super::without_rowid::emit_upsert(
            program,
            table,
            ctx,
            insertion,
            set_pairs,
            where_clause,
            resolver,
            returning,
            connection,
            table_references,
            namespaces,
            subqueries,
        );
    }
    // Seek & snapshot CURRENT
    program.emit_insn(Insn::SeekRowid {
        cursor_id: ctx.cursor_id,
        src_reg: ctx.conflict_rowid_reg,
        target_pc: ctx.loop_labels.row_done,
    });
    // PostgreSQL 19 ExecOnConflictUpdate checks TM_SelfModified before evaluating DO UPDATE WHERE.
    if ctx.pg_upsert_tracking == super::insert::PgUpsertTracking::Rowid {
        program.emit_insn(Insn::PgUpsertRowid {
            rowid_reg: ctx.conflict_rowid_reg,
            op: crate::vdbe::insn::PgUpsertRowidOp::CheckUnmodified,
        });
    }
    let num_cols = ctx.table.columns().len();
    let layout = ctx.table.column_layout()?;

    let table_ref_id = table_references
        .joined_tables()
        .first()
        .expect("upsert must have a target table")
        .internal_id;
    let current_start = program.alloc_registers(num_cols);
    for i in 0..num_cols {
        let col = &table.columns()[i];
        let reg = layout.to_register(current_start, i);
        emit_table_column(
            program,
            ctx.cursor_id,
            table_ref_id,
            table_references,
            col,
            i,
            reg,
            resolver,
        )?;
    }

    // BEFORE for index maintenance / CDC
    let before_start = if ctx.cdc_table.is_some() || !ctx.idx_cursors.is_empty() {
        let s = program.alloc_registers(num_cols);
        program.emit_insn(Insn::Copy {
            src_reg: current_start,
            dst_reg: s,
            extra_amount: num_cols - 1,
        });
        Some(s)
    } else {
        None
    };

    // NEW = CURRENT, then apply SET
    let new_start = program.alloc_registers(num_cols);
    program.emit_insn(Insn::Copy {
        src_reg: current_start,
        dst_reg: new_start,
        extra_amount: num_cols - 1,
    });

    // For STRICT tables with custom types, values loaded from disk (current_start)
    // are in encoded form. We need decoded copies so that:
    // - WHERE clause expressions see user-facing values (Bug 13)
    // - SET expressions referencing t1.column see user-facing values
    // - excluded.column references also see decoded values (Bug 7)
    // current_start itself stays encoded for trigger OLD registers and before_start.
    // After SET evaluation, we encode ALL columns in new_start before writing to disk.
    let (decoded_current_start, excluded_decoded_start) = if let Some(bt) = table.btree() {
        if bt.is_strict {
            // Create decoded copy of current_start for WHERE/SET expressions
            let decoded_current = program.alloc_registers(num_cols);
            program.emit_insn(Insn::Copy {
                src_reg: current_start,
                dst_reg: decoded_current,
                extra_amount: num_cols - 1,
            });
            crate::translate::expr::emit_custom_type_decode_columns(
                program,
                resolver,
                bt.columns(),
                decoded_current,
                None,
                &layout,
            )?;
            // Decode new_start in-place (was copied from encoded current_start;
            // after SET applies decoded values, we encode ALL columns)
            crate::translate::expr::emit_custom_type_decode_columns(
                program,
                resolver,
                bt.columns(),
                new_start,
                None,
                &layout,
            )?;
            // Create decoded copies of excluded (insertion) registers so that
            // excluded.column references see user-facing values
            let decoded_excluded = program.alloc_registers(num_cols);
            program.emit_insn(Insn::Copy {
                src_reg: insertion.first_col_register(),
                dst_reg: decoded_excluded,
                extra_amount: num_cols - 1,
            });
            crate::translate::expr::emit_custom_type_decode_columns(
                program,
                resolver,
                bt.columns(),
                decoded_excluded,
                None,
                &layout,
            )?;
            (Some(decoded_current), Some(decoded_excluded))
        } else {
            (None, None)
        }
    } else {
        (None, None)
    };

    // For WHERE and SET, use decoded_current_start if available (STRICT with custom types),
    // otherwise fall back to current_start (already decoded or non-custom-type).
    let expr_current_start = decoded_current_start.unwrap_or(current_start);

    // rewrite_expr_to_registers turns column references into bare
    // Expr::Register nodes, which lose the column's affinity and implicit
    // collation. Comparisons in the WHERE/SET expressions must still apply
    // them (`int_col < '2'` compares numerically, a NOCASE column compares
    // case-insensitively), so record both per register for the conflicting
    // row image and its rowid. Amphora: not for the excluded registers, which
    // SQLite compares with no affinity and no collation, STRICT or not.
    // Cleared wholesale at the end of the enclosing INSERT translation.
    for (idx, col) in table.columns().iter().enumerate() {
        if col.is_rowid_alias() {
            // The rewrite maps rowid-alias references to conflict_rowid_reg;
            // the image register for the alias column is never referenced.
            continue;
        }
        let reg = layout.to_register(expr_current_start, idx);
        resolver.register_affinities.insert(reg, col.affinity());
        resolver.register_collations.insert(reg, col.collation());
    }
    resolver
        .register_affinities
        .insert(ctx.conflict_rowid_reg, Affinity::Integer);

    let rewrite_ctx = UpsertRewriteCtx {
        table,
        base_start: expr_current_start,
        rowid_reg: ctx.conflict_rowid_reg,
        namespaces,
        insertion: Some(insertion),
        allow_excluded: true,
        excluded_decoded_start,
        layout: &layout,
    };

    // WHERE on target row
    if let Some(pred) = where_clause.as_mut() {
        rewrite_expr_to_registers_with_mode(pred, &rewrite_ctx)?;
        let pr = program.alloc_register();
        subqueries.read_predicate(program, resolver, ctx, |program| {
            translate_expr(program, None, pred, pr, resolver)
        })?;
        program.emit_insn(Insn::IfNot {
            reg: pr,
            target_pc: ctx.loop_labels.row_done,
            jump_if_null: true,
        });
    }

    // Apply SET; capture rowid change if any
    let mut new_rowid_reg: Option<usize> = None;
    subqueries.read_sets(program, resolver, ctx, |program| {
        for (col_idx, expr) in set_pairs.iter_mut() {
            rewrite_expr_to_registers_with_mode(expr, &rewrite_ctx)?;
            // Save/restore target_union_type so union_value() resolves tags
            // against this column's union type. See ProgramBuilder::target_union_type.
            let col = &table.columns()[*col_idx];
            let union_td = resolver
                .schema()
                .get_type_def_unchecked(&col.ty_str)
                .filter(|td| td.is_union())
                .cloned();
            let prev_union = program.target_union_type.take();
            program.target_union_type = union_td;
            let translate_result = translate_expr_no_constant_opt(
                program,
                None,
                expr,
                layout.to_register(new_start, *col_idx),
                resolver,
                NoConstantOptReason::RegisterReuse,
            );
            program.target_union_type = prev_union;
            translate_result?;
            if col.is_rowid_alias() {
                // Must be integer; remember the NEW rowid value
                let r = program.alloc_register();
                program.emit_insn(Insn::Copy {
                    src_reg: layout.to_register(new_start, *col_idx),
                    dst_reg: r,
                    extra_amount: 0,
                });
                if table
                    .btree()
                    .is_some_and(|bt| bt.pk_layout.forbids_null_rowid_alias())
                    && col.notnull()
                {
                    program.emit_insn(Insn::HaltIfNull {
                        target_reg: r,
                        err_code: SQLITE_CONSTRAINT_NOTNULL,
                        on_error: None,
                        description: format!(
                            "{}.{}",
                            table.get_name(),
                            col.name.as_deref().unwrap_or_default()
                        ),
                    });
                }
                program.emit_insn(Insn::MustBeInt {
                    reg: r,
                    target_pc: None,
                });
                new_rowid_reg = Some(r);
            }
        }
        Ok(())
    })?;

    let upsert_database_id = ctx.database_id;
    let updated_positions: ColumnMask = set_pairs
        .iter()
        .map(|(col_idx, _)| *col_idx)
        .try_collect()?;
    let table_btree = table.btree();
    let before_update_triggers = match table_btree.as_deref() {
        Some(btree) => get_triggers_including_temp(
            resolver,
            upsert_database_id,
            TriggerEvent::Update,
            TriggerTime::Before,
            Some(updated_positions.clone()),
            btree,
        ),
        None => Vec::new(),
    };

    // The order SQLite checks the new row in (sqlite3Update, sqlite3GenerateConstraintChecks): the
    // types before the BEFORE UPDATE triggers, which see the values converted, then NOT NULL and
    // CHECK on what the triggers left; NOT NULL before the types where there are no triggers.
    if before_update_triggers.is_empty() {
        emit_set_not_null_checks(program, table, &updated_positions, new_start, &layout);
    }

    if let Some(bt) = table.btree() {
        if bt.is_strict {
            // Pre-encode TypeCheck: all columns are decoded (user-facing) at this point.
            // We need to do this before regenerating virtual columns, because TypeCheck applies
            // affinity in-place to its registers, which could affect virtual columns.
            program.emit_insn(Insn::TypeCheck {
                start_reg: new_start,
                count: layout.num_non_virtual_cols(),
                check_generated: false,
                table_reference: BTreeTable::input_type_check_table_ref(
                    &bt,
                    resolver.schema(),
                    None,
                )?,
            });
        } else {
            // For non-STRICT tables, apply column affinity to the values.
            // This must happen early so that the virtual columns, the index records and the
            // table record all use the converted values.
            let affinity = bt
                .columns()
                .iter()
                .filter(|c| !c.is_virtual_generated())
                .map(|c| c.affinity());

            if affinity.clone().any(|a| a != Affinity::Blob) {
                if let Ok(count) = NonZeroUsize::try_from(layout.num_non_virtual_cols()) {
                    program.emit_insn(Insn::Affinity {
                        start_reg: new_start,
                        count,
                        affinities: affinity.map(|a| a.aff_mask()).collect(),
                    });
                }
            }
        }
    }

    // Recompute virtual columns for the new row after SET clauses have modified base columns.
    // This must happen before CHECK constraints, triggers, and index updates.
    compute_new_row_virtual_columns(
        program,
        ctx,
        new_start,
        new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg),
        &layout,
        resolver,
    )?;

    if let Some(bt) = table.btree() {
        if bt.is_strict {
            // Encode ALL columns. Both non-SET columns (decoded from disk above)
            // and SET columns (user-facing values from expressions) need encoding
            // before being written to disk.
            crate::translate::expr::emit_custom_type_encode_columns(
                program,
                resolver,
                bt.columns(),
                new_start,
                None,
                &bt.name,
                &layout,
            )?;

            // Post-encode TypeCheck: validate encoded values match storage type.
            program.emit_insn(Insn::TypeCheck {
                start_reg: new_start,
                count: bt.columns().len(),
                check_generated: true,
                table_reference: BTreeTable::type_check_table_ref(&bt, resolver.schema()),
            });
        }
    }

    let (directly_changed_cols, rowid_changed) = collect_changed_cols(table, set_pairs);

    // Fire BEFORE UPDATE triggers
    let affected_parent_fks = match (connection.foreign_keys_enabled(), table_btree.as_deref()) {
        (true, Some(table)) => {
            affected_parent_fks_for_update(resolver, table, &updated_positions, upsert_database_id)?
        }
        _ => crate::alloc::vec![],
    };
    let has_parent_fk_actions = affected_parent_fks
        .iter()
        .any(|fk| fk.fk.on_update != ast::RefAct::NoAction);
    let preserved_old_registers: Option<Vec<usize>> = if let Some(btree_table) = table_btree {
        // OLD row values are in current_start registers
        let old_registers: Vec<usize> = (0..num_cols)
            .map(|i| layout.to_register(current_start, i))
            .chain(std::iter::once(ctx.conflict_rowid_reg))
            .collect();
        if !before_update_triggers.is_empty() {
            // NEW row values are in new_start registers. At this point they are
            // encoded (post-encode for STRICT custom types). Mark new_encoded=true
            // so fire_trigger's decode_trigger_registers will decode them.
            let new_rowid_for_trigger = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);
            let new_registers: Vec<usize> = (0..num_cols)
                .map(|i| layout.to_register(new_start, i))
                .chain(std::iter::once(new_rowid_for_trigger))
                .collect();

            // In UPSERT DO UPDATE context, trigger's INSERT/UPDATE OR IGNORE/REPLACE
            // clauses should not suppress errors. Override conflict resolution to Abort.
            // Use new_after variant because NEW values are encoded at this point.
            let trigger_ctx = TriggerContext::new_after_with_override_conflict(
                btree_table.clone(),
                Some(new_registers),
                Some(old_registers.clone()),
                ast::ResolveType::Abort,
            );

            for trigger in before_update_triggers {
                fire_trigger(
                    program,
                    resolver,
                    trigger,
                    &trigger_ctx,
                    connection,
                    upsert_database_id,
                    ctx.loop_labels.row_done,
                )?;
            }

            // BEFORE UPDATE triggers may have altered the btree, need to re-seek
            program.emit_insn(Insn::NotExists {
                cursor: ctx.cursor_id,
                rowid_reg: ctx.conflict_rowid_reg,
                target_pc: ctx.loop_labels.row_done,
            });

            // The triggers may also have changed this row, so re-read it:
            // index deletion must use the row as it is on disk now, or the
            // trigger's index entries are left behind (#8744).
            if let Some(before) = before_start {
                for (i, column) in table.columns().iter().enumerate() {
                    emit_table_column(
                        program,
                        ctx.cursor_id,
                        table_ref_id,
                        table_references,
                        column,
                        i,
                        layout.to_register(before, i),
                        resolver,
                    )?;
                }
            }

            // Same for the NEW image: like SQLite, columns not in the SET list
            // must keep the values the triggers wrote, while SET columns keep
            // their values computed from the pre-trigger row. Virtual columns
            // are recomputed from the refreshed base columns.
            for (i, column) in table.columns().iter().enumerate() {
                if updated_positions.get(i) || column.is_virtual_generated() {
                    continue;
                }
                emit_table_column(
                    program,
                    ctx.cursor_id,
                    table_ref_id,
                    table_references,
                    column,
                    i,
                    layout.to_register(new_start, i),
                    resolver,
                )?;
            }
            compute_new_row_virtual_columns(
                program,
                ctx,
                new_start,
                new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg),
                &layout,
                resolver,
            )?;
            emit_set_not_null_checks(program, table, &updated_positions, new_start, &layout);

            let has_relevant_after_triggers = has_triggers_including_temp(
                resolver,
                upsert_database_id,
                TriggerEvent::Update,
                Some(&updated_positions),
                &btree_table,
            );
            if has_relevant_after_triggers {
                // Preserve OLD registers for AFTER triggers
                let preserved: Vec<usize> = old_registers
                    .iter()
                    .map(|old_reg| {
                        let preserved_reg = program.alloc_register();
                        program.emit_insn(Insn::Copy {
                            src_reg: *old_reg,
                            dst_reg: preserved_reg,
                            extra_amount: 0,
                        });
                        preserved_reg
                    })
                    .collect();
                Some(preserved)
            } else {
                None
            }
        } else {
            // Check if we need to preserve for AFTER triggers
            let has_relevant_after_triggers = has_triggers_including_temp(
                resolver,
                upsert_database_id,
                TriggerEvent::Update,
                Some(&updated_positions),
                &btree_table,
            );
            if has_relevant_after_triggers {
                Some(old_registers)
            } else {
                None
            }
        }
    } else {
        None
    };
    if let Some(bt) = table.btree() {
        let affected_columns = bt.columns_affected_by_update(&updated_positions)?;
        emit_check_constraints(
            program,
            &check_constraints_of_update(&bt, &affected_columns, rowid_changed),
            resolver,
            &bt.name,
            new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg),
            bt.columns().iter().enumerate().filter_map(|(idx, col)| {
                col.name
                    .as_deref()
                    .map(|n| (n, layout.to_register(new_start, idx)))
            }),
            connection,
            ast::ResolveType::Abort,
            ctx.loop_labels.row_done,
            Some(table_references),
        )?;
    }

    // Index maintenance (DELETE old key, INSERT new key), honoring
    // partial-index WHEREs. Mirroring SQLite, every UNIQUE constraint (the
    // rowid first, then each unique index) is verified against the NEW row
    // image before any index entry is touched: a constraint failure must
    // abort the statement without leaving the indexes out of sync with the
    // table (issue #6858).
    let new_rowid = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);

    // If SET changed the rowid, ensure no other row already owns the new one.
    if let Some(rnew) = new_rowid_reg {
        let ok = program.allocate_label();

        // If equal to old rowid, skip uniqueness probe
        program.emit_insn(Insn::Eq {
            lhs: rnew,
            rhs: ctx.conflict_rowid_reg,
            target_pc: ok,
            flags: CmpInsFlags::default(),
            collation: program.curr_collation(),
        });

        // If another row already has rnew -> constraint
        program.emit_insn(Insn::NotExists {
            cursor: ctx.cursor_id,
            rowid_reg: rnew,
            target_pc: ok,
        });
        program.emit_insn(Insn::Halt {
            err_code: SQLITE_CONSTRAINT_PRIMARYKEY,
            description: format!(
                "{}.{}",
                table.get_name(),
                table
                    .columns()
                    .iter()
                    .find(|c| c.is_rowid_alias())
                    .and_then(|c| c.name.as_deref())
                    .unwrap_or("rowid")
            ),
            on_error: None,
            description_reg: None,
        });
        program.preassign_label_to_next_insn(ok);
    }

    struct PendingIndexRebuild {
        idx_cid: usize,
        idx_meta: Arc<Index>,
        before_pred_reg: Option<usize>,
        new_pred_reg: Option<usize>,
        ins_start: usize,
        record_reg: usize,
    }

    let mut pending_rebuilds: Vec<PendingIndexRebuild> = Vec::new();
    if let Some(before) = before_start {
        // Pass 1: compute the NEW key for every affected index and probe the
        // unique ones for conflicts, without modifying any index yet.
        for (idx_name, _root, idx_cid) in &ctx.idx_cursors {
            let idx_meta = resolver
                .with_schema(ctx.database_id, |s| {
                    s.get_index(table.get_name(), idx_name).cloned()
                })
                .expect("index exists");

            if !upsert_index_is_affected(table, &idx_meta, &directly_changed_cols, rowid_changed)? {
                continue; // skip untouched index completely
            }
            let k = idx_meta.columns.len();

            let before_pred_reg = eval_partial_pred_for_row_image(
                program,
                table,
                &idx_meta,
                before,
                ctx.conflict_rowid_reg,
                resolver,
                &layout,
            );
            let new_pred_reg = eval_partial_pred_for_row_image(
                program, table, &idx_meta, new_start, new_rowid, resolver, &layout,
            );

            // Skip key computation and probe if NEW predicate false/NULL:
            // a key that fails the partial-index predicate is never inserted,
            // so it cannot conflict.
            let maybe_skip_probe = new_pred_reg.map(|r| {
                let lbl = program.allocate_label();
                program.emit_insn(Insn::IfNot {
                    reg: r,
                    target_pc: lbl,
                    jump_if_null: true,
                });
                lbl
            });

            // NEW key (use NEW rowid if present)
            let ins = program.alloc_registers(k + 1);
            for (i, ic) in idx_meta.columns.iter().enumerate() {
                if ic.expr.is_some() {
                    emit_upsert_expr_index_value(
                        program,
                        resolver,
                        table,
                        ic,
                        new_start,
                        new_rowid,
                        ins + i,
                        &layout,
                    )?;
                } else {
                    let (ci, _) = table.get_column_by_name(&ic.name).unwrap();
                    program.emit_insn(Insn::Copy {
                        src_reg: layout.to_register(new_start, ci),
                        dst_reg: ins + i,
                        extra_amount: 0,
                    });
                }
            }
            program.emit_insn(Insn::Copy {
                src_reg: new_rowid,
                dst_reg: ins + k,
                extra_amount: 0,
            });

            let rec = program.alloc_register();
            program.emit_insn(Insn::MakeRecord {
                start_reg: to_u32(ins),
                count: to_u32(k + 1),
                dest_reg: to_u32(rec),
                index_name: Some((*idx_name).clone()),
                affinity_str: None,
            });

            if idx_meta.unique {
                // Affinity on the key columns for the NoConflict probe
                let ok = program.allocate_label();
                let aff: String = idx_meta
                    .columns
                    .iter()
                    .map(|c| {
                        c.expr.as_ref().map_or_else(
                            || {
                                table
                                    .get_column_by_name(&c.name)
                                    .map(|(_, col)| col.affinity().aff_mask())
                                    .unwrap_or('B')
                            },
                            |_| crate::vdbe::affinity::Affinity::Blob.aff_mask(),
                        )
                    })
                    .collect();

                program.emit_insn(Insn::Affinity {
                    start_reg: ins,
                    count: NonZeroUsize::new(k).unwrap(),
                    affinities: aff,
                });
                program.emit_insn(Insn::NoConflict {
                    cursor_id: *idx_cid,
                    target_pc: ok,
                    record_reg: ins,
                    num_regs: k,
                });
                let hit = program.alloc_register();
                program.emit_insn(Insn::IdxRowId {
                    cursor_id: *idx_cid,
                    dest: hit,
                });
                // A hit on the row being updated is not a conflict: its old
                // key is deleted before the new one is inserted below.
                program.emit_insn(Insn::Eq {
                    lhs: ctx.conflict_rowid_reg,
                    rhs: hit,
                    target_pc: ok,
                    flags: CmpInsFlags::default(),
                    collation: program.curr_collation(),
                });
                let description = format_unique_violation_desc(table.get_name(), &idx_meta);
                program.emit_insn(Insn::Halt {
                    err_code: SQLITE_CONSTRAINT_PRIMARYKEY,
                    description,
                    on_error: None,
                    description_reg: None,
                });
                program.preassign_label_to_next_insn(ok);
            }

            if let Some(lbl) = maybe_skip_probe {
                program.preassign_label_to_next_insn(lbl);
            }

            pending_rebuilds.push(PendingIndexRebuild {
                idx_cid: *idx_cid,
                idx_meta,
                before_pred_reg,
                new_pred_reg,
                ins_start: ins,
                record_reg: rec,
            });
        }
    }

    // SQLite judges the foreign keys of a row whose other constraints hold (sqlite3FkCheck follows
    // sqlite3GenerateConstraintChecks).
    if let Some(bt) = table.btree() {
        if connection.foreign_keys_enabled() {
            if new_rowid_reg.is_some() {
                // The probe for the new rowid moved the cursor.
                program.emit_insn(Insn::SeekRowid {
                    cursor_id: ctx.cursor_id,
                    src_reg: ctx.conflict_rowid_reg,
                    target_pc: ctx.loop_labels.row_done,
                });
            }
            if let Some(old_row) = FkRow::read(
                program,
                resolver,
                &bt,
                ctx.cursor_id,
                ctx.conflict_rowid_reg,
                upsert_database_id,
            )? {
                let new_row = FkRow::image(
                    &bt,
                    new_start,
                    new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg),
                    bt.column_layout()?,
                );
                emit_fk_row_removed(
                    program,
                    resolver,
                    &bt,
                    &old_row,
                    Some(&updated_positions),
                    upsert_database_id,
                )?;
                emit_fk_row_added(
                    program,
                    resolver,
                    &bt,
                    &new_row,
                    Coming::Updated {
                        columns: &updated_positions,
                        old: &old_row,
                    },
                    upsert_database_id,
                )?;
            }
        }
    }

    if let Some(before) = before_start {
        // Pass 2: every UNIQUE constraint holds, so the index mutations can
        // no longer be interrupted by a constraint failure.
        for pending in pending_rebuilds {
            let k = pending.idx_meta.columns.len();

            // Skip delete if BEFORE predicate false/NULL
            let maybe_skip_del = pending.before_pred_reg.map(|r| {
                let lbl = program.allocate_label();
                program.emit_insn(Insn::IfNot {
                    reg: r,
                    target_pc: lbl,
                    jump_if_null: true,
                });
                lbl
            });

            // DELETE old key
            let del = program.alloc_registers(k + 1);
            for (i, ic) in pending.idx_meta.columns.iter().enumerate() {
                if ic.expr.is_some() {
                    emit_upsert_expr_index_value(
                        program,
                        resolver,
                        table,
                        ic,
                        before,
                        ctx.conflict_rowid_reg,
                        del + i,
                        &layout,
                    )?;
                } else {
                    let (ci, _) = table.get_column_by_name(&ic.name).unwrap();
                    program.emit_insn(Insn::Copy {
                        src_reg: layout.to_register(before, ci),
                        dst_reg: del + i,
                        extra_amount: 0,
                    });
                }
            }
            program.emit_insn(Insn::Copy {
                src_reg: ctx.conflict_rowid_reg,
                dst_reg: del + k,
                extra_amount: 0,
            });
            program.emit_insn(Insn::IdxDelete {
                start_reg: del,
                num_regs: k + 1,
                cursor_id: pending.idx_cid,
                raise_error_if_no_matching_entry: true,
            });
            if let Some(label) = maybe_skip_del {
                program.preassign_label_to_next_insn(label);
            }

            // Skip insert if NEW predicate false/NULL
            let maybe_skip_ins = pending.new_pred_reg.map(|r| {
                let lbl = program.allocate_label();
                program.emit_insn(Insn::IfNot {
                    reg: r,
                    target_pc: lbl,
                    jump_if_null: true,
                });
                lbl
            });

            program.emit_insn(Insn::IdxInsert {
                cursor_id: pending.idx_cid,
                record_reg: pending.record_reg,
                unpacked_start: Some(pending.ins_start),
                unpacked_count: Some((k + 1) as u32),
                flags: IdxInsertFlags::new().nchange(true),
            });

            if let Some(lbl) = maybe_skip_ins {
                program.preassign_label_to_next_insn(lbl);
            }
        }
    }

    // Build NEW table payload
    let record_reg = program.alloc_register();
    emit_make_record(program, table.columns().iter(), new_start, record_reg);

    // If rowid changed, delete+insert (uniqueness of the new rowid was
    // already verified before index maintenance above)
    if let Some(rnew) = new_rowid_reg {
        // important: the cursor was repositioned in the earlier rowid uniqueness
        // probe via NotExists, so we need to re-seek to the row under update.
        program.emit_insn(Insn::SeekRowid {
            cursor_id: ctx.cursor_id,
            src_reg: ctx.conflict_rowid_reg,
            target_pc: ctx.loop_labels.row_done,
        });

        // Now replace the row
        program.emit_insn(Insn::Delete {
            cursor_id: ctx.cursor_id,
            table_name: table.get_name().to_string(),
            is_part_of_update: true,
        });
        program.emit_insn(Insn::Insert {
            cursor: ctx.cursor_id,
            key_reg: rnew,
            record_reg,
            flag: InsertFlags::new()
                .require_seek()
                .update_rowid_change()
                .skip_last_rowid(),
            table_name: table.get_name().to_string(),
        });

        // MVCC AUTOINCREMENT: an ON CONFLICT DO UPDATE that moves the rowid
        // forward must advance the implicit sequence past the new rowid, just
        // like an explicit-rowid INSERT or a plain UPDATE does. The MVCC
        // allocator trusts the backing-table watermark ONLY (it never consults
        // MAX(rowid)), so without this a later AUTOINCREMENT INSERT would emit
        // a value at or below the manually-set rowid and eventually collide.
        // WAL mode is unaffected: its NewRowid path already takes the max of
        // sqlite_sequence.seq and MAX(rowid), so it skips past the new rowid
        // automatically. Mirrors the UPDATE path in emitter/update.rs.
        if table.btree().is_some_and(|bt| bt.has_autoincrement)
            && connection.mv_store_for_db(upsert_database_id).is_some()
        {
            let seq_name = crate::schema::autoincrement_sequence_name(table.get_name());
            let seq = resolver
                .with_schema(upsert_database_id, |s| s.get_sequence(&seq_name).cloned())
                .ok_or_else(|| {
                    crate::LimboError::InternalError(format!(
                        "missing implicit sequence for AUTOINCREMENT table \"{}\"",
                        table.get_name()
                    ))
                })?;
            crate::translate::sequence::emit_disk_advance_past(
                program,
                resolver,
                upsert_database_id,
                &seq_name,
                &seq,
                rnew,
            )?;
        }
    } else {
        program.emit_insn(Insn::Insert {
            cursor: ctx.cursor_id,
            key_reg: ctx.conflict_rowid_reg,
            record_reg,
            flag: InsertFlags::new().skip_last_rowid(),
            table_name: table.get_name().to_string(),
        });
    }
    if ctx.pg_upsert_tracking == super::insert::PgUpsertTracking::Rowid {
        program.emit_insn(Insn::PgUpsertRowid {
            rowid_reg: new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg),
            op: crate::vdbe::insn::PgUpsertRowidOp::Record,
        });
    }

    // Fire FK actions (CASCADE, SET NULL, SET DEFAULT) for parent-side updates.
    // This must be done after the update is complete but before AFTER triggers.
    if let Some(bt) = table.btree() {
        if has_parent_fk_actions {
            fire_fk_update_actions(
                program,
                resolver,
                bt.name.as_str(),
                ctx.conflict_rowid_reg, // old_rowid_reg
                current_start,          // old_values_start
                new_start,              // new_values_start
                new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg), // new_rowid_reg
                connection,
                upsert_database_id,
                &affected_parent_fks,
            )?;
        }
    }

    // emit CDC instructions
    if let Some((cdc_id, _)) = ctx.cdc_table {
        let new_rowid = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);
        if new_rowid_reg.is_some() {
            // DELETE (before)
            let before_rec = if program.capture_data_changes_info().has_before() {
                Some(emit_cdc_full_record(
                    program,
                    table.columns(),
                    ctx.cursor_id,
                    ctx.conflict_rowid_reg,
                ))
            } else {
                None
            };
            emit_cdc_insns(
                program,
                resolver,
                OperationMode::DELETE,
                cdc_id,
                ctx.conflict_rowid_reg,
                before_rec,
                None,
                None,
                table.get_name(),
            )?;

            // INSERT (after)
            let after_rec = if program.capture_data_changes_info().has_after() {
                Some(emit_cdc_patch_record(
                    program, table, new_start, record_reg, new_rowid, &layout,
                ))
            } else {
                None
            };
            emit_cdc_insns(
                program,
                resolver,
                OperationMode::INSERT,
                cdc_id,
                new_rowid,
                None,
                after_rec,
                None,
                table.get_name(),
            )?;
        } else {
            let after_rec = if program.capture_data_changes_info().has_after() {
                Some(emit_cdc_patch_record(
                    program,
                    table,
                    new_start,
                    record_reg,
                    ctx.conflict_rowid_reg,
                    &layout,
                ))
            } else {
                None
            };
            let before_rec = if program.capture_data_changes_info().has_before() {
                Some(emit_cdc_full_record(
                    program,
                    table.columns(),
                    ctx.cursor_id,
                    ctx.conflict_rowid_reg,
                ))
            } else {
                None
            };
            emit_cdc_insns(
                program,
                resolver,
                OperationMode::UPDATE(UpdateRowSource::Normal),
                cdc_id,
                ctx.conflict_rowid_reg,
                before_rec,
                after_rec,
                None,
                table.get_name(),
            )?;
        }
    }

    // Fire AFTER UPDATE triggers
    if let (Some(btree_table), Some(old_regs)) = (table.btree(), preserved_old_registers) {
        let updated_column_indices: ColumnMask = set_pairs
            .iter()
            .map(|(col_idx, _)| *col_idx)
            .try_collect()?;
        let relevant_triggers = get_triggers_including_temp(
            resolver,
            upsert_database_id,
            TriggerEvent::Update,
            TriggerTime::After,
            Some(updated_column_indices),
            &btree_table,
        );
        if !relevant_triggers.is_empty() {
            let new_rowid_for_trigger = new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg);
            let new_registers_after: Vec<usize> = (0..num_cols)
                .map(|i| layout.to_register(new_start, i))
                .chain(std::iter::once(new_rowid_for_trigger))
                .collect();

            // In UPSERT DO UPDATE context, trigger's INSERT/UPDATE OR IGNORE/REPLACE
            // clauses should not suppress errors. Override conflict resolution to Abort.
            // NEW values are encoded at this point; fire_trigger will decode them.
            let trigger_ctx_after = TriggerContext::new_after_with_override_conflict(
                btree_table,
                Some(new_registers_after),
                Some(old_regs),
                ast::ResolveType::Abort,
            );

            // RAISE(IGNORE) in an AFTER trigger should only abort the trigger body,
            // not skip post-row work (RETURNING).
            let after_trigger_done = program.allocate_label();
            for trigger in relevant_triggers {
                fire_trigger(
                    program,
                    resolver,
                    trigger,
                    &trigger_ctx_after,
                    connection,
                    upsert_database_id,
                    after_trigger_done,
                )?;
            }
            program.preassign_label_to_next_insn(after_trigger_done);
        }
    }

    // Compute virtual columns for RETURNING (if any virtual columns exist)
    if !returning.is_empty() {
        compute_new_row_virtual_columns(
            program,
            ctx,
            new_start,
            new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg),
            &layout,
            resolver,
        )?;
    }

    // RETURNING from NEW image + final rowid
    if !returning.is_empty() {
        emit_returning_results(
            program,
            table_references,
            returning,
            new_start,
            new_rowid_reg.unwrap_or(ctx.conflict_rowid_reg),
            resolver,
            ctx.returning_buffer.as_ref(),
            &layout,
        )?;
    }

    program.emit_insn(Insn::Goto {
        target_pc: ctx.loop_labels.row_done,
    });
    Ok(())
}

/// Refuses a NULL that `DO UPDATE` sets in a NOT NULL column: the table's first, as SQLite does.
fn emit_set_not_null_checks(
    program: &mut ProgramBuilder,
    table: &Table,
    set_columns: &ColumnMask,
    new_start: usize,
    layout: &ColumnLayout,
) {
    for (idx, column) in table.columns().iter().enumerate() {
        if !set_columns.get(idx) || !column.notnull() || column.is_rowid_alias() {
            continue;
        }
        program.emit_insn(Insn::HaltIfNull {
            target_reg: layout.to_register(new_start, idx),
            err_code: SQLITE_CONSTRAINT_NOTNULL,
            on_error: None,
            description: format!(
                "{}.{}",
                table.get_name(),
                column.name.as_deref().unwrap_or_default()
            ),
        });
    }
}

fn compute_new_row_virtual_columns(
    program: &mut ProgramBuilder,
    ctx: &InsertEmitCtx,
    new_start: usize,
    rowid_reg: usize,
    layout: &ColumnLayout,
    resolver: &Resolver,
) -> crate::Result<()> {
    if !ctx.table.has_virtual_columns {
        return Ok(());
    }
    let dml_ctx =
        DmlColumnContext::layout(ctx.table.columns(), new_start, rowid_reg, layout.clone());
    compute_virtual_columns(
        program,
        &ctx.table.columns_topo_sort()?,
        &dml_ctx,
        resolver,
        ctx.table,
    )
}

/// Normalize the `SET` clause into `(column_index, Expr)` pairs using table layout.
///
/// Supports multi-target row-value SETs: `SET (a, b) = (expr1, expr2)`.
/// Enforces same number of column names and RHS values.
/// If the same column is assigned multiple times, the last assignment wins.
pub fn collect_set_clauses_for_upsert(
    table: &Table,
    set_items: &mut [ast::Set],
) -> crate::Result<Vec<(usize, Box<ast::Expr>)>> {
    let lookup: HashMap<String, usize> = table
        .columns()
        .iter()
        .enumerate()
        .filter_map(|(i, c)| c.name.as_ref().map(|n| (n.to_lowercase(), i)))
        .collect();

    let mut out: Vec<(usize, Box<ast::Expr>)> = vec![];

    for set in set_items {
        let values: Vec<Box<ast::Expr>> = match set.expr.as_ref() {
            ast::Expr::Parenthesized(v) => v.clone(),
            e => vec![e.clone().into()],
        };
        if set.col_names.len() != values.len() {
            bail_parse_error!(
                "{} columns assigned {} values",
                set.col_names.len(),
                values.len()
            );
        }
        for (cn, e) in set.col_names.iter().zip(values) {
            let Some(idx) = lookup.get(&normalize_ident(cn.as_str())) else {
                bail_parse_error!("no such column: {}", cn);
            };
            // cannot upsert generated column
            table.columns()[*idx].ensure_not_generated("UPDATE", cn.as_str())?;
            if let Some(existing) = out.iter_mut().find(|(i, _)| *i == *idx) {
                existing.1 = e;
            } else {
                out.push((*idx, e));
            }
        }
    }
    Ok(out)
}

fn eval_partial_pred_for_row_image(
    prg: &mut ProgramBuilder,
    table: &Table,
    idx: &Index,
    row_start: usize, // base of CURRENT or NEW image
    rowid_reg: usize, // rowid for that image
    resolver: &Resolver,
    layout: &ColumnLayout,
) -> Option<usize> {
    let Some(where_expr) = &idx.where_clause else {
        return None;
    };
    let expr = where_expr.as_ref().clone();
    let columns = table.columns();
    let bt = table.require_btree().ok()?;

    let mut column_regs: Vec<usize> = columns
        .iter()
        .enumerate()
        .map(|(i, col)| {
            if col.is_rowid_alias() {
                rowid_reg
            } else {
                layout.to_register(row_start, i)
            }
        })
        .collect();

    let r = prg.alloc_register();
    crate::translate::expr::emit_dml_expr_index_value(
        prg,
        resolver,
        expr,
        columns,
        &mut column_regs,
        &bt,
        r,
    )
    .ok()?;
    Some(r)
}

#[allow(clippy::too_many_arguments)]
fn emit_upsert_expr_index_value(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table: &Table,
    idx_col: &IndexColumn,
    row_start: usize,
    rowid_reg: usize,
    dest_reg: usize,
    layout: &ColumnLayout,
) -> crate::Result<()> {
    let expr = idx_col.expr.as_ref().expect("caller checked is_some");
    let expr = expr.as_ref().clone();
    let columns = table.columns();
    let bt = table.require_btree()?;

    let mut column_regs: Vec<usize> = columns
        .iter()
        .enumerate()
        .map(|(i, col)| {
            if col.is_rowid_alias() {
                rowid_reg
            } else {
                layout.to_register(row_start, i)
            }
        })
        .collect();
    crate::translate::expr::emit_dml_expr_index_value(
        program,
        resolver,
        expr,
        columns,
        &mut column_regs,
        &bt,
        dest_reg,
    )?;
    Ok(())
}

struct UpsertRewriteCtx<'a, 'ins> {
    table: &'a Table,
    base_start: usize,
    rowid_reg: usize,
    namespaces: &'a UpsertNamespaceMode,
    insertion: Option<&'a Insertion<'ins>>,
    allow_excluded: bool,
    excluded_decoded_start: Option<usize>,
    layout: &'a ColumnLayout,
}

#[allow(clippy::too_many_arguments)]
pub(crate) fn rewrite_expr_to_registers(
    e: &mut ast::Expr,
    table: &Table,
    base_start: usize,
    rowid_reg: usize,
    namespaces: &UpsertNamespaceMode,
    insertion: Option<&Insertion>,
    allow_excluded: bool,
    excluded_decoded_start: Option<usize>,
    layout: &ColumnLayout,
) -> crate::Result<WalkControl> {
    let ctx = UpsertRewriteCtx {
        table,
        base_start,
        rowid_reg,
        namespaces,
        insertion,
        allow_excluded,
        excluded_decoded_start,
        layout,
    };
    rewrite_expr_to_registers_with_mode(e, &ctx)
}

fn rewrite_expr_to_registers_with_mode(
    e: &mut ast::Expr,
    ctx: &UpsertRewriteCtx<'_, '_>,
) -> crate::Result<WalkControl> {
    use ast::Expr;
    let table = ctx.table;
    let base_start = ctx.base_start;
    let rowid_reg = ctx.rowid_reg;
    let namespaces = ctx.namespaces;
    let insertion = ctx.insertion;
    let allow_excluded = ctx.allow_excluded;
    let excluded_decoded_start = ctx.excluded_decoded_start;
    let layout = ctx.layout;

    // Amphora: a column declared under one of the rowid's names is that column, and a table WITHOUT
    // ROWID has no rowid to name.
    let has_rowid = table.btree().is_none_or(|bt| bt.has_rowid);
    let names_rowid =
        |name: &str| has_rowid && ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(name));

    // Map a column name to a register within the row image at `base_start`.
    let col_reg_from_row_image = |name: &str| -> Option<usize> {
        match table.get_column_by_name(name) {
            Some((_, c)) if c.is_rowid_alias() => Some(rowid_reg),
            Some((idx, _)) => base_start.checked_add(layout.to_reg_offset(idx)),
            None if names_rowid(name) => Some(rowid_reg),
            None => None,
        }
    };

    walk_expr_mut(
        e,
        &mut |expr: &mut ast::Expr| -> crate::Result<WalkControl> {
            let namespace = namespaces.classify_expr(expr, allow_excluded);
            match expr {
                Expr::Qualified(_, c) | Expr::DoublyQualified(_, _, c) => {
                    let c_norm = normalize_ident(c.as_str());
                    // The column a row lacks, as SQLite 3.54.1 reports it: a schema-qualified
                    // reference as written.
                    let missing = |expr: &Expr, c_norm: &str| match expr {
                        Expr::DoublyQualified(schema, ns, column) => {
                            format!("{}.{}.{}", schema.as_str(), ns.as_str(), column.as_str())
                        }
                        Expr::Qualified(ns, _) => {
                            format!("{}.{}", normalize_ident(ns.as_str()), c_norm)
                        }
                        _ => c_norm.to_owned(),
                    };
                    match namespace {
                        Some(UpsertNamespace::AmbiguousExcluded) => {
                            return Err(pg_ambiguous_excluded_err());
                        }
                        Some(UpsertNamespace::Excluded) => {
                            if let Some(ins) = insertion {
                                if let Some(cm) = ins.get_col_mapping_by_name(&c_norm) {
                                    if cm.column.is_rowid_alias() {
                                        // Amphora: the alias's value is the key the row would take,
                                        // listed in the INSERT or not. Its own register, and the
                                        // decoded copy of it, hold the NULL its record stores (DA).
                                        *expr = Expr::Register(ins.key_register());
                                    } else if let Some(decoded_start) = excluded_decoded_start {
                                        // Use decoded excluded registers when available
                                        // to prevent double-encoding of custom type values
                                        let Some((col_idx, _)) = table.get_column_by_name(&c_norm)
                                        else {
                                            bail_parse_error!(
                                                "no such column in EXCLUDED: {}",
                                                c_norm
                                            );
                                        };
                                        let reg = decoded_start
                                            .checked_add(layout.to_reg_offset(col_idx))
                                            .ok_or_else(|| {
                                                crate::LimboError::InternalError(
                                                    "excluded register overflow".into(),
                                                )
                                            })?;
                                        *expr = Expr::Register(reg);
                                    } else {
                                        *expr = Expr::Register(cm.register);
                                    }
                                } else if names_rowid(&c_norm) {
                                    *expr = Expr::Register(ins.key_register());
                                } else {
                                    bail_parse_error!("no such column in EXCLUDED: {}", c_norm);
                                }
                            }
                            // If insertion is None, leave EXCLUDED.* untouched.
                            return Ok(WalkControl::Continue);
                        }
                        Some(UpsertNamespace::Target) => {
                            if let Some(r) = col_reg_from_row_image(&c_norm) {
                                *expr = Expr::Register(r);
                            } else {
                                bail_parse_error!("no such column: {}", missing(expr, &c_norm));
                            }
                            return Ok(WalkControl::Continue);
                        }
                        Some(UpsertNamespace::Other) | None => {
                            // In UPSERT DO UPDATE context (allow_excluded=true), a qualified
                            // reference that doesn't match the target table or EXCLUDED is
                            // invalid. Return a graceful error instead of leaving it
                            // unresolved (which would panic later in translate_expr).
                            if allow_excluded {
                                bail_parse_error!("no such column: {}", missing(expr, &c_norm));
                            }
                        }
                    }
                }
                // Unqualified id -> row image (CURRENT/NEW depending on caller)
                Expr::Id(name) => {
                    if let Some(r) = col_reg_from_row_image(&normalize_ident(name.as_str())) {
                        *expr = Expr::Register(r);
                    } else if allow_excluded && !name.quoted_with('"') {
                        // Amphora: only a double-quoted name that is no column is a string.
                        bail_parse_error!("no such column: {}", name.as_str());
                    }
                }
                // The row's column or rowid that `bind_row_column` bound on an IN's left: no other
                // column is bound outside a DO UPDATE's subqueries.
                Expr::Column {
                    column,
                    is_rowid_alias,
                    ..
                } => {
                    let reg = if *is_rowid_alias {
                        rowid_reg
                    } else {
                        base_start
                            .checked_add(layout.to_reg_offset(*column))
                            .ok_or_else(|| {
                                crate::LimboError::InternalError("row register overflow".into())
                            })?
                    };
                    *expr = Expr::Register(reg);
                }
                Expr::RowId { .. } => *expr = Expr::Register(rowid_reg),
                _ => {}
            }
            Ok(WalkControl::Continue)
        },
    )
}
