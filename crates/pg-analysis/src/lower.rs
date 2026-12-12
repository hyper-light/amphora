//! Lowering: a typed statement as the engine's planner runs it (docs/design/postgres.md section 4), its
//! canonical SQL text with every constant a parameter, and the columns of its result.
//!
//! An expression with no column in it is computed here, once, by [`func::eval`], a parameter of the
//! client's with the value its Bind gave it, and its value is a parameter of the engine's. One over columns is the engine's own comparison where that compares what section 5 stores
//! (integers, text, microseconds), else a call of the function [`PROC_FUNCTION`] names by its OID, which
//! the engine's PostgreSQL dialect runs by [`func::call`]. `count`, `sum`, `min` and `max` are the engine's, as joins,
//! groups, orders and limits are; `op ANY/ALL (array)` over a column is the engine's IN, NOT IN or comparison that
//! gives its values; a subquery of expressions alone is those expressions in its columns' place. Anything else
//! refuses `0A000`.

use std::borrow::Cow;

use amphora_pg_catalog::data::type_oid;
use amphora_pg_catalog::{Proc, proc_by_oid, type_by_oid};
use amphora_pg_parser::tree::{BoolOp, LockStrength, LockWait};

use crate::array::{Array, Dimension};
use crate::expr::{ExprId, ExprKind, Table};
use crate::func::{self, Value};
use crate::stmt::{Command, Join, Locking, OnConflictAction, Query, SelectCore, Target};
use crate::{Error, Session, coerce, sqlstate};

/// The prefix of the names the engine's PostgreSQL dialect knows built-in functions by: an OID follows, and
/// where its parameters are polymorphic the OIDs of its arguments' types, each behind a `_`.
pub const PROC_FUNCTION: &str = "pg_proc_";

/// PG 19 `rtrim1` (`text(bpchar)`, OID 401): strips trailing spaces from padded `bpchar` values
/// to obtain their blank-insensitive comparison/grouping/sorting key.
const BPCHAR_TRIM_OID: u32 = 401;

/// A result column, as RowDescription describes it (doc/src/sgml/protocol.sgml).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Field {
    pub name: String,
    /// The table and the column it is, by OID and `attnum`: 0 for an expression's.
    pub table: u32,
    pub attnum: usize,
    pub type_oid: u32,
    pub typmod: i32,
}

/// A statement as the engine runs it.
#[derive(Debug, Clone, PartialEq)]
pub struct Lowered {
    pub sql: String,
    /// `?1`'s type and value, `?2`'s, and so on.
    pub binds: Vec<(u32, Option<Value>)>,
    /// A SELECT's columns, as [`lower`] gives them; [`lower_without_fields`] leaves them empty.
    pub fields: Vec<Field>,
    /// How a SELECT that locks its rows takes each: its statement's rows are the rows it would lock,
    /// in order and without its LIMIT, each with the table's rowid after its columns.
    pub lock: Option<Box<RowLock>>,
}

/// The engine's statement that locks one row of a SELECT ... FOR UPDATE (docs/design/postgres.md
/// section 8): an UPDATE of the row whose rowid is its last parameter, to the value it has, when
/// the row still matches the WHERE, giving the SELECT's columns of the version it locked. Its UPDATE
/// takes the row as any UPDATE does (`Insn::LockRow`): waiting for an open holder, judged again on
/// a later commit's version under READ COMMITTED, refused `40001` by one under REPEATABLE READ.
#[derive(Debug, Clone, PartialEq)]
pub struct RowLock {
    pub sql: String,
    /// The parameters before the rowid's.
    pub binds: Vec<(u32, Option<Value>)>,
    /// The SELECT's LIMIT: how many rows it locks and gives at most.
    pub limit: Option<i64>,
    pub strength: LockStrength,
    pub wait: LockWait,
    /// The locked table's name, as 19's refusals name it.
    pub relation: String,
}

/// The engine's statement of a typed one, its parameters' values `params`, with a SELECT's columns.
pub fn lower(
    query: &Query,
    session: &Session<'_>,
    params: &[Option<Value>],
) -> Result<Lowered, Error> {
    let fields = fields(query)?;
    Ok(Lowered {
        fields,
        ..lower_without_fields(query, session, params)?
    })
}

/// [`lower`] with `fields` left empty, for a caller that has the statement's columns already: a
/// Bind's portal takes those its statement's analysis gives, so a Bind allocates no others.
pub fn lower_without_fields(
    query: &Query,
    session: &Session<'_>,
    params: &[Option<Value>],
) -> Result<Lowered, Error> {
    if query.command == Command::Select && query.targets.iter().all(|target| target.junk) {
        return Err(Error::unsupported("a SELECT of no columns"));
    }
    if query.command == Command::Update
        && let Some(filter) = query.filter
        && let Some(sub_id) = query.exprs.first(
            filter,
            |e| {
                matches!(
                    &e.kind,
                    ExprKind::Func { function, .. } if crate::expr::is_sublink_proc(function)
                )
            },
            |_, _| Ok(false),
        )?
    {
        return Err(Error::unsupported("a subquery in an UPDATE's WHERE clause")
            .at(query.exprs.get(sub_id)?.location));
    }
    let read = query
        .joins
        .iter()
        .filter(|join| match join {
            Join::Table(at) => query.tables.get(*at).is_some_and(|t| t.outputs.is_none()),
            Join::Of { .. } => false,
        })
        .count();
    let names = InternalNames::for_query(query, session);
    let aliased = read > 1 || !query.exprs.subqueries.is_empty() || !query.exprs.ctes.is_empty();
    let constant = query.exprs.constant();
    let folded = query.exprs.folded();
    let check_target = match query.command {
        Command::Update => {
            let target_idx = query
                .exprs
                .result_relation
                .ok_or_else(|| Error::internal("a statement has no table to assign to"))?;
            let target_oid = query
                .tables
                .get(target_idx)
                .ok_or_else(|| Error::internal("a table of the statement's is missing"))?
                .oid;
            Some((target_idx, target_oid))
        }
        Command::Insert => {
            if let Some(oc) = query.exprs.on_conflict.as_ref()
                && matches!(oc.action, OnConflictAction::Update { .. })
                && (query.exprs.values_width > 0 || query.from.is_some())
            {
                let target_idx = query
                    .exprs
                    .result_relation
                    .ok_or_else(|| Error::internal("a statement has no table to assign to"))?;
                let target_oid = query
                    .tables
                    .get(target_idx)
                    .ok_or_else(|| Error::internal("a table of the statement's is missing"))?
                    .oid;
                Some((target_idx, target_oid))
            } else {
                None
            }
        }
        Command::Select | Command::Delete => None,
    };
    let plan = plan_statement(query, session, params, &constant, &folded, check_target)?;
    let mut snapshot_cte = None;
    if plan.reads_target {
        match query.command {
            Command::Update => {
                if let Some((target_idx, target_oid)) = check_target {
                    snapshot_cte = Some(SnapshotCte {
                        name: names.snapshot_name.clone(),
                        target_oid,
                        target_idx,
                    });
                }
            }
            Command::Insert => {
                return Err(Error::unsupported(
                    "a subquery reading the target table in a multi-row INSERT ... ON CONFLICT DO UPDATE",
                ));
            }
            Command::Select | Command::Delete => {}
        }
    }
    let rowid_alias = match query.locking {
        Some(locking) => {
            let lock_table = query
                .tables
                .get(locking.table)
                .ok_or_else(|| Error::internal("a table of the statement's is missing"))?;
            Some(unshadowed_rowid_alias(lock_table)?)
        }
        None => None,
    };
    let mut top_tables = tables_in_from(query, query.from)?;
    if let Some(t) = query.exprs.result_relation
        && !top_tables.contains(&t)
    {
        top_tables.push(t);
    }
    if let Some(t) = query.exprs.excluded_table
        && !top_tables.contains(&t)
    {
        top_tables.push(t);
    }
    let mut writer = Writer {
        query,
        session,
        params,
        constant,
        folded,
        plan: &plan,
        aliased: aliased || snapshot_cte.is_some(),
        cte_names: names.cte_names.clone(),
        series_name: names.series_name.clone(),
        upsert_target_alias: names.upsert_target_alias.clone(),
        lifted_alias: names.lifted_alias.clone(),
        snapshot_cte,
        row_lock_table: None,
        lifted_plans: Vec::new(),
        suspended_lifted: Vec::new(),
        block_tables: vec![top_tables],
        conditions: Vec::new(),
        sql: String::new(),
        binds: Vec::new(),
        bound: vec![0; query.exprs.iter().count()],
        in_upsert_update: false,
    };
    let mut lock = None;
    if query.command == Command::Select
        && query.locking.is_none()
        && writer.limit_value()? == Some(0)
    {
        let non_junk_count = query.targets.iter().filter(|t| !t.junk).count();
        writer.sql.push_str("SELECT ");
        for i in 0..non_junk_count {
            if i > 0 {
                writer.sql.push_str(", ");
            }
            writer.sql.push_str("NULL");
        }
        writer.sql.push_str(" WHERE 0");
        return Ok(Lowered {
            sql: writer.sql,
            binds: writer.binds,
            fields: Vec::new(),
            lock: None,
        });
    }
    writer.with_preamble()?;
    match query.command {
        Command::Select => {
            let lifted_plan = if (query.exprs.has_aggregates || !query.group.is_empty())
                && query.locking.is_none()
            {
                find_lifted_agg_plan(LiftedAggCtx {
                    query,
                    fold_cache: &plan.fold_cache,
                    emit_ctes: &plan.emit_ctes,
                    local_cte: &plan.local_cte,
                    owner_qid: query.exprs.top_query_id,
                    from: query.from,
                    filter: query.filter,
                    targets: &query.targets,
                    group: &query.group,
                    having: query.exprs.having,
                    alias: &writer.lifted_alias,
                    correlated: false,
                })?
            } else {
                None
            };
            let distinct_bpchar = query.exprs.distinct
                && query
                    .targets
                    .iter()
                    .any(|t| !t.junk && writer.is_unconstrained_bpchar(t.expr));
            if let Some(plan) = lifted_plan {
                let inner_pieces = writer.build_lifted_inner_pieces(
                    &plan,
                    query.from,
                    query.filter,
                    &query.targets,
                    &query.group,
                )?;
                let alias_name = plan.alias().to_owned();
                let owner_qid = plan.owner_qid();
                let mut pieces = Vec::new();
                pieces.push(Piece::PushLifted(Box::new(plan)));
                if distinct_bpchar {
                    let mut col_is_bpchar = Vec::new();
                    for target in query.targets.iter().filter(|t| !t.junk) {
                        col_is_bpchar.push(writer.is_unconstrained_bpchar(target.expr));
                    }
                    pieces.push(Piece::Text("SELECT ".into()));
                    for i in 0..col_is_bpchar.len() {
                        if i > 0 {
                            pieces.push(Piece::Text(", ".into()));
                        }
                        pieces.push(Piece::Text(format!("\"d{i}\"").into()));
                    }
                    pieces.push(Piece::Text(" FROM (SELECT ".into()));
                    for (i, target) in query.targets.iter().filter(|t| !t.junk).enumerate() {
                        if i > 0 {
                            pieces.push(Piece::Text(", ".into()));
                        }
                        if col_is_bpchar.get(i) == Some(&true) {
                            pieces.push(Piece::PaddedExpr(target.expr));
                        } else {
                            pieces.push(Piece::Expr(target.expr));
                        }
                        pieces.push(Piece::Text(format!(" AS \"d{i}\"").into()));
                    }
                    pieces.push(Piece::SuspendLifted(owner_qid));
                    pieces.push(Piece::Text(" FROM (".into()));
                    pieces.extend(inner_pieces);
                    pieces.push(Piece::Text(format!(") AS {}", quoted(&alias_name)).into()));
                    pieces.push(Piece::ResumeLifted);
                    if let Some(having) = query.exprs.having {
                        pieces.push(Piece::Text(" WHERE ".into()));
                        pieces.push(Piece::FilterExpr(having));
                    }
                    pieces.push(Piece::Text(") GROUP BY ".into()));
                    for (i, &bp) in col_is_bpchar.iter().enumerate() {
                        if i > 0 {
                            pieces.push(Piece::Text(", ".into()));
                        }
                        if bp {
                            pieces.push(Piece::Text(
                                format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(\"d{i}\")").into(),
                            ));
                        } else {
                            pieces.push(Piece::Text(format!("\"d{i}\"").into()));
                        }
                    }
                    writer.drain_pieces(pieces)?;
                    for (at, sort) in query.sort.iter().enumerate() {
                        writer
                            .sql
                            .push_str(if at == 0 { " ORDER BY " } else { ", " });
                        let d_idx = query
                            .targets
                            .iter()
                            .take(sort.target)
                            .filter(|t| !t.junk)
                            .count();
                        let bp = col_is_bpchar.get(d_idx) == Some(&true);
                        if bp {
                            writer.sql.push_str(&format!(
                                "{PROC_FUNCTION}{BPCHAR_TRIM_OID}(\"d{d_idx}\")"
                            ));
                        } else {
                            writer.sql.push_str(&format!("\"d{d_idx}\""));
                        }
                        writer
                            .sql
                            .push_str(match (sort.descending, sort.nulls_first) {
                                (false, false) => " ASC NULLS LAST",
                                (false, true) => " ASC NULLS FIRST",
                                (true, false) => " DESC NULLS LAST",
                                (true, true) => " DESC NULLS FIRST",
                            });
                    }
                    writer.limit()?;
                } else {
                    pieces.push(Piece::Text(
                        if query.exprs.distinct {
                            "SELECT DISTINCT "
                        } else {
                            "SELECT "
                        }
                        .into(),
                    ));
                    let mut first = true;
                    for target in query.targets.iter().filter(|t| !t.junk) {
                        if !first {
                            pieces.push(Piece::Text(", ".into()));
                        }
                        first = false;
                        if writer.is_unconstrained_bpchar(target.expr) {
                            pieces.push(Piece::PaddedExpr(target.expr));
                        } else {
                            pieces.push(Piece::Expr(target.expr));
                        }
                    }
                    pieces.push(Piece::SuspendLifted(owner_qid));
                    pieces.push(Piece::Text(" FROM (".into()));
                    pieces.extend(inner_pieces);
                    pieces.push(Piece::Text(format!(") AS {}", quoted(&alias_name)).into()));
                    pieces.push(Piece::ResumeLifted);
                    if let Some(having) = query.exprs.having {
                        pieces.push(Piece::Text(" WHERE ".into()));
                        pieces.push(Piece::FilterExpr(having));
                    }
                    writer.drain_pieces(pieces)?;
                    writer.ordered()?;
                    writer.limit()?;
                }
                writer.lifted_plans.pop();
            } else if distinct_bpchar
                && (!query.group.is_empty()
                    || query.exprs.having.is_some()
                    || query.exprs.has_aggregates)
            {
                let mut inner_writer = Writer {
                    query,
                    session,
                    params,
                    constant: writer.constant.clone(),
                    folded: writer.folded.clone(),
                    plan: writer.plan,
                    aliased: writer.aliased,
                    cte_names: writer.cte_names.clone(),
                    series_name: writer.series_name.clone(),
                    upsert_target_alias: writer.upsert_target_alias.clone(),
                    lifted_alias: writer.lifted_alias.clone(),
                    snapshot_cte: None,
                    row_lock_table: None,
                    lifted_plans: Vec::new(),
                    suspended_lifted: Vec::new(),
                    block_tables: writer.block_tables.clone(),
                    conditions: Vec::new(),
                    sql: String::new(),
                    binds: std::mem::take(&mut writer.binds),
                    bound: std::mem::take(&mut writer.bound),
                    in_upsert_update: false,
                };
                inner_writer.sql.push_str("SELECT ");
                let mut col_idx = 0usize;
                let mut col_is_bpchar = Vec::new();
                for target in query.targets.iter().filter(|t| !t.junk) {
                    if col_idx > 0 {
                        inner_writer.sql.push_str(", ");
                    }
                    let bp = inner_writer.is_unconstrained_bpchar(target.expr);
                    col_is_bpchar.push(bp);
                    if bp {
                        inner_writer.padded_expr(target.expr)?;
                    } else {
                        inner_writer.expr(target.expr)?;
                    }
                    inner_writer.sql.push_str(&format!(" AS \"d{col_idx}\""));
                    col_idx = col_idx.saturating_add(1);
                }
                inner_writer.from()?;
                inner_writer.filter()?;
                inner_writer.grouped()?;
                let emitted_roots = emitted_non_junk_targets(&query.targets, None);
                if let Some(having) = query.exprs.having {
                    let need_agg_anchor = query.group.is_empty()
                        && (!query.exprs.has_aggregates
                            || (!inner_writer.any_has_unlifted_agg(&emitted_roots)?
                                && !inner_writer.any_has_unlifted_agg(&[having])?));
                    if need_agg_anchor {
                        inner_writer.sql.push_str(" HAVING (count(*) >= 0 AND (");
                        inner_writer.filter_expr(having)?;
                        inner_writer.sql.push_str("))");
                    } else {
                        inner_writer.sql.push_str(" HAVING ");
                        inner_writer.filter_expr(having)?;
                    }
                } else if query.exprs.has_aggregates
                    && query.group.is_empty()
                    && !inner_writer.any_has_unlifted_agg(&emitted_roots)?
                {
                    inner_writer.sql.push_str(" HAVING count(*) >= 0");
                }
                writer.binds = inner_writer.binds;
                writer.bound = inner_writer.bound;
                writer.sql.push_str("SELECT ");
                for i in 0..col_idx {
                    if i > 0 {
                        writer.sql.push_str(", ");
                    }
                    writer.sql.push_str(&format!("\"d{i}\""));
                }
                writer.sql.push_str(" FROM (");
                writer.sql.push_str(&inner_writer.sql);
                writer.sql.push_str(") GROUP BY ");
                for (i, &bp) in col_is_bpchar.iter().enumerate() {
                    if i > 0 {
                        writer.sql.push_str(", ");
                    }
                    if bp {
                        writer
                            .sql
                            .push_str(&format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(\"d{i}\")"));
                    } else {
                        writer.sql.push_str(&format!("\"d{i}\""));
                    }
                }
                for (at, sort) in query.sort.iter().enumerate() {
                    writer
                        .sql
                        .push_str(if at == 0 { " ORDER BY " } else { ", " });
                    let d_idx = query
                        .targets
                        .iter()
                        .take(sort.target)
                        .filter(|t| !t.junk)
                        .count();
                    let bp = col_is_bpchar.get(d_idx) == Some(&true);
                    if bp {
                        writer
                            .sql
                            .push_str(&format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(\"d{d_idx}\")"));
                    } else {
                        writer.sql.push_str(&format!("\"d{d_idx}\""));
                    }
                    writer
                        .sql
                        .push_str(match (sort.descending, sort.nulls_first) {
                            (false, false) => " ASC NULLS LAST",
                            (false, true) => " ASC NULLS FIRST",
                            (true, false) => " DESC NULLS LAST",
                            (true, true) => " DESC NULLS FIRST",
                        });
                }
                writer.limit()?;
            } else {
                let use_group_distinct = distinct_bpchar && query.from.is_some();
                let head = if query.exprs.distinct && !distinct_bpchar {
                    "SELECT DISTINCT "
                } else {
                    "SELECT "
                };
                writer.sql.push_str(head);
                writer.emit_top_select_targets()?;
                if let (Some(locking), Some(rid)) = (query.locking, rowid_alias) {
                    if writer.aliased {
                        writer
                            .sql
                            .push_str(&format!(", {}.{rid}", writer.table_alias(locking.table)));
                    } else {
                        writer.sql.push_str(&format!(", {rid}"));
                    }
                }
                writer.from()?;
                writer.filter()?;
                if use_group_distinct {
                    writer.emit_distinct_bpchar_group_by(&query.targets)?;
                } else {
                    writer.grouped()?;
                }
                let emitted_roots = emitted_non_junk_targets(&query.targets, None);
                if let Some(having) = query.exprs.having {
                    let need_agg_anchor = query.group.is_empty()
                        && (!query.exprs.has_aggregates
                            || (!writer.any_has_unlifted_agg(&emitted_roots)?
                                && !writer.any_has_unlifted_agg(&[having])?));
                    if need_agg_anchor {
                        writer.sql.push_str(" HAVING (count(*) >= 0 AND (");
                        writer.filter_expr(having)?;
                        writer.sql.push_str("))");
                    } else {
                        writer.sql.push_str(" HAVING ");
                        writer.filter_expr(having)?;
                    }
                } else if query.exprs.has_aggregates
                    && query.group.is_empty()
                    && !writer.any_has_unlifted_agg(&emitted_roots)?
                {
                    writer.sql.push_str(" HAVING count(*) >= 0");
                }
                writer.ordered()?;
                match (query.locking, rowid_alias) {
                    (None, _) | (_, None) => writer.limit()?,
                    (Some(locking), Some(rid)) => {
                        let limit = writer.limit_value()?;
                        lock = Some(Box::new(row_lock(RowLockCtx {
                            query,
                            session,
                            params,
                            locking,
                            rowid_alias: rid,
                            limit,
                            names: &names,
                            plan: &plan,
                            aliased: writer.aliased,
                        })?));
                    }
                }
            }
        }
        Command::Update => {
            let target_idx = writer.assigned_table_idx()?;
            let table = writer.assigned()?;
            writer.sql.push_str("UPDATE ");
            writer.sql.push_str(&table);
            if writer.aliased {
                writer.sql.push_str(" AS ");
                writer.sql.push_str(&writer.table_alias(target_idx));
            }
            let snap_probe = writer.snapshot_cte.as_ref().map(|s| s.name.clone());
            let mut set_idx = 0usize;
            writer.list(" SET ", &query.targets, |w, target| {
                w.assigned_name(target)?;
                w.sql.push_str(" = ");
                if set_idx == 0
                    && let Some(snap) = snap_probe.as_deref()
                {
                    // Force the materialized pre-statement snapshot CTE to populate before row 1's
                    // write even if the user's subquery sits inside a short-circuited branch.
                    // `EXISTS(...) = -1` is always false, cannot short-circuit like `OR 1`, runs in
                    // O(1) after materialization, and evaluates the target expression once in ELSE.
                    w.sql.push_str(&format!(
                        "(CASE WHEN (EXISTS (SELECT 1 FROM {})) = -1 THEN NULL ELSE (",
                        quoted(snap)
                    ));
                    w.expr(target.expr)?;
                    w.sql.push_str(") END)");
                } else {
                    w.expr(target.expr)?;
                }
                set_idx = set_idx.saturating_add(1);
                Ok(())
            })?;
            writer.filter()?;
        }
        Command::Delete => {
            let target_idx = writer.assigned_table_idx()?;
            let table = writer.assigned()?;
            writer.sql.push_str("DELETE FROM ");
            writer.sql.push_str(&table);
            if writer.aliased {
                writer.sql.push_str(" AS ");
                writer.sql.push_str(&writer.table_alias(target_idx));
            }
            writer.filter()?;
        }
        Command::Insert => {
            let table = writer.assigned()?;
            let has_do_update = matches!(
                query.exprs.on_conflict.as_ref().map(|oc| &oc.action),
                Some(OnConflictAction::Update { .. })
            );
            writer.sql.push_str("INSERT INTO ");
            writer.sql.push_str(&table);
            if has_do_update {
                writer.sql.push_str(" AS ");
                writer.sql.push_str(&quoted(&writer.upsert_target_alias));
            }
            writer.list(" (", &query.targets, |w, target| w.assigned_name(target))?;
            if query.from.is_none() {
                if query.exprs.values_width > 0 {
                    writer.sql.push_str(") VALUES ");
                    for (row_idx, row) in query.targets.chunks(query.exprs.values_width).enumerate()
                    {
                        if row_idx > 0 {
                            writer.sql.push_str(", ");
                        }
                        writer.sql.push('(');
                        for (col_idx, target) in row.iter().enumerate() {
                            if col_idx > 0 {
                                writer.sql.push_str(", ");
                            }
                            writer.expr(target.expr)?;
                        }
                        writer.sql.push(')');
                    }
                } else {
                    writer.list(") VALUES (", &query.targets, |w, target| {
                        w.expr(target.expr)
                    })?;
                    writer.sql.push(')');
                }
            } else {
                writer.list(") SELECT ", &query.targets, |w, target| w.expr(target.expr))?;
                writer.from()?;
                writer.filter()?;
            }
            writer.on_conflict()?;
        }
    }
    Ok(Lowered {
        sql: writer.sql,
        binds: writer.binds,
        fields: Vec::new(),
        lock,
    })
}

/// The statement that locks one row of `query`'s table, a SELECT that locks its rows: `UPDATE "t"
/// SET rowid = rowid WHERE (<the SELECT's WHERE>) IS TRUE AND rowid >= ?n AND rowid <= ?n
/// RETURNING <its columns>`. A row held by another open transaction leaves it suspended, and a
/// SKIP LOCKED or NOWAIT lock abandons it there: only a statement journal undoes that alone, and
/// the engine keeps one for a write that may touch several rows and may abort
/// (`usesStmtJournal = isMultiWrite && mayAbort`, crates/engine/vdbe/builder.rs;
/// crates/engine/translate/stmt_journal.rs). The rowid as a range, with the WHERE behind `IS
/// TRUE` (which keeps the rows it keeps, NULL being no match either way), is no point lookup, and
/// the rowid, a unique key, may abort: without the journal the abandoned statement's transaction
/// could no longer commit.
/// Pick the first SQLite rowid alias (`rowid`, `_rowid_`, `oid`) not shadowed ASCII
/// case-insensitively by any column of `table`. Fails closed `0A000` if all three are shadowed.
fn unshadowed_rowid_alias(table: &Table) -> Result<&'static str, Error> {
    ["rowid", "_rowid_", "oid"]
        .into_iter()
        .find(|alias| {
            !table
                .columns
                .iter()
                .any(|c| c.name.eq_ignore_ascii_case(alias))
        })
        .ok_or_else(|| {
            Error::unsupported(
                "row locking on a table whose columns shadow rowid, _rowid_, and oid",
            )
        })
}

struct RowLockCtx<'a> {
    query: &'a Query,
    session: &'a Session<'a>,
    params: &'a [Option<Value>],
    locking: Locking,
    rowid_alias: &'static str,
    limit: Option<i64>,
    names: &'a InternalNames,
    plan: &'a StatementPlan,
    aliased: bool,
}

fn row_lock(ctx: RowLockCtx<'_>) -> Result<RowLock, Error> {
    let RowLockCtx {
        query,
        session,
        params,
        locking,
        rowid_alias,
        limit,
        names,
        plan,
        aliased,
    } = ctx;
    if let Some(filter) = query.filter
        && let Some(sub_id) = query.exprs.first(
            filter,
            |e| {
                matches!(
                    &e.kind,
                    ExprKind::Func { function, .. } if crate::expr::is_sublink_proc(function)
                )
            },
            |_, _| Ok(false),
        )?
    {
        return Err(
            Error::unsupported("a subquery in a SELECT ... FOR UPDATE's WHERE clause")
                .at(query.exprs.get(sub_id)?.location),
        );
    }
    let lock_table = query
        .tables
        .get(locking.table)
        .ok_or_else(|| Error::internal("a table of the statement's is missing"))?;
    let (_, relation) = session
        .relations
        .name(lock_table.oid)
        .ok_or_else(|| Error::internal("the statement's table is missing"))?;
    let mut writer = Writer {
        query,
        session,
        params,
        constant: query.exprs.constant(),
        folded: query.exprs.folded(),
        plan,
        aliased,
        cte_names: names.cte_names.clone(),
        series_name: names.series_name.clone(),
        upsert_target_alias: names.upsert_target_alias.clone(),
        lifted_alias: names.lifted_alias.clone(),
        snapshot_cte: None,
        row_lock_table: Some((locking.table, relation.clone())),
        lifted_plans: Vec::new(),
        suspended_lifted: Vec::new(),
        block_tables: vec![tables_in_from(query, query.from)?],
        conditions: Vec::new(),
        sql: String::new(),
        binds: Vec::new(),
        bound: vec![0; query.exprs.iter().count()],
        in_upsert_update: false,
    };
    writer.with_preamble()?;
    let name = quoted(&relation);
    writer.sql.push_str(&format!(
        "UPDATE {name} SET {rowid_alias} = {rowid_alias} WHERE "
    ));
    if let Some(filter) = query.filter {
        writer.sql.push('(');
        writer.filter_expr(filter)?;
        writer.sql.push_str(") IS TRUE AND ");
    }
    // Lower RETURNING before numbering `?{rowid}` so `rowid` is always the final bind parameter
    // (matching `execute.rs::lock_statement`, which binds `rowid` at `lock.binds.len() + 1`).
    let prefix_sql = std::mem::take(&mut writer.sql);
    writer.list(" RETURNING ", &query.targets, |w, target| {
        if w.is_unconstrained_bpchar(target.expr) {
            w.padded_expr(target.expr)
        } else {
            w.expr(target.expr)
        }
    })?;
    let returning_sql = std::mem::take(&mut writer.sql);
    let rowid = writer
        .binds
        .len()
        .checked_add(1)
        .ok_or_else(|| Error::internal("a statement has too many parameters"))?;
    writer.sql = format!(
        "{prefix_sql}{rowid_alias} >= ?{rowid} AND {rowid_alias} <= ?{rowid}{returning_sql}"
    );
    Ok(RowLock {
        sql: writer.sql,
        binds: writer.binds,
        limit,
        strength: locking.strength,
        wait: locking.wait,
        relation,
    })
}

/// A statement's result columns: none for one that isn't a SELECT.
pub fn fields(query: &Query) -> Result<Vec<Field>, Error> {
    if query.command != Command::Select {
        return Ok(Vec::new());
    }
    let mut fields = Vec::with_capacity(query.targets.len());
    for target in query.targets.iter().filter(|target| !target.junk) {
        let expr = query.exprs.get(target.expr)?;
        let (table, attnum) = origin(query, target.expr)?;
        fields.push(Field {
            name: target.name.clone(),
            table,
            attnum,
            type_oid: expr.type_oid,
            typmod: expr.typmod,
        });
    }
    Ok(fields)
}

/// `markTargetListOrigin` (src/backend/parser/parse_target.c): the table and column a result's is,
/// a subquery's or CTE's column being what its expression is; zeros for an expression's.
fn origin(query: &Query, root: ExprId) -> Result<(u32, usize), Error> {
    let mut id = root;
    // A subquery's or CTE's expressions are of tables before it.
    let limit = query.tables.len().saturating_add(query.exprs.ctes.len());
    for _ in 0..=limit {
        let ExprKind::Var { table, attnum } = query.exprs.get(id)?.kind else {
            return Ok((0, 0));
        };
        let tbl = query
            .tables
            .get(table)
            .ok_or_else(|| Error::internal("a table of the statement's is missing"))?;
        if let Some(output) = tbl
            .outputs
            .as_ref()
            .and_then(|outputs| outputs.get(attnum.checked_sub(1)?))
        {
            id = *output;
            continue;
        }
        if let Some((_, cte_idx)) = query.exprs.cte_refs.iter().find(|(t, _)| *t == table) {
            let cte = query
                .exprs
                .ctes
                .get(*cte_idx)
                .ok_or_else(|| Error::internal("a CTE is missing"))?;
            let Some(target) = cte
                .query
                .targets
                .iter()
                .filter(|t| !t.junk)
                .nth(attnum.saturating_sub(1))
            else {
                return Ok((0, 0));
            };
            id = target.expr;
            continue;
        }
        if tbl.oid == 0 {
            return Ok((0, 0));
        }
        return Ok((tbl.oid, attnum));
    }
    Err(Error::internal("a subquery's column is of its own"))
}

/// Which nested `SelectCore` to expand iteratively onto the `Piece` stack.
#[derive(Clone, Copy)]
enum SelectRef {
    Cte(usize),
    SubQuery(usize),
    SubQueryIn(usize),
    SubQueryExists(usize),
    SubQueryScalarAliased(usize),
    SubQueryScalarRow1(usize),
    SubQueryScalarRow2Check(usize),
    SubQueryScalarDistinctTag(usize),
}

/// A piece of an expression's or nested SELECT's text.
enum Piece {
    Text(Cow<'static, str>),
    Expr(ExprId),
    FilterExpr(ExprId),
    PaddedExpr(ExprId),
    CaseTail {
        expr_id: ExprId,
        next_pair: usize,
        padded: bool,
    },
    CoalesceTail {
        expr_id: ExprId,
        next_idx: usize,
        padded: bool,
        emitted_second: bool,
    },
    Select(SelectRef),
    EnterUpsert,
    LeaveUpsert,
    PushLifted(Box<LiftedAggPlan>),
    PopLifted,
    SuspendLifted(usize),
    ResumeLifted,
    PushBlockTables(Vec<usize>),
    PopBlockTables,
}

/// A piece of FROM's text.
enum Place {
    Text(&'static str),
    Condition(ExprId),
    /// A place in the join tree.
    Join(usize),
}

/// Collision-free internal identifiers generated for one statement's SQL lowering.
struct InternalNames {
    cte_names: Vec<String>,
    series_name: String,
    upsert_target_alias: String,
    snapshot_name: String,
    lifted_alias: String,
}

impl InternalNames {
    fn for_query(query: &Query, session: &Session<'_>) -> Self {
        let mut reserved: Vec<String> = query
            .tables
            .iter()
            .filter(|t| t.oid != 0)
            .filter_map(|t| session.relations.name(t.oid).map(|(_, name)| name))
            .collect();
        reserved.push("excluded".to_owned());
        let mut alloc = |base: &str| {
            let mut candidate = base.to_owned();
            for _ in 0..=reserved.len() {
                if !reserved.iter().any(|n| n.eq_ignore_ascii_case(&candidate)) {
                    break;
                }
                candidate.insert(0, '_');
            }
            reserved.push(candidate.clone());
            candidate
        };
        let mut cte_names = Vec::with_capacity(query.exprs.ctes.len());
        for i in 0..query.exprs.ctes.len() {
            cte_names.push(alloc(&format!("__pg_cte_{i}")));
        }
        let series_name = alloc("__pg_series");
        let upsert_target_alias = alloc("__pg_tgt");
        let snapshot_name = alloc("__pg_snap");
        let lifted_alias = alloc("__pg_lagg");
        Self {
            cte_names,
            series_name,
            upsert_target_alias,
            snapshot_name,
            lifted_alias,
        }
    }
}

/// Pre-materialized snapshot CTE for `UPDATE` statements whose `SET` subqueries read the target
/// table, guaranteeing statement-level snapshot isolation across rows.
struct SnapshotCte {
    name: String,
    target_oid: u32,
    target_idx: usize,
}

/// Rewrite plan for a query block whose own aggregates appear inside child `SubLink`s
/// (e.g. `SELECT EXISTS(SELECT sum(o.k))`, `SELECT (SELECT (SELECT max(i.k)) FROM t AS i WHERE i.k = o.k)`).
#[derive(Clone)]
enum LiftedAggPlan {
    /// Uncorrelated block (or top-level SELECT): evaluate aggregates and grouped columns once in a
    /// derived table `FROM (<inner>) AS <alias>` and reference them as `<alias>."col"`.
    Derived {
        owner_qid: usize,
        alias: String,
        aggs: Vec<(ExprId, String)>,
        group_exprs: Vec<(ExprId, String)>,
        vars: Vec<((usize, usize), String)>,
    },
    /// Correlated ungrouped subquery block: expand each owned aggregate inline as
    /// `(SELECT (<agg>) FROM <from> WHERE <filter>)` so outer correlated aliases stay in scope.
    CorrelatedScalar {
        owner_qid: usize,
        aggs: Vec<ExprId>,
        from: Option<usize>,
        filter: Option<ExprId>,
    },
}

impl LiftedAggPlan {
    fn owner_qid(&self) -> usize {
        match self {
            Self::Derived { owner_qid, .. } | Self::CorrelatedScalar { owner_qid, .. } => {
                *owner_qid
            }
        }
    }

    fn alias(&self) -> &str {
        match self {
            Self::Derived { alias, .. } => alias,
            Self::CorrelatedScalar { .. } => "",
        }
    }

    fn contains_agg(&self, id: ExprId) -> bool {
        match self {
            Self::Derived { aggs, .. } => aggs.iter().any(|(eid, _)| *eid == id),
            Self::CorrelatedScalar { aggs, .. } => aggs.contains(&id),
        }
    }
}

/// Resolution of an expression against an active `LiftedAggPlan`.
enum LiftedHit {
    Column(String),
    CorrelatedAgg {
        owner_qid: usize,
        from: Option<usize>,
        filter: Option<ExprId>,
    },
}

struct Writer<'a> {
    query: &'a Query,
    session: &'a Session<'a>,
    /// `$n`'s values.
    params: &'a [Option<Value>],
    /// [`crate::expr::Exprs::constant`].
    constant: Vec<bool>,
    /// [`crate::expr::Exprs::folded`].
    folded: Vec<bool>,
    /// Precomputed PG 19 constant-folding, CTE demand, and row-pulling plan for this statement.
    plan: &'a StatementPlan,
    /// Whether FROM's tables are written with aliases, and columns by them: there are several.
    aliased: bool,
    /// Unique mangled SQLite CTE names (`__pg_cte_0`, ...), guaranteed disjoint from base tables.
    cte_names: Vec<String>,
    /// Collision-free internal name for `generate_series` CTE.
    series_name: String,
    /// Collision-free emitted target alias for `INSERT ... ON CONFLICT DO UPDATE`.
    upsert_target_alias: String,
    /// Collision-free base alias for derived tables holding lifted outer aggregates.
    lifted_alias: String,
    /// Pre-materialized target-table snapshot CTE when an `UPDATE`'s `SET` reads the target table.
    snapshot_cte: Option<SnapshotCte>,
    /// Active `row_lock` target `(table_idx, base_relation_name)`: SQLite resolves UPDATE
    /// `RETURNING` columns via the base table name, never an UPDATE alias.
    row_lock_table: Option<(usize, String)>,
    /// Active rewrite plans for lifted outer-owned aggregates.
    lifted_plans: Vec<LiftedAggPlan>,
    /// `owner_qid`s of lifted plans temporarily suspended while emitting their own inner query.
    suspended_lifted: Vec<usize>,
    /// Range-table indices belonging to the current query block's `FROM` clause (innermost last).
    block_tables: Vec<Vec<usize>>,
    /// The conditions of joins with a subquery that is one row, which WHERE holds.
    conditions: Vec<ExprId>,
    sql: String,
    binds: Vec<(u32, Option<Value>)>,
    /// Each expression's parameter's number, 0 for one that isn't bound.
    bound: Vec<usize>,
    /// True while lowering `ON CONFLICT DO UPDATE SET/WHERE` so target table columns qualify by
    /// `upsert_target_alias` alongside `excluded."col"`.
    in_upsert_update: bool,
}

impl Writer<'_> {
    /// The quoted name of a relation: an engine table by that name, a catalog by its own.
    fn name(&self, table: &Table) -> Result<String, Error> {
        let (_, name) = self
            .session
            .relations
            .name(table.oid)
            .ok_or_else(|| Error::internal("the statement's table is missing"))?;
        Ok(quoted(&name))
    }

    /// The range-table index of the table an INSERT, UPDATE or DELETE changes.
    fn assigned_table_idx(&self) -> Result<usize, Error> {
        self.query
            .exprs
            .result_relation
            .ok_or_else(|| Error::internal("a statement has no table to assign to"))
    }

    /// The quoted name of the table an INSERT, UPDATE or DELETE changes.
    fn assigned(&self) -> Result<String, Error> {
        let idx = self.assigned_table_idx()?;
        self.name(self.table(idx)?)
    }

    fn table(&self, at: usize) -> Result<&Table, Error> {
        self.query
            .tables
            .get(at)
            .ok_or_else(|| Error::internal("a table of the statement's is missing"))
    }

    fn join(&self, at: usize) -> Result<Join, Error> {
        let join = self.query.joins.get(at).copied();
        join.ok_or_else(|| Error::internal("a join is missing"))
    }

    /// Whether a place in the join tree is a subquery of expressions alone.
    fn one_row(&self, at: usize) -> Result<bool, Error> {
        match self.join(at)? {
            Join::Table(table) => Ok(self.table(table)?.outputs.is_some()),
            Join::Of { .. } => Ok(false),
        }
    }

    fn is_const_false_or_null(&self, id: ExprId) -> bool {
        self.plan
            .fold_cache
            .get(id.index())
            .is_some_and(FoldedVal::is_const_false_or_null)
    }

    fn folded_const(&self, id: ExprId) -> Option<&Option<Value>> {
        match self.plan.fold_cache.get(id.index()) {
            Some(FoldedVal::Const(v)) => Some(v),
            _ => None,
        }
    }

    fn is_cte_var(&self, id: ExprId) -> bool {
        matches!(
            self.query.exprs.get(id).map(|e| &e.kind),
            Ok(ExprKind::Var { table, .. })
                if self.query.exprs.cte_refs.iter().any(|(t, _)| t == table)
        )
    }

    /// ` FROM` what a SELECT reads: relations, and the rows [`Self::with_series`] names, joined. A subquery that is
    /// one row of expressions leaves its join, whose condition is WHERE's.
    fn from(&mut self) -> Result<(), Error> {
        let Some(root) = self.query.from else {
            return Ok(());
        };
        if self.one_row(root)? {
            return Ok(());
        }
        let mut places = vec![Place::Join(root), Place::Text(" FROM ")];
        while let Some(place) = places.pop() {
            match place {
                Place::Text(text) => self.sql.push_str(text),
                Place::Condition(on) => {
                    self.sql.push_str(" ON ");
                    self.filter_expr(on)?;
                }
                Place::Join(at) => match self.join(at)? {
                    Join::Table(table) => self.relation(table)?,
                    Join::Of {
                        left,
                        right,
                        outer,
                        on,
                    } => {
                        let rest = match (self.one_row(left)?, self.one_row(right)?) {
                            (true, true) => {
                                return Err(Error::unsupported("a join of two subqueries"));
                            }
                            (true, false) => Some(right),
                            (false, true) => Some(left),
                            (false, false) => None,
                        };
                        if let Some(rest) = rest {
                            if outer {
                                return Err(Error::unsupported(
                                    "an outer join with a subquery of expressions",
                                ));
                            }
                            self.conditions.extend(on);
                            places.push(Place::Join(rest));
                            continue;
                        }
                        if matches!(self.join(right)?, Join::Of { .. }) {
                            return Err(Error::unsupported("a join on the right of a join"));
                        }
                        if outer && on.is_some_and(|cond| self.is_const_false_or_null(cond)) {
                            places.push(Place::Join(left));
                            continue;
                        }
                        places.extend(on.map(Place::Condition));
                        places.push(Place::Join(right));
                        places.push(Place::Text(match (outer, on) {
                            (true, _) => " LEFT JOIN ",
                            (false, Some(_)) => " JOIN ",
                            (false, None) => " CROSS JOIN ",
                        }));
                        places.push(Place::Join(left));
                    }
                },
            }
        }
        Ok(())
    }

    /// Range-table alias for `at`, avoiding collisions with `row_lock_table`'s base name.
    fn table_alias(&self, at: usize) -> String {
        let candidate = alias(at);
        if self
            .row_lock_table
            .as_ref()
            .is_some_and(|(_, base)| base.eq_ignore_ascii_case(&candidate))
        {
            format!("__pg_t{at}")
        } else {
            candidate
        }
    }

    fn is_unconstrained_bpchar(&self, id: ExprId) -> bool {
        self.query
            .exprs
            .get(id)
            .is_ok_and(|e| e.type_oid == type_oid::BPCHAR && e.typmod < 0)
    }

    fn emit_top_select_targets(&mut self) -> Result<(), Error> {
        let mut first = true;
        for target in self.query.targets.iter().filter(|t| !t.junk) {
            if !first {
                self.sql.push_str(", ");
            }
            first = false;
            if self.is_unconstrained_bpchar(target.expr) {
                self.padded_expr(target.expr)?;
            } else {
                self.expr(target.expr)?;
            }
        }
        Ok(())
    }

    fn emit_distinct_bpchar_group_by(&mut self, targets: &[Target]) -> Result<(), Error> {
        let mut first = true;
        for target in targets.iter().filter(|t| !t.junk) {
            self.sql.push_str(if first { " GROUP BY " } else { ", " });
            first = false;
            if self.is_unconstrained_bpchar(target.expr) {
                self.sql
                    .push_str(&format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}("));
                self.expr(target.expr)?;
                self.sql.push(')');
            } else {
                self.sql.push('(');
                self.expr(target.expr)?;
                self.sql.push(')');
            }
        }
        Ok(())
    }

    /// Build flat `Piece`s for the inner aggregation subquery of a `Derived` lifted-aggregate plan
    /// (zero Rust recursion: returns `Vec<Piece>` scheduled onto the caller's `drain_pieces` stack).
    fn build_lifted_inner_pieces(
        &self,
        plan: &LiftedAggPlan,
        from: Option<usize>,
        filter: Option<ExprId>,
        targets: &[Target],
        group: &[usize],
    ) -> Result<Vec<Piece>, Error> {
        let LiftedAggPlan::Derived {
            aggs,
            group_exprs,
            vars,
            ..
        } = plan
        else {
            return Err(Error::internal(
                "build_lifted_inner_pieces called on non-Derived plan",
            ));
        };
        let mut out = vec![Piece::Text("SELECT ".into())];
        let mut first = true;
        for &(agg_id, ref col) in aggs {
            if !first {
                out.push(Piece::Text(", ".into()));
            }
            first = false;
            out.push(Piece::Text("(".into()));
            out.push(Piece::Expr(agg_id));
            out.push(Piece::Text(format!(") AS {}", quoted(col)).into()));
        }
        for &((table, attnum), ref col) in vars {
            if !first {
                out.push(Piece::Text(", ".into()));
            }
            first = false;
            if let Some(output) = self.output(table, attnum)? {
                out.push(Piece::Text("(".into()));
                out.push(Piece::Expr(output));
                out.push(Piece::Text(format!(") AS {}", quoted(col)).into()));
            } else {
                let rn = self.read_name(table, attnum)?;
                out.push(Piece::Text(format!("{rn} AS {}", quoted(col)).into()));
            }
        }
        for &(g_expr, ref col) in group_exprs {
            if !first {
                out.push(Piece::Text(", ".into()));
            }
            first = false;
            out.push(Piece::Text("(".into()));
            out.push(Piece::Expr(g_expr));
            out.push(Piece::Text(format!(") AS {}", quoted(col)).into()));
        }
        if first {
            out.push(Piece::Text("1".into()));
        }
        let (from_pcs, mut pulled) = self.build_from_pieces(from)?;
        out.extend(from_pcs);
        pulled.extend(filter);
        for (i, cond) in pulled.into_iter().enumerate() {
            out.push(Piece::Text(if i == 0 { " WHERE " } else { " AND " }.into()));
            out.push(Piece::FilterExpr(cond));
        }
        for (i, &g_idx) in group.iter().enumerate() {
            out.push(Piece::Text(if i == 0 { " GROUP BY " } else { ", " }.into()));
            let target = targets
                .get(g_idx)
                .ok_or_else(|| Error::internal("GROUP BY target missing"))?;
            if self.is_unconstrained_bpchar(target.expr) {
                out.push(Piece::Text(
                    format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
                ));
                out.push(Piece::Expr(target.expr));
                out.push(Piece::Text(")".into()));
            } else {
                out.push(Piece::Text("(".into()));
                out.push(Piece::Expr(target.expr));
                out.push(Piece::Text(")".into()));
            }
        }
        Ok(out)
    }

    /// A table of FROM's, under its alias where there are several (or subqueries/CTEs are present).
    fn relation_sql(&self, at: usize) -> Result<String, Error> {
        let table = self.table(at)?;
        let name = if table.series.is_some() {
            if self.plan.used_tables.get(at) != Some(&true) {
                "(SELECT NULL AS \"value\" WHERE 0)".to_owned()
            } else {
                quoted(&self.series_name)
            }
        } else if let Some((_, cte_idx)) = self.query.exprs.cte_refs.iter().find(|(t, _)| *t == at)
        {
            if self.plan.emit_ctes.get(*cte_idx) != Some(&true) {
                let cols: Vec<String> = (0..table.columns.len().max(1))
                    .map(|c| format!("NULL AS {}", quoted(&format!("c{c}"))))
                    .collect();
                format!("(SELECT {} WHERE 0)", cols.join(", "))
            } else {
                let cte_name = self
                    .cte_names
                    .get(*cte_idx)
                    .ok_or_else(|| Error::internal("a CTE reference is missing"))?;
                quoted(cte_name)
            }
        } else if let Some(snap) = self.snapshot_cte.as_ref()
            && at != snap.target_idx
            && table.oid == snap.target_oid
        {
            quoted(&snap.name)
        } else {
            self.name(table)?
        };
        Ok(if self.aliased {
            format!("{name} AS {}", self.table_alias(at))
        } else {
            name
        })
    }

    fn relation(&mut self, at: usize) -> Result<(), Error> {
        let text = self.relation_sql(at)?;
        self.sql.push_str(&text);
        Ok(())
    }

    /// Emit `WITH [RECURSIVE] ...` preamble combining any pre-write snapshot CTE, reachable
    /// top-level/uncorrelated user non-recursive CTEs (under collision-free mangled names and
    /// positional column aliases), and any reachable `generate_series` CTE.
    fn with_preamble(&mut self) -> Result<(), Error> {
        let has_snap = self.snapshot_cte.is_some();
        let has_used_ctes = self
            .plan
            .emit_ctes
            .iter()
            .enumerate()
            .any(|(i, u)| *u && self.plan.local_cte.get(i) != Some(&true));
        let has_series =
            self.query.tables.iter().enumerate().any(|(idx, t)| {
                t.series.is_some() && self.plan.used_tables.get(idx) == Some(&true)
            });
        if !has_snap && !has_used_ctes && !has_series {
            return Ok(());
        }
        let series_def = self.series_cte_def()?;
        let is_recursive = matches!(series_def, Some((true, _)));
        let mut pieces: Vec<Piece> = Vec::new();
        pieces.push(Piece::Text(
            if is_recursive {
                "WITH RECURSIVE "
            } else {
                "WITH "
            }
            .into(),
        ));
        let mut emitted = false;
        if let Some(snap) = self.snapshot_cte.as_ref() {
            let target = self.table(snap.target_idx)?;
            let target_sql = self.name(target)?;
            let cols: Vec<String> = target.columns.iter().map(|c| quoted(&c.name)).collect();
            pieces.push(Piece::Text(
                format!(
                    "{} AS MATERIALIZED (SELECT {} FROM {target_sql})",
                    quoted(&snap.name),
                    cols.join(", ")
                )
                .into(),
            ));
            emitted = true;
        }
        for (i, cte) in self.query.exprs.ctes.iter().enumerate() {
            if self.plan.emit_ctes.get(i) != Some(&true)
                || self.plan.local_cte.get(i) == Some(&true)
            {
                continue;
            }
            if emitted {
                pieces.push(Piece::Text(", ".into()));
            }
            emitted = true;
            let cte_name = self
                .cte_names
                .get(i)
                .ok_or_else(|| Error::internal("a CTE name is missing"))?;
            let cols: Vec<String> = (0..cte.columns.len())
                .map(|c| quoted(&format!("c{c}")))
                .collect();
            pieces.push(Piece::Text(
                format!("{}({}) AS (", quoted(cte_name), cols.join(", ")).into(),
            ));
            pieces.push(Piece::Select(SelectRef::Cte(i)));
            pieces.push(Piece::Text(")".into()));
        }
        if let Some((_, series_sql)) = series_def {
            if emitted {
                pieces.push(Piece::Text(", ".into()));
            }
            pieces.push(Piece::Text(series_sql.into()));
        }
        pieces.push(Piece::Text(" ".into()));
        self.drain_pieces(pieces)
    }

    /// `generate_series_step_int8` (src/backend/utils/adt/int8.c) CTE definition, without leading
    /// `WITH [RECURSIVE] `. Returns `(needs_recursive, cte_sql)` over strictly demanded tables.
    /// Zero-step series defer `22023` to execution via `pg_proc_1068` so unpulled rows never error.
    fn series_cte_def(&mut self) -> Result<Option<(bool, String)>, Error> {
        let query = self.query;
        let mut given = query
            .tables
            .iter()
            .enumerate()
            .filter(|(idx, _)| self.plan.used_tables.get(*idx) == Some(&true))
            .filter_map(|(_, t)| t.series.as_ref());
        let Some(series) = given.next() else {
            return Ok(None);
        };
        if given.next().is_some() {
            return Err(Error::unsupported("several generate_series"));
        }
        let mut bounds = [None, None, Some(1i64)];
        let given = [Some(series.start), Some(series.stop), series.step];
        for (bound, expr) in bounds.iter_mut().zip(given) {
            let Some(expr) = expr else { continue };
            *bound = match func::eval(&query.exprs, expr, self.session, self.params)? {
                None => None,
                Some(Value::Int4(i)) => Some(i64::from(i)),
                Some(Value::Int8(i)) => Some(i),
                Some(_) => return Err(Error::internal("a series' bound isn't an integer")),
            };
        }
        // A NULL's: no rows.
        let (start, stop, step) = match bounds {
            [Some(start), Some(stop), Some(step)] => (start, stop, step),
            _ => (1, 0, 1),
        };
        let mut bind = |value: i64| {
            self.binds.push((type_oid::INT8, Some(Value::Int8(value))));
            format!("?{}", self.binds.len())
        };
        let series_ident = quoted(&self.series_name);
        if step == 0 {
            let (first, last, by) = (bind(start), bind(stop), bind(step));
            return Ok(Some((
                false,
                format!(
                    "{series_ident}(value) AS (SELECT {PROC_FUNCTION}1068({first}, {last}, {by}))"
                ),
            )));
        }
        let rows = (step > 0) == (start <= stop);
        let past = i128::from(stop).saturating_add(i128::from(step));
        if rows && i64::try_from(past).is_err() {
            return Err(
                Error::unsupported("a generate_series this near the largest bigint")
                    .at(series.location),
            );
        }
        let (first, last, by) = (bind(start), bind(stop), bind(step));
        let within = if step > 0 { "<=" } else { ">=" };
        Ok(Some((
            true,
            format!(
                "{series_ident}(value) AS (SELECT {first} WHERE {first} {within} {last} UNION ALL SELECT value + {by} FROM {series_ident} WHERE value + {by} {within} {last})"
            ),
        )))
    }

    /// Emit `ON CONFLICT ... DO NOTHING / DO UPDATE ...` after INSERT.
    fn on_conflict(&mut self) -> Result<(), Error> {
        let Some(oc) = self.query.exprs.on_conflict.as_ref() else {
            return Ok(());
        };
        let has_do_update = matches!(oc.action, OnConflictAction::Update { .. });
        let mut pieces = vec![Piece::Text(" ON CONFLICT".into())];
        if !oc.arbiter_cols.is_empty() {
            let cols: Vec<String> = oc.arbiter_cols.iter().map(|c| quoted(c)).collect();
            pieces.push(Piece::Text(format!(" ({})", cols.join(", ")).into()));
            if let Some(w) = oc.arbiter_where {
                pieces.push(Piece::Text(" WHERE ".into()));
                if has_do_update {
                    pieces.push(Piece::EnterUpsert);
                }
                pieces.push(Piece::FilterExpr(w));
                if has_do_update {
                    pieces.push(Piece::LeaveUpsert);
                }
            }
        }
        match &oc.action {
            OnConflictAction::Nothing => {
                pieces.push(Piece::Text(" DO NOTHING".into()));
            }
            OnConflictAction::Update {
                targets,
                where_clause,
            } => {
                pieces.push(Piece::Text(" DO UPDATE SET ".into()));
                pieces.push(Piece::EnterUpsert);
                for (i, target) in targets.iter().enumerate() {
                    if i > 0 {
                        pieces.push(Piece::Text(", ".into()));
                    }
                    let col_name = self.column(target.attnum)?;
                    pieces.push(Piece::Text(format!("{} = ", quoted(&col_name)).into()));
                    pieces.push(Piece::Expr(target.expr));
                }
                if let Some(w) = where_clause {
                    pieces.push(Piece::Text(" WHERE ".into()));
                    pieces.push(Piece::FilterExpr(*w));
                }
                pieces.push(Piece::LeaveUpsert);
            }
        }
        self.drain_pieces(pieces)
    }

    fn list(
        &mut self,
        open: &str,
        targets: &[Target],
        mut each: impl FnMut(&mut Self, &Target) -> Result<(), Error>,
    ) -> Result<(), Error> {
        self.sql.push_str(open);
        let mut first = true;
        for target in targets.iter().filter(|target| !target.junk) {
            if !first {
                self.sql.push_str(", ");
            }
            first = false;
            each(self, target)?;
        }
        Ok(())
    }

    /// The column a target assigns, by name.
    fn assigned_name(&mut self, target: &Target) -> Result<(), Error> {
        let name = self.column(target.attnum)?;
        self.sql.push_str(&quoted(&name));
        Ok(())
    }

    fn column(&self, attnum: usize) -> Result<String, Error> {
        let idx = self.assigned_table_idx()?;
        column_of(Some(self.table(idx)?), attnum)
    }

    /// A column read, by name: of a series it is `value`, of a CTE its positional alias `c{i}`.
    fn read_name(&self, at: usize, attnum: usize) -> Result<String, Error> {
        let table = self.table(at)?;
        let is_cte = self.query.exprs.cte_refs.iter().any(|(t, _)| *t == at);
        let name = if table.series.is_some() {
            "value".to_owned()
        } else if is_cte {
            format!("c{}", attnum.saturating_sub(1))
        } else {
            column_of(Some(table), attnum)?
        };
        if self.query.exprs.excluded_table == Some(at) {
            return Ok(format!("excluded.{}", quoted(&name)));
        }
        if self.in_upsert_update && self.query.exprs.result_relation == Some(at) {
            return Ok(format!(
                "{}.{}",
                quoted(&self.upsert_target_alias),
                quoted(&name)
            ));
        }
        if let Some((lock_idx, _)) = self.row_lock_table.as_ref()
            && *lock_idx == at
        {
            return Ok(format!("{}.{}", self.name(table)?, quoted(&name)));
        }
        Ok(if self.aliased {
            format!("{}.{}", self.table_alias(at), quoted(&name))
        } else {
            quoted(&name)
        })
    }

    /// What a column of a subquery of expressions is: none of another table's.
    fn output(&self, at: usize, attnum: usize) -> Result<Option<ExprId>, Error> {
        let Some(outputs) = &self.table(at)?.outputs else {
            return Ok(None);
        };
        let output = attnum.checked_sub(1).and_then(|at| outputs.get(at));
        output
            .copied()
            .map(Some)
            .ok_or_else(|| Error::internal("a subquery's column is missing"))
    }

    fn filter(&mut self) -> Result<(), Error> {
        let mut conditions = std::mem::take(&mut self.conditions);
        conditions.extend(self.query.filter);
        for (at, condition) in conditions.into_iter().enumerate() {
            self.sql.push_str(if at == 0 { " WHERE " } else { " AND " });
            self.filter_expr(condition)?;
        }
        Ok(())
    }

    /// A target GROUP BY or ORDER BY names: by its position, or written again where it is no column of the
    /// result's (or is a padded unconstrained `bpchar` whose blank-insensitive key must be used).
    fn target(&mut self, at: usize) -> Result<(), Error> {
        let query = self.query;
        let target = query
            .targets
            .get(at)
            .ok_or_else(|| Error::internal("a target is missing"))?;
        if self.is_unconstrained_bpchar(target.expr) {
            self.sql
                .push_str(&format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}("));
            self.expr(target.expr)?;
            self.sql.push(')');
            return Ok(());
        }
        if target.junk {
            return self.expr(target.expr);
        }
        // Junk targets are the last.
        self.sql.push_str(&at.saturating_add(1).to_string());
        Ok(())
    }

    fn grouped(&mut self) -> Result<(), Error> {
        let query = self.query;
        for (at, target) in query.group.iter().enumerate() {
            self.sql.push_str(if at == 0 { " GROUP BY " } else { ", " });
            self.target(*target)?;
        }
        Ok(())
    }

    fn ordered(&mut self) -> Result<(), Error> {
        let query = self.query;
        for (at, sort) in query.sort.iter().enumerate() {
            self.sql.push_str(if at == 0 { " ORDER BY " } else { ", " });
            self.target(sort.target)?;
            self.sql
                .push_str(match (sort.descending, sort.nulls_first) {
                    (false, false) => " ASC NULLS LAST",
                    (false, true) => " ASC NULLS FIRST",
                    (true, false) => " DESC NULLS LAST",
                    (true, true) => " DESC NULLS FIRST",
                });
        }
        Ok(())
    }

    fn limit(&mut self) -> Result<(), Error> {
        let Some(value) = self.limit_value()? else {
            return Ok(());
        };
        self.binds.push((type_oid::INT8, Some(Value::Int8(value))));
        self.sql.push_str(&format!(" LIMIT ?{}", self.binds.len()));
        Ok(())
    }

    /// Evaluate an optional LIMIT expression into a non-negative `i64`.
    fn eval_limit_opt(&self, limit: Option<ExprId>) -> Result<Option<i64>, Error> {
        let Some(limit) = limit else {
            return Ok(None);
        };
        let value = match self.folded_const(limit) {
            Some(value) => value.clone(),
            None => self.value(limit)?,
        };
        let value = match value {
            None => return Ok(None),
            Some(Value::Int8(value)) => value,
            Some(_) => return Err(Error::internal("a limit isn't a bigint")),
        };
        if value < 0 {
            return Err(Error::new(
                sqlstate::INVALID_ROW_COUNT_IN_LIMIT_CLAUSE,
                "LIMIT must not be negative".to_owned(),
            )
            .of_its_run());
        }
        Ok(Some(value))
    }

    /// `recompute_limits` (src/backend/executor/nodeLimit.c): a NULL is no limit.
    fn limit_value(&self) -> Result<Option<i64>, Error> {
        self.eval_limit_opt(self.query.limit)
    }

    /// The value of an expression with no column in it: where 19's planner computes it, its refusal is the planner's.
    fn value(&self, id: ExprId) -> Result<Option<Value>, Error> {
        let folded = self.folded.get(id.index()) == Some(&true);
        func::eval(&self.query.exprs, id, self.session, self.params)
            .map_err(|e| if folded { e } else { e.of_its_run() })
    }

    /// An expression's text: a flat walk, whose stack is its own (CLAUDE.md section 11).
    fn expr(&mut self, root: ExprId) -> Result<(), Error> {
        self.drain_pieces(vec![Piece::Expr(root)])
    }

    fn filter_expr(&mut self, root: ExprId) -> Result<(), Error> {
        self.drain_pieces(vec![Piece::FilterExpr(root)])
    }

    fn padded_expr(&mut self, root: ExprId) -> Result<(), Error> {
        self.drain_pieces(vec![Piece::PaddedExpr(root)])
    }

    /// Expand pieces iteratively onto `self.sql` (handles nested expressions, CTEs, and SubLinks
    /// with zero Rust call-stack recursion).
    fn drain_pieces(&mut self, mut initial: Vec<Piece>) -> Result<(), Error> {
        initial.reverse();
        let mut pieces = initial;
        while let Some(piece) = pieces.pop() {
            match piece {
                Piece::Text(text) => self.sql.push_str(&text),
                Piece::EnterUpsert => self.in_upsert_update = true,
                Piece::LeaveUpsert => self.in_upsert_update = false,
                Piece::PushLifted(plan) => self.lifted_plans.push(*plan),
                Piece::PopLifted => {
                    self.lifted_plans.pop();
                }
                Piece::SuspendLifted(qid) => self.suspended_lifted.push(qid),
                Piece::ResumeLifted => {
                    self.suspended_lifted.pop();
                }
                Piece::PushBlockTables(tables) => self.block_tables.push(tables),
                Piece::PopBlockTables => {
                    self.block_tables.pop();
                }
                Piece::Expr(id) => {
                    let mut made = self.pieces(id, false)?;
                    made.reverse();
                    pieces.append(&mut made);
                }
                Piece::FilterExpr(id) => {
                    let mut made = self.pieces(id, true)?;
                    made.reverse();
                    pieces.append(&mut made);
                }
                Piece::PaddedExpr(id) => {
                    let mut made = self.padded_pieces(id)?;
                    made.reverse();
                    pieces.append(&mut made);
                }
                Piece::CaseTail {
                    expr_id,
                    next_pair,
                    padded,
                } => {
                    let mut made = self.case_tail_pieces(expr_id, next_pair, padded)?;
                    made.reverse();
                    pieces.append(&mut made);
                }
                Piece::CoalesceTail {
                    expr_id,
                    next_idx,
                    padded,
                    emitted_second,
                } => {
                    let mut made =
                        self.coalesce_tail_pieces(expr_id, next_idx, padded, emitted_second)?;
                    made.reverse();
                    pieces.append(&mut made);
                }
                Piece::Select(which) => {
                    let mut made = self.select_pieces(which)?;
                    made.reverse();
                    pieces.append(&mut made);
                }
            }
        }
        Ok(())
    }

    /// Build `FROM` pieces and pulled-up one-row subquery conditions for any `from` join root.
    fn build_from_pieces(&self, from: Option<usize>) -> Result<(Vec<Piece>, Vec<ExprId>), Error> {
        let Some(root) = from else {
            return Ok((Vec::new(), Vec::new()));
        };
        if self.one_row(root)? {
            return Ok((Vec::new(), Vec::new()));
        }
        let mut out = Vec::new();
        let mut pulled = Vec::new();
        let mut places = vec![Place::Join(root), Place::Text(" FROM ")];
        while let Some(place) = places.pop() {
            match place {
                Place::Text(text) => out.push(Piece::Text(text.into())),
                Place::Condition(on) => {
                    out.push(Piece::Text(" ON ".into()));
                    out.push(Piece::FilterExpr(on));
                }
                Place::Join(at) => match self.join(at)? {
                    Join::Table(table) => out.push(Piece::Text(self.relation_sql(table)?.into())),
                    Join::Of {
                        left,
                        right,
                        outer,
                        on,
                    } => {
                        let rest = match (self.one_row(left)?, self.one_row(right)?) {
                            (true, true) => {
                                return Err(Error::unsupported("a join of two subqueries"));
                            }
                            (true, false) => Some(right),
                            (false, true) => Some(left),
                            (false, false) => None,
                        };
                        if let Some(rest) = rest {
                            if outer {
                                return Err(Error::unsupported(
                                    "an outer join with a subquery of expressions",
                                ));
                            }
                            pulled.extend(on);
                            places.push(Place::Join(rest));
                            continue;
                        }
                        if matches!(self.join(right)?, Join::Of { .. }) {
                            return Err(Error::unsupported("a join on the right of a join"));
                        }
                        if outer && on.is_some_and(|cond| self.is_const_false_or_null(cond)) {
                            places.push(Place::Join(left));
                            continue;
                        }
                        places.extend(on.map(Place::Condition));
                        places.push(Place::Join(right));
                        places.push(Place::Text(match (outer, on) {
                            (true, _) => " LEFT JOIN ",
                            (false, Some(_)) => " JOIN ",
                            (false, None) => " CROSS JOIN ",
                        }));
                        places.push(Place::Join(left));
                    }
                },
            }
        }
        Ok((out, pulled))
    }

    /// Expand a `SelectCore` (for CTE or SubLink) into flat `Piece`s without recursion.
    fn select_pieces(&mut self, which: SelectRef) -> Result<Vec<Piece>, Error> {
        match which {
            SelectRef::Cte(idx) => {
                let cte = self
                    .query
                    .exprs
                    .ctes
                    .get(idx)
                    .ok_or_else(|| Error::internal("CTE missing during lowering"))?;
                let demanded = self.plan.cte_col_demanded.get(idx).map(Vec::as_slice);
                self.expand_select_core(
                    &cte.query,
                    cte.min_outer_table.is_some(),
                    SelectMode::Full { alias_first: None },
                    None,
                    demanded,
                )
            }
            SelectRef::SubQuery(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(
                    &subq.query,
                    subq.correlated,
                    SelectMode::Full { alias_first: None },
                    None,
                    None,
                )
            }
            SelectRef::SubQueryIn(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(
                    &subq.query,
                    subq.correlated,
                    SelectMode::InSubquery,
                    None,
                    None,
                )
            }
            SelectRef::SubQueryExists(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(
                    &subq.query,
                    subq.correlated,
                    SelectMode::ExistsOne,
                    None,
                    None,
                )
            }
            SelectRef::SubQueryScalarAliased(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(
                    &subq.query,
                    subq.correlated,
                    SelectMode::Full {
                        alias_first: Some("_pg_s"),
                    },
                    Some(" LIMIT 2"),
                    None,
                )
            }
            SelectRef::SubQueryScalarRow1(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(
                    &subq.query,
                    subq.correlated,
                    SelectMode::Full { alias_first: None },
                    Some(" LIMIT 1"),
                    None,
                )
            }
            SelectRef::SubQueryScalarRow2Check(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(
                    &subq.query,
                    subq.correlated,
                    SelectMode::Row2Check,
                    Some(" LIMIT 1 OFFSET 1"),
                    None,
                )
            }
            SelectRef::SubQueryScalarDistinctTag(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(
                    &subq.query,
                    subq.correlated,
                    SelectMode::DistinctTag,
                    Some(" LIMIT 1 OFFSET 1"),
                    None,
                )
            }
        }
    }

    fn expand_select_core(
        &mut self,
        core: &SelectCore,
        correlated: bool,
        mode: SelectMode,
        force_limit: Option<&'static str>,
        cte_demanded: Option<&[bool]>,
    ) -> Result<Vec<Piece>, Error> {
        let mut pieces = Vec::new();
        if matches!(mode, SelectMode::Full { .. }) && core.targets.iter().all(|t| t.junk) {
            return Err(Error::unsupported("a SELECT of no columns"));
        }
        let evaluated_limit = if force_limit.is_none() {
            match mode {
                SelectMode::ExistsOne => None,
                SelectMode::Full { alias_first } => match self.eval_limit_opt(core.limit)? {
                    Some(0) => {
                        let count = core.targets.iter().filter(|t| !t.junk).count();
                        pieces.push(Piece::Text("SELECT ".into()));
                        for i in 0..count {
                            if i > 0 {
                                pieces.push(Piece::Text(", ".into()));
                            }
                            if i == 0
                                && let Some(alias_name) = alias_first
                            {
                                pieces.push(Piece::Text(format!("NULL AS {alias_name}").into()));
                            } else {
                                pieces.push(Piece::Text("NULL".into()));
                            }
                        }
                        pieces.push(Piece::Text(" WHERE 0".into()));
                        return Ok(pieces);
                    }
                    limit => limit,
                },
                SelectMode::InSubquery => match self.eval_limit_opt(core.limit)? {
                    Some(0) => {
                        pieces.push(Piece::Text("SELECT NULL WHERE 0".into()));
                        return Ok(pieces);
                    }
                    limit => limit,
                },
                SelectMode::Row2Check | SelectMode::DistinctTag => {
                    match self.eval_limit_opt(core.limit)? {
                        Some(0) => {
                            pieces.push(Piece::Text("SELECT 1 WHERE 0".into()));
                            return Ok(pieces);
                        }
                        limit => limit,
                    }
                }
            }
        } else {
            None
        };
        let local_ctes_to_emit: Vec<usize> = core
            .local_ctes
            .iter()
            .copied()
            .filter(|&i| {
                self.plan.emit_ctes.get(i) == Some(&true)
                    && self.plan.local_cte.get(i) == Some(&true)
            })
            .collect();
        if !local_ctes_to_emit.is_empty() {
            pieces.push(Piece::Text("WITH ".into()));
            for (pos, &cte_idx) in local_ctes_to_emit.iter().enumerate() {
                if pos > 0 {
                    pieces.push(Piece::Text(", ".into()));
                }
                let cte = self
                    .query
                    .exprs
                    .ctes
                    .get(cte_idx)
                    .ok_or_else(|| Error::internal("a CTE is missing"))?;
                let cte_name = self
                    .cte_names
                    .get(cte_idx)
                    .ok_or_else(|| Error::internal("a CTE name is missing"))?;
                let cols: Vec<String> = (0..cte.columns.len())
                    .map(|c| quoted(&format!("c{c}")))
                    .collect();
                pieces.push(Piece::Text(
                    format!("{}({}) AS (", quoted(cte_name), cols.join(", ")).into(),
                ));
                pieces.push(Piece::Select(SelectRef::Cte(cte_idx)));
                pieces.push(Piece::Text(")".into()));
            }
            pieces.push(Piece::Text(" ".into()));
        }
        let lifted_alias = format!("{}_{}", self.lifted_alias, core.query_id);
        let lifted_plan = if (core.has_aggregates || !core.group.is_empty())
            && !matches!(mode, SelectMode::ExistsOne)
        {
            find_lifted_agg_plan(LiftedAggCtx {
                query: self.query,
                fold_cache: &self.plan.fold_cache,
                emit_ctes: &self.plan.emit_ctes,
                local_cte: &self.plan.local_cte,
                owner_qid: core.query_id,
                from: core.from,
                filter: core.filter,
                targets: &core.targets,
                group: &core.group,
                having: core.having,
                alias: &lifted_alias,
                correlated,
            })?
        } else {
            None
        };
        let own_block_tables = tables_in_from(self.query, core.from)?;
        pieces.push(Piece::PushBlockTables(own_block_tables));
        let is_derived_lifted = matches!(lifted_plan, Some(LiftedAggPlan::Derived { .. }));
        let correlated_scalar_probe = match &lifted_plan {
            Some(LiftedAggPlan::CorrelatedScalar {
                owner_qid,
                aggs,
                from,
                filter,
            }) => Some((*owner_qid, aggs.clone(), *from, *filter)),
            _ => None,
        };
        let is_correlated_scalar = correlated_scalar_probe.is_some();
        let inner_lifted_pieces = if is_derived_lifted && let Some(plan) = lifted_plan.as_ref() {
            Some((
                plan.owner_qid(),
                self.build_lifted_inner_pieces(
                    plan,
                    core.from,
                    core.filter,
                    &core.targets,
                    &core.group,
                )?,
            ))
        } else {
            None
        };
        let has_lifted = lifted_plan.is_some();
        let positional_targets = matches!(mode, SelectMode::Full { .. } | SelectMode::InSubquery);
        let skip_order = matches!(mode, SelectMode::ExistsOne | SelectMode::DistinctTag);
        let distinct_bpchar = matches!(mode, SelectMode::Full { .. })
            && core.distinct
            && core
                .targets
                .iter()
                .any(|t| !t.junk && self.is_unconstrained_bpchar(t.expr));
        let wrap_distinct_bpchar = distinct_bpchar
            && !is_correlated_scalar
            && (!core.group.is_empty()
                || core.having.is_some()
                || core.has_aggregates
                || is_derived_lifted);
        let use_group_distinct = distinct_bpchar
            && !wrap_distinct_bpchar
            && !is_correlated_scalar
            && core.from.is_some();

        if wrap_distinct_bpchar {
            let alias_first = match mode {
                SelectMode::Full { alias_first } => alias_first,
                _ => None,
            };
            let mut col_is_bpchar = Vec::new();
            for target in core.targets.iter().filter(|t| !t.junk) {
                col_is_bpchar.push(self.is_unconstrained_bpchar(target.expr));
            }
            if let Some(plan) = lifted_plan {
                pieces.push(Piece::PushLifted(Box::new(plan)));
            }
            pieces.push(Piece::Text("SELECT ".into()));
            for i in 0..col_is_bpchar.len() {
                if i > 0 {
                    pieces.push(Piece::Text(", ".into()));
                }
                if i == 0
                    && let Some(alias_name) = alias_first
                {
                    pieces.push(Piece::Text(format!("\"d0\" AS {alias_name}").into()));
                } else {
                    pieces.push(Piece::Text(format!("\"d{i}\"").into()));
                }
            }
            pieces.push(Piece::Text(" FROM (SELECT ".into()));
            for (i, target) in core.targets.iter().filter(|t| !t.junk).enumerate() {
                if i > 0 {
                    pieces.push(Piece::Text(", ".into()));
                }
                if col_is_bpchar.get(i) == Some(&true) {
                    pieces.push(Piece::PaddedExpr(target.expr));
                } else {
                    pieces.push(Piece::Expr(target.expr));
                }
                pieces.push(Piece::Text(format!(" AS \"d{i}\"").into()));
            }
            if let Some((owner_qid, inner_pcs)) = inner_lifted_pieces {
                pieces.push(Piece::SuspendLifted(owner_qid));
                pieces.push(Piece::Text(" FROM (".into()));
                pieces.extend(inner_pcs);
                pieces.push(Piece::Text(
                    format!(") AS {}", quoted(&lifted_alias)).into(),
                ));
                pieces.push(Piece::ResumeLifted);
                if let Some(having) = core.having {
                    pieces.push(Piece::Text(" WHERE ".into()));
                    pieces.push(Piece::FilterExpr(having));
                }
            } else {
                let (from_pcs, mut pulled) = self.build_from_pieces(core.from)?;
                pieces.extend(from_pcs);
                pulled.extend(core.filter);
                for (i, cond) in pulled.into_iter().enumerate() {
                    pieces.push(Piece::Text(if i == 0 { " WHERE " } else { " AND " }.into()));
                    pieces.push(Piece::FilterExpr(cond));
                }
                for (i, &target_idx) in core.group.iter().enumerate() {
                    pieces.push(Piece::Text(if i == 0 { " GROUP BY " } else { ", " }.into()));
                    let target = core
                        .targets
                        .get(target_idx)
                        .ok_or_else(|| Error::internal("GROUP BY target missing"))?;
                    if self.is_unconstrained_bpchar(target.expr) {
                        pieces.push(Piece::Text(
                            format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
                        ));
                        pieces.push(Piece::Expr(target.expr));
                        pieces.push(Piece::Text(")".into()));
                    } else {
                        pieces.push(Piece::Text("(".into()));
                        pieces.push(Piece::Expr(target.expr));
                        pieces.push(Piece::Text(")".into()));
                    }
                }
                let emitted_roots = emitted_non_junk_targets(&core.targets, cte_demanded);
                if let Some(having) = core.having {
                    let need_agg_anchor = core.group.is_empty()
                        && (!core.has_aggregates
                            || (!self.any_has_unlifted_agg(&emitted_roots)?
                                && !self.any_has_unlifted_agg(&[having])?));
                    if need_agg_anchor {
                        pieces.push(Piece::Text(" HAVING (count(*) >= 0 AND (".into()));
                        pieces.push(Piece::FilterExpr(having));
                        pieces.push(Piece::Text("))".into()));
                    } else {
                        pieces.push(Piece::Text(" HAVING ".into()));
                        pieces.push(Piece::FilterExpr(having));
                    }
                } else if core.has_aggregates
                    && core.group.is_empty()
                    && !self.any_has_unlifted_agg(&emitted_roots)?
                {
                    pieces.push(Piece::Text(" HAVING count(*) >= 0".into()));
                }
            }
            pieces.push(Piece::Text(") GROUP BY ".into()));
            for (i, &bp) in col_is_bpchar.iter().enumerate() {
                if i > 0 {
                    pieces.push(Piece::Text(", ".into()));
                }
                if bp {
                    pieces.push(Piece::Text(
                        format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(\"d{i}\")").into(),
                    ));
                } else {
                    pieces.push(Piece::Text(format!("\"d{i}\"").into()));
                }
            }
            if !skip_order {
                for (i, sort) in core.sort.iter().enumerate() {
                    pieces.push(Piece::Text(if i == 0 { " ORDER BY " } else { ", " }.into()));
                    let d_idx = core
                        .targets
                        .iter()
                        .take(sort.target)
                        .filter(|t| !t.junk)
                        .count();
                    let bp = col_is_bpchar.get(d_idx) == Some(&true);
                    if bp {
                        pieces.push(Piece::Text(
                            format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(\"d{d_idx}\")").into(),
                        ));
                    } else {
                        pieces.push(Piece::Text(format!("\"d{d_idx}\"").into()));
                    }
                    pieces.push(Piece::Text(
                        match (sort.descending, sort.nulls_first) {
                            (false, false) => " ASC NULLS LAST",
                            (false, true) => " ASC NULLS FIRST",
                            (true, false) => " DESC NULLS LAST",
                            (true, true) => " DESC NULLS FIRST",
                        }
                        .into(),
                    ));
                }
            }
            if let Some(override_limit) = force_limit {
                pieces.push(Piece::Text(override_limit.into()));
            } else if let Some(limit_val) = evaluated_limit {
                let lim_piece = self.bind(type_oid::INT8, Some(Value::Int8(limit_val)));
                pieces.push(Piece::Text(" LIMIT ".into()));
                pieces.push(lim_piece);
            }
            if has_lifted {
                pieces.push(Piece::PopLifted);
            }
            pieces.push(Piece::PopBlockTables);
            return Ok(pieces);
        }

        if let Some(plan) = lifted_plan {
            pieces.push(Piece::PushLifted(Box::new(plan)));
        }
        match mode {
            SelectMode::Full { alias_first } => {
                pieces.push(Piece::Text(
                    if core.distinct && !distinct_bpchar {
                        "SELECT DISTINCT "
                    } else {
                        "SELECT "
                    }
                    .into(),
                ));
                let mut first = true;
                for (col_idx, target) in core.targets.iter().filter(|t| !t.junk).enumerate() {
                    if !first {
                        pieces.push(Piece::Text(", ".into()));
                    }
                    let expr_piece =
                        if cte_demanded.is_some_and(|cols| cols.get(col_idx) == Some(&false)) {
                            Piece::Text("NULL".into())
                        } else if self.is_unconstrained_bpchar(target.expr) {
                            Piece::PaddedExpr(target.expr)
                        } else {
                            Piece::Expr(target.expr)
                        };
                    if first && let Some(alias_name) = alias_first {
                        pieces.push(Piece::Text("(".into()));
                        pieces.push(expr_piece);
                        pieces.push(Piece::Text(format!(") AS {alias_name}").into()));
                    } else {
                        pieces.push(expr_piece);
                    }
                    first = false;
                }
            }
            SelectMode::InSubquery => {
                let target = core
                    .targets
                    .iter()
                    .find(|t| !t.junk)
                    .ok_or_else(|| Error::internal("IN subquery target missing"))?;
                pieces.push(Piece::Text(
                    if core.distinct {
                        "SELECT DISTINCT "
                    } else {
                        "SELECT "
                    }
                    .into(),
                ));
                if self.is_unconstrained_bpchar(target.expr) {
                    pieces.push(Piece::Text(
                        format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
                    ));
                    pieces.push(Piece::Expr(target.expr));
                    pieces.push(Piece::Text(")".into()));
                } else {
                    pieces.push(Piece::Expr(target.expr));
                }
            }
            SelectMode::ExistsOne => {
                pieces.push(Piece::Text("SELECT 1".into()));
            }
            SelectMode::Row2Check => {
                let target = core
                    .targets
                    .iter()
                    .find(|t| !t.junk)
                    .ok_or_else(|| Error::internal("scalar subquery target missing"))?;
                pieces.push(Piece::Text("SELECT (CASE WHEN (".into()));
                pieces.push(Piece::Expr(target.expr));
                pieces.push(Piece::Text(") IS NULL THEN 1 ELSE 1 END)".into()));
            }
            SelectMode::DistinctTag => {
                let target = core
                    .targets
                    .iter()
                    .find(|t| !t.junk)
                    .ok_or_else(|| Error::internal("scalar subquery target missing"))?;
                let bp = self.is_unconstrained_bpchar(target.expr);
                pieces.push(Piece::Text("SELECT DISTINCT (CASE WHEN (".into()));
                pieces.push(Piece::Expr(target.expr));
                pieces.push(Piece::Text(") IS NULL THEN 'N' ELSE 'V' || (".into()));
                if bp {
                    pieces.push(Piece::Text(
                        format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
                    ));
                    pieces.push(Piece::Expr(target.expr));
                    pieces.push(Piece::Text(")".into()));
                } else {
                    pieces.push(Piece::Expr(target.expr));
                }
                pieces.push(Piece::Text(") END)".into()));
            }
        }
        if let Some((owner_qid, inner_pcs)) = inner_lifted_pieces {
            pieces.push(Piece::SuspendLifted(owner_qid));
            pieces.push(Piece::Text(" FROM (".into()));
            pieces.extend(inner_pcs);
            pieces.push(Piece::Text(
                format!(") AS {}", quoted(&lifted_alias)).into(),
            ));
            pieces.push(Piece::ResumeLifted);
            if let Some(having) = core.having {
                pieces.push(Piece::Text(" WHERE ".into()));
                pieces.push(Piece::FilterExpr(having));
            }
        } else if let Some((owner_qid, aggs, from, filter)) = correlated_scalar_probe {
            let (pre_having, post_having) = if let Some(having) = core.having {
                split_having_for_probe(self.query, &self.plan.fold_cache, having, owner_qid)?
            } else {
                (Vec::new(), Vec::new())
            };
            let (from_pcs, mut pulled) = self.build_from_pieces(from)?;
            pulled.extend(filter);
            pieces.push(Piece::Text(" WHERE ".into()));
            for cond in pre_having {
                pieces.push(Piece::Text("(".into()));
                pieces.push(Piece::FilterExpr(cond));
                pieces.push(Piece::Text(") AND ".into()));
            }
            pieces.push(Piece::SuspendLifted(owner_qid));
            pieces.push(Piece::Text("(SELECT ".into()));
            for (idx, &agg_id) in aggs.iter().enumerate() {
                if idx > 0 {
                    pieces.push(Piece::Text(" AND ".into()));
                }
                pieces.push(Piece::Text("(CASE WHEN (".into()));
                pieces.push(Piece::Expr(agg_id));
                pieces.push(Piece::Text(") IS NULL THEN 1 ELSE 1 END) = 1".into()));
            }
            pieces.extend(from_pcs);
            for (i, cond) in pulled.into_iter().enumerate() {
                pieces.push(Piece::Text(if i == 0 { " WHERE " } else { " AND " }.into()));
                pieces.push(Piece::FilterExpr(cond));
            }
            pieces.push(Piece::Text(")".into()));
            pieces.push(Piece::ResumeLifted);
            for cond in post_having {
                pieces.push(Piece::Text(" AND (".into()));
                pieces.push(Piece::FilterExpr(cond));
                pieces.push(Piece::Text(")".into()));
            }
        } else {
            let (from_pcs, mut pulled) = self.build_from_pieces(core.from)?;
            pieces.extend(from_pcs);
            pulled.extend(core.filter);
            for (i, cond) in pulled.into_iter().enumerate() {
                pieces.push(Piece::Text(if i == 0 { " WHERE " } else { " AND " }.into()));
                pieces.push(Piece::FilterExpr(cond));
            }
            if use_group_distinct {
                let mut first = true;
                for target in core.targets.iter().filter(|t| !t.junk) {
                    pieces.push(Piece::Text(if first { " GROUP BY " } else { ", " }.into()));
                    first = false;
                    if self.is_unconstrained_bpchar(target.expr) {
                        pieces.push(Piece::Text(
                            format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
                        ));
                        pieces.push(Piece::Expr(target.expr));
                        pieces.push(Piece::Text(")".into()));
                    } else {
                        pieces.push(Piece::Text("(".into()));
                        pieces.push(Piece::Expr(target.expr));
                        pieces.push(Piece::Text(")".into()));
                    }
                }
            } else if !matches!(mode, SelectMode::ExistsOne) {
                for (i, &target_idx) in core.group.iter().enumerate() {
                    pieces.push(Piece::Text(if i == 0 { " GROUP BY " } else { ", " }.into()));
                    let target = core
                        .targets
                        .get(target_idx)
                        .ok_or_else(|| Error::internal("GROUP BY target missing"))?;
                    if self.is_unconstrained_bpchar(target.expr) {
                        pieces.push(Piece::Text(
                            format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
                        ));
                        pieces.push(Piece::Expr(target.expr));
                        pieces.push(Piece::Text(")".into()));
                    } else if target.junk || !positional_targets {
                        pieces.push(Piece::Text("(".into()));
                        pieces.push(Piece::Expr(target.expr));
                        pieces.push(Piece::Text(")".into()));
                    } else {
                        pieces.push(Piece::Text(target_idx.saturating_add(1).to_string().into()));
                    }
                }
            }
            let emitted_roots = emitted_non_junk_targets(&core.targets, cte_demanded);
            if let Some(having) = core.having {
                let need_agg_anchor = core.group.is_empty()
                    && (!core.has_aggregates
                        || (!self.any_has_unlifted_agg(&emitted_roots)?
                            && !self.any_has_unlifted_agg(&[having])?));
                if need_agg_anchor {
                    pieces.push(Piece::Text(" HAVING (count(*) >= 0 AND (".into()));
                    pieces.push(Piece::FilterExpr(having));
                    pieces.push(Piece::Text("))".into()));
                } else {
                    pieces.push(Piece::Text(" HAVING ".into()));
                    pieces.push(Piece::FilterExpr(having));
                }
            } else if core.has_aggregates
                && core.group.is_empty()
                && !matches!(mode, SelectMode::ExistsOne)
                && !self.any_has_unlifted_agg(&emitted_roots)?
            {
                pieces.push(Piece::Text(" HAVING count(*) >= 0".into()));
            }
        }
        if !skip_order {
            for (i, sort) in core.sort.iter().enumerate() {
                pieces.push(Piece::Text(if i == 0 { " ORDER BY " } else { ", " }.into()));
                let target = core
                    .targets
                    .get(sort.target)
                    .ok_or_else(|| Error::internal("ORDER BY target missing"))?;
                if self.is_unconstrained_bpchar(target.expr) {
                    pieces.push(Piece::Text(
                        format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
                    ));
                    pieces.push(Piece::Expr(target.expr));
                    pieces.push(Piece::Text(")".into()));
                } else if target.junk || !positional_targets {
                    pieces.push(Piece::Expr(target.expr));
                } else {
                    pieces.push(Piece::Text(
                        sort.target.saturating_add(1).to_string().into(),
                    ));
                }
                pieces.push(Piece::Text(
                    match (sort.descending, sort.nulls_first) {
                        (false, false) => " ASC NULLS LAST",
                        (false, true) => " ASC NULLS FIRST",
                        (true, false) => " DESC NULLS LAST",
                        (true, true) => " DESC NULLS FIRST",
                    }
                    .into(),
                ));
            }
        }
        if let Some(override_limit) = force_limit {
            pieces.push(Piece::Text(override_limit.into()));
        } else if let Some(limit_val) = evaluated_limit {
            let lim_piece = self.bind(type_oid::INT8, Some(Value::Int8(limit_val)));
            pieces.push(Piece::Text(" LIMIT ".into()));
            pieces.push(lim_piece);
        }
        if has_lifted {
            pieces.push(Piece::PopLifted);
        }
        pieces.push(Piece::PopBlockTables);
        Ok(pieces)
    }

    /// Extract the `SubQuery` index encoded as `args[0] = Const(Int4(idx))` on a SubLink node.
    fn sublink_index(&self, args: &[ExprId]) -> Result<usize, Error> {
        let id = args
            .first()
            .copied()
            .ok_or_else(|| Error::internal("SubLink missing index"))?;
        match self.query.exprs.get(id)?.kind {
            ExprKind::Const(Some(Value::Int4(idx))) => {
                usize::try_from(idx).map_err(|_| Error::internal("SubLink index out of range"))
            }
            _ => Err(Error::internal("SubLink index is not an int4")),
        }
    }

    /// Check if `id` is rewritten by an active (non-suspended) lifted-aggregate plan.
    fn lifted_ref(&self, id: ExprId) -> Result<Option<LiftedHit>, Error> {
        let expr = self.query.exprs.get(id)?;
        for plan in self.lifted_plans.iter().rev() {
            if self.suspended_lifted.contains(&plan.owner_qid()) {
                continue;
            }
            match plan {
                LiftedAggPlan::Derived {
                    alias,
                    aggs,
                    group_exprs,
                    vars,
                    ..
                } => {
                    if let Some((_, col)) = aggs.iter().find(|(eid, _)| *eid == id) {
                        return Ok(Some(LiftedHit::Column(format!(
                            "{}.{}",
                            quoted(alias),
                            quoted(col)
                        ))));
                    }
                    for &(g_expr, ref col) in group_exprs {
                        if self.query.exprs.equal(
                            g_expr,
                            id,
                            &self.query.tables,
                            &self.query.joins,
                        )? {
                            return Ok(Some(LiftedHit::Column(format!(
                                "{}.{}",
                                quoted(alias),
                                quoted(col)
                            ))));
                        }
                    }
                    if let ExprKind::Var { table, attnum } = expr.kind
                        && let Some((_, col)) = vars.iter().find(|(k, _)| *k == (table, attnum))
                    {
                        return Ok(Some(LiftedHit::Column(format!(
                            "{}.{}",
                            quoted(alias),
                            quoted(col)
                        ))));
                    }
                }
                LiftedAggPlan::CorrelatedScalar {
                    owner_qid,
                    aggs,
                    from,
                    filter,
                } => {
                    if aggs.contains(&id) {
                        return Ok(Some(LiftedHit::CorrelatedAgg {
                            owner_qid: *owner_qid,
                            from: *from,
                            filter: *filter,
                        }));
                    }
                }
            }
        }
        Ok(None)
    }

    /// Expand a `LiftedHit::CorrelatedAgg` inline as `(SELECT (<agg>) FROM <from> WHERE <filter>)`
    /// while suspending its owning plan so inner lowering emits the real aggregate without recursion.
    fn expand_correlated_agg_pieces(
        &self,
        id: ExprId,
        owner_qid: usize,
        from: Option<usize>,
        filter: Option<ExprId>,
    ) -> Result<Vec<Piece>, Error> {
        let (from_pcs, mut pulled) = self.build_from_pieces(from)?;
        pulled.extend(filter);
        let mut out = vec![
            Piece::SuspendLifted(owner_qid),
            Piece::Text("(SELECT (".into()),
            Piece::Expr(id),
            Piece::Text(")".into()),
        ];
        out.extend(from_pcs);
        for (i, cond) in pulled.into_iter().enumerate() {
            out.push(Piece::Text(if i == 0 { " WHERE " } else { " AND " }.into()));
            out.push(Piece::FilterExpr(cond));
        }
        out.push(Piece::Text(")".into()));
        out.push(Piece::ResumeLifted);
        Ok(out)
    }

    /// Lower a `CASE` expression strictly left-to-right on the `drain_pieces` stack so constant
    /// dead branches are pruned while surviving branches fold in PostgreSQL 19's exact order.
    fn lower_case(
        &mut self,
        expr_id: ExprId,
        args: &[ExprId],
        padded: bool,
    ) -> Result<Vec<Piece>, Error> {
        let pairs = args.len() >> 1;
        let res_piece = |id: ExprId| {
            if padded {
                Piece::PaddedExpr(id)
            } else {
                Piece::Expr(id)
            }
        };
        for i in 0..pairs {
            let Some(&cond) = args.get(i.saturating_mul(2)) else {
                return Err(Error::internal("CASE condition missing"));
            };
            let Some(&res) = args.get(i.saturating_mul(2).saturating_add(1)) else {
                return Err(Error::internal("CASE result missing"));
            };
            if let Some(cond_val) = self.folded_const(cond) {
                if matches!(cond_val, Some(Value::Bool(true))) {
                    return Ok(vec![res_piece(res)]);
                }
                continue;
            }
            return Ok(vec![
                Piece::Text("(CASE WHEN ".into()),
                Piece::Expr(cond),
                Piece::Text(" THEN ".into()),
                res_piece(res),
                Piece::CaseTail {
                    expr_id,
                    next_pair: i.saturating_add(1),
                    padded,
                },
            ]);
        }
        let Some(&def) = args.last() else {
            return Err(Error::internal("CASE default missing"));
        };
        Ok(vec![res_piece(def)])
    }

    /// Resume lowering remaining `WHEN`/`ELSE` arms of a `CASE` after earlier arms finished folding.
    fn case_tail_pieces(
        &mut self,
        expr_id: ExprId,
        next_pair: usize,
        padded: bool,
    ) -> Result<Vec<Piece>, Error> {
        let ExprKind::Func { args, .. } = &self.query.exprs.get(expr_id)?.kind else {
            return Err(Error::internal("CASE expression missing"));
        };
        let pairs = args.len() >> 1;
        let res_piece = |id: ExprId| {
            if padded {
                Piece::PaddedExpr(id)
            } else {
                Piece::Expr(id)
            }
        };
        for i in next_pair..pairs {
            let Some(&cond) = args.get(i.saturating_mul(2)) else {
                return Err(Error::internal("CASE condition missing"));
            };
            let Some(&res) = args.get(i.saturating_mul(2).saturating_add(1)) else {
                return Err(Error::internal("CASE result missing"));
            };
            if let Some(cond_val) = self.folded_const(cond) {
                if matches!(cond_val, Some(Value::Bool(true))) {
                    return Ok(vec![
                        Piece::Text(" ELSE ".into()),
                        res_piece(res),
                        Piece::Text(" END)".into()),
                    ]);
                }
                continue;
            }
            return Ok(vec![
                Piece::Text(" WHEN ".into()),
                Piece::Expr(cond),
                Piece::Text(" THEN ".into()),
                res_piece(res),
                Piece::CaseTail {
                    expr_id,
                    next_pair: i.saturating_add(1),
                    padded,
                },
            ]);
        }
        let mut out = Vec::new();
        if let Some(&def) = args.last() {
            out.push(Piece::Text(" ELSE ".into()));
            out.push(res_piece(def));
        }
        out.push(Piece::Text(" END)".into()));
        Ok(out)
    }

    /// Lower a `COALESCE` expression strictly left-to-right on the `drain_pieces` stack so
    /// arguments past a provably non-NULL constant are pruned while earlier surviving arguments
    /// fold in PostgreSQL 19's exact order.
    fn lower_coalesce(
        &mut self,
        expr_id: ExprId,
        args: &[ExprId],
        padded: bool,
    ) -> Result<Vec<Piece>, Error> {
        let res_piece = |id: ExprId| {
            if padded {
                Piece::PaddedExpr(id)
            } else {
                Piece::Expr(id)
            }
        };
        for (i, &arg) in args.iter().enumerate() {
            if let Some(arg_val) = self.folded_const(arg) {
                if arg_val.is_some() {
                    return Ok(vec![
                        Piece::Text("(".into()),
                        res_piece(arg),
                        Piece::Text(")".into()),
                    ]);
                }
                continue;
            }
            let next_idx = i.saturating_add(1);
            if next_idx >= args.len() {
                return Ok(vec![
                    Piece::Text("(".into()),
                    res_piece(arg),
                    Piece::Text(")".into()),
                ]);
            }
            return Ok(vec![
                Piece::Text("COALESCE(".into()),
                res_piece(arg),
                Piece::CoalesceTail {
                    expr_id,
                    next_idx,
                    padded,
                    emitted_second: false,
                },
            ]);
        }
        let Some(&first) = args.first() else {
            return Err(Error::internal("COALESCE has no arguments"));
        };
        Ok(vec![res_piece(first)])
    }

    /// Resume lowering remaining `COALESCE` arguments after earlier arguments finished folding.
    fn coalesce_tail_pieces(
        &mut self,
        expr_id: ExprId,
        next_idx: usize,
        padded: bool,
        emitted_second: bool,
    ) -> Result<Vec<Piece>, Error> {
        let ExprKind::Func { args, .. } = &self.query.exprs.get(expr_id)?.kind else {
            return Err(Error::internal("COALESCE expression missing"));
        };
        let res_piece = |id: ExprId| {
            if padded {
                Piece::PaddedExpr(id)
            } else {
                Piece::Expr(id)
            }
        };
        for (offset, &arg) in args.get(next_idx..).unwrap_or_default().iter().enumerate() {
            let cur_idx = next_idx.saturating_add(offset);
            if let Some(arg_val) = self.folded_const(arg) {
                if arg_val.is_some() {
                    return Ok(vec![
                        Piece::Text(", ".into()),
                        res_piece(arg),
                        Piece::Text(")".into()),
                    ]);
                }
                continue;
            }
            return Ok(vec![
                Piece::Text(", ".into()),
                res_piece(arg),
                Piece::CoalesceTail {
                    expr_id,
                    next_idx: cur_idx.saturating_add(1),
                    padded,
                    emitted_second: true,
                },
            ]);
        }
        if emitted_second {
            Ok(vec![Piece::Text(")".into())])
        } else {
            Ok(vec![Piece::Text(", NULL)".into())])
        }
    }

    /// Whether any surviving (post-folding) expression in `roots` contains an aggregate not
    /// already rewritten by an active `LiftedAggPlan` (iterative, zero recursion).
    fn any_has_unlifted_agg(&self, roots: &[ExprId]) -> Result<bool, Error> {
        let mut stack: Vec<ExprId> = roots.to_vec();
        while let Some(id) = stack.pop() {
            if self.folded_const(id).is_some()
                || matches!(
                    self.plan.fold_cache.get(id.index()),
                    Some(FoldedVal::Unvisited)
                )
            {
                continue;
            }
            let e = self.query.exprs.get(id)?;
            match &e.kind {
                ExprKind::Agg { .. } => {
                    let lifted = self.lifted_plans.iter().any(|p| {
                        !self.suspended_lifted.contains(&p.owner_qid()) && p.contains_agg(id)
                    });
                    if !lifted {
                        return Ok(true);
                    }
                }
                ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                    if let Some(&lhs) = args.get(1) {
                        stack.push(lhs);
                    }
                }
                ExprKind::Func { function, args, .. }
                    if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
                {
                    let pairs = args.len() >> 1;
                    let mut const_true = false;
                    for i in 0..pairs {
                        let Some(&cond) = args.get(i.saturating_mul(2)) else {
                            return Err(Error::internal("CASE condition missing"));
                        };
                        let Some(&res) = args.get(i.saturating_mul(2).saturating_add(1)) else {
                            return Err(Error::internal("CASE result missing"));
                        };
                        if let Some(cond_val) = self.folded_const(cond) {
                            if matches!(cond_val, Some(Value::Bool(true))) {
                                stack.push(res);
                                const_true = true;
                                break;
                            }
                            continue;
                        }
                        stack.push(cond);
                        stack.push(res);
                    }
                    if !const_true && let Some(&def) = args.last() {
                        stack.push(def);
                    }
                }
                ExprKind::Func { function, args, .. }
                    if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
                {
                    for &arg in args {
                        if let Some(arg_val) = self.folded_const(arg) {
                            if arg_val.is_some() {
                                break;
                            }
                            continue;
                        }
                        stack.push(arg);
                    }
                }
                _ => stack.extend(self.query.exprs.below(id)?),
            }
        }
        Ok(false)
    }

    /// Lower `BoolOp::And` / `BoolOp::Or` using pre-folded `StatementPlan::fold_cache` values
    /// (with nested same-op flattening) and linear-size 3VL runtime short-circuiting in non-filter
    /// value expressions.
    fn lower_bool(
        &mut self,
        args: &[ExprId],
        is_and: bool,
        in_filter: bool,
    ) -> Result<Vec<Piece>, Error> {
        let mut flat_args: Vec<ExprId> = Vec::with_capacity(args.len());
        let mut work: Vec<ExprId> = args.iter().rev().copied().collect();
        while let Some(a) = work.pop() {
            if self.folded_const(a).is_none()
                && let ExprKind::Bool {
                    op: sub_op,
                    args: sub_args,
                } = &self.query.exprs.get(a)?.kind
                && matches!((is_and, sub_op), (true, BoolOp::And) | (false, BoolOp::Or))
            {
                work.extend(sub_args.iter().rev().copied());
            } else {
                flat_args.push(a);
            }
        }
        let mut kept: Vec<ExprId> = Vec::with_capacity(flat_args.len());
        let mut seen_null = false;
        for arg in flat_args {
            if let Some(val) = self.folded_const(arg) {
                match val {
                    Some(Value::Bool(b)) if *b != is_and => {
                        return Ok(vec![self.bind(type_oid::BOOL, Some(Value::Bool(*b)))]);
                    }
                    Some(Value::Bool(_)) => {}
                    None => seen_null = true,
                    Some(_) => {
                        return Err(Error::internal("a boolean operand isn't a boolean"));
                    }
                }
            } else {
                kept.push(arg);
            }
        }
        if kept.is_empty() {
            let outcome = if seen_null {
                None
            } else {
                Some(Value::Bool(is_and))
            };
            return Ok(vec![self.bind(type_oid::BOOL, outcome)]);
        }
        let make_piece = |id: ExprId| {
            if in_filter {
                Piece::FilterExpr(id)
            } else {
                Piece::Expr(id)
            }
        };
        if kept.len() == 1 && !seen_null {
            let Some(&only) = kept.first() else {
                return Err(Error::internal("boolean operand missing"));
            };
            return Ok(vec![make_piece(only)]);
        }
        let op = if is_and { " AND " } else { " OR " };
        let short_circuit_value = !in_filter
            && kept.len() >= 2
            && !self.any_has_unlifted_agg(kept.get(1..).unwrap_or_default())?;
        if short_circuit_value {
            let mut pieces = Vec::new();
            if seen_null {
                pieces.push(Piece::Text("(".into()));
            }
            pieces.push(Piece::Text("(".into()));
            for (i, &arg) in kept.iter().enumerate() {
                if i > 0 {
                    pieces.push(Piece::Text(op.into()));
                    pieces.push(Piece::Text("(SELECT (".into()));
                }
                pieces.push(Piece::Expr(arg));
            }
            for _ in 1..kept.len() {
                pieces.push(Piece::Text("))".into()));
            }
            pieces.push(Piece::Text(")".into()));
            if seen_null {
                pieces.push(Piece::Text(op.into()));
                pieces.push(self.bind(type_oid::BOOL, None));
                pieces.push(Piece::Text(")".into()));
            }
            return Ok(pieces);
        }
        let mut pieces = vec![Piece::Text("(".into())];
        for (i, &arg) in kept.iter().enumerate() {
            if i > 0 {
                pieces.push(Piece::Text(op.into()));
            }
            pieces.push(make_piece(arg));
        }
        if seen_null {
            pieces.push(Piece::Text(op.into()));
            pieces.push(self.bind(type_oid::BOOL, None));
        }
        pieces.push(Piece::Text(")".into()));
        Ok(pieces)
    }

    /// One expression's pieces, in order.
    fn pieces(&mut self, id: ExprId, in_filter: bool) -> Result<Vec<Piece>, Error> {
        let query = self.query;
        let expr = query.exprs.get(id)?;
        if let Some(hit) = self.lifted_ref(id)? {
            return match hit {
                LiftedHit::Column(col) => Ok(vec![Piece::Text(col.into())]),
                LiftedHit::CorrelatedAgg {
                    owner_qid,
                    from,
                    filter,
                } => self.expand_correlated_agg_pieces(id, owner_qid, from, filter),
            };
        }
        if !self.is_cte_var(id)
            && let Some(value) = self.folded_const(id).cloned()
        {
            if let Some(number) = self.bound.get(id.index()).filter(|number| **number > 0) {
                return Ok(vec![Piece::Text(format!("?{number}").into())]);
            }
            let piece = self.bind(expr.type_oid, value);
            if let Some(number) = self.bound.get_mut(id.index()) {
                *number = self.binds.len();
            }
            return Ok(vec![piece]);
        }
        if self.constant.get(id.index()) == Some(&true) {
            if let Some(number) = self.bound.get(id.index()).filter(|number| **number > 0) {
                return Ok(vec![Piece::Text(format!("?{number}").into())]);
            }
            let value = self.value(id)?;
            let piece = self.bind(expr.type_oid, value);
            if let Some(number) = self.bound.get_mut(id.index()) {
                *number = self.binds.len();
            }
            return Ok(vec![piece]);
        }
        let refuse = |what: &str| Err(Error::unsupported(what).at(expr.location));
        match &expr.kind {
            ExprKind::Var { table, attnum } => {
                if self.plan.null_extended_tables.get(*table) == Some(&true) {
                    return Ok(vec![self.bind(expr.type_oid, None)]);
                }
                Ok(vec![match self.output(*table, *attnum)? {
                    Some(output) => Piece::Expr(output),
                    None => Piece::Text(self.read_name(*table, *attnum)?.into()),
                }])
            }
            ExprKind::Agg {
                function,
                args,
                distinct,
            } => {
                let open = if *distinct { "(DISTINCT " } else { "(" };
                let mut pieces = vec![Piece::Text(format!("{}{open}", function.name).into())];
                match args.as_slice() {
                    [arg] => {
                        let trim_bpchar = *distinct
                            && function.name == "count"
                            && self
                                .query
                                .exprs
                                .get(*arg)
                                .is_ok_and(|e| e.type_oid == type_oid::BPCHAR);
                        if trim_bpchar {
                            pieces.push(Piece::Text(
                                format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
                            ));
                            pieces.push(Piece::Expr(*arg));
                            pieces.push(Piece::Text(")".into()));
                        } else {
                            pieces.push(Piece::Expr(*arg));
                        }
                    }
                    _ => pieces.push(Piece::Text("*".into())),
                }
                pieces.push(Piece::Text(")".into()));
                Ok(pieces)
            }
            ExprKind::ScalarArrayOp {
                function,
                use_or,
                left,
                right,
                ..
            } => self.scalar_array_op(function, *use_or, *left, *right, expr.location),
            ExprKind::Array { .. } => refuse("an ARRAY over a column"),
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::SUBLINK_EXISTS_SRC =>
            {
                let idx = self.sublink_index(args)?;
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("EXISTS SubQuery missing"))?;
                // REL_19_0 `simplify_EXISTS_query` (subselect.c:1888): simplify target list and
                // GROUP BY to `SELECT 1` unless aggregates, HAVING, or a non-positive / non-const
                // LIMIT prevent dropping it.
                let has_unrewritten_agg =
                    subquery_has_unrewritten_agg(self.query, idx, &self.lifted_plans)?;
                let simplify = !subq.query.has_aggregates
                    && !has_unrewritten_agg
                    && subq.query.having.is_none()
                    && subq.query.limit.is_none_or(|l| {
                        self.plan
                            .fold_cache
                            .get(l.index())
                            .is_some_and(FoldedVal::allows_exists_simplify)
                    });
                let select_ref = if simplify {
                    SelectRef::SubQueryExists(idx)
                } else {
                    SelectRef::SubQuery(idx)
                };
                Ok(vec![
                    Piece::Text("(EXISTS (".into()),
                    Piece::Select(select_ref),
                    Piece::Text("))".into()),
                ])
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::SUBLINK_IN_SRC =>
            {
                let idx = self.sublink_index(args)?;
                let lhs = args
                    .get(1)
                    .copied()
                    .ok_or_else(|| Error::internal("IN SubLink missing LHS"))?;
                let mut pieces = vec![Piece::Text("(".into())];
                if self.is_unconstrained_bpchar(lhs) {
                    pieces.push(Piece::Text(
                        format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
                    ));
                    pieces.push(Piece::Expr(lhs));
                    pieces.push(Piece::Text(")".into()));
                } else {
                    pieces.push(Piece::Expr(lhs));
                }
                pieces.push(Piece::Text(" IN (".into()));
                pieces.push(Piece::Select(SelectRef::SubQueryIn(idx)));
                pieces.push(Piece::Text("))".into()));
                Ok(pieces)
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::SUBLINK_SCALAR_SRC =>
            {
                let idx = self.sublink_index(args)?;
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("scalar SubQuery missing"))?;
                let provably_at_most_one = subq.query.from.is_none()
                    || ((subq.query.has_aggregates || subq.query.having.is_some())
                        && subq.query.group.is_empty())
                    || matches!(self.eval_limit_opt(subq.query.limit)?, Some(n) if n <= 1);
                if provably_at_most_one {
                    Ok(vec![
                        Piece::Text("(".into()),
                        Piece::Select(SelectRef::SubQuery(idx)),
                        Piece::Text(")".into()),
                    ])
                } else if !subq.correlated {
                    Ok(vec![
                        Piece::Text(
                            format!(
                                "(SELECT CASE WHEN count(*) > 1 THEN {PROC_FUNCTION}2803() ELSE max(_pg_s) END FROM ("
                            )
                            .into(),
                        ),
                        Piece::Select(SelectRef::SubQueryScalarAliased(idx)),
                        Piece::Text("))".into()),
                    ])
                } else if subq.query.distinct {
                    Ok(vec![
                        Piece::Text("(CASE WHEN ((".into()),
                        Piece::Select(SelectRef::SubQueryScalarDistinctTag(idx)),
                        Piece::Text(
                            format!(") IS NOT NULL) THEN {PROC_FUNCTION}2803() ELSE (").into(),
                        ),
                        Piece::Select(SelectRef::SubQuery(idx)),
                        Piece::Text(") END)".into()),
                    ])
                } else {
                    Ok(vec![
                        Piece::Text("(CASE WHEN (((".into()),
                        Piece::Select(SelectRef::SubQueryScalarRow1(idx)),
                        Piece::Text(") IS NULL OR 1) AND ((".into()),
                        Piece::Select(SelectRef::SubQueryScalarRow2Check(idx)),
                        Piece::Text(format!(") = 1)) THEN {PROC_FUNCTION}2803() ELSE (").into()),
                        Piece::Select(SelectRef::SubQueryScalarRow1(idx)),
                        Piece::Text(") END)".into()),
                    ])
                }
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
            {
                self.lower_case(id, args, false)
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
            {
                self.lower_coalesce(id, args, false)
            }
            ExprKind::Op { function, args, .. } | ExprKind::Func { function, args, .. } => {
                match (args.as_slice(), comparison(function.src)) {
                    ([left, right], Some(op)) if self.plain(*left) && self.plain(*right) => {
                        Ok(vec![
                            Piece::Text("(".into()),
                            Piece::Expr(*left),
                            Piece::Text(op.into()),
                            Piece::Expr(*right),
                            Piece::Text(")".into()),
                        ])
                    }
                    _ if func::has_body(function) && !session_dependent(function.src) => {
                        self.call(function, args)
                    }
                    _ => refuse(&format!("function {} over a column", function.name)),
                }
            }
            ExprKind::Bool { op, args } => match op {
                BoolOp::Not => {
                    let mut pieces = vec![Piece::Text("(NOT ".into())];
                    pieces.extend(args.iter().map(|id| Piece::Expr(*id)));
                    pieces.push(Piece::Text(")".into()));
                    Ok(pieces)
                }
                BoolOp::And => self.lower_bool(args, true, in_filter),
                BoolOp::Or => self.lower_bool(args, false, in_filter),
            },
            ExprKind::NullTest { arg, not } => {
                let test = if *not { " IS NOT NULL)" } else { " IS NULL)" };
                Ok(vec![
                    Piece::Text("(".into()),
                    Piece::Expr(*arg),
                    Piece::Text(test.into()),
                ])
            }
            ExprKind::Relabel { arg, .. } => {
                let from = query.exprs.get(*arg)?.type_oid;
                if text(from) && text(expr.type_oid) {
                    return Ok(vec![Piece::Expr(*arg)]);
                }
                refuse("a cast to a binary-compatible type over a column")
            }
            ExprKind::Const(_) | ExprKind::CurrentTimestamp | ExprKind::Param(_) => {
                refuse("a parameter")
            }
            ExprKind::ViaIo { .. } => refuse("a cast by way of text over a column"),
        }
    }

    /// `left op ANY (right)` where `use_or`, else `left op ALL (right)`, of a column `left` and an array
    /// of constants and parameters `right`: the array is computed once, and the engine's own predicate
    /// gives what `ExecEvalScalarArrayOp` (REL_19_0 src/backend/executor/execExprInterp.c) would, row
    /// by row. Its comparison orders the elements' type wholly, so over the array's non-NULL elements
    /// `= ANY` is `IN` and `<> ALL` is `NOT IN` (a NULL element in the list, as SQL's IN takes one);
    /// `<`/`<=` ANY and `>`/`>=` ALL hold where they hold of the largest element, `>`/`>=` ANY and
    /// `<`/`<=` ALL of the smallest; `<> ANY` and `= ALL` of one distinct element are that comparison,
    /// and of several are TRUE and FALSE where the column isn't NULL. A NULL element makes what isn't
    /// decided by the others NULL: ANY is `OR NULL`, ALL `AND NULL`. A NULL array is NULL, an empty
    /// one FALSE for ANY and TRUE for ALL, and one of NULLs alone NULL. Each is a predicate the
    /// engine's planner keys an index on: `IN` its seeks, a comparison its range.
    fn scalar_array_op(
        &mut self,
        function: &'static Proc,
        use_or: bool,
        left: ExprId,
        right: ExprId,
        location: i32,
    ) -> Result<Vec<Piece>, Error> {
        let right_is_const = self.constant.get(right.index()) == Some(&true);
        if !right_is_const && let ExprKind::Array { elements } = &self.query.exprs.get(right)?.kind
        {
            let cur_tables = self
                .block_tables
                .last()
                .map(Vec::as_slice)
                .unwrap_or_default();
            let mut has_current_var = false;
            for &elem in elements {
                if expr_has_var_in(self.query, elem, cur_tables)? {
                    has_current_var = true;
                    break;
                }
            }
            if !has_current_var {
                let plain_op = comparison(function.src);
                let callable = plain_op.is_some()
                    || (func::has_body(function) && !session_dependent(function.src));
                if !callable {
                    return Err(Error::unsupported(&format!(
                        "op ANY/ALL (array) of function {} over this expression",
                        function.name
                    ))
                    .at(location));
                }
                let mut guard_exprs: Vec<ExprId> = Vec::new();
                if self.folded_const(left).is_none() && !self.table_column(left)? {
                    guard_exprs.push(left);
                }
                for &elem in elements {
                    if self.folded_const(elem).is_none() {
                        guard_exprs.push(elem);
                    }
                }
                let cmp_pieces = if elements.is_empty() {
                    vec![self.bind(type_oid::BOOL, Some(Value::Bool(!use_or)))]
                } else if matches!(
                    (plain_op, use_or),
                    (Some(" = "), true) | (Some(" <> "), false)
                ) {
                    let mut out = vec![
                        Piece::Text("(".into()),
                        Piece::Expr(left),
                        Piece::Text(if use_or { " IN (" } else { " NOT IN (" }.into()),
                    ];
                    for (i, &elem) in elements.iter().enumerate() {
                        if i > 0 {
                            out.push(Piece::Text(", ".into()));
                        }
                        out.push(Piece::Expr(elem));
                    }
                    out.push(Piece::Text("))".into()));
                    out
                } else {
                    let comb = if use_or { " OR " } else { " AND " };
                    let mut out = vec![Piece::Text("(".into())];
                    for (i, &elem) in elements.iter().enumerate() {
                        if i > 0 {
                            out.push(Piece::Text(comb.into()));
                        }
                        if let Some(op) = plain_op {
                            out.push(Piece::Text("(".into()));
                            out.push(Piece::Expr(left));
                            out.push(Piece::Text(op.into()));
                            out.push(Piece::Expr(elem));
                            out.push(Piece::Text(")".into()));
                        } else {
                            out.extend(self.call(function, &[left, elem])?);
                        }
                    }
                    out.push(Piece::Text(")".into()));
                    out
                };
                if guard_exprs.is_empty() {
                    return Ok(cmp_pieces);
                }
                let mut guarded = vec![Piece::Text("(CASE WHEN (".into())];
                for (i, g) in guard_exprs.into_iter().enumerate() {
                    if i > 0 {
                        guarded.push(Piece::Text(" + ".into()));
                    }
                    guarded.push(Piece::Text("(CASE WHEN (".into()));
                    guarded.push(Piece::Expr(g));
                    guarded.push(Piece::Text(") IS NULL THEN 1 ELSE 1 END)".into()));
                }
                guarded.push(Piece::Text(" = 0) THEN NULL ELSE ".into()));
                guarded.extend(cmp_pieces);
                guarded.push(Piece::Text(" END)".into()));
                return Ok(guarded);
            }
        }
        let column = self.table_column(left)?;
        let Some(op) = comparison(function.src).filter(|_| column) else {
            return Err(Error::unsupported(&format!(
                "op ANY/ALL (array) of function {} over this expression",
                function.name
            ))
            .at(location));
        };
        let trim_left = function.src.starts_with("bpchar") && !self.plain(left);
        if !right_is_const {
            return Err(
                Error::unsupported("op ANY/ALL (array) of an array over a column").at(location),
            );
        }
        let element =
            coerce::element_type(coerce::base_type(self.query.exprs.get(right)?.type_oid));
        let array = match self.value(right)? {
            None => return Ok(vec![self.bind(type_oid::BOOL, None)]),
            Some(Value::Array(array)) => array,
            Some(_) => return Err(Error::internal("the array of op ANY/ALL isn't one")),
        };
        let mut null = false;
        let mut sorted: Vec<(Key, Value)> = Vec::with_capacity(array.elements.len());
        for value in array.elements {
            match value {
                Some(value) => sorted.push((key(element, &value)?, value)),
                None => null = true,
            }
        }
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        sorted.dedup_by(|a, b| a.0 == b.0);
        let (Some((_, smallest)), Some((_, largest))) = (sorted.first(), sorted.last()) else {
            let outcome = if null {
                None
            } else {
                Some(Value::Bool(!use_or))
            };
            return Ok(vec![self.bind(type_oid::BOOL, outcome)]);
        };
        let (smallest, largest, several) = (smallest.clone(), largest.clone(), sorted.len() > 1);
        let pivot = match (op, use_or) {
            (" = ", true) | (" <> ", false) => {
                let mut pieces = vec![Piece::Text("(".into())];
                if trim_left {
                    pieces.push(Piece::Text(
                        format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
                    ));
                    pieces.push(Piece::Expr(left));
                    pieces.push(Piece::Text(")".into()));
                } else {
                    pieces.push(Piece::Expr(left));
                }
                pieces.push(Piece::Text(
                    if use_or { " IN (" } else { " NOT IN (" }.into(),
                ));
                let mut first = true;
                for (_, value) in sorted {
                    if !first {
                        pieces.push(Piece::Text(", ".into()));
                    }
                    first = false;
                    pieces.push(self.bind(element, Some(value)));
                }
                if null {
                    pieces.push(Piece::Text(", ".into()));
                    pieces.push(self.bind(element, None));
                }
                pieces.push(Piece::Text("))".into()));
                return Ok(pieces);
            }
            (" <> ", true) | (" = ", false) if several => {
                let test = if use_or {
                    " IS NOT NULL OR "
                } else {
                    " IS NULL AND "
                };
                return Ok(vec![
                    Piece::Text("(".into()),
                    Piece::Expr(left),
                    Piece::Text(test.into()),
                    self.bind(type_oid::BOOL, None),
                    Piece::Text(")".into()),
                ]);
            }
            (" <> " | " = ", _) => smallest,
            (" < " | " <= ", true) | (" > " | " >= ", false) => largest,
            _ => smallest,
        };
        let mut pieces = vec![Piece::Text("(".into())];
        if trim_left {
            pieces.push(Piece::Text(
                format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}(").into(),
            ));
            pieces.push(Piece::Expr(left));
            pieces.push(Piece::Text(")".into()));
        } else {
            pieces.push(Piece::Expr(left));
        }
        pieces.push(Piece::Text(op.into()));
        pieces.push(self.bind(element, Some(pivot)));
        if null {
            pieces.push(Piece::Text(if use_or { " OR " } else { " AND " }.into()));
            pieces.push(self.bind(type_oid::BOOL, None));
        }
        pieces.push(Piece::Text(")".into()));
        Ok(pieces)
    }

    /// A parameter, with the value the engine is to bind to it.
    fn bind(&mut self, type_oid: u32, value: Option<Value>) -> Piece {
        self.binds.push((type_oid, value));
        Piece::Text(format!("?{}", self.binds.len()).into())
    }

    /// Whether an expression's value is the column's or a constant's, in the storage section 5 gives
    /// its type: what a comparison of the engine's compares. Unconstrained `bpchar` CTE columns carry
    /// trailing spaces across CTE boundaries and must use `bpchareq`/etc. instead of raw `=`.
    fn plain(&self, id: ExprId) -> bool {
        match self.query.exprs.get(id) {
            Ok(expr) => match expr.kind {
                ExprKind::Var { table, .. } => {
                    let is_cte = self.query.exprs.cte_refs.iter().any(|(t, _)| *t == table);
                    !(is_cte && expr.type_oid == type_oid::BPCHAR && expr.typmod < 0)
                }
                _ => self.constant.get(id.index()) == Some(&true),
            },
            Err(_) => false,
        }
    }

    /// Whether an expression is a table's own column, or one cast between `text` and `varchar`: what
    /// section 5 stores, read with no error to raise, so `scalar_array_op` may leave it out where the
    /// array alone decides. A subquery's column is its expression, which `ExecEvalScalarArrayOp`
    /// computes, and its errors raises, before it looks at the array.
    fn table_column(&self, id: ExprId) -> Result<bool, Error> {
        let mut expr = self.query.exprs.get(id)?;
        if let ExprKind::Relabel { arg, .. } = expr.kind {
            let from = self.query.exprs.get(arg)?;
            if text(expr.type_oid) && text(from.type_oid) {
                expr = from;
            }
        }
        Ok(match expr.kind {
            ExprKind::Var { table, attnum } => self.output(table, attnum)?.is_none(),
            _ => false,
        })
    }

    /// Lower a `BPCHAR` expression preserving each leaf's PG 19 blank-padded width through
    /// `CASE` / `COALESCE` / `NULLIF` / `Relabel` (while keeping `WHEN` conditions unpadded so
    /// blank-padded equality comparisons remain exact).
    fn padded_pieces(&mut self, id: ExprId) -> Result<Vec<Piece>, Error> {
        let expr = self.query.exprs.get(id)?;
        if expr.type_oid != type_oid::BPCHAR {
            return self.pieces(id, false);
        }
        if let Some(hit) = self.lifted_ref(id)? {
            match hit {
                LiftedHit::Column(col_name) => {
                    let col = Piece::Text(col_name.into());
                    if let Some(width) = expr.typmod.checked_sub(4).filter(|w| *w >= 0) {
                        return Ok(self.wrap_rpad(col, width));
                    }
                    return Ok(vec![col]);
                }
                LiftedHit::CorrelatedAgg {
                    owner_qid,
                    from,
                    filter,
                } => {
                    let inner = self.expand_correlated_agg_pieces(id, owner_qid, from, filter)?;
                    if let Some(width) = expr.typmod.checked_sub(4).filter(|w| *w >= 0) {
                        let width_piece = self.bind(type_oid::INT4, Some(Value::Int4(width)));
                        let space_piece =
                            self.bind(type_oid::TEXT, Some(Value::Text(" ".to_owned())));
                        let mut out = vec![Piece::Text(format!("{PROC_FUNCTION}874(").into())];
                        out.extend(inner);
                        out.push(Piece::Text(", ".into()));
                        out.push(width_piece);
                        out.push(Piece::Text(", ".into()));
                        out.push(space_piece);
                        out.push(Piece::Text(")".into()));
                        return Ok(out);
                    }
                    return Ok(inner);
                }
            }
        }
        let folded_val = if !self.is_cte_var(id)
            && let Some(v) = self.folded_const(id)
        {
            Some(v.clone())
        } else if self.constant.get(id.index()) == Some(&true) {
            Some(self.value(id)?)
        } else {
            None
        };
        if let Some(value) = folded_val {
            return match value {
                Some(Value::Text(mut s)) => {
                    if let Some(width) = expr
                        .typmod
                        .checked_sub(4)
                        .and_then(|w| usize::try_from(w).ok())
                    {
                        let len = s.chars().count();
                        if len < width {
                            s.extend(std::iter::repeat_n(' ', width.saturating_sub(len)));
                        }
                    }
                    // Bind as TEXT so `to_engine` keeps the trailing spaces.
                    Ok(vec![self.bind(type_oid::TEXT, Some(Value::Text(s)))])
                }
                None => Ok(vec![self.bind(type_oid::TEXT, None)]),
                other => Ok(vec![self.bind(expr.type_oid, other)]),
            };
        }
        match &expr.kind {
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
            {
                self.lower_case(id, args, true)
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
            {
                self.lower_coalesce(id, args, true)
            }
            ExprKind::Var { table, attnum } => {
                if self.plan.null_extended_tables.get(*table) == Some(&true) {
                    return Ok(vec![self.bind(type_oid::TEXT, None)]);
                }
                if let Some(output) = self.output(*table, *attnum)? {
                    return Ok(vec![Piece::PaddedExpr(output)]);
                }
                let col = Piece::Text(self.read_name(*table, *attnum)?.into());
                if let Some(width) = expr.typmod.checked_sub(4).filter(|w| *w >= 0) {
                    Ok(self.wrap_rpad(col, width))
                } else {
                    Ok(vec![col])
                }
            }
            ExprKind::Relabel { arg, .. } if expr.typmod < 0 => Ok(vec![Piece::PaddedExpr(*arg)]),
            _ => {
                if let Some(width) = expr.typmod.checked_sub(4).filter(|w| *w >= 0) {
                    Ok(self.wrap_rpad(Piece::Expr(id), width))
                } else {
                    self.pieces(id, false)
                }
            }
        }
    }

    fn wrap_rpad(&mut self, inner: Piece, width: i32) -> Vec<Piece> {
        let width_piece = self.bind(type_oid::INT4, Some(Value::Int4(width)));
        let space_piece = self.bind(type_oid::TEXT, Some(Value::Text(" ".to_owned())));
        vec![
            Piece::Text(format!("{PROC_FUNCTION}874(").into()),
            inner,
            Piece::Text(", ".into()),
            width_piece,
            Piece::Text(", ".into()),
            space_piece,
            Piece::Text(")".into()),
        ]
    }

    fn call(&mut self, function: &'static Proc, args: &[ExprId]) -> Result<Vec<Piece>, Error> {
        let mut name = format!("{PROC_FUNCTION}{}", function.oid);
        if function.args.iter().any(|t| coerce::is_polymorphic(*t)) {
            for arg in args {
                let type_oid = self.query.exprs.get(*arg)?.type_oid;
                name.push_str(&format!("_{type_oid}"));
            }
        }
        name.push('(');
        let pad_bpchar = matches!(function.oid, 1631 | 1632 | 1660 | 1661);
        let mut pieces = vec![Piece::Text(name.into())];
        for (i, &arg) in args.iter().enumerate() {
            if i > 0 {
                pieces.push(Piece::Text(", ".into()));
            }
            if i == 0 && pad_bpchar && self.query.exprs.get(arg)?.type_oid == type_oid::BPCHAR {
                pieces.push(Piece::PaddedExpr(arg));
                continue;
            }
            pieces.push(Piece::Expr(arg));
        }
        pieces.push(Piece::Text(")".into()));
        Ok(pieces)
    }
}

/// How `expand_select_core` emits a nested `SelectCore`.
#[derive(Clone, Copy)]
enum SelectMode {
    Full { alias_first: Option<&'static str> },
    InSubquery,
    ExistsOne,
    Row2Check,
    DistinctTag,
}

/// Result of PG 19 `eval_const_expressions` on one `ExprId`.
#[derive(Clone)]
enum FoldedVal {
    Unvisited,
    Const(Option<Value>),
    Runtime,
}

impl FoldedVal {
    fn is_const_false_or_null(&self) -> bool {
        matches!(
            self,
            Self::Const(None) | Self::Const(Some(Value::Bool(false)))
        )
    }

    /// REL_19_0 `simplify_EXISTS_query` (`subselect.c:1922-1928`): only a folded constant `NULL`
    /// (`LIMIT ALL`) or positive `int8` (`> 0`) permits dropping the `EXISTS` targetlist.
    fn allows_exists_simplify(&self) -> bool {
        matches!(
            self,
            Self::Const(None) | Self::Const(Some(Value::Int8(1..)))
        )
    }
}

/// Demand, constant-folding, and row-pulling plan produced once per statement by `plan_statement`.
struct StatementPlan {
    fold_cache: Vec<FoldedVal>,
    /// CTEs that must be emitted into SQL (top-level or local `WITH`).
    emit_ctes: Vec<bool>,
    /// CTEs that reference enclosing outer tables and must be emitted in their owning block's
    /// local `WITH` clause so outer aliases stay visible.
    local_cte: Vec<bool>,
    /// Per-CTE per-non-junk-column demand (`false` => elide undemanded single-ref CTE output).
    cte_col_demanded: Vec<Vec<bool>>,
    /// Range tables whose rows will actually be pulled at runtime (excludes `LIMIT 0`,
    /// `WHERE false`, and pruned `LEFT JOIN ... ON false` right-hand sides).
    used_tables: Vec<bool>,
    /// Range tables on the RHS of a pruned `LEFT JOIN ... ON false/null` whose `Var`s lower to
    /// typed `NULL`.
    null_extended_tables: Vec<bool>,
    /// Whether a DML statement's surviving `SET` / `ON CONFLICT DO UPDATE` subqueries read the
    /// target table.
    reads_target: bool,
}

/// Gather all `Join::Table` range-table indices under `from` iteratively.
fn tables_in_from(query: &Query, from: Option<usize>) -> Result<Vec<usize>, Error> {
    let Some(root) = from else {
        return Ok(Vec::new());
    };
    let mut out = Vec::new();
    let mut stack = vec![root];
    while let Some(jid) = stack.pop() {
        let join = query
            .joins
            .get(jid)
            .ok_or_else(|| Error::internal("join missing"))?;
        match *join {
            Join::Table(t_idx) => out.push(t_idx),
            Join::Of { left, right, .. } => {
                stack.push(right);
                stack.push(left);
            }
        }
    }
    Ok(out)
}

/// Non-junk SELECT targets that are actually emitted into SQL (excluding CTE columns elided as
/// `NULL` by `cte_demanded` and excluding junk `ORDER BY` targets).
fn emitted_non_junk_targets(targets: &[Target], cte_demanded: Option<&[bool]>) -> Vec<ExprId> {
    targets
        .iter()
        .filter(|t| !t.junk)
        .enumerate()
        .filter(|(col_idx, _)| !cte_demanded.is_some_and(|cols| cols.get(*col_idx) == Some(&false)))
        .map(|(_, t)| t.expr)
        .collect()
}

/// Look up the `(attnum - 1)`-th non-junk target expression of a CTE `SelectCore`.
fn cte_non_junk_target(targets: &[Target], attnum: usize) -> Option<ExprId> {
    let col_idx = attnum.checked_sub(1)?;
    targets
        .iter()
        .filter(|t| !t.junk)
        .nth(col_idx)
        .map(|t| t.expr)
}

/// Whether `root` (including through correlated `SubLink`s) references any `Var` belonging to
/// `tables` (iterative, zero recursion).
fn expr_has_var_in(query: &Query, root: ExprId, tables: &[usize]) -> Result<bool, Error> {
    if tables.is_empty() {
        return Ok(false);
    }
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let e = query.exprs.get(id)?;
        match &e.kind {
            ExprKind::Var { table, .. } => {
                if tables.contains(table) {
                    return Ok(true);
                }
            }
            ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                if let Some(&lhs) = args.get(1) {
                    stack.push(lhs);
                }
                let idx = query.exprs.sublink_index_of(args)?;
                stack.extend(
                    query
                        .exprs
                        .subquery_roots(idx, &query.tables, &query.joins)?,
                );
            }
            _ => stack.extend(query.exprs.below(id)?),
        }
    }
    Ok(false)
}

/// Split a `HAVING` predicate along top-level `AND` conjuncts (iteratively, zero recursion) into
/// aggregate-independent predicates evaluated before a lifted-aggregate probe and
/// aggregate-dependent predicates evaluated after the probe.
fn split_having_for_probe(
    query: &Query,
    fold_cache: &[FoldedVal],
    having: ExprId,
    owner_qid: usize,
) -> Result<(Vec<ExprId>, Vec<ExprId>), Error> {
    let mut flat = Vec::new();
    let mut work = vec![having];
    while let Some(id) = work.pop() {
        if !matches!(fold_cache.get(id.index()), Some(FoldedVal::Const(_)))
            && let ExprKind::Bool {
                op: BoolOp::And,
                args,
            } = &query.exprs.get(id)?.kind
        {
            work.extend(args.iter().rev().copied());
        } else {
            flat.push(id);
        }
    }
    let mut pre = Vec::new();
    let mut post = Vec::new();
    for cond in flat {
        if matches!(fold_cache.get(cond.index()), Some(FoldedVal::Const(_)))
            || !expr_contains_owned_agg(query, cond, owner_qid)?
        {
            pre.push(cond);
        } else {
            post.push(cond);
        }
    }
    Ok((pre, post))
}

/// Whether `root` contains any `ExprKind::Agg` owned by `owner_qid` (iterative, zero recursion).
fn expr_contains_owned_agg(query: &Query, root: ExprId, owner_qid: usize) -> Result<bool, Error> {
    let mut stack = vec![root];
    while let Some(id) = stack.pop() {
        let e = query.exprs.get(id)?;
        match &e.kind {
            ExprKind::Agg { .. } if query.exprs.agg_owner(id) == Some(owner_qid) => {
                return Ok(true);
            }
            ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                if let Some(&lhs) = args.get(1) {
                    stack.push(lhs);
                }
                let idx = query.exprs.sublink_index_of(args)?;
                stack.extend(
                    query
                        .exprs
                        .subquery_roots(idx, &query.tables, &query.joins)?,
                );
            }
            _ => stack.extend(query.exprs.below(id)?),
        }
    }
    Ok(false)
}

#[derive(Clone, Copy)]
enum BlockRef {
    Top,
    Cte(usize),
    SubQuery { idx: usize, simplified_exists: bool },
}

enum PlanTask {
    EnterBlock {
        block: BlockRef,
        pull_rows: bool,
        track_target: bool,
    },
    BlockTargets {
        block: BlockRef,
        pull_rows: bool,
        track_target: bool,
    },
    BlockHaving {
        block: BlockRef,
        pull_rows: bool,
        track_target: bool,
    },
    BlockLimit {
        block: BlockRef,
        pull_rows: bool,
        track_target: bool,
    },
    BlockFromAndWhere {
        block: BlockRef,
        pull_rows: bool,
        track_target: bool,
    },
    QualExpr {
        expr: ExprId,
        pull_rows: bool,
        track_target: bool,
    },
    FinishBlockFrom {
        block: BlockRef,
        pull_rows: bool,
        track_target: bool,
    },
    PlanCte {
        cte_idx: usize,
        pull_rows: bool,
        track_target: bool,
    },
    ExprClause {
        exprs: Vec<ExprId>,
        pull_rows: bool,
        track_target: bool,
    },
    SubLink {
        idx: usize,
        is_exists: bool,
        pull_rows: bool,
        track_target: bool,
    },
}

enum FoldStep {
    Enter(ExprId),
    LeaveVarOutput(ExprId),
    LeaveDiscard {
        id: ExprId,
        count: usize,
    },
    LeaveOp {
        id: ExprId,
        count: usize,
    },
    LeaveArray {
        id: ExprId,
        count: usize,
    },
    LeaveScalarArrayOp(ExprId),
    LeaveUnary(ExprId),
    LeaveNot(ExprId),
    CaseCond {
        id: ExprId,
        pair: usize,
        has_runtime: bool,
    },
    CaseRes {
        id: ExprId,
        pair: usize,
        const_true: bool,
        has_runtime: bool,
    },
    CaseDef {
        id: ExprId,
        has_runtime: bool,
    },
    CoalesceArg {
        id: ExprId,
        idx: usize,
        has_runtime: bool,
    },
    BoolArg {
        id: ExprId,
        is_and: bool,
        remaining: Vec<ExprId>,
        seen_null: bool,
        has_runtime: bool,
    },
}

struct BlockParts<'a> {
    from: Option<usize>,
    targets: &'a [Target],
    filter: Option<ExprId>,
    having: Option<ExprId>,
    limit: Option<ExprId>,
}

struct Planner<'a> {
    query: &'a Query,
    session: &'a Session<'a>,
    params: &'a [Option<Value>],
    constant: &'a [bool],
    folded: &'a [bool],
    check_target: Option<(usize, u32)>,
    fold_cache: Vec<FoldedVal>,
    /// Syntactic CTE reference counts computed before any constant folding or dead-branch pruning.
    cte_syntactic_refs: Vec<usize>,
    /// Single-reference CTEs eligible for PG 19 `inline_cte` + `is_simple_subquery` pull-up.
    cte_inline_pullup: Vec<bool>,
    /// Range tables appearing on the nullable (right) side of any outer join.
    nullable_join_tables: Vec<bool>,
    emit_ctes: Vec<bool>,
    local_cte: Vec<bool>,
    cte_col_demanded: Vec<Vec<bool>>,
    cte_target_demanded: Vec<Vec<bool>>,
    planned_ctes: Vec<bool>,
    cte_pulled: Vec<bool>,
    cte_tracked: Vec<bool>,
    used_tables: Vec<bool>,
    null_extended_tables: Vec<bool>,
    planned_subq_full: Vec<bool>,
    planned_subq_exists: Vec<bool>,
    subq_pulled: Vec<bool>,
    subq_tracked: Vec<bool>,
    reads_target: bool,
}

impl<'a> Planner<'a> {
    fn new(
        query: &'a Query,
        session: &'a Session<'a>,
        params: &'a [Option<Value>],
        constant: &'a [bool],
        folded: &'a [bool],
        check_target: Option<(usize, u32)>,
    ) -> Result<Self, Error> {
        let cte_count = query.exprs.ctes.len();
        let subq_count = query.exprs.subqueries.len();
        let mut cte_syntactic_refs = vec![0usize; cte_count];
        for &(_, cte_idx) in &query.exprs.cte_refs {
            if let Some(cnt) = cte_syntactic_refs.get_mut(cte_idx) {
                *cnt = cnt.saturating_add(1);
            }
        }
        let cte_inline_pullup = query
            .exprs
            .ctes
            .iter()
            .enumerate()
            .map(|(idx, cte)| {
                cte_syntactic_refs.get(idx).copied().unwrap_or(0) == 1
                    && !cte.query.distinct
                    && cte.query.group.is_empty()
                    && cte.query.having.is_none()
                    && !cte.query.has_aggregates
                    && cte.query.sort.is_empty()
                    && cte.query.limit.is_none()
                    && cte.query.local_ctes.is_empty()
            })
            .collect();
        let local_cte = query
            .exprs
            .ctes
            .iter()
            .map(|cte| cte.min_outer_table.is_some())
            .collect();
        let mut nullable_join_tables = vec![false; query.tables.len()];
        for join in &query.joins {
            if let Join::Of {
                outer: true, right, ..
            } = *join
            {
                for t_idx in tables_in_from(query, Some(right))? {
                    if let Some(slot) = nullable_join_tables.get_mut(t_idx) {
                        *slot = true;
                    }
                }
            }
        }
        let cte_col_demanded = query
            .exprs
            .ctes
            .iter()
            .map(|c| vec![false; c.columns.len()])
            .collect();
        let cte_target_demanded = query
            .exprs
            .ctes
            .iter()
            .map(|c| vec![false; c.query.targets.len()])
            .collect();
        Ok(Self {
            query,
            session,
            params,
            constant,
            folded,
            check_target,
            fold_cache: vec![FoldedVal::Unvisited; query.exprs.iter().count()],
            cte_syntactic_refs,
            cte_inline_pullup,
            nullable_join_tables,
            emit_ctes: vec![false; cte_count],
            local_cte,
            cte_col_demanded,
            cte_target_demanded,
            planned_ctes: vec![false; cte_count],
            cte_pulled: vec![false; cte_count],
            cte_tracked: vec![false; cte_count],
            used_tables: vec![false; query.tables.len()],
            null_extended_tables: vec![false; query.tables.len()],
            planned_subq_full: vec![false; subq_count],
            planned_subq_exists: vec![false; subq_count],
            subq_pulled: vec![false; subq_count],
            subq_tracked: vec![false; subq_count],
            reads_target: false,
        })
    }

    fn is_materialized_cte(&self, cte_idx: usize) -> bool {
        self.cte_syntactic_refs.get(cte_idx).copied().unwrap_or(0) > 1
    }

    fn owned_ctes(&self, block: BlockRef) -> Result<&'a [usize], Error> {
        match block {
            BlockRef::Top => Ok(&self.query.exprs.top_ctes),
            BlockRef::Cte(idx) => Ok(&self
                .query
                .exprs
                .ctes
                .get(idx)
                .ok_or_else(|| Error::internal("CTE missing during planning"))?
                .query
                .local_ctes),
            BlockRef::SubQuery { idx, .. } => Ok(&self
                .query
                .exprs
                .subqueries
                .get(idx)
                .ok_or_else(|| Error::internal("SubQuery missing during planning"))?
                .query
                .local_ctes),
        }
    }

    fn block_parts(&self, block: BlockRef) -> Result<BlockParts<'a>, Error> {
        match block {
            BlockRef::Top => Ok(BlockParts {
                from: self.query.from,
                targets: &self.query.targets,
                filter: self.query.filter,
                having: self.query.exprs.having,
                limit: self.query.limit,
            }),
            BlockRef::Cte(idx) => {
                let cte = self
                    .query
                    .exprs
                    .ctes
                    .get(idx)
                    .ok_or_else(|| Error::internal("CTE missing during planning"))?;
                Ok(BlockParts {
                    from: cte.query.from,
                    targets: &cte.query.targets,
                    filter: cte.query.filter,
                    having: cte.query.having,
                    limit: cte.query.limit,
                })
            }
            BlockRef::SubQuery { idx, .. } => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during planning"))?;
                Ok(BlockParts {
                    from: subq.query.from,
                    targets: &subq.query.targets,
                    filter: subq.query.filter,
                    having: subq.query.having,
                    limit: subq.query.limit,
                })
            }
        }
    }

    fn peek_limit_zero(&self, limit: Option<ExprId>) -> bool {
        limit.is_some_and(|l| match self.fold_cache.get(l.index()) {
            Some(FoldedVal::Const(Some(Value::Int8(0)))) => true,
            Some(FoldedVal::Const(_) | FoldedVal::Runtime) => false,
            Some(FoldedVal::Unvisited) | None => {
                self.constant.get(l.index()) == Some(&true)
                    && matches!(
                        func::eval(&self.query.exprs, l, self.session, self.params),
                        Ok(Some(Value::Int8(0)))
                    )
            }
        })
    }

    fn cache_set(&mut self, id: ExprId, val: FoldedVal) {
        if let Some(slot) = self.fold_cache.get_mut(id.index()) {
            *slot = val;
        }
    }

    fn map_eval_err(&self, id: ExprId, err: Error) -> Error {
        if self.folded.get(id.index()) == Some(&true) {
            err
        } else {
            err.of_its_run()
        }
    }

    /// Unified iterative PG 19 `eval_const_expressions` pass over `root` (REL_19_0
    /// `src/backend/optimizer/util/clauses.c`): folds children left-to-right, simplifies strict
    /// ops/functions with a constant `NULL` argument to typed `NULL` after folding all arguments,
    /// prunes dead `CASE`/`COALESCE`/`AND`/`OR` arms in exact left-to-right order, and leaves
    /// `SubLink` subquery bodies opaque until surviving `SubLink`s are planned.
    fn fold_expr(&mut self, root: ExprId) -> Result<FoldedVal, Error> {
        let mut steps = vec![FoldStep::Enter(root)];
        let mut vals: Vec<FoldedVal> = Vec::new();
        while let Some(step) = steps.pop() {
            match step {
                FoldStep::Enter(id) => {
                    if let Some(cached) = self.fold_cache.get(id.index())
                        && !matches!(cached, FoldedVal::Unvisited)
                    {
                        vals.push(cached.clone());
                        continue;
                    }
                    let expr = self.query.exprs.get(id)?;
                    match &expr.kind {
                        ExprKind::Const(v) => {
                            let res = FoldedVal::Const(v.clone());
                            self.cache_set(id, res.clone());
                            vals.push(res);
                        }
                        ExprKind::Param(n) => {
                            let val = usize::try_from(*n)
                                .ok()
                                .and_then(|n| n.checked_sub(1))
                                .and_then(|i| self.params.get(i))
                                .ok_or_else(|| {
                                    self.map_eval_err(
                                        id,
                                        Error::new(
                                            sqlstate::UNDEFINED_OBJECT,
                                            format!("no value found for parameter {n}"),
                                        ),
                                    )
                                })?;
                            let res = FoldedVal::Const(val.clone());
                            self.cache_set(id, res.clone());
                            vals.push(res);
                        }
                        ExprKind::CurrentTimestamp => {
                            // REL_19_0 `clauses.c`: `SQLValueFunction` (`CURRENT_TIMESTAMP`) is
                            // transaction-`STABLE`, not `IMMUTABLE`, so plan-time folding must not
                            // simplify branches depending on it; execution binds `session.now`.
                            self.cache_set(id, FoldedVal::Runtime);
                            vals.push(FoldedVal::Runtime);
                        }
                        ExprKind::Var { table, attnum } => {
                            if let Some(tbl) = self.query.tables.get(*table)
                                && let Some(outputs) = &tbl.outputs
                                && let Some(&out_id) =
                                    attnum.checked_sub(1).and_then(|i| outputs.get(i))
                            {
                                steps.push(FoldStep::LeaveVarOutput(id));
                                steps.push(FoldStep::Enter(out_id));
                            } else if self.nullable_join_tables.get(*table) != Some(&true)
                                && let Some((_, cte_idx)) =
                                    self.query.exprs.cte_refs.iter().find(|(t, _)| *t == *table)
                                && self.cte_inline_pullup.get(*cte_idx) == Some(&true)
                                && let Some(cte) = self.query.exprs.ctes.get(*cte_idx)
                                && let Some(out_id) =
                                    cte_non_junk_target(&cte.query.targets, *attnum)
                            {
                                let cte_idx = *cte_idx;
                                if let Some(col_idx) = attnum.checked_sub(1)
                                    && let Some(cols) = self.cte_col_demanded.get_mut(cte_idx)
                                    && let Some(slot) = cols.get_mut(col_idx)
                                {
                                    *slot = true;
                                }
                                steps.push(FoldStep::LeaveVarOutput(id));
                                steps.push(FoldStep::Enter(out_id));
                            } else {
                                self.cache_set(id, FoldedVal::Runtime);
                                vals.push(FoldedVal::Runtime);
                            }
                        }
                        ExprKind::Agg { args, .. } => {
                            steps.push(FoldStep::LeaveDiscard {
                                id,
                                count: args.len(),
                            });
                            steps.extend(args.iter().rev().copied().map(FoldStep::Enter));
                        }
                        ExprKind::Func { function, args, .. }
                            if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
                        {
                            let Some(&first) = args.first() else {
                                return Err(Error::internal("a CASE expression is empty"));
                            };
                            if args.len() < 2 {
                                steps.push(FoldStep::CaseDef {
                                    id,
                                    has_runtime: false,
                                });
                                steps.push(FoldStep::Enter(first));
                            } else {
                                steps.push(FoldStep::CaseCond {
                                    id,
                                    pair: 0,
                                    has_runtime: false,
                                });
                                steps.push(FoldStep::Enter(first));
                            }
                        }
                        ExprKind::Func { function, args, .. }
                            if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
                        {
                            let Some(&first) = args.first() else {
                                self.cache_set(id, FoldedVal::Const(None));
                                vals.push(FoldedVal::Const(None));
                                continue;
                            };
                            steps.push(FoldStep::CoalesceArg {
                                id,
                                idx: 0,
                                has_runtime: false,
                            });
                            steps.push(FoldStep::Enter(first));
                        }
                        ExprKind::Func { function, args, .. }
                            if function.oid == 0 && function.src == crate::expr::SUBLINK_IN_SRC =>
                        {
                            if let Some(&lhs) = args.get(1) {
                                steps.push(FoldStep::LeaveDiscard { id, count: 1 });
                                steps.push(FoldStep::Enter(lhs));
                            } else {
                                self.cache_set(id, FoldedVal::Runtime);
                                vals.push(FoldedVal::Runtime);
                            }
                        }
                        ExprKind::Func { function, .. }
                            if crate::expr::is_sublink_proc(function) =>
                        {
                            self.cache_set(id, FoldedVal::Runtime);
                            vals.push(FoldedVal::Runtime);
                        }
                        ExprKind::Op { args, .. } | ExprKind::Func { args, .. } => {
                            steps.push(FoldStep::LeaveOp {
                                id,
                                count: args.len(),
                            });
                            steps.extend(args.iter().rev().copied().map(FoldStep::Enter));
                        }
                        ExprKind::Array { elements } => {
                            steps.push(FoldStep::LeaveArray {
                                id,
                                count: elements.len(),
                            });
                            steps.extend(elements.iter().rev().copied().map(FoldStep::Enter));
                        }
                        ExprKind::ScalarArrayOp { left, right, .. } => {
                            steps.push(FoldStep::LeaveScalarArrayOp(id));
                            steps.push(FoldStep::Enter(*right));
                            steps.push(FoldStep::Enter(*left));
                        }
                        ExprKind::Relabel { arg, .. }
                        | ExprKind::ViaIo { arg, .. }
                        | ExprKind::NullTest { arg, .. } => {
                            steps.push(FoldStep::LeaveUnary(id));
                            steps.push(FoldStep::Enter(*arg));
                        }
                        ExprKind::Bool {
                            op: BoolOp::Not,
                            args,
                        } => {
                            let Some(&only) = args.first() else {
                                return Err(Error::internal("NOT expression is empty"));
                            };
                            steps.push(FoldStep::LeaveNot(id));
                            steps.push(FoldStep::Enter(only));
                        }
                        ExprKind::Bool { op, args } => {
                            let is_and = matches!(op, BoolOp::And);
                            let mut remaining = Vec::with_capacity(args.len());
                            let mut flat: Vec<ExprId> = args.clone();
                            while let Some(a) = flat.pop() {
                                if let ExprKind::Bool {
                                    op: sub_op,
                                    args: sub_args,
                                } = &self.query.exprs.get(a)?.kind
                                    && matches!(
                                        (is_and, sub_op),
                                        (true, BoolOp::And) | (false, BoolOp::Or)
                                    )
                                {
                                    flat.extend(sub_args.iter().copied());
                                } else {
                                    remaining.push(a);
                                }
                            }
                            let Some(first) = remaining.pop() else {
                                return Err(Error::internal("boolean expression is empty"));
                            };
                            steps.push(FoldStep::BoolArg {
                                id,
                                is_and,
                                remaining,
                                seen_null: false,
                                has_runtime: false,
                            });
                            steps.push(FoldStep::Enter(first));
                        }
                    }
                }
                FoldStep::LeaveVarOutput(id) => {
                    let res = vals
                        .pop()
                        .ok_or_else(|| Error::internal("missing folded output value"))?;
                    self.cache_set(id, res.clone());
                    vals.push(res);
                }
                FoldStep::LeaveDiscard { id, count } => {
                    let at = vals.len().saturating_sub(count);
                    vals.truncate(at);
                    self.cache_set(id, FoldedVal::Runtime);
                    vals.push(FoldedVal::Runtime);
                }
                FoldStep::LeaveOp { id, count } => {
                    let at = vals.len().saturating_sub(count);
                    let arg_vals = vals.split_off(at);
                    let expr = self.query.exprs.get(id)?;
                    let (ExprKind::Op { function, .. } | ExprKind::Func { function, .. }) =
                        &expr.kind
                    else {
                        return Err(Error::internal("expected Op/Func in LeaveOp"));
                    };
                    let has_null_const =
                        arg_vals.iter().any(|v| matches!(v, FoldedVal::Const(None)));
                    let res = if function.strict
                        && !function.retset
                        && has_null_const
                        && function.volatile != b'v'
                        && func::has_body(function)
                    {
                        FoldedVal::Const(None)
                    } else if function.volatile == b'i'
                        && arg_vals.iter().all(|v| matches!(v, FoldedVal::Const(_)))
                    {
                        let raw: Vec<Option<Value>> = arg_vals
                            .into_iter()
                            .map(|v| match v {
                                FoldedVal::Const(opt) => opt,
                                FoldedVal::Unvisited | FoldedVal::Runtime => None,
                            })
                            .collect();
                        let val = func::call(function, &raw, self.session)
                            .map_err(|e| self.map_eval_err(id, e))?;
                        FoldedVal::Const(val)
                    } else {
                        FoldedVal::Runtime
                    };
                    self.cache_set(id, res.clone());
                    vals.push(res);
                }
                FoldStep::LeaveArray { id, count } => {
                    let at = vals.len().saturating_sub(count);
                    let elem_vals = vals.split_off(at);
                    let expr = self.query.exprs.get(id)?;
                    let res = if elem_vals.iter().all(|v| matches!(v, FoldedVal::Const(_))) {
                        let elements: Vec<Option<Value>> = elem_vals
                            .into_iter()
                            .map(|v| match v {
                                FoldedVal::Const(opt) => opt,
                                FoldedVal::Unvisited | FoldedVal::Runtime => None,
                            })
                            .collect();
                        let length = i32::try_from(elements.len()).map_err(|_| {
                            self.map_eval_err(
                                id,
                                Error::new(
                                    sqlstate::PROGRAM_LIMIT_EXCEEDED,
                                    "array size exceeds the maximum allowed".to_owned(),
                                ),
                            )
                        })?;
                        let dimensions = if length == 0 {
                            Vec::new()
                        } else {
                            vec![Dimension { lower: 1, length }]
                        };
                        FoldedVal::Const(Some(Value::Array(Array {
                            element: coerce::element_type(coerce::base_type(expr.type_oid)),
                            dimensions,
                            elements,
                        })))
                    } else {
                        FoldedVal::Runtime
                    };
                    self.cache_set(id, res.clone());
                    vals.push(res);
                }
                FoldStep::LeaveScalarArrayOp(id) => {
                    let right_val = vals
                        .pop()
                        .ok_or_else(|| Error::internal("missing ScalarArrayOp RHS"))?;
                    let left_val = vals
                        .pop()
                        .ok_or_else(|| Error::internal("missing ScalarArrayOp LHS"))?;
                    let ExprKind::ScalarArrayOp {
                        function, use_or, ..
                    } = &self.query.exprs.get(id)?.kind
                    else {
                        return Err(Error::internal("expected ScalarArrayOp"));
                    };
                    let res = match (left_val, right_val) {
                        (FoldedVal::Const(l), FoldedVal::Const(r)) if function.volatile == b'i' => {
                            let val = func::scalar_array_op(function, *use_or, l, r, self.session)
                                .map_err(|e| self.map_eval_err(id, e))?;
                            FoldedVal::Const(val)
                        }
                        _ => FoldedVal::Runtime,
                    };
                    self.cache_set(id, res.clone());
                    vals.push(res);
                }
                FoldStep::LeaveUnary(id) => {
                    let arg_val = vals
                        .pop()
                        .ok_or_else(|| Error::internal("missing unary folded value"))?;
                    let expr = self.query.exprs.get(id)?;
                    let res = match (&expr.kind, arg_val) {
                        (ExprKind::Relabel { .. }, FoldedVal::Const(opt)) => {
                            FoldedVal::Const(opt.map(|v| func::relabel(v, expr.type_oid)))
                        }
                        (ExprKind::ViaIo { arg, .. }, FoldedVal::Const(opt)) => match opt {
                            None => FoldedVal::Const(None),
                            Some(v) => {
                                let from_oid = self.query.exprs.get(*arg)?.type_oid;
                                let from_imm = type_by_oid(from_oid)
                                    .and_then(|t| proc_by_oid(t.output))
                                    .is_some_and(|p| p.volatile == b'i');
                                let to_imm = type_by_oid(expr.type_oid)
                                    .and_then(|t| proc_by_oid(t.input))
                                    .is_some_and(|p| p.volatile == b'i');
                                if from_imm && to_imm {
                                    let text = func::output(from_oid, &v, self.session)
                                        .map_err(|e| self.map_eval_err(id, e))?;
                                    let parsed = func::input(expr.type_oid, &text, self.session)
                                        .map_err(|e| self.map_eval_err(id, e))?;
                                    FoldedVal::Const(Some(parsed))
                                } else {
                                    FoldedVal::Runtime
                                }
                            }
                        },
                        (ExprKind::NullTest { not, .. }, FoldedVal::Const(opt)) => {
                            FoldedVal::Const(Some(Value::Bool(opt.is_some() == *not)))
                        }
                        _ => FoldedVal::Runtime,
                    };
                    self.cache_set(id, res.clone());
                    vals.push(res);
                }
                FoldStep::LeaveNot(id) => {
                    let arg_val = vals
                        .pop()
                        .ok_or_else(|| Error::internal("missing NOT folded value"))?;
                    let res = match arg_val {
                        FoldedVal::Const(None) => FoldedVal::Const(None),
                        FoldedVal::Const(Some(Value::Bool(b))) => {
                            FoldedVal::Const(Some(Value::Bool(!b)))
                        }
                        FoldedVal::Const(Some(_)) => {
                            return Err(Error::internal("NOT operand isn't a boolean"));
                        }
                        FoldedVal::Runtime | FoldedVal::Unvisited => FoldedVal::Runtime,
                    };
                    self.cache_set(id, res.clone());
                    vals.push(res);
                }
                FoldStep::CaseCond {
                    id,
                    pair,
                    has_runtime,
                } => {
                    let cond_val = vals
                        .pop()
                        .ok_or_else(|| Error::internal("missing CASE cond value"))?;
                    let ExprKind::Func { args, .. } = &self.query.exprs.get(id)?.kind else {
                        return Err(Error::internal("CASE expression missing"));
                    };
                    let pairs = args.len() >> 1;
                    match cond_val {
                        FoldedVal::Const(None) | FoldedVal::Const(Some(Value::Bool(false))) => {
                            let next_pair = pair.saturating_add(1);
                            if next_pair < pairs {
                                let Some(&next_cond) = args.get(next_pair.saturating_mul(2)) else {
                                    return Err(Error::internal("CASE condition missing"));
                                };
                                steps.push(FoldStep::CaseCond {
                                    id,
                                    pair: next_pair,
                                    has_runtime,
                                });
                                steps.push(FoldStep::Enter(next_cond));
                            } else if let Some(&def) = args.last() {
                                steps.push(FoldStep::CaseDef { id, has_runtime });
                                steps.push(FoldStep::Enter(def));
                            } else {
                                let res = if has_runtime {
                                    FoldedVal::Runtime
                                } else {
                                    FoldedVal::Const(None)
                                };
                                self.cache_set(id, res.clone());
                                vals.push(res);
                            }
                        }
                        FoldedVal::Const(Some(Value::Bool(true))) => {
                            let Some(&res_id) = args.get(pair.saturating_mul(2).saturating_add(1))
                            else {
                                return Err(Error::internal("CASE result missing"));
                            };
                            steps.push(FoldStep::CaseRes {
                                id,
                                pair,
                                const_true: true,
                                has_runtime,
                            });
                            steps.push(FoldStep::Enter(res_id));
                        }
                        FoldedVal::Runtime | FoldedVal::Unvisited => {
                            let Some(&res_id) = args.get(pair.saturating_mul(2).saturating_add(1))
                            else {
                                return Err(Error::internal("CASE result missing"));
                            };
                            steps.push(FoldStep::CaseRes {
                                id,
                                pair,
                                const_true: false,
                                has_runtime: true,
                            });
                            steps.push(FoldStep::Enter(res_id));
                        }
                        FoldedVal::Const(Some(_)) => {
                            return Err(Error::internal("CASE condition isn't a boolean"));
                        }
                    }
                }
                FoldStep::CaseRes {
                    id,
                    pair,
                    const_true,
                    has_runtime,
                } => {
                    let res_val = vals
                        .pop()
                        .ok_or_else(|| Error::internal("missing CASE result value"))?;
                    if const_true {
                        let out = if has_runtime {
                            FoldedVal::Runtime
                        } else {
                            res_val
                        };
                        self.cache_set(id, out.clone());
                        vals.push(out);
                        continue;
                    }
                    let ExprKind::Func { args, .. } = &self.query.exprs.get(id)?.kind else {
                        return Err(Error::internal("CASE expression missing"));
                    };
                    let pairs = args.len() >> 1;
                    let next_pair = pair.saturating_add(1);
                    if next_pair < pairs {
                        let Some(&next_cond) = args.get(next_pair.saturating_mul(2)) else {
                            return Err(Error::internal("CASE condition missing"));
                        };
                        steps.push(FoldStep::CaseCond {
                            id,
                            pair: next_pair,
                            has_runtime: true,
                        });
                        steps.push(FoldStep::Enter(next_cond));
                    } else if let Some(&def) = args.last() {
                        steps.push(FoldStep::CaseDef {
                            id,
                            has_runtime: true,
                        });
                        steps.push(FoldStep::Enter(def));
                    } else {
                        self.cache_set(id, FoldedVal::Runtime);
                        vals.push(FoldedVal::Runtime);
                    }
                }
                FoldStep::CaseDef { id, has_runtime } => {
                    let def_val = vals
                        .pop()
                        .ok_or_else(|| Error::internal("missing CASE default value"))?;
                    let out = if has_runtime {
                        FoldedVal::Runtime
                    } else {
                        def_val
                    };
                    self.cache_set(id, out.clone());
                    vals.push(out);
                }
                FoldStep::CoalesceArg {
                    id,
                    idx,
                    has_runtime,
                } => {
                    let arg_val = vals
                        .pop()
                        .ok_or_else(|| Error::internal("missing COALESCE arg value"))?;
                    let ExprKind::Func { args, .. } = &self.query.exprs.get(id)?.kind else {
                        return Err(Error::internal("COALESCE expression missing"));
                    };
                    match arg_val {
                        FoldedVal::Const(Some(v)) => {
                            let out = if has_runtime {
                                FoldedVal::Runtime
                            } else {
                                FoldedVal::Const(Some(v))
                            };
                            self.cache_set(id, out.clone());
                            vals.push(out);
                        }
                        FoldedVal::Const(None) => {
                            let next_idx = idx.saturating_add(1);
                            if let Some(&next_arg) = args.get(next_idx) {
                                steps.push(FoldStep::CoalesceArg {
                                    id,
                                    idx: next_idx,
                                    has_runtime,
                                });
                                steps.push(FoldStep::Enter(next_arg));
                            } else {
                                let out = if has_runtime {
                                    FoldedVal::Runtime
                                } else {
                                    FoldedVal::Const(None)
                                };
                                self.cache_set(id, out.clone());
                                vals.push(out);
                            }
                        }
                        FoldedVal::Runtime | FoldedVal::Unvisited => {
                            let next_idx = idx.saturating_add(1);
                            if let Some(&next_arg) = args.get(next_idx) {
                                steps.push(FoldStep::CoalesceArg {
                                    id,
                                    idx: next_idx,
                                    has_runtime: true,
                                });
                                steps.push(FoldStep::Enter(next_arg));
                            } else {
                                self.cache_set(id, FoldedVal::Runtime);
                                vals.push(FoldedVal::Runtime);
                            }
                        }
                    }
                }
                FoldStep::BoolArg {
                    id,
                    is_and,
                    mut remaining,
                    mut seen_null,
                    mut has_runtime,
                } => {
                    let arg_val = vals
                        .pop()
                        .ok_or_else(|| Error::internal("missing boolean arg value"))?;
                    let short_circuit = match arg_val {
                        FoldedVal::Const(Some(Value::Bool(b))) if b != is_and => Some(b),
                        FoldedVal::Const(Some(Value::Bool(_))) => None,
                        FoldedVal::Const(None) => {
                            seen_null = true;
                            None
                        }
                        FoldedVal::Runtime | FoldedVal::Unvisited => {
                            has_runtime = true;
                            None
                        }
                        FoldedVal::Const(Some(_)) => {
                            return Err(Error::internal("a boolean operand isn't a boolean"));
                        }
                    };
                    if let Some(decided) = short_circuit {
                        let out = FoldedVal::Const(Some(Value::Bool(decided)));
                        self.cache_set(id, out.clone());
                        vals.push(out);
                        continue;
                    }
                    if let Some(next_arg) = remaining.pop() {
                        steps.push(FoldStep::BoolArg {
                            id,
                            is_and,
                            remaining,
                            seen_null,
                            has_runtime,
                        });
                        steps.push(FoldStep::Enter(next_arg));
                    } else {
                        let out = if has_runtime {
                            FoldedVal::Runtime
                        } else if seen_null {
                            FoldedVal::Const(None)
                        } else {
                            FoldedVal::Const(Some(Value::Bool(is_and)))
                        };
                        self.cache_set(id, out.clone());
                        vals.push(out);
                    }
                }
            }
        }
        vals.pop()
            .ok_or_else(|| Error::internal("fold_expr produced no value"))
    }

    /// Walk the surviving (non-constant, non-pruned) AST of an already-folded expression
    /// left-to-right to record demanded CTE columns and collect surviving `SubLink`s.
    fn collect_surviving_expr(
        &mut self,
        root: ExprId,
        found_sublinks: &mut Vec<(usize, bool)>,
    ) -> Result<(), Error> {
        enum CollectItem {
            Expr(ExprId),
            SubLink(usize, bool),
        }
        let mut stack = vec![CollectItem::Expr(root)];
        while let Some(item) = stack.pop() {
            let id = match item {
                CollectItem::SubLink(idx, is_exists) => {
                    found_sublinks.push((idx, is_exists));
                    continue;
                }
                CollectItem::Expr(id) => id,
            };
            if matches!(
                self.fold_cache.get(id.index()),
                Some(FoldedVal::Const(_) | FoldedVal::Unvisited)
            ) {
                continue;
            }
            let e = self.query.exprs.get(id)?;
            match &e.kind {
                ExprKind::Var { table, attnum } => {
                    if let Some(tbl) = self.query.tables.get(*table)
                        && let Some(outputs) = &tbl.outputs
                        && let Some(&out_id) = attnum.checked_sub(1).and_then(|i| outputs.get(i))
                    {
                        stack.push(CollectItem::Expr(out_id));
                    } else if let Some((_, cte_idx)) =
                        self.query.exprs.cte_refs.iter().find(|(t, _)| *t == *table)
                        && let Some(col_idx) = attnum.checked_sub(1)
                        && let Some(cols) = self.cte_col_demanded.get_mut(*cte_idx)
                        && let Some(slot) = cols.get_mut(col_idx)
                    {
                        *slot = true;
                    }
                }
                ExprKind::Func { function, args, .. }
                    if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
                {
                    let pairs = args.len() >> 1;
                    let mut kept = Vec::new();
                    let mut const_true = false;
                    for i in 0..pairs {
                        let Some(&cond) = args.get(i.saturating_mul(2)) else {
                            return Err(Error::internal("CASE condition missing"));
                        };
                        let Some(&res) = args.get(i.saturating_mul(2).saturating_add(1)) else {
                            return Err(Error::internal("CASE result missing"));
                        };
                        if let Some(FoldedVal::Const(v)) = self.fold_cache.get(cond.index()) {
                            if matches!(v, Some(Value::Bool(true))) {
                                kept.push(res);
                                const_true = true;
                                break;
                            }
                            continue;
                        }
                        kept.push(cond);
                        kept.push(res);
                    }
                    if !const_true && let Some(&def) = args.last() {
                        kept.push(def);
                    }
                    stack.extend(kept.into_iter().rev().map(CollectItem::Expr));
                }
                ExprKind::Func { function, args, .. }
                    if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
                {
                    let mut kept = Vec::new();
                    for &arg in args {
                        if let Some(FoldedVal::Const(v)) = self.fold_cache.get(arg.index()) {
                            if v.is_some() {
                                break;
                            }
                            continue;
                        }
                        kept.push(arg);
                    }
                    stack.extend(kept.into_iter().rev().map(CollectItem::Expr));
                }
                ExprKind::Bool { op, args } if matches!(op, BoolOp::And | BoolOp::Or) => {
                    let is_and = matches!(op, BoolOp::And);
                    let mut flat_args: Vec<ExprId> = Vec::with_capacity(args.len());
                    let mut work: Vec<ExprId> = args.iter().rev().copied().collect();
                    while let Some(a) = work.pop() {
                        if !matches!(self.fold_cache.get(a.index()), Some(FoldedVal::Const(_)))
                            && let ExprKind::Bool {
                                op: sub_op,
                                args: sub_args,
                            } = &self.query.exprs.get(a)?.kind
                            && matches!((is_and, sub_op), (true, BoolOp::And) | (false, BoolOp::Or))
                        {
                            work.extend(sub_args.iter().rev().copied());
                        } else {
                            flat_args.push(a);
                        }
                    }
                    let mut kept = Vec::new();
                    for arg in flat_args {
                        if !matches!(self.fold_cache.get(arg.index()), Some(FoldedVal::Const(_))) {
                            kept.push(arg);
                        }
                    }
                    stack.extend(kept.into_iter().rev().map(CollectItem::Expr));
                }
                ExprKind::Func { function, args, .. }
                    if function.oid == 0 && function.src == crate::expr::SUBLINK_EXISTS_SRC =>
                {
                    let idx = self.query.exprs.sublink_index_of(args)?;
                    found_sublinks.push((idx, true));
                }
                ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                    let idx = self.query.exprs.sublink_index_of(args)?;
                    // Finish left-hand side (and its nested SubLinks) before the right query.
                    stack.push(CollectItem::SubLink(idx, false));
                    if let Some(&lhs) = args.get(1) {
                        stack.push(CollectItem::Expr(lhs));
                    }
                }
                _ => {
                    stack.extend(
                        self.query
                            .exprs
                            .below(id)?
                            .into_iter()
                            .rev()
                            .map(CollectItem::Expr),
                    );
                }
            }
        }
        Ok(())
    }

    fn mark_null_extended(&mut self, join_root: usize) -> Result<(), Error> {
        for t_idx in tables_in_from(self.query, Some(join_root))? {
            if let Some(slot) = self.null_extended_tables.get_mut(t_idx) {
                *slot = true;
            }
        }
        Ok(())
    }

    fn drain_tasks(&mut self, mut tasks: Vec<PlanTask>) -> Result<(), Error> {
        while let Some(task) = tasks.pop() {
            match task {
                PlanTask::EnterBlock {
                    block,
                    pull_rows,
                    track_target,
                } => {
                    tasks.push(PlanTask::BlockTargets {
                        block,
                        pull_rows,
                        track_target,
                    });
                    // REL_19_0 `SS_process_ctes`: plan materialized CTEs owned by this block in
                    // forward declaration order before planning this block's own clauses.
                    for &cte_idx in self.owned_ctes(block)?.iter().rev() {
                        if self.is_materialized_cte(cte_idx) {
                            tasks.push(PlanTask::PlanCte {
                                cte_idx,
                                pull_rows: false,
                                track_target: false,
                            });
                        }
                    }
                }
                PlanTask::BlockTargets {
                    block,
                    pull_rows,
                    track_target,
                } => {
                    tasks.push(PlanTask::BlockHaving {
                        block,
                        pull_rows,
                        track_target,
                    });
                    if matches!(
                        block,
                        BlockRef::SubQuery {
                            simplified_exists: true,
                            ..
                        }
                    ) {
                        continue;
                    }
                    let parts = self.block_parts(block)?;
                    let mut target_exprs = Vec::with_capacity(parts.targets.len());
                    for (ti, t) in parts.targets.iter().enumerate() {
                        if let BlockRef::Cte(cte_idx) = block
                            && self
                                .cte_target_demanded
                                .get(cte_idx)
                                .and_then(|d| d.get(ti))
                                != Some(&true)
                        {
                            continue;
                        }
                        target_exprs.push(t.expr);
                    }
                    for &expr in &target_exprs {
                        let _ = self.fold_expr(expr)?;
                    }
                    let mut sublinks = Vec::new();
                    for &expr in &target_exprs {
                        self.collect_surviving_expr(expr, &mut sublinks)?;
                    }
                    for (idx, is_exists) in sublinks.into_iter().rev() {
                        tasks.push(PlanTask::SubLink {
                            idx,
                            is_exists,
                            pull_rows,
                            track_target,
                        });
                    }
                }
                PlanTask::BlockHaving {
                    block,
                    pull_rows,
                    track_target,
                } => {
                    tasks.push(PlanTask::BlockLimit {
                        block,
                        pull_rows,
                        track_target,
                    });
                    if matches!(
                        block,
                        BlockRef::SubQuery {
                            simplified_exists: true,
                            ..
                        }
                    ) {
                        continue;
                    }
                    let parts = self.block_parts(block)?;
                    if let Some(having) = parts.having {
                        let _ = self.fold_expr(having)?;
                        let mut sublinks = Vec::new();
                        self.collect_surviving_expr(having, &mut sublinks)?;
                        for (idx, is_exists) in sublinks.into_iter().rev() {
                            tasks.push(PlanTask::SubLink {
                                idx,
                                is_exists,
                                pull_rows,
                                track_target,
                            });
                        }
                    }
                }
                PlanTask::BlockLimit {
                    block,
                    pull_rows,
                    track_target,
                } => {
                    let parts = self.block_parts(block)?;
                    let mut next_pull = pull_rows;
                    if let Some(limit) = parts.limit {
                        let folded_limit = self.fold_expr(limit)?;
                        if matches!(folded_limit, FoldedVal::Const(Some(Value::Int8(0))))
                            && !(matches!(block, BlockRef::Top) && self.query.locking.is_some())
                        {
                            next_pull = false;
                        }
                        let mut sublinks = Vec::new();
                        self.collect_surviving_expr(limit, &mut sublinks)?;
                        tasks.push(PlanTask::BlockFromAndWhere {
                            block,
                            pull_rows: next_pull,
                            track_target,
                        });
                        for (idx, is_exists) in sublinks.into_iter().rev() {
                            tasks.push(PlanTask::SubLink {
                                idx,
                                is_exists,
                                pull_rows: next_pull,
                                track_target,
                            });
                        }
                    } else {
                        tasks.push(PlanTask::BlockFromAndWhere {
                            block,
                            pull_rows: next_pull,
                            track_target,
                        });
                    }
                }
                PlanTask::BlockFromAndWhere {
                    block,
                    pull_rows,
                    track_target,
                } => {
                    enum JoinQualWalk {
                        Enter(usize),
                        On(ExprId),
                    }
                    let parts = self.block_parts(block)?;
                    let mut qual_exprs = Vec::new();
                    if let Some(from_root) = parts.from {
                        let mut jstack = vec![JoinQualWalk::Enter(from_root)];
                        while let Some(step) = jstack.pop() {
                            match step {
                                JoinQualWalk::On(on_expr) => qual_exprs.push(on_expr),
                                JoinQualWalk::Enter(jid) => {
                                    let join = self
                                        .query
                                        .joins
                                        .get(jid)
                                        .ok_or_else(|| Error::internal("join missing"))?;
                                    match *join {
                                        Join::Table(t_idx) => {
                                            let tbl =
                                                self.query.tables.get(t_idx).ok_or_else(|| {
                                                    Error::internal("table missing")
                                                })?;
                                            if let Some(series) = &tbl.series {
                                                qual_exprs.push(series.start);
                                                qual_exprs.push(series.stop);
                                                if let Some(step) = series.step {
                                                    qual_exprs.push(step);
                                                }
                                            }
                                        }
                                        Join::Of {
                                            left, right, on, ..
                                        } => {
                                            // Post-order: child joins first, then this join's ON.
                                            if let Some(on_expr) = on {
                                                jstack.push(JoinQualWalk::On(on_expr));
                                            }
                                            jstack.push(JoinQualWalk::Enter(right));
                                            jstack.push(JoinQualWalk::Enter(left));
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if let Some(filter) = parts.filter {
                        qual_exprs.push(filter);
                    }
                    tasks.push(PlanTask::FinishBlockFrom {
                        block,
                        pull_rows,
                        track_target,
                    });
                    for expr in qual_exprs.into_iter().rev() {
                        tasks.push(PlanTask::QualExpr {
                            expr,
                            pull_rows,
                            track_target,
                        });
                    }
                }
                PlanTask::QualExpr {
                    expr,
                    pull_rows,
                    track_target,
                } => {
                    let _ = self.fold_expr(expr)?;
                    let mut sublinks = Vec::new();
                    self.collect_surviving_expr(expr, &mut sublinks)?;
                    for (idx, is_exists) in sublinks.into_iter().rev() {
                        tasks.push(PlanTask::SubLink {
                            idx,
                            is_exists,
                            pull_rows,
                            track_target,
                        });
                    }
                }
                PlanTask::FinishBlockFrom {
                    block,
                    pull_rows,
                    track_target,
                } => {
                    let parts = self.block_parts(block)?;
                    let where_empty = parts.filter.is_some_and(|f| {
                        self.fold_cache
                            .get(f.index())
                            .is_some_and(FoldedVal::is_const_false_or_null)
                    });
                    let from_pull = pull_rows && !where_empty;
                    let mut ctes_in_from: Vec<(usize, bool)> = Vec::new();
                    if let Some(from_root) = parts.from {
                        let mut jstack = vec![(from_root, from_pull)];
                        while let Some((jid, cur_pull)) = jstack.pop() {
                            let join = self
                                .query
                                .joins
                                .get(jid)
                                .ok_or_else(|| Error::internal("join missing"))?;
                            match *join {
                                Join::Table(t_idx) => {
                                    if let Some((_, cte_idx)) =
                                        self.query.exprs.cte_refs.iter().find(|(t, _)| *t == t_idx)
                                    {
                                        if cur_pull
                                            && let Some(slot) = self.emit_ctes.get_mut(*cte_idx)
                                        {
                                            *slot = true;
                                        }
                                        ctes_in_from.push((*cte_idx, cur_pull));
                                    }
                                    if cur_pull {
                                        if let Some(slot) = self.used_tables.get_mut(t_idx) {
                                            *slot = true;
                                        }
                                        if track_target
                                            && let Some((excl_idx, target_oid)) = self.check_target
                                            && t_idx != excl_idx
                                            && self
                                                .query
                                                .tables
                                                .get(t_idx)
                                                .is_some_and(|t| t.oid == target_oid)
                                        {
                                            self.reads_target = true;
                                        }
                                    }
                                }
                                Join::Of {
                                    left,
                                    right,
                                    outer,
                                    on,
                                } => {
                                    let on_empty = on.is_some_and(|o| {
                                        self.fold_cache
                                            .get(o.index())
                                            .is_some_and(FoldedVal::is_const_false_or_null)
                                    });
                                    if outer && on_empty {
                                        self.mark_null_extended(right)?;
                                        jstack.push((right, false));
                                        jstack.push((left, cur_pull));
                                    } else if !outer && on_empty {
                                        jstack.push((right, false));
                                        jstack.push((left, false));
                                    } else {
                                        jstack.push((right, cur_pull));
                                        jstack.push((left, cur_pull));
                                    }
                                }
                            }
                        }
                    }
                    for (cte_idx, cur_pull) in ctes_in_from.into_iter().rev() {
                        tasks.push(PlanTask::PlanCte {
                            cte_idx,
                            pull_rows: cur_pull,
                            track_target,
                        });
                    }
                }
                PlanTask::PlanCte {
                    cte_idx,
                    pull_rows,
                    track_target,
                } => {
                    let Some(cte) = self.query.exprs.ctes.get(cte_idx) else {
                        continue;
                    };
                    let materialize_all_cols =
                        self.is_materialized_cte(cte_idx) || cte.query.distinct;
                    if materialize_all_cols
                        && let Some(cols) = self.cte_col_demanded.get_mut(cte_idx)
                    {
                        cols.fill(true);
                    }
                    let mut target_demanded = vec![false; cte.query.targets.len()];
                    let mut non_junk_map: Vec<Option<usize>> =
                        Vec::with_capacity(cte.query.targets.len());
                    let mut nj = 0usize;
                    for (ti, t) in cte.query.targets.iter().enumerate() {
                        if !t.junk {
                            non_junk_map.push(Some(nj));
                            if self.cte_col_demanded.get(cte_idx).and_then(|c| c.get(nj))
                                == Some(&true)
                                && let Some(slot) = target_demanded.get_mut(ti)
                            {
                                *slot = true;
                            }
                            nj = nj.saturating_add(1);
                        } else {
                            non_junk_map.push(None);
                        }
                    }
                    let mark_target =
                        |ti: usize,
                         td: &mut [bool],
                         cd: &mut [Vec<bool>],
                         nj_map: &[Option<usize>]| {
                            if let Some(slot) = td.get_mut(ti) {
                                *slot = true;
                            }
                            if let Some(Some(col_i)) = nj_map.get(ti)
                                && let Some(cols) = cd.get_mut(cte_idx)
                                && let Some(slot) = cols.get_mut(*col_i)
                            {
                                *slot = true;
                            }
                        };
                    for &g_idx in &cte.query.group {
                        mark_target(
                            g_idx,
                            &mut target_demanded,
                            &mut self.cte_col_demanded,
                            &non_junk_map,
                        );
                    }
                    for sort in &cte.query.sort {
                        mark_target(
                            sort.target,
                            &mut target_demanded,
                            &mut self.cte_col_demanded,
                            &non_junk_map,
                        );
                    }
                    let cte_pull = pull_rows && !self.peek_limit_zero(cte.query.limit);
                    let prev_planned = self.planned_ctes.get(cte_idx) == Some(&true);
                    let pull_upgrade = cte_pull && self.cte_pulled.get(cte_idx) != Some(&true);
                    let track_upgrade =
                        track_target && self.cte_tracked.get(cte_idx) != Some(&true);
                    let mut demand_upgrade = false;
                    if let Some(existing) = self.cte_target_demanded.get_mut(cte_idx) {
                        for (old, new) in existing.iter_mut().zip(target_demanded) {
                            if new && !*old {
                                *old = true;
                                demand_upgrade = true;
                            }
                        }
                    }
                    if prev_planned && !pull_upgrade && !track_upgrade && !demand_upgrade {
                        continue;
                    }
                    if let Some(slot) = self.planned_ctes.get_mut(cte_idx) {
                        *slot = true;
                    }
                    if cte_pull && let Some(slot) = self.cte_pulled.get_mut(cte_idx) {
                        *slot = true;
                    }
                    if track_target && let Some(slot) = self.cte_tracked.get_mut(cte_idx) {
                        *slot = true;
                    }
                    tasks.push(PlanTask::EnterBlock {
                        block: BlockRef::Cte(cte_idx),
                        pull_rows: cte_pull,
                        track_target,
                    });
                }
                PlanTask::ExprClause {
                    exprs,
                    pull_rows,
                    track_target,
                } => {
                    for &expr in &exprs {
                        let _ = self.fold_expr(expr)?;
                    }
                    let mut sublinks = Vec::new();
                    for &expr in &exprs {
                        self.collect_surviving_expr(expr, &mut sublinks)?;
                    }
                    for (idx, is_exists) in sublinks.into_iter().rev() {
                        tasks.push(PlanTask::SubLink {
                            idx,
                            is_exists,
                            pull_rows,
                            track_target,
                        });
                    }
                }
                PlanTask::SubLink {
                    idx,
                    is_exists,
                    pull_rows,
                    track_target,
                } => {
                    let subq = self
                        .query
                        .exprs
                        .subqueries
                        .get(idx)
                        .ok_or_else(|| Error::internal("SubQuery missing"))?;
                    let subq_has_aggregates = subq.query.has_aggregates;
                    let subq_having_none = subq.query.having.is_none();
                    let subq_limit = subq.query.limit;
                    // REL_19_0 `simplify_EXISTS_query` (`subselect.c:1888-1932`): fold `LIMIT`
                    // before planning the targetlist so LIMIT folding errors fire first.
                    let simplified_exists = if is_exists {
                        let has_unrewritten_agg =
                            subquery_has_unrewritten_agg(self.query, idx, &[])?;
                        if !subq_has_aggregates && !has_unrewritten_agg && subq_having_none {
                            match subq_limit {
                                None => true,
                                Some(limit) => self.fold_expr(limit)?.allows_exists_simplify(),
                            }
                        } else {
                            false
                        }
                    } else {
                        false
                    };
                    let sub_limit_zero = self.peek_limit_zero(subq_limit);
                    let sub_pull = pull_rows && !sub_limit_zero;
                    let already_mode = if simplified_exists {
                        self.planned_subq_full.get(idx) == Some(&true)
                            || self.planned_subq_exists.get(idx) == Some(&true)
                    } else {
                        self.planned_subq_full.get(idx) == Some(&true)
                    };
                    let pull_upgrade = sub_pull && self.subq_pulled.get(idx) != Some(&true);
                    let track_upgrade = track_target && self.subq_tracked.get(idx) != Some(&true);
                    if already_mode && !pull_upgrade && !track_upgrade {
                        continue;
                    }
                    if simplified_exists {
                        if let Some(slot) = self.planned_subq_exists.get_mut(idx) {
                            *slot = true;
                        }
                    } else if let Some(slot) = self.planned_subq_full.get_mut(idx) {
                        *slot = true;
                    }
                    if sub_pull && let Some(slot) = self.subq_pulled.get_mut(idx) {
                        *slot = true;
                    }
                    if track_target && let Some(slot) = self.subq_tracked.get_mut(idx) {
                        *slot = true;
                    }
                    tasks.push(PlanTask::EnterBlock {
                        block: BlockRef::SubQuery {
                            idx,
                            simplified_exists,
                        },
                        pull_rows: sub_pull,
                        track_target,
                    });
                }
            }
        }
        Ok(())
    }

    fn run(mut self) -> Result<StatementPlan, Error> {
        let mut initial = Vec::new();
        match self.query.command {
            Command::Select => {
                let top_limit_zero =
                    self.query.locking.is_none() && self.peek_limit_zero(self.query.limit);
                initial.push(PlanTask::EnterBlock {
                    block: BlockRef::Top,
                    pull_rows: !top_limit_zero,
                    track_target: false,
                });
            }
            Command::Update => {
                if let Some(filter) = self.query.filter {
                    initial.push(PlanTask::ExprClause {
                        exprs: vec![filter],
                        pull_rows: true,
                        track_target: false,
                    });
                }
                initial.push(PlanTask::ExprClause {
                    exprs: self.query.targets.iter().map(|t| t.expr).collect(),
                    pull_rows: true,
                    track_target: self.check_target.is_some(),
                });
                for &cte_idx in self.query.exprs.top_ctes.iter().rev() {
                    if self.is_materialized_cte(cte_idx) {
                        initial.push(PlanTask::PlanCte {
                            cte_idx,
                            pull_rows: false,
                            track_target: false,
                        });
                    }
                }
            }
            Command::Delete => {
                if let Some(filter) = self.query.filter {
                    initial.push(PlanTask::ExprClause {
                        exprs: vec![filter],
                        pull_rows: true,
                        track_target: false,
                    });
                }
                for &cte_idx in self.query.exprs.top_ctes.iter().rev() {
                    if self.is_materialized_cte(cte_idx) {
                        initial.push(PlanTask::PlanCte {
                            cte_idx,
                            pull_rows: false,
                            track_target: false,
                        });
                    }
                }
            }
            Command::Insert => {
                if let Some(oc) = self.query.exprs.on_conflict.as_ref() {
                    if let OnConflictAction::Update {
                        targets,
                        where_clause,
                    } = &oc.action
                    {
                        let mut exprs: Vec<ExprId> = targets.iter().map(|t| t.expr).collect();
                        exprs.extend(*where_clause);
                        initial.push(PlanTask::ExprClause {
                            exprs,
                            pull_rows: true,
                            track_target: self.check_target.is_some(),
                        });
                    }
                    if let Some(w) = oc.arbiter_where {
                        initial.push(PlanTask::ExprClause {
                            exprs: vec![w],
                            pull_rows: true,
                            track_target: false,
                        });
                    }
                }
                if self.query.from.is_some() {
                    initial.push(PlanTask::BlockFromAndWhere {
                        block: BlockRef::Top,
                        pull_rows: true,
                        track_target: false,
                    });
                }
                initial.push(PlanTask::ExprClause {
                    exprs: self.query.targets.iter().map(|t| t.expr).collect(),
                    pull_rows: true,
                    track_target: false,
                });
                for &cte_idx in self.query.exprs.top_ctes.iter().rev() {
                    if self.is_materialized_cte(cte_idx) {
                        initial.push(PlanTask::PlanCte {
                            cte_idx,
                            pull_rows: false,
                            track_target: false,
                        });
                    }
                }
            }
        }
        self.drain_tasks(initial)?;

        Ok(StatementPlan {
            fold_cache: self.fold_cache,
            emit_ctes: self.emit_ctes,
            local_cte: self.local_cte,
            cte_col_demanded: self.cte_col_demanded,
            used_tables: self.used_tables,
            null_extended_tables: self.null_extended_tables,
            reads_target: self.reads_target,
        })
    }
}

/// Run PG 19's unified planning pass (constant folding with strict-NULL simplification before
/// surviving SubLink planning, syntactic CTE refcount + inlined use-order planning, and row-pull
/// demand under `LIMIT 0` / `WHERE false` / `LEFT JOIN ... ON false`).
fn plan_statement(
    query: &Query,
    session: &Session<'_>,
    params: &[Option<Value>],
    constant: &[bool],
    folded: &[bool],
    check_target: Option<(usize, u32)>,
) -> Result<StatementPlan, Error> {
    Planner::new(query, session, params, constant, folded, check_target)?.run()
}

/// Inputs for detecting and planning lifted outer-owned aggregates (or grouped-query correlated
/// local `WITH` CTEs) on one query block.
struct LiftedAggCtx<'a> {
    query: &'a Query,
    fold_cache: &'a [FoldedVal],
    emit_ctes: &'a [bool],
    local_cte: &'a [bool],
    owner_qid: usize,
    from: Option<usize>,
    filter: Option<ExprId>,
    targets: &'a [Target],
    group: &'a [usize],
    having: Option<ExprId>,
    alias: &'a str,
    correlated: bool,
}

/// Detect whether any surviving aggregate owned by `owner_qid` appears inside a `SubLink` of this
/// query block, or whether a grouped block has a surviving `SubLink` owning an emitted correlated
/// local `WITH` CTE; if so, build a `LiftedAggPlan` (`Derived` for uncorrelated blocks,
/// `CorrelatedScalar` for correlated ungrouped blocks; grouped correlated blocks fail closed
/// with `0A000`).
fn find_lifted_agg_plan(ctx: LiftedAggCtx<'_>) -> Result<Option<LiftedAggPlan>, Error> {
    let LiftedAggCtx {
        query,
        fold_cache,
        emit_ctes,
        local_cte,
        owner_qid,
        from,
        filter,
        targets,
        group,
        having,
        alias,
        correlated,
    } = ctx;
    if owner_qid == 0 {
        return Ok(None);
    }
    let mut has_lifted = false;
    let mut all_aggs: Vec<ExprId> = Vec::new();
    let mut stack: Vec<(ExprId, bool)> = Vec::new();
    if let Some(h) = having {
        stack.push((h, false));
    }
    for t in targets.iter().rev() {
        stack.push((t.expr, false));
    }
    while let Some((id, in_sublink)) = stack.pop() {
        if matches!(
            fold_cache.get(id.index()),
            Some(FoldedVal::Const(_) | FoldedVal::Unvisited)
        ) {
            continue;
        }
        let e = query.exprs.get(id)?;
        match &e.kind {
            ExprKind::Agg { .. } if query.exprs.agg_owner(id) == Some(owner_qid) => {
                if in_sublink {
                    has_lifted = true;
                }
                if !all_aggs.contains(&id) {
                    all_aggs.push(id);
                }
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
            {
                let pairs = args.len() >> 1;
                let mut kept = Vec::new();
                let mut const_true = false;
                for i in 0..pairs {
                    let Some(&cond) = args.get(i.saturating_mul(2)) else {
                        return Err(Error::internal("CASE condition missing"));
                    };
                    let Some(&res) = args.get(i.saturating_mul(2).saturating_add(1)) else {
                        return Err(Error::internal("CASE result missing"));
                    };
                    if let Some(FoldedVal::Const(v)) = fold_cache.get(cond.index()) {
                        if matches!(v, Some(Value::Bool(true))) {
                            kept.push(res);
                            const_true = true;
                            break;
                        }
                        continue;
                    }
                    kept.push(cond);
                    kept.push(res);
                }
                if !const_true && let Some(&def) = args.last() {
                    kept.push(def);
                }
                for child in kept.into_iter().rev() {
                    stack.push((child, in_sublink));
                }
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
            {
                let mut kept = Vec::new();
                for &arg in args {
                    if let Some(FoldedVal::Const(v)) = fold_cache.get(arg.index()) {
                        if v.is_some() {
                            break;
                        }
                        continue;
                    }
                    kept.push(arg);
                }
                for child in kept.into_iter().rev() {
                    stack.push((child, in_sublink));
                }
            }
            ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                let idx = query.exprs.sublink_index_of(args)?;
                if !group.is_empty()
                    && let Some(subq) = query.exprs.subqueries.get(idx)
                    && subq.query.local_ctes.iter().any(|&c| {
                        emit_ctes.get(c) == Some(&true) && local_cte.get(c) == Some(&true)
                    })
                {
                    has_lifted = true;
                }
                let sub_roots = query
                    .exprs
                    .subquery_roots(idx, &query.tables, &query.joins)?;
                for r in sub_roots.into_iter().rev() {
                    stack.push((r, true));
                }
                if let Some(&lhs) = args.get(1) {
                    stack.push((lhs, in_sublink));
                }
            }
            _ => {
                for child in query.exprs.below(id)?.into_iter().rev() {
                    stack.push((child, in_sublink));
                }
            }
        }
    }
    if !has_lifted {
        return Ok(None);
    }
    if correlated {
        if !group.is_empty() {
            return Err(Error::unsupported(
                "a grouped correlated subquery with an aggregate referenced inside a nested subquery",
            ));
        }
        return Ok(Some(LiftedAggPlan::CorrelatedScalar {
            owner_qid,
            aggs: all_aggs,
            from,
            filter,
        }));
    }
    let own_tables = tables_in_from(query, from)?;
    let mut group_exprs: Vec<(ExprId, String)> = Vec::new();
    for &g_idx in group {
        let target = targets
            .get(g_idx)
            .ok_or_else(|| Error::internal("GROUP BY target missing"))?;
        let g_expr = query.exprs.get(target.expr)?;
        if !matches!(g_expr.kind, ExprKind::Var { .. }) {
            let col = format!("g{}", group_exprs.len());
            group_exprs.push((target.expr, col));
        }
    }
    let mut vars: Vec<((usize, usize), String)> = Vec::new();
    let mut var_stack: Vec<ExprId> = targets.iter().map(|t| t.expr).chain(having).collect();
    while let Some(id) = var_stack.pop() {
        let e = query.exprs.get(id)?;
        if matches!(e.kind, ExprKind::Agg { .. }) && query.exprs.agg_owner(id) == Some(owner_qid) {
            continue;
        }
        let mut matched_group_expr = false;
        for &(g_expr, _) in &group_exprs {
            if query.exprs.equal(g_expr, id, &query.tables, &query.joins)? {
                matched_group_expr = true;
                break;
            }
        }
        if matched_group_expr {
            continue;
        }
        match &e.kind {
            ExprKind::Var { table, attnum } => {
                if own_tables.contains(table) && !vars.iter().any(|(k, _)| *k == (*table, *attnum))
                {
                    let col = format!("v{}", vars.len());
                    vars.push(((*table, *attnum), col));
                }
            }
            ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                if let Some(&lhs) = args.get(1) {
                    var_stack.push(lhs);
                }
                let idx = query.exprs.sublink_index_of(args)?;
                let sub_roots = query
                    .exprs
                    .subquery_roots(idx, &query.tables, &query.joins)?;
                var_stack.extend(sub_roots);
            }
            _ => {
                var_stack.extend(query.exprs.below(id)?);
            }
        }
    }
    let aggs = all_aggs
        .into_iter()
        .enumerate()
        .map(|(i, id)| (id, format!("a{i}")))
        .collect();
    Ok(Some(LiftedAggPlan::Derived {
        owner_qid,
        alias: alias.to_owned(),
        aggs,
        group_exprs,
        vars,
    }))
}

/// Whether `subqueries[idx]` contains any aggregate owned by `subqueries[idx]` or an enclosing
/// ancestor query that is NOT already lifted into `lifted_plans`. Aggregates owned by deeper
/// nested `SubLink`s inside the discarded target list do NOT block `simplify_EXISTS_query`.
fn subquery_has_unrewritten_agg(
    query: &Query,
    idx: usize,
    lifted_plans: &[LiftedAggPlan],
) -> Result<bool, Error> {
    let mut descendant_qids: Vec<usize> = Vec::new();
    let mut stack = query
        .exprs
        .subquery_roots(idx, &query.tables, &query.joins)?;
    while let Some(id) = stack.pop() {
        let e = query.exprs.get(id)?;
        match &e.kind {
            ExprKind::Agg { .. } => {
                if let Some(owner) = query.exprs.agg_owner(id)
                    && descendant_qids.contains(&owner)
                {
                    continue;
                }
                let lifted = lifted_plans.iter().any(|p| p.contains_agg(id));
                if !lifted {
                    return Ok(true);
                }
            }
            ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                if let Some(&lhs) = args.get(1) {
                    stack.push(lhs);
                }
                let child = query.exprs.sublink_index_of(args)?;
                if let Some(child_subq) = query.exprs.subqueries.get(child) {
                    descendant_qids.push(child_subq.query.query_id);
                }
                stack.extend(
                    query
                        .exprs
                        .subquery_roots(child, &query.tables, &query.joins)?,
                );
            }
            _ => stack.extend(query.exprs.below(id)?),
        }
    }
    Ok(false)
}

/// The alias of a table of FROM's, by its place in the range table.
fn alias(at: usize) -> String {
    format!("t{at}")
}

/// A column's name, by its `attnum`.
fn column_of(table: Option<&Table>, attnum: usize) -> Result<String, Error> {
    table
        .and_then(|t| attnum.checked_sub(1).and_then(|i| t.columns.get(i)))
        .map(|c| c.name.clone())
        .ok_or_else(|| Error::internal("a column of the statement's table is missing"))
}

/// Whether a PG function's `prosrc` is lowered to a direct engine comparison operator.
pub(crate) fn is_engine_comparison(src: &str) -> bool {
    comparison(src).is_some()
}

/// The engine's operator of a comparison whose arguments are stored as it compares them: the integers,
/// the text types (a `bpchar`'s trailing spaces stripped, as it is stored and bound), timestamps and OIDs. A
/// text type's is its bytes', as the C and builtin C.UTF-8 collations have it (section 5).
fn comparison(src: &str) -> Option<&'static str> {
    Some(match src {
        "booleq" | "int4eq" | "int8eq" | "int48eq" | "int84eq" | "texteq" | "bpchareq"
        | "timestamp_eq" | "oideq" | "nameeq" | "nameeqtext" | "texteqname" => " = ",
        "boolne" | "int4ne" | "int8ne" | "int48ne" | "int84ne" | "textne" | "bpcharne"
        | "timestamp_ne" | "oidne" | "namene" | "namenetext" | "textnename" => " <> ",
        "boollt" | "int4lt" | "int8lt" | "int48lt" | "int84lt" | "text_lt" | "bpcharlt"
        | "timestamp_lt" | "oidlt" | "namelt" | "namelttext" | "textltname" => " < ",
        "boolle" | "int4le" | "int8le" | "int48le" | "int84le" | "text_le" | "bpcharle"
        | "timestamp_le" | "oidle" | "namele" | "nameletext" | "textlename" => " <= ",
        "boolgt" | "int4gt" | "int8gt" | "int48gt" | "int84gt" | "text_gt" | "bpchargt"
        | "timestamp_gt" | "oidgt" | "namegt" | "namegttext" | "textgtname" => " > ",
        "boolge" | "int4ge" | "int8ge" | "int48ge" | "int84ge" | "text_ge" | "bpcharge"
        | "timestamp_ge" | "oidge" | "namege" | "namegetext" | "textgename" => " >= ",
        _ => return None,
    })
}

/// A value of a type [`comparison`] compares, as the engine orders it (section 5).
#[derive(Debug, PartialEq, Eq, PartialOrd, Ord)]
enum Key {
    Integer(i64),
    Bytes(String),
}

/// `value`'s [`Key`], of type `type_oid`: integers, OIDs and microseconds by their value, text by its
/// bytes and a `bpchar` by those before its trailing spaces.
fn key(type_oid: u32, value: &Value) -> Result<Key, Error> {
    Ok(match value {
        Value::Bool(b) => Key::Integer(i64::from(*b)),
        Value::Int4(i) => Key::Integer(i64::from(*i)),
        Value::Int8(i) | Value::Timestamp(i) => Key::Integer(*i),
        Value::Oid(o) => Key::Integer(i64::from(*o)),
        Value::Text(text) if type_oid == type_oid::BPCHAR => {
            Key::Bytes(text.trim_end_matches(' ').to_owned())
        }
        Value::Text(text) => Key::Bytes(text.clone()),
        _ => return Err(Error::internal("an array's element isn't of its type")),
    })
}

/// Whether a function's value turns on more than its arguments: the session's `TimeZone`, its
/// `search_path` or whether its database is in recovery, which the engine's dialect doesn't have.
fn session_dependent(src: &str) -> bool {
    src.contains("timestamptz")
        || src.contains("regclass")
        || matches!(src, "current_schemas" | "pg_is_in_recovery")
}

/// `text` and `varchar`, stored alike (section 5).
fn text(oid: u32) -> bool {
    matches!(oid, type_oid::TEXT | type_oid::VARCHAR)
}

/// A quoted identifier of the engine's, whose rule for a `"` is 19's: doubled.
pub(crate) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// Typed, SQL-string-free lowered IR consumed directly by `crates/engine/translate/pg_bridge.rs`.
///
/// Mirrors [`lower`] with exact PostgreSQL 19 constant-folding, CTE-demand, lifted-aggregate,
/// `bpchar` padding, 3VL short-circuit, and `SELECT ... FOR UPDATE` row-locking semantics while
/// eliminating both SQL-string formatting/re-parsing and unnecessary `pg_proc_*` comparison/cast
/// opacity barriers.
pub mod ir {
    pub use amphora_pg_parser::tree::{LockStrength, LockWait};

    use super::Field;
    use crate::func::Value;

    /// A lowered statement as typed IR with zero SQL string formatting.
    #[derive(Debug, PartialEq)]
    pub struct LoweredIr {
        pub stmt: IrStmt,
        /// `?1`'s type and value, `?2`'s, and so on (1-based matching [`IrExpr::Param`]).
        pub binds: Vec<(u32, Option<Value>)>,
        /// A SELECT's columns (`lower_ir` populates; `lower_ir_without_fields` leaves empty).
        pub fields: Vec<Field>,
        /// Row-locking UPDATE statement for `SELECT ... FOR UPDATE`.
        pub lock: Option<Box<IrRowLock>>,
    }

    /// Typed row-locking statement for `SELECT ... FOR UPDATE` (`UPDATE ... RETURNING`).
    #[derive(Debug, PartialEq)]
    pub struct IrRowLock {
        pub stmt: IrStmt,
        /// Parameters before the final rowid parameter (`?{binds.len() + 1}`).
        pub binds: Vec<(u32, Option<Value>)>,
        pub limit: Option<i64>,
        pub strength: LockStrength,
        pub wait: LockWait,
        pub relation: String,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct IrWith {
        pub recursive: bool,
        pub ctes: Vec<IrCte>,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct IrCte {
        pub name: String,
        pub columns: Vec<String>,
        pub materialized: bool,
        pub select: IrSelect,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub enum IrStmt {
        Select(IrSelect),
        Insert(IrInsert),
        Update(IrUpdate),
        Delete(IrDelete),
    }

    #[derive(Debug)]
    pub struct IrSelect {
        pub with: Option<IrWith>,
        pub distinct: bool,
        pub columns: Vec<IrResultCol>,
        pub from: Option<IrFrom>,
        pub where_clause: Option<Box<IrExpr>>,
        pub group_by: Vec<IrExpr>,
        pub having: Option<Box<IrExpr>>,
        pub union_all: Vec<IrSelect>,
        pub order_by: Vec<IrSort>,
        pub limit: Option<Box<IrExpr>>,
        /// Row offset expression. Callers targeting PG 19 semantics must pre-validate negative
        /// (`2201X`) and `NULL` (no-op) offsets before lowering, matching `eval_limit_opt`.
        pub offset: Option<Box<IrExpr>>,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct IrResultCol {
        pub expr: IrExpr,
        pub alias: Option<String>,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct IrSort {
        pub expr: IrExpr,
        pub descending: bool,
        pub nulls_first: bool,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct IrFrom {
        pub first: IrTableRef,
        pub joins: Vec<IrJoin>,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub enum IrTableRef {
        Table {
            name: String,
            alias: Option<String>,
        },
        Subquery {
            select: Box<IrSelect>,
            alias: Option<String>,
        },
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum IrJoinKind {
        Inner,
        Left,
        Cross,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct IrJoin {
        pub kind: IrJoinKind,
        pub table: IrTableRef,
        pub on: Option<IrExpr>,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct IrInsert {
        pub with: Option<IrWith>,
        pub table: String,
        pub alias: Option<String>,
        pub columns: Vec<String>,
        pub source: IrInsertSource,
        pub on_conflict: Option<IrOnConflict>,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub enum IrInsertSource {
        Values(Vec<Vec<IrExpr>>),
        Select(Box<IrSelect>),
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct IrOnConflict {
        pub arbiter_cols: Vec<String>,
        pub arbiter_where: Option<IrExpr>,
        pub action: IrOnConflictAction,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub enum IrOnConflictAction {
        Nothing,
        Update {
            sets: Vec<(String, IrExpr)>,
            where_clause: Option<IrExpr>,
        },
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct IrUpdate {
        pub with: Option<IrWith>,
        pub table: String,
        pub alias: Option<String>,
        pub sets: Vec<(String, IrExpr)>,
        pub where_clause: Option<IrExpr>,
        pub returning: Vec<IrResultCol>,
    }

    #[derive(Debug, PartialEq, Eq)]
    pub struct IrDelete {
        pub with: Option<IrWith>,
        pub table: String,
        pub alias: Option<String>,
        pub where_clause: Option<IrExpr>,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    pub enum IrBinOp {
        Eq,
        Ne,
        Lt,
        Le,
        Gt,
        Ge,
        And,
        Or,
        Add,
        Concat,
        Is,
    }

    #[derive(Debug)]
    pub enum IrExpr {
        Null,
        Int(i64),
        Bool(bool),
        Str(String),
        /// 1-based bound parameter (`?1`, `?2`, ...).
        Param(u32),
        /// Table-qualified or unqualified column reference.
        Column {
            table: Option<String>,
            name: String,
        },
        Binary {
            left: Box<IrExpr>,
            op: IrBinOp,
            right: Box<IrExpr>,
        },
        Not(Box<IrExpr>),
        IsNull {
            expr: Box<IrExpr>,
            not: bool,
        },
        InList {
            lhs: Box<IrExpr>,
            not: bool,
            rhs: Vec<IrExpr>,
        },
        InSelect {
            lhs: Box<IrExpr>,
            not: bool,
            select: Box<IrSelect>,
        },
        Exists(Box<IrSelect>),
        Subquery(Box<IrSelect>),
        Case {
            when_then: Vec<(IrExpr, IrExpr)>,
            else_expr: Option<Box<IrExpr>>,
        },
        Call {
            name: String,
            distinct: bool,
            star: bool,
            args: Vec<IrExpr>,
        },
    }

    enum DropItem {
        Expr(IrExpr),
        Select(IrSelect),
    }

    fn push_select_children(sel: &mut IrSelect, stack: &mut Vec<DropItem>) {
        if let Some(w) = sel.with.take() {
            for cte in w.ctes {
                stack.push(DropItem::Select(cte.select));
            }
        }
        for col in std::mem::take(&mut sel.columns) {
            stack.push(DropItem::Expr(col.expr));
        }
        if let Some(from) = sel.from.take() {
            if let IrTableRef::Subquery { select, .. } = from.first {
                stack.push(DropItem::Select(*select));
            }
            for j in from.joins {
                if let IrTableRef::Subquery { select, .. } = j.table {
                    stack.push(DropItem::Select(*select));
                }
                if let Some(on) = j.on {
                    stack.push(DropItem::Expr(on));
                }
            }
        }
        if let Some(mut w) = sel.where_clause.take() {
            stack.push(DropItem::Expr(std::mem::replace(w.as_mut(), IrExpr::Null)));
        }
        for g in std::mem::take(&mut sel.group_by) {
            stack.push(DropItem::Expr(g));
        }
        if let Some(mut h) = sel.having.take() {
            stack.push(DropItem::Expr(std::mem::replace(h.as_mut(), IrExpr::Null)));
        }
        for u in std::mem::take(&mut sel.union_all) {
            stack.push(DropItem::Select(u));
        }
        for o in std::mem::take(&mut sel.order_by) {
            stack.push(DropItem::Expr(o.expr));
        }
        if let Some(mut lim) = sel.limit.take() {
            stack.push(DropItem::Expr(std::mem::replace(
                lim.as_mut(),
                IrExpr::Null,
            )));
        }
        if let Some(mut off) = sel.offset.take() {
            stack.push(DropItem::Expr(std::mem::replace(
                off.as_mut(),
                IrExpr::Null,
            )));
        }
    }

    fn drain_drop_stack(mut stack: Vec<DropItem>) {
        while let Some(item) = stack.pop() {
            match item {
                DropItem::Expr(mut expr) => match &mut expr {
                    IrExpr::Null
                    | IrExpr::Int(_)
                    | IrExpr::Bool(_)
                    | IrExpr::Str(_)
                    | IrExpr::Param(_)
                    | IrExpr::Column { .. } => {}
                    IrExpr::Binary { left, right, .. } => {
                        stack.push(DropItem::Expr(std::mem::replace(
                            left.as_mut(),
                            IrExpr::Null,
                        )));
                        stack.push(DropItem::Expr(std::mem::replace(
                            right.as_mut(),
                            IrExpr::Null,
                        )));
                    }
                    IrExpr::Not(inner) | IrExpr::IsNull { expr: inner, .. } => {
                        stack.push(DropItem::Expr(std::mem::replace(
                            inner.as_mut(),
                            IrExpr::Null,
                        )));
                    }
                    IrExpr::InList { lhs, rhs, .. } => {
                        stack.push(DropItem::Expr(std::mem::replace(
                            lhs.as_mut(),
                            IrExpr::Null,
                        )));
                        for r in std::mem::take(rhs) {
                            stack.push(DropItem::Expr(r));
                        }
                    }
                    IrExpr::InSelect { lhs, select, .. } => {
                        stack.push(DropItem::Expr(std::mem::replace(
                            lhs.as_mut(),
                            IrExpr::Null,
                        )));
                        push_select_children(select.as_mut(), &mut stack);
                    }
                    IrExpr::Exists(sel) | IrExpr::Subquery(sel) => {
                        push_select_children(sel.as_mut(), &mut stack);
                    }
                    IrExpr::Case {
                        when_then,
                        else_expr,
                    } => {
                        for (w, t) in std::mem::take(when_then) {
                            stack.push(DropItem::Expr(w));
                            stack.push(DropItem::Expr(t));
                        }
                        if let Some(mut el) = else_expr.take() {
                            stack
                                .push(DropItem::Expr(std::mem::replace(el.as_mut(), IrExpr::Null)));
                        }
                    }
                    IrExpr::Call { args, .. } => {
                        for a in std::mem::take(args) {
                            stack.push(DropItem::Expr(a));
                        }
                    }
                },
                DropItem::Select(mut sel) => {
                    push_select_children(&mut sel, &mut stack);
                }
            }
        }
    }

    impl IrExpr {
        fn is_leaf_or_empty(&self) -> bool {
            match self {
                Self::Null
                | Self::Int(_)
                | Self::Bool(_)
                | Self::Str(_)
                | Self::Param(_)
                | Self::Column { .. } => true,
                Self::Binary { left, right, .. } => {
                    matches!(left.as_ref(), Self::Null) && matches!(right.as_ref(), Self::Null)
                }
                Self::Not(inner) | Self::IsNull { expr: inner, .. } => {
                    matches!(inner.as_ref(), Self::Null)
                }
                Self::InList { lhs, rhs, .. } => {
                    matches!(lhs.as_ref(), Self::Null) && rhs.is_empty()
                }
                Self::InSelect { lhs, select, .. } => {
                    matches!(lhs.as_ref(), Self::Null) && select.is_empty_for_drop()
                }
                Self::Exists(sel) | Self::Subquery(sel) => sel.is_empty_for_drop(),
                Self::Case {
                    when_then,
                    else_expr,
                } => when_then.is_empty() && else_expr.is_none(),
                Self::Call { args, .. } => args.is_empty(),
            }
        }
    }

    impl IrSelect {
        fn is_empty_for_drop(&self) -> bool {
            self.with.is_none()
                && self.columns.is_empty()
                && self.from.is_none()
                && self.where_clause.is_none()
                && self.group_by.is_empty()
                && self.having.is_none()
                && self.union_all.is_empty()
                && self.order_by.is_empty()
                && self.limit.is_none()
                && self.offset.is_none()
        }
    }

    impl Drop for IrExpr {
        fn drop(&mut self) {
            if self.is_leaf_or_empty() {
                return;
            }
            let owned = std::mem::replace(self, Self::Null);
            drain_drop_stack(vec![DropItem::Expr(owned)]);
        }
    }

    impl Drop for IrSelect {
        fn drop(&mut self) {
            if self.is_empty_for_drop() {
                return;
            }
            let mut stack = Vec::new();
            push_select_children(self, &mut stack);
            drain_drop_stack(stack);
        }
    }

    enum EqItem<'a> {
        Expr(&'a IrExpr, &'a IrExpr),
        Select(&'a IrSelect, &'a IrSelect),
    }

    fn eq_stack(mut stack: Vec<EqItem<'_>>) -> bool {
        while let Some(pair) = stack.pop() {
            match pair {
                EqItem::Expr(a, b) => match (a, b) {
                    (IrExpr::Null, IrExpr::Null) => {}
                    (IrExpr::Int(x), IrExpr::Int(y)) if x == y => {}
                    (IrExpr::Bool(x), IrExpr::Bool(y)) if x == y => {}
                    (IrExpr::Str(x), IrExpr::Str(y)) if x == y => {}
                    (IrExpr::Param(x), IrExpr::Param(y)) if x == y => {}
                    (
                        IrExpr::Column {
                            table: t1,
                            name: n1,
                        },
                        IrExpr::Column {
                            table: t2,
                            name: n2,
                        },
                    ) if t1 == t2 && n1 == n2 => {}
                    (
                        IrExpr::Binary {
                            left: l1,
                            op: o1,
                            right: r1,
                        },
                        IrExpr::Binary {
                            left: l2,
                            op: o2,
                            right: r2,
                        },
                    ) if o1 == o2 => {
                        stack.push(EqItem::Expr(l1, l2));
                        stack.push(EqItem::Expr(r1, r2));
                    }
                    (IrExpr::Not(x), IrExpr::Not(y)) => {
                        stack.push(EqItem::Expr(x, y));
                    }
                    (
                        IrExpr::IsNull { expr: e1, not: n1 },
                        IrExpr::IsNull { expr: e2, not: n2 },
                    ) if n1 == n2 => {
                        stack.push(EqItem::Expr(e1, e2));
                    }
                    (
                        IrExpr::InList {
                            lhs: l1,
                            not: n1,
                            rhs: r1,
                        },
                        IrExpr::InList {
                            lhs: l2,
                            not: n2,
                            rhs: r2,
                        },
                    ) if n1 == n2 && r1.len() == r2.len() => {
                        stack.push(EqItem::Expr(l1, l2));
                        for (x, y) in r1.iter().zip(r2.iter()) {
                            stack.push(EqItem::Expr(x, y));
                        }
                    }
                    (
                        IrExpr::InSelect {
                            lhs: l1,
                            not: n1,
                            select: s1,
                        },
                        IrExpr::InSelect {
                            lhs: l2,
                            not: n2,
                            select: s2,
                        },
                    ) if n1 == n2 => {
                        stack.push(EqItem::Expr(l1, l2));
                        stack.push(EqItem::Select(s1, s2));
                    }
                    (IrExpr::Exists(s1), IrExpr::Exists(s2))
                    | (IrExpr::Subquery(s1), IrExpr::Subquery(s2)) => {
                        stack.push(EqItem::Select(s1, s2));
                    }
                    (
                        IrExpr::Case {
                            when_then: wt1,
                            else_expr: e1,
                        },
                        IrExpr::Case {
                            when_then: wt2,
                            else_expr: e2,
                        },
                    ) if wt1.len() == wt2.len() => {
                        match (e1.as_deref(), e2.as_deref()) {
                            (None, None) => {}
                            (Some(x), Some(y)) => stack.push(EqItem::Expr(x, y)),
                            _ => return false,
                        }
                        for ((w1, t1), (w2, t2)) in wt1.iter().zip(wt2.iter()) {
                            stack.push(EqItem::Expr(w1, w2));
                            stack.push(EqItem::Expr(t1, t2));
                        }
                    }
                    (
                        IrExpr::Call {
                            name: n1,
                            distinct: d1,
                            star: s1,
                            args: a1,
                        },
                        IrExpr::Call {
                            name: n2,
                            distinct: d2,
                            star: s2,
                            args: a2,
                        },
                    ) if n1 == n2 && d1 == d2 && s1 == s2 && a1.len() == a2.len() => {
                        for (x, y) in a1.iter().zip(a2.iter()) {
                            stack.push(EqItem::Expr(x, y));
                        }
                    }
                    _ => return false,
                },
                EqItem::Select(a, b) => {
                    if a.distinct != b.distinct
                        || a.columns.len() != b.columns.len()
                        || a.group_by.len() != b.group_by.len()
                        || a.union_all.len() != b.union_all.len()
                        || a.order_by.len() != b.order_by.len()
                    {
                        return false;
                    }
                    match (&a.with, &b.with) {
                        (None, None) => {}
                        (Some(w1), Some(w2))
                            if w1.recursive == w2.recursive && w1.ctes.len() == w2.ctes.len() =>
                        {
                            for (c1, c2) in w1.ctes.iter().zip(&w2.ctes) {
                                if c1.name != c2.name
                                    || c1.columns != c2.columns
                                    || c1.materialized != c2.materialized
                                {
                                    return false;
                                }
                                stack.push(EqItem::Select(&c1.select, &c2.select));
                            }
                        }
                        _ => return false,
                    }
                    for (c1, c2) in a.columns.iter().zip(&b.columns) {
                        if c1.alias != c2.alias {
                            return false;
                        }
                        stack.push(EqItem::Expr(&c1.expr, &c2.expr));
                    }
                    match (&a.from, &b.from) {
                        (None, None) => {}
                        (Some(f1), Some(f2)) if f1.joins.len() == f2.joins.len() => {
                            match (&f1.first, &f2.first) {
                                (
                                    IrTableRef::Table {
                                        name: n1,
                                        alias: a1,
                                    },
                                    IrTableRef::Table {
                                        name: n2,
                                        alias: a2,
                                    },
                                ) if n1 == n2 && a1 == a2 => {}
                                (
                                    IrTableRef::Subquery {
                                        select: s1,
                                        alias: a1,
                                    },
                                    IrTableRef::Subquery {
                                        select: s2,
                                        alias: a2,
                                    },
                                ) if a1 == a2 => {
                                    stack.push(EqItem::Select(s1, s2));
                                }
                                _ => return false,
                            }
                            for (j1, j2) in f1.joins.iter().zip(&f2.joins) {
                                if j1.kind != j2.kind {
                                    return false;
                                }
                                match (&j1.table, &j2.table) {
                                    (
                                        IrTableRef::Table {
                                            name: n1,
                                            alias: a1,
                                        },
                                        IrTableRef::Table {
                                            name: n2,
                                            alias: a2,
                                        },
                                    ) if n1 == n2 && a1 == a2 => {}
                                    (
                                        IrTableRef::Subquery {
                                            select: s1,
                                            alias: a1,
                                        },
                                        IrTableRef::Subquery {
                                            select: s2,
                                            alias: a2,
                                        },
                                    ) if a1 == a2 => {
                                        stack.push(EqItem::Select(s1, s2));
                                    }
                                    _ => return false,
                                }
                                match (&j1.on, &j2.on) {
                                    (None, None) => {}
                                    (Some(o1), Some(o2)) => stack.push(EqItem::Expr(o1, o2)),
                                    _ => return false,
                                }
                            }
                        }
                        _ => return false,
                    }
                    match (a.where_clause.as_deref(), b.where_clause.as_deref()) {
                        (None, None) => {}
                        (Some(w1), Some(w2)) => stack.push(EqItem::Expr(w1, w2)),
                        _ => return false,
                    }
                    for (g1, g2) in a.group_by.iter().zip(&b.group_by) {
                        stack.push(EqItem::Expr(g1, g2));
                    }
                    match (a.having.as_deref(), b.having.as_deref()) {
                        (None, None) => {}
                        (Some(h1), Some(h2)) => stack.push(EqItem::Expr(h1, h2)),
                        _ => return false,
                    }
                    for (u1, u2) in a.union_all.iter().zip(&b.union_all) {
                        stack.push(EqItem::Select(u1, u2));
                    }
                    for (o1, o2) in a.order_by.iter().zip(&b.order_by) {
                        if o1.descending != o2.descending || o1.nulls_first != o2.nulls_first {
                            return false;
                        }
                        stack.push(EqItem::Expr(&o1.expr, &o2.expr));
                    }
                    match (a.limit.as_deref(), b.limit.as_deref()) {
                        (None, None) => {}
                        (Some(l1), Some(l2)) => stack.push(EqItem::Expr(l1, l2)),
                        _ => return false,
                    }
                    match (a.offset.as_deref(), b.offset.as_deref()) {
                        (None, None) => {}
                        (Some(o1), Some(o2)) => stack.push(EqItem::Expr(o1, o2)),
                        _ => return false,
                    }
                }
            }
        }
        true
    }

    impl PartialEq for IrExpr {
        fn eq(&self, other: &Self) -> bool {
            eq_stack(vec![EqItem::Expr(self, other)])
        }
    }

    impl Eq for IrExpr {}

    impl PartialEq for IrSelect {
        fn eq(&self, other: &Self) -> bool {
            eq_stack(vec![EqItem::Select(self, other)])
        }
    }

    impl Eq for IrSelect {}

    /// Lower a typed [`Query`](crate::Query) directly into [`LoweredIr`] with result column fields.
    pub fn lower_ir(
        query: &crate::Query,
        session: &crate::Session<'_>,
        params: &[Option<Value>],
    ) -> Result<LoweredIr, crate::Error> {
        let cols = super::fields(query)?;
        Ok(LoweredIr {
            fields: cols,
            ..lower_ir_without_fields(query, session, params)?
        })
    }

    /// Lower a typed [`Query`](crate::Query) directly into [`LoweredIr`] with empty `fields`.
    pub fn lower_ir_without_fields(
        query: &crate::Query,
        session: &crate::Session<'_>,
        params: &[Option<Value>],
    ) -> Result<LoweredIr, crate::Error> {
        super::lower_ir_impl(query, session, params)
    }

    /// Build a single-key point-`SELECT` [`IrStmt`] (`SELECT <cols> FROM <table> WHERE <col> = ?1`)
    /// directly from a validated single-table `WHERE <col> = ANY($1)` [`Query`](crate::Query),
    /// with zero SQL-string formatting or re-parsing.
    pub fn any_point_select_ir(
        query: &crate::Query,
        session: &crate::Session<'_>,
    ) -> Option<IrStmt> {
        let [table] = query.tables.as_slice() else {
            return None;
        };
        if table.oid == 0 || table.series.is_some() || table.outputs.is_some() {
            return None;
        }
        let (_, table_name) = session.relations.name(table.oid)?;
        let filter_id = query.filter?;
        let filter_expr = query.exprs.get(filter_id).ok()?;
        let crate::ExprKind::ScalarArrayOp {
            use_or: true, left, ..
        } = &filter_expr.kind
        else {
            return None;
        };
        let crate::ExprKind::Var {
            table: 0,
            attnum: key_attnum,
        } = query.exprs.get(*left).ok()?.kind
        else {
            return None;
        };
        let key_col = table.columns.get(key_attnum.checked_sub(1)?)?.name.clone();
        let mut columns = Vec::with_capacity(query.targets.len());
        for target in &query.targets {
            if target.junk {
                return None;
            }
            let target_expr = match query.exprs.get(target.expr).ok()?.kind {
                crate::ExprKind::Relabel { arg, .. } => arg,
                _ => target.expr,
            };
            let crate::ExprKind::Var { table: 0, attnum } = query.exprs.get(target_expr).ok()?.kind
            else {
                return None;
            };
            let col_name = table.columns.get(attnum.checked_sub(1)?)?.name.clone();
            columns.push(IrResultCol {
                expr: IrExpr::Column {
                    table: None,
                    name: col_name,
                },
                alias: None,
            });
        }
        Some(IrStmt::Select(IrSelect {
            with: None,
            distinct: false,
            columns,
            from: Some(IrFrom {
                first: IrTableRef::Table {
                    name: table_name,
                    alias: None,
                },
                joins: Vec::new(),
            }),
            where_clause: Some(Box::new(IrExpr::Binary {
                left: Box::new(IrExpr::Column {
                    table: None,
                    name: key_col,
                }),
                op: IrBinOp::Eq,
                right: Box::new(IrExpr::Param(1)),
            })),
            group_by: Vec::new(),
            having: None,
            union_all: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        }))
    }
}

/// Exact comparison operator mapping for [`ir::IrExpr::Binary`].
///
/// Returns `(op, requires_plain_operands)`: non-`bpchar` exact comparisons compare values whose
/// engine representations already match PostgreSQL 19 bit-for-bit regardless of expression shape,
/// eliminating `pg_proc_*` opacity barriers on `HAVING COUNT(*) > $1`, `a + b = $1`,
/// `COALESCE(x, 0) = $1`, `x::varchar = $1`, joins, and subqueries. `bpchar` comparisons require
/// stripped (`plain`) operands so padded trailing spaces still trim via `bpchareq`/etc.
fn ir_comparison(src: &str) -> Option<(ir::IrBinOp, bool)> {
    use ir::IrBinOp as Op;
    match src {
        "booleq" | "int4eq" | "int8eq" | "int48eq" | "int84eq" | "texteq" | "timestamp_eq"
        | "oideq" | "nameeq" | "nameeqtext" | "texteqname" => Some((Op::Eq, false)),
        "boolne" | "int4ne" | "int8ne" | "int48ne" | "int84ne" | "textne" | "timestamp_ne"
        | "oidne" | "namene" | "namenetext" | "textnename" => Some((Op::Ne, false)),
        "boollt" | "int4lt" | "int8lt" | "int48lt" | "int84lt" | "text_lt" | "text_pattern_lt"
        | "timestamp_lt" | "oidlt" | "namelt" | "namelttext" | "textltname" => {
            Some((Op::Lt, false))
        }
        "boolle" | "int4le" | "int8le" | "int48le" | "int84le" | "text_le" | "text_pattern_le"
        | "timestamp_le" | "oidle" | "namele" | "nameletext" | "textlename" => {
            Some((Op::Le, false))
        }
        "boolgt" | "int4gt" | "int8gt" | "int48gt" | "int84gt" | "text_gt" | "text_pattern_gt"
        | "timestamp_gt" | "oidgt" | "namegt" | "namegttext" | "textgtname" => {
            Some((Op::Gt, false))
        }
        "boolge" | "int4ge" | "int8ge" | "int48ge" | "int84ge" | "text_ge" | "text_pattern_ge"
        | "timestamp_ge" | "oidge" | "namege" | "namegetext" | "textgename" => {
            Some((Op::Ge, false))
        }
        "bpchareq" => Some((Op::Eq, true)),
        "bpcharne" => Some((Op::Ne, true)),
        "bpcharlt" | "bpchar_pattern_lt" => Some((Op::Lt, true)),
        "bpcharle" | "bpchar_pattern_le" => Some((Op::Le, true)),
        "bpchargt" | "bpchar_pattern_gt" => Some((Op::Gt, true)),
        "bpcharge" | "bpchar_pattern_ge" => Some((Op::Ge, true)),
        _ => None,
    }
}

/// Strict total single-argument functions whose engine storage representation is bit-identical to
/// their input (`int4 -> int8`, `oid -> int8`, `name -> text`, unary `+`).
fn is_engine_identity_proc(src: &str) -> bool {
    matches!(src, "int48" | "oidtoi8" | "name_text" | "int4up" | "int8up")
}

/// Flattened left-deep join spine for one `FROM` clause.
struct FlatFrom {
    first: usize,
    joins: Vec<(ir::IrJoinKind, usize, Option<ExprId>)>,
    pulled: Vec<ExprId>,
}

/// Specification for building one [`ir::IrSelect`] iteratively on [`IrBuilder`]'s heap stack.
enum IrSelectSpec {
    Top,
    Cte(usize),
    SubQuery(usize),
    SubQueryIn(usize),
    SubQueryExists(usize),
    SubQueryScalarAliased(usize),
    SubQueryScalarRow1(usize),
    SubQueryScalarRow2Check(usize),
    SubQueryScalarDistinctTag(usize),
}

/// Metadata popped when finishing an [`ir::IrSelect`] on [`IrBuilder`]'s value stacks.
struct IrSelectMeta {
    has_with: bool,
    distinct: bool,
    col_aliases: Vec<Option<String>>,
    has_from: bool,
    where_count: usize,
    group_count: usize,
    has_having: bool,
    having_anchor: bool,
    order_specs: Vec<(bool, bool)>,
    has_limit: bool,
    has_offset: bool,
    wrap_distinct_bpchar: Option<WrapDistinctBpchar>,
}

struct WrapDistinctBpchar {
    col_is_bpchar: Vec<bool>,
    alias_first: Option<String>,
    order_cols: Vec<(usize, bool, bool)>,
    has_limit: bool,
    has_offset: bool,
}

struct DerivedInnerMeta {
    col_aliases: Vec<String>,
    has_from: bool,
    where_count: usize,
    group_count: usize,
    outer_alias: String,
}

struct CorrelatedProbeMeta {
    pre_count: usize,
    agg_count: usize,
    has_from: bool,
    inner_where_count: usize,
    post_count: usize,
}

enum IrTask {
    Expr {
        id: ExprId,
        in_filter: bool,
        padded: bool,
    },
    PushExpr(ir::IrExpr),
    BindParam(u32, Option<Value>),
    EnterSelect(IrSelectSpec),
    FinishSelect(IrSelectMeta),
    FinishDerivedInner(DerivedInnerMeta),
    FinishCorrelatedProbe(CorrelatedProbeMeta),
    FinishFrom {
        first: ir::IrTableRef,
        joins: Vec<(ir::IrJoinKind, ir::IrTableRef, bool)>,
    },
    FinishWith {
        recursive: bool,
        ctes: Vec<IrCteSkeleton>,
        series_cte: Option<ir::IrCte>,
    },
    FinishLocalWith {
        cte_specs: Vec<(String, Vec<String>)>,
    },
    MakeBinary(ir::IrBinOp),
    MakeNot,
    MakeIsNull(bool),
    MakeCall {
        name: String,
        distinct: bool,
        arity: usize,
    },
    MakeInList {
        not: bool,
        rhs_len: usize,
    },
    MakeInSelect {
        not: bool,
    },
    MakeExists,
    MakeSubquery,
    MakeCase {
        pairs: usize,
        has_else: bool,
    },
    MakeShortCircuitChain {
        op: ir::IrBinOp,
        count: usize,
        append_null: bool,
    },
    MakeBoolChain {
        op: ir::IrBinOp,
        count: usize,
        append_null: bool,
    },
    MakeGuardWrap {
        guard_count: usize,
    },
    MakeScalarDistinctCheck,
    MakeScalarRow2Check,
    MakeScalarUncorrelatedCheck,
    MakeSnapshotProbe {
        snap_name: String,
    },
    PushLifted(Box<LiftedAggPlan>),
    PopLifted,
    SuspendLifted(usize),
    ResumeLifted,
    PushBlockTables(Vec<usize>),
    PopBlockTables,
}

enum IrCteSkeleton {
    Ready(Box<ir::IrCte>),
    FromSelect { name: String, columns: Vec<String> },
}

/// Iterative, SQL-string-free builder converting a PG 19 [`Query`] into [`ir::LoweredIr`].
struct IrBuilder<'a> {
    query: &'a Query,
    session: &'a Session<'a>,
    params: &'a [Option<Value>],
    constant: Vec<bool>,
    folded: Vec<bool>,
    plan: &'a StatementPlan,
    aliased: bool,
    cte_names: Vec<String>,
    series_name: String,
    upsert_target_alias: String,
    lifted_alias: String,
    snapshot_cte: Option<SnapshotCte>,
    row_lock_table: Option<(usize, String)>,
    rowid_alias: Option<&'static str>,
    lifted_plans: Vec<LiftedAggPlan>,
    suspended_lifted: Vec<usize>,
    block_tables: Vec<Vec<usize>>,
    binds: Vec<(u32, Option<Value>)>,
    bound: Vec<usize>,
    in_upsert_update: bool,
    tasks: Vec<IrTask>,
    exprs: Vec<ir::IrExpr>,
    selects: Vec<ir::IrSelect>,
    froms: Vec<Option<ir::IrFrom>>,
    withs: Vec<ir::IrWith>,
}

impl<'a> IrBuilder<'a> {
    fn pop_expr(&mut self) -> Result<ir::IrExpr, Error> {
        self.exprs
            .pop()
            .ok_or_else(|| Error::internal("IR expression stack underflow"))
    }

    fn pop_exprs(&mut self, n: usize) -> Result<Vec<ir::IrExpr>, Error> {
        let start = self
            .exprs
            .len()
            .checked_sub(n)
            .ok_or_else(|| Error::internal("IR expression stack underflow"))?;
        Ok(self.exprs.split_off(start))
    }

    fn pop_select(&mut self) -> Result<ir::IrSelect, Error> {
        self.selects
            .pop()
            .ok_or_else(|| Error::internal("IR select stack underflow"))
    }

    fn pop_selects(&mut self, n: usize) -> Result<Vec<ir::IrSelect>, Error> {
        let start = self
            .selects
            .len()
            .checked_sub(n)
            .ok_or_else(|| Error::internal("IR select stack underflow"))?;
        Ok(self.selects.split_off(start))
    }

    fn pop_from(&mut self) -> Result<Option<ir::IrFrom>, Error> {
        self.froms
            .pop()
            .ok_or_else(|| Error::internal("IR FROM stack underflow"))
    }

    fn pop_with(&mut self) -> Result<ir::IrWith, Error> {
        self.withs
            .pop()
            .ok_or_else(|| Error::internal("IR WITH stack underflow"))
    }

    fn table(&self, at: usize) -> Result<&'a Table, Error> {
        self.query
            .tables
            .get(at)
            .ok_or_else(|| Error::internal("a table of the statement's is missing"))
    }

    fn join(&self, at: usize) -> Result<Join, Error> {
        self.query
            .joins
            .get(at)
            .copied()
            .ok_or_else(|| Error::internal("a join is missing"))
    }

    fn raw_table_name(&self, table: &Table) -> Result<String, Error> {
        let (_, name) = self
            .session
            .relations
            .name(table.oid)
            .ok_or_else(|| Error::internal("the statement's table is missing"))?;
        Ok(name)
    }

    fn assigned_table_idx(&self) -> Result<usize, Error> {
        self.query
            .exprs
            .result_relation
            .ok_or_else(|| Error::internal("a statement has no table to assign to"))
    }

    fn assigned_column(&self, attnum: usize) -> Result<String, Error> {
        let idx = self.assigned_table_idx()?;
        column_of(Some(self.table(idx)?), attnum)
    }

    fn one_row(&self, at: usize) -> Result<bool, Error> {
        match self.join(at)? {
            Join::Table(t) => Ok(self.table(t)?.outputs.is_some()),
            Join::Of { .. } => Ok(false),
        }
    }

    fn is_const_false_or_null(&self, id: ExprId) -> bool {
        self.plan
            .fold_cache
            .get(id.index())
            .is_some_and(FoldedVal::is_const_false_or_null)
    }

    fn folded_const(&self, id: ExprId) -> Option<&Option<Value>> {
        match self.plan.fold_cache.get(id.index()) {
            Some(FoldedVal::Const(v)) => Some(v),
            _ => None,
        }
    }

    fn is_cte_var(&self, id: ExprId) -> bool {
        matches!(
            self.query.exprs.get(id).map(|e| &e.kind),
            Ok(ExprKind::Var { table, .. })
                if self.query.exprs.cte_refs.iter().any(|(t, _)| t == table)
        )
    }

    fn table_alias(&self, at: usize) -> String {
        let candidate = alias(at);
        if self
            .row_lock_table
            .as_ref()
            .is_some_and(|(_, base)| base.eq_ignore_ascii_case(&candidate))
        {
            format!("__pg_t{at}")
        } else {
            candidate
        }
    }

    fn is_unconstrained_bpchar(&self, id: ExprId) -> bool {
        self.query
            .exprs
            .get(id)
            .is_ok_and(|e| e.type_oid == type_oid::BPCHAR && e.typmod < 0)
    }

    fn output(&self, at: usize, attnum: usize) -> Result<Option<ExprId>, Error> {
        let Some(outputs) = &self.table(at)?.outputs else {
            return Ok(None);
        };
        attnum
            .checked_sub(1)
            .and_then(|i| outputs.get(i))
            .copied()
            .map(Some)
            .ok_or_else(|| Error::internal("a subquery's column is missing"))
    }

    fn read_column_expr(&self, at: usize, attnum: usize) -> Result<ir::IrExpr, Error> {
        let table = self.table(at)?;
        let is_cte = self.query.exprs.cte_refs.iter().any(|(t, _)| *t == at);
        let col = if table.series.is_some() {
            "value".to_owned()
        } else if is_cte {
            format!("c{}", attnum.saturating_sub(1))
        } else {
            column_of(Some(table), attnum)?
        };
        if self.query.exprs.excluded_table == Some(at) {
            return Ok(ir::IrExpr::Column {
                table: Some("excluded".to_owned()),
                name: col,
            });
        }
        if self.in_upsert_update && self.query.exprs.result_relation == Some(at) {
            return Ok(ir::IrExpr::Column {
                table: Some(self.upsert_target_alias.clone()),
                name: col,
            });
        }
        if let Some((lock_idx, _)) = self.row_lock_table.as_ref()
            && *lock_idx == at
        {
            return Ok(ir::IrExpr::Column {
                table: Some(self.raw_table_name(table)?),
                name: col,
            });
        }
        Ok(ir::IrExpr::Column {
            table: if self.aliased {
                Some(self.table_alias(at))
            } else {
                None
            },
            name: col,
        })
    }

    fn table_ref(&self, at: usize) -> Result<ir::IrTableRef, Error> {
        let table = self.table(at)?;
        let alias_opt = if self.aliased {
            Some(self.table_alias(at))
        } else {
            None
        };
        if table.series.is_some() {
            if self.plan.used_tables.get(at) != Some(&true) {
                return Ok(ir::IrTableRef::Subquery {
                    select: Box::new(empty_select_with_cols(&["value"])),
                    alias: alias_opt,
                });
            }
            return Ok(ir::IrTableRef::Table {
                name: self.series_name.clone(),
                alias: alias_opt,
            });
        }
        if let Some((_, cte_idx)) = self.query.exprs.cte_refs.iter().find(|(t, _)| *t == at) {
            if self.plan.emit_ctes.get(*cte_idx) != Some(&true) {
                let count = table.columns.len().max(1);
                let names: Vec<String> = (0..count).map(|c| format!("c{c}")).collect();
                let refs: Vec<&str> = names.iter().map(String::as_str).collect();
                return Ok(ir::IrTableRef::Subquery {
                    select: Box::new(empty_select_with_cols(&refs)),
                    alias: alias_opt,
                });
            }
            let cte_name = self
                .cte_names
                .get(*cte_idx)
                .ok_or_else(|| Error::internal("a CTE reference is missing"))?
                .clone();
            return Ok(ir::IrTableRef::Table {
                name: cte_name,
                alias: alias_opt,
            });
        }
        if let Some(snap) = self.snapshot_cte.as_ref()
            && at != snap.target_idx
            && table.oid == snap.target_oid
        {
            return Ok(ir::IrTableRef::Table {
                name: snap.name.clone(),
                alias: alias_opt,
            });
        }
        Ok(ir::IrTableRef::Table {
            name: self.raw_table_name(table)?,
            alias: alias_opt,
        })
    }

    fn flatten_from(&self, from: Option<usize>) -> Result<Option<FlatFrom>, Error> {
        let Some(root) = from else {
            return Ok(None);
        };
        if self.one_row(root)? {
            return Ok(None);
        }
        let mut cur = root;
        let mut joins_rev: Vec<(ir::IrJoinKind, usize, Option<ExprId>)> = Vec::new();
        let mut pulled: Vec<ExprId> = Vec::new();
        loop {
            match self.join(cur)? {
                Join::Table(t) => {
                    joins_rev.reverse();
                    return Ok(Some(FlatFrom {
                        first: t,
                        joins: joins_rev,
                        pulled,
                    }));
                }
                Join::Of {
                    left,
                    right,
                    outer,
                    on,
                } => {
                    let rest = match (self.one_row(left)?, self.one_row(right)?) {
                        (true, true) => {
                            return Err(Error::unsupported("a join of two subqueries"));
                        }
                        (true, false) => Some(right),
                        (false, true) => Some(left),
                        (false, false) => None,
                    };
                    if let Some(rest) = rest {
                        if outer {
                            return Err(Error::unsupported(
                                "an outer join with a subquery of expressions",
                            ));
                        }
                        pulled.extend(on);
                        cur = rest;
                        continue;
                    }
                    let Join::Table(right_tbl) = self.join(right)? else {
                        return Err(Error::unsupported("a join on the right of a join"));
                    };
                    if outer && on.is_some_and(|cond| self.is_const_false_or_null(cond)) {
                        cur = left;
                        continue;
                    }
                    let kind = match (outer, on) {
                        (true, _) => ir::IrJoinKind::Left,
                        (false, Some(_)) => ir::IrJoinKind::Inner,
                        (false, None) => ir::IrJoinKind::Cross,
                    };
                    joins_rev.push((kind, right_tbl, on));
                    cur = left;
                }
            }
        }
    }

    fn bind_param_idx(&mut self, type_oid: u32, value: Option<Value>) -> Result<u32, Error> {
        self.binds.push((type_oid, value));
        u32::try_from(self.binds.len())
            .map_err(|_| Error::internal("a statement has too many parameters"))
    }

    fn bind_param(&mut self, type_oid: u32, value: Option<Value>) -> Result<ir::IrExpr, Error> {
        self.bind_param_idx(type_oid, value).map(ir::IrExpr::Param)
    }

    fn value(&self, id: ExprId) -> Result<Option<Value>, Error> {
        let folded = self.folded.get(id.index()) == Some(&true);
        func::eval(&self.query.exprs, id, self.session, self.params)
            .map_err(|e| if folded { e } else { e.of_its_run() })
    }

    fn eval_limit_opt(&self, limit: Option<ExprId>) -> Result<Option<i64>, Error> {
        let Some(limit) = limit else {
            return Ok(None);
        };
        let value = match self.folded_const(limit) {
            Some(v) => v.clone(),
            None => self.value(limit)?,
        };
        let value = match value {
            None => return Ok(None),
            Some(Value::Int8(v)) => v,
            Some(_) => return Err(Error::internal("a limit isn't a bigint")),
        };
        if value < 0 {
            return Err(Error::new(
                sqlstate::INVALID_ROW_COUNT_IN_LIMIT_CLAUSE,
                "LIMIT must not be negative".to_owned(),
            )
            .of_its_run());
        }
        Ok(Some(value))
    }

    fn plain(&self, id: ExprId) -> bool {
        match self.query.exprs.get(id) {
            Ok(expr) => match expr.kind {
                ExprKind::Var { table, .. } => {
                    let is_cte = self.query.exprs.cte_refs.iter().any(|(t, _)| *t == table);
                    !(is_cte && expr.type_oid == type_oid::BPCHAR && expr.typmod < 0)
                }
                _ => self.constant.get(id.index()) == Some(&true),
            },
            Err(_) => false,
        }
    }

    fn table_column(&self, id: ExprId) -> Result<bool, Error> {
        let mut expr = self.query.exprs.get(id)?;
        if let ExprKind::Relabel { arg, .. } = expr.kind {
            let from = self.query.exprs.get(arg)?;
            if text(expr.type_oid) && text(from.type_oid) {
                expr = from;
            }
        }
        Ok(match expr.kind {
            ExprKind::Var { table, attnum } => self.output(table, attnum)?.is_none(),
            _ => false,
        })
    }

    fn sublink_index(&self, args: &[ExprId]) -> Result<usize, Error> {
        let id = args
            .first()
            .copied()
            .ok_or_else(|| Error::internal("SubLink missing index"))?;
        match self.query.exprs.get(id)?.kind {
            ExprKind::Const(Some(Value::Int4(idx))) => {
                usize::try_from(idx).map_err(|_| Error::internal("SubLink index out of range"))
            }
            _ => Err(Error::internal("SubLink index is not an int4")),
        }
    }

    fn lifted_ref_ir(&self, id: ExprId) -> Result<Option<IrLiftedHit>, Error> {
        let expr = self.query.exprs.get(id)?;
        for plan in self.lifted_plans.iter().rev() {
            if self.suspended_lifted.contains(&plan.owner_qid()) {
                continue;
            }
            match plan {
                LiftedAggPlan::Derived {
                    alias,
                    aggs,
                    group_exprs,
                    vars,
                    ..
                } => {
                    if let Some((_, col)) = aggs.iter().find(|(eid, _)| *eid == id) {
                        return Ok(Some(IrLiftedHit::Column {
                            table: alias.clone(),
                            col: col.clone(),
                        }));
                    }
                    for &(g_expr, ref col) in group_exprs {
                        if self.query.exprs.equal(
                            g_expr,
                            id,
                            &self.query.tables,
                            &self.query.joins,
                        )? {
                            return Ok(Some(IrLiftedHit::Column {
                                table: alias.clone(),
                                col: col.clone(),
                            }));
                        }
                    }
                    if let ExprKind::Var { table, attnum } = expr.kind
                        && let Some((_, col)) = vars.iter().find(|(k, _)| *k == (table, attnum))
                    {
                        return Ok(Some(IrLiftedHit::Column {
                            table: alias.clone(),
                            col: col.clone(),
                        }));
                    }
                }
                LiftedAggPlan::CorrelatedScalar {
                    owner_qid,
                    aggs,
                    from,
                    filter,
                } => {
                    if aggs.contains(&id) {
                        return Ok(Some(IrLiftedHit::CorrelatedAgg {
                            owner_qid: *owner_qid,
                            from: *from,
                            filter: *filter,
                        }));
                    }
                }
            }
        }
        Ok(None)
    }

    fn any_has_unlifted_agg(&self, roots: &[ExprId]) -> Result<bool, Error> {
        let mut stack: Vec<ExprId> = roots.to_vec();
        while let Some(id) = stack.pop() {
            if self.folded_const(id).is_some()
                || matches!(
                    self.plan.fold_cache.get(id.index()),
                    Some(FoldedVal::Unvisited)
                )
            {
                continue;
            }
            let e = self.query.exprs.get(id)?;
            match &e.kind {
                ExprKind::Agg { .. } => {
                    let lifted = self.lifted_plans.iter().any(|p| {
                        !self.suspended_lifted.contains(&p.owner_qid()) && p.contains_agg(id)
                    });
                    if !lifted {
                        return Ok(true);
                    }
                }
                ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                    if let Some(&lhs) = args.get(1) {
                        stack.push(lhs);
                    }
                }
                ExprKind::Func { function, args, .. }
                    if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
                {
                    let pairs = args.len() >> 1;
                    let mut const_true = false;
                    for i in 0..pairs {
                        let Some(&cond) = args.get(i.saturating_mul(2)) else {
                            return Err(Error::internal("CASE condition missing"));
                        };
                        let Some(&res) = args.get(i.saturating_mul(2).saturating_add(1)) else {
                            return Err(Error::internal("CASE result missing"));
                        };
                        if let Some(cond_val) = self.folded_const(cond) {
                            if matches!(cond_val, Some(Value::Bool(true))) {
                                stack.push(res);
                                const_true = true;
                                break;
                            }
                            continue;
                        }
                        stack.push(cond);
                        stack.push(res);
                    }
                    if !const_true && let Some(&def) = args.last() {
                        stack.push(def);
                    }
                }
                ExprKind::Func { function, args, .. }
                    if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
                {
                    for &arg in args {
                        if let Some(arg_val) = self.folded_const(arg) {
                            if arg_val.is_some() {
                                break;
                            }
                            continue;
                        }
                        stack.push(arg);
                    }
                }
                _ => stack.extend(self.query.exprs.below(id)?),
            }
        }
        Ok(false)
    }

    fn build_series_cte(&mut self) -> Result<Option<(bool, ir::IrCte)>, Error> {
        let query = self.query;
        let mut given = query
            .tables
            .iter()
            .enumerate()
            .filter(|(idx, _)| self.plan.used_tables.get(*idx) == Some(&true))
            .filter_map(|(_, t)| t.series.as_ref());
        let Some(series) = given.next() else {
            return Ok(None);
        };
        if given.next().is_some() {
            return Err(Error::unsupported("several generate_series"));
        }
        let mut bounds = [None, None, Some(1i64)];
        let given_exprs = [Some(series.start), Some(series.stop), series.step];
        for (bound, expr) in bounds.iter_mut().zip(given_exprs) {
            let Some(expr) = expr else { continue };
            *bound = match func::eval(&query.exprs, expr, self.session, self.params)? {
                None => None,
                Some(Value::Int4(i)) => Some(i64::from(i)),
                Some(Value::Int8(i)) => Some(i),
                Some(_) => return Err(Error::internal("a series' bound isn't an integer")),
            };
        }
        let (start, stop, step) = match bounds {
            [Some(start), Some(stop), Some(step)] => (start, stop, step),
            _ => (1, 0, 1),
        };
        if step == 0 {
            let first = self.bind_param(type_oid::INT8, Some(Value::Int8(start)))?;
            let last = self.bind_param(type_oid::INT8, Some(Value::Int8(stop)))?;
            let by = self.bind_param(type_oid::INT8, Some(Value::Int8(step)))?;
            let select = scalar_select(ir::IrExpr::Call {
                name: format!("{PROC_FUNCTION}1068"),
                distinct: false,
                star: false,
                args: vec![first, last, by],
            });
            return Ok(Some((
                false,
                ir::IrCte {
                    name: self.series_name.clone(),
                    columns: vec!["value".to_owned()],
                    materialized: false,
                    select,
                },
            )));
        }
        let rows = (step > 0) == (start <= stop);
        let past = i128::from(stop).saturating_add(i128::from(step));
        if rows && i64::try_from(past).is_err() {
            return Err(
                Error::unsupported("a generate_series this near the largest bigint")
                    .at(series.location),
            );
        }
        let first_idx = self.bind_param_idx(type_oid::INT8, Some(Value::Int8(start)))?;
        let last_idx = self.bind_param_idx(type_oid::INT8, Some(Value::Int8(stop)))?;
        let by_idx = self.bind_param_idx(type_oid::INT8, Some(Value::Int8(step)))?;
        let within = if step > 0 {
            ir::IrBinOp::Le
        } else {
            ir::IrBinOp::Ge
        };
        let value_plus_by = || ir::IrExpr::Binary {
            left: Box::new(ir::IrExpr::Column {
                table: None,
                name: "value".to_owned(),
            }),
            op: ir::IrBinOp::Add,
            right: Box::new(ir::IrExpr::Param(by_idx)),
        };
        let rec_select = ir::IrSelect {
            with: None,
            distinct: false,
            columns: vec![ir::IrResultCol {
                expr: value_plus_by(),
                alias: None,
            }],
            from: Some(ir::IrFrom {
                first: ir::IrTableRef::Table {
                    name: self.series_name.clone(),
                    alias: None,
                },
                joins: Vec::new(),
            }),
            where_clause: Some(Box::new(ir::IrExpr::Binary {
                left: Box::new(value_plus_by()),
                op: within,
                right: Box::new(ir::IrExpr::Param(last_idx)),
            })),
            group_by: Vec::new(),
            having: None,
            union_all: Vec::new(),
            order_by: Vec::new(),
            limit: None,
            offset: None,
        };
        let base_select = ir::IrSelect {
            with: None,
            distinct: false,
            columns: vec![ir::IrResultCol {
                expr: ir::IrExpr::Param(first_idx),
                alias: None,
            }],
            from: None,
            where_clause: Some(Box::new(ir::IrExpr::Binary {
                left: Box::new(ir::IrExpr::Param(first_idx)),
                op: within,
                right: Box::new(ir::IrExpr::Param(last_idx)),
            })),
            group_by: Vec::new(),
            having: None,
            union_all: vec![rec_select],
            order_by: Vec::new(),
            limit: None,
            offset: None,
        };
        Ok(Some((
            true,
            ir::IrCte {
                name: self.series_name.clone(),
                columns: vec!["value".to_owned()],
                materialized: false,
                select: base_select,
            },
        )))
    }

    fn build_top_with(&mut self) -> Result<Option<ir::IrWith>, Error> {
        let has_snap = self.snapshot_cte.is_some();
        let has_used_ctes = self
            .plan
            .emit_ctes
            .iter()
            .enumerate()
            .any(|(i, u)| *u && self.plan.local_cte.get(i) != Some(&true));
        let has_series =
            self.query.tables.iter().enumerate().any(|(idx, t)| {
                t.series.is_some() && self.plan.used_tables.get(idx) == Some(&true)
            });
        if !has_snap && !has_used_ctes && !has_series {
            return Ok(None);
        }
        let series_def = self.build_series_cte()?;
        let is_recursive = matches!(series_def, Some((true, _)));
        let series_cte = series_def.map(|(_, cte)| cte);
        let mut skeletons: Vec<IrCteSkeleton> = Vec::new();
        let mut cte_tasks: Vec<IrTask> = Vec::new();
        if let Some(snap) = self.snapshot_cte.as_ref() {
            let target = self.table(snap.target_idx)?;
            let target_name = self.raw_table_name(target)?;
            let cols: Vec<ir::IrResultCol> = target
                .columns
                .iter()
                .map(|c| ir::IrResultCol {
                    expr: ir::IrExpr::Column {
                        table: None,
                        name: c.name.clone(),
                    },
                    alias: None,
                })
                .collect();
            skeletons.push(IrCteSkeleton::Ready(Box::new(ir::IrCte {
                name: snap.name.clone(),
                columns: Vec::new(),
                materialized: true,
                select: ir::IrSelect {
                    with: None,
                    distinct: false,
                    columns: cols,
                    from: Some(ir::IrFrom {
                        first: ir::IrTableRef::Table {
                            name: target_name,
                            alias: None,
                        },
                        joins: Vec::new(),
                    }),
                    where_clause: None,
                    group_by: Vec::new(),
                    having: None,
                    union_all: Vec::new(),
                    order_by: Vec::new(),
                    limit: None,
                    offset: None,
                },
            })));
        }
        for (i, cte) in self.query.exprs.ctes.iter().enumerate() {
            if self.plan.emit_ctes.get(i) != Some(&true)
                || self.plan.local_cte.get(i) == Some(&true)
            {
                continue;
            }
            let cte_name = self
                .cte_names
                .get(i)
                .ok_or_else(|| Error::internal("a CTE name is missing"))?
                .clone();
            let cols: Vec<String> = (0..cte.columns.len()).map(|c| format!("c{c}")).collect();
            skeletons.push(IrCteSkeleton::FromSelect {
                name: cte_name,
                columns: cols,
            });
            cte_tasks.push(IrTask::EnterSelect(IrSelectSpec::Cte(i)));
        }
        self.tasks.push(IrTask::FinishWith {
            recursive: is_recursive,
            ctes: skeletons,
            series_cte,
        });
        for t in cte_tasks.into_iter().rev() {
            self.tasks.push(t);
        }
        self.run_tasks()?;
        Ok(Some(self.pop_with()?))
    }

    fn eval_expr_ir(
        &mut self,
        id: ExprId,
        in_filter: bool,
        padded: bool,
    ) -> Result<ir::IrExpr, Error> {
        self.tasks.push(IrTask::Expr {
            id,
            in_filter,
            padded,
        });
        self.run_tasks()?;
        self.pop_expr()
    }

    fn eval_select_ir(&mut self, spec: IrSelectSpec) -> Result<ir::IrSelect, Error> {
        self.tasks.push(IrTask::EnterSelect(spec));
        self.run_tasks()?;
        self.pop_select()
    }

    fn push_from_tasks(
        &mut self,
        flat: Option<FlatFrom>,
        out_tasks: &mut Vec<IrTask>,
    ) -> Result<(), Error> {
        let Some(flat) = flat else {
            self.froms.push(None);
            return Ok(());
        };
        let first_ref = self.table_ref(flat.first)?;
        let mut join_specs = Vec::with_capacity(flat.joins.len());
        let mut on_tasks = Vec::new();
        for (kind, r_tbl, on) in flat.joins {
            let r_ref = self.table_ref(r_tbl)?;
            join_specs.push((kind, r_ref, on.is_some()));
            if let Some(cond) = on {
                on_tasks.push(IrTask::Expr {
                    id: cond,
                    in_filter: true,
                    padded: false,
                });
            }
        }
        out_tasks.extend(on_tasks);
        out_tasks.push(IrTask::FinishFrom {
            first: first_ref,
            joins: join_specs,
        });
        Ok(())
    }

    fn push_derived_inner_tasks(
        &mut self,
        plan: &LiftedAggPlan,
        core: &SelectCore,
        outer_alias: String,
        out_tasks: &mut Vec<IrTask>,
    ) -> Result<(), Error> {
        let LiftedAggPlan::Derived {
            aggs,
            group_exprs,
            vars,
            ..
        } = plan
        else {
            return Err(Error::internal(
                "push_derived_inner_tasks called on non-Derived plan",
            ));
        };
        let mut col_aliases: Vec<String> = Vec::new();
        for &(agg_id, ref col) in aggs {
            col_aliases.push(col.clone());
            out_tasks.push(IrTask::Expr {
                id: agg_id,
                in_filter: false,
                padded: false,
            });
        }
        for &((table, attnum), ref col) in vars {
            col_aliases.push(col.clone());
            if let Some(output) = self.output(table, attnum)? {
                out_tasks.push(IrTask::Expr {
                    id: output,
                    in_filter: false,
                    padded: false,
                });
            } else {
                out_tasks.push(IrTask::PushExpr(self.read_column_expr(table, attnum)?));
            }
        }
        for &(g_expr, ref col) in group_exprs {
            col_aliases.push(col.clone());
            out_tasks.push(IrTask::Expr {
                id: g_expr,
                in_filter: false,
                padded: false,
            });
        }
        if col_aliases.is_empty() {
            col_aliases.push(String::new());
            out_tasks.push(IrTask::PushExpr(ir::IrExpr::Int(1)));
        }
        let flat = self.flatten_from(core.from)?;
        let mut pulled = flat.as_ref().map_or_else(Vec::new, |f| f.pulled.clone());
        let has_from = flat.is_some();
        if has_from {
            self.push_from_tasks(flat, out_tasks)?;
        }
        pulled.extend(core.filter);
        let where_count = pulled.len();
        for cond in pulled {
            out_tasks.push(IrTask::Expr {
                id: cond,
                in_filter: true,
                padded: false,
            });
        }
        for &g_idx in &core.group {
            let target = core
                .targets
                .get(g_idx)
                .ok_or_else(|| Error::internal("GROUP BY target missing"))?;
            if self.is_unconstrained_bpchar(target.expr) {
                out_tasks.push(IrTask::Expr {
                    id: target.expr,
                    in_filter: false,
                    padded: false,
                });
                out_tasks.push(IrTask::MakeCall {
                    name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
                    distinct: false,
                    arity: 1,
                });
            } else {
                out_tasks.push(IrTask::Expr {
                    id: target.expr,
                    in_filter: false,
                    padded: false,
                });
            }
        }
        out_tasks.push(IrTask::FinishDerivedInner(DerivedInnerMeta {
            col_aliases,
            has_from,
            where_count,
            group_count: core.group.len(),
            outer_alias,
        }));
        Ok(())
    }

    fn run_tasks(&mut self) -> Result<(), Error> {
        while let Some(task) = self.tasks.pop() {
            match task {
                IrTask::PushExpr(e) => self.exprs.push(e),
                IrTask::BindParam(oid, val) => {
                    let p = self.bind_param(oid, val)?;
                    self.exprs.push(p);
                }
                IrTask::PushLifted(plan) => self.lifted_plans.push(*plan),
                IrTask::PopLifted => {
                    self.lifted_plans.pop();
                }
                IrTask::SuspendLifted(qid) => self.suspended_lifted.push(qid),
                IrTask::ResumeLifted => {
                    self.suspended_lifted.pop();
                }
                IrTask::PushBlockTables(tables) => self.block_tables.push(tables),
                IrTask::PopBlockTables => {
                    self.block_tables.pop();
                }
                IrTask::Expr {
                    id,
                    in_filter,
                    padded,
                } => {
                    if padded {
                        self.expand_padded_expr(id)?;
                    } else {
                        self.expand_expr(id, in_filter)?;
                    }
                }
                IrTask::EnterSelect(spec) => self.expand_select(spec)?,
                IrTask::FinishSelect(meta) => self.finish_select(meta)?,
                IrTask::FinishDerivedInner(meta) => {
                    let group_by = self.pop_exprs(meta.group_count)?;
                    let wheres = self.pop_exprs(meta.where_count)?;
                    let from = if meta.has_from {
                        self.pop_from()?
                    } else {
                        None
                    };
                    let col_exprs = self.pop_exprs(meta.col_aliases.len())?;
                    let columns = col_exprs
                        .into_iter()
                        .zip(meta.col_aliases)
                        .map(|(expr, alias)| ir::IrResultCol {
                            expr,
                            alias: if alias.is_empty() { None } else { Some(alias) },
                        })
                        .collect();
                    let inner_select = ir::IrSelect {
                        with: None,
                        distinct: false,
                        columns,
                        from,
                        where_clause: chain_and(wheres).map(Box::new),
                        group_by,
                        having: None,
                        union_all: Vec::new(),
                        order_by: Vec::new(),
                        limit: None,
                        offset: None,
                    };
                    self.froms.push(Some(ir::IrFrom {
                        first: ir::IrTableRef::Subquery {
                            select: Box::new(inner_select),
                            alias: Some(meta.outer_alias),
                        },
                        joins: Vec::new(),
                    }));
                }
                IrTask::FinishCorrelatedProbe(meta) => {
                    let post = self.pop_exprs(meta.post_count)?;
                    let inner_wheres = self.pop_exprs(meta.inner_where_count)?;
                    let from = if meta.has_from {
                        self.pop_from()?
                    } else {
                        None
                    };
                    let aggs = self.pop_exprs(meta.agg_count)?;
                    let pre = self.pop_exprs(meta.pre_count)?;
                    let mut agg_checks = Vec::with_capacity(aggs.len());
                    for agg in aggs {
                        agg_checks.push(ir::IrExpr::Binary {
                            left: Box::new(ir::IrExpr::Case {
                                when_then: vec![(
                                    ir::IrExpr::IsNull {
                                        expr: Box::new(agg),
                                        not: false,
                                    },
                                    ir::IrExpr::Int(1),
                                )],
                                else_expr: Some(Box::new(ir::IrExpr::Int(1))),
                            }),
                            op: ir::IrBinOp::Eq,
                            right: Box::new(ir::IrExpr::Int(1)),
                        });
                    }
                    let probe_col = chain_and(agg_checks).unwrap_or(ir::IrExpr::Int(1));
                    let probe_subquery = ir::IrExpr::Subquery(Box::new(ir::IrSelect {
                        with: None,
                        distinct: false,
                        columns: vec![ir::IrResultCol {
                            expr: probe_col,
                            alias: None,
                        }],
                        from,
                        where_clause: chain_and(inner_wheres).map(Box::new),
                        group_by: Vec::new(),
                        having: None,
                        union_all: Vec::new(),
                        order_by: Vec::new(),
                        limit: None,
                        offset: None,
                    }));
                    let mut all_conds =
                        Vec::with_capacity(pre.len().saturating_add(1).saturating_add(post.len()));
                    all_conds.extend(pre);
                    all_conds.push(probe_subquery);
                    all_conds.extend(post);
                    let combined = chain_and(all_conds).unwrap_or(ir::IrExpr::Int(1));
                    self.exprs.push(combined);
                }
                IrTask::FinishFrom { first, joins } => {
                    let on_count = joins.iter().filter(|(_, _, has_on)| *has_on).count();
                    let mut on_exprs = self.pop_exprs(on_count)?.into_iter();
                    let mut ir_joins = Vec::with_capacity(joins.len());
                    for (kind, table, has_on) in joins {
                        let on = if has_on {
                            Some(
                                on_exprs
                                    .next()
                                    .ok_or_else(|| Error::internal("JOIN ON expression missing"))?,
                            )
                        } else {
                            None
                        };
                        ir_joins.push(ir::IrJoin { kind, table, on });
                    }
                    self.froms.push(Some(ir::IrFrom {
                        first,
                        joins: ir_joins,
                    }));
                }
                IrTask::FinishWith {
                    recursive,
                    ctes,
                    series_cte,
                } => {
                    let select_count = ctes
                        .iter()
                        .filter(|s| matches!(s, IrCteSkeleton::FromSelect { .. }))
                        .count();
                    let mut cte_selects = self.pop_selects(select_count)?.into_iter();
                    let mut out_ctes = Vec::with_capacity(
                        ctes.len().saturating_add(usize::from(series_cte.is_some())),
                    );
                    for skel in ctes {
                        match skel {
                            IrCteSkeleton::Ready(c) => out_ctes.push(*c),
                            IrCteSkeleton::FromSelect { name, columns } => {
                                let select = cte_selects
                                    .next()
                                    .ok_or_else(|| Error::internal("CTE select missing"))?;
                                out_ctes.push(ir::IrCte {
                                    name,
                                    columns,
                                    materialized: false,
                                    select,
                                });
                            }
                        }
                    }
                    if let Some(series) = series_cte {
                        out_ctes.push(series);
                    }
                    self.withs.push(ir::IrWith {
                        recursive,
                        ctes: out_ctes,
                    });
                }
                IrTask::FinishLocalWith { cte_specs } => {
                    let selects = self.pop_selects(cte_specs.len())?;
                    let ctes = cte_specs
                        .into_iter()
                        .zip(selects)
                        .map(|((name, columns), select)| ir::IrCte {
                            name,
                            columns,
                            materialized: false,
                            select,
                        })
                        .collect();
                    self.withs.push(ir::IrWith {
                        recursive: false,
                        ctes,
                    });
                }
                IrTask::MakeBinary(op) => {
                    let right = self.pop_expr()?;
                    let left = self.pop_expr()?;
                    self.exprs.push(ir::IrExpr::Binary {
                        left: Box::new(left),
                        op,
                        right: Box::new(right),
                    });
                }
                IrTask::MakeNot => {
                    let inner = self.pop_expr()?;
                    self.exprs.push(ir::IrExpr::Not(Box::new(inner)));
                }
                IrTask::MakeIsNull(not) => {
                    let inner = self.pop_expr()?;
                    self.exprs.push(ir::IrExpr::IsNull {
                        expr: Box::new(inner),
                        not,
                    });
                }
                IrTask::MakeCall {
                    name,
                    distinct,
                    arity,
                } => {
                    let args = self.pop_exprs(arity)?;
                    self.exprs.push(ir::IrExpr::Call {
                        name,
                        distinct,
                        star: false,
                        args,
                    });
                }
                IrTask::MakeInList { not, rhs_len } => {
                    let rhs = self.pop_exprs(rhs_len)?;
                    let lhs = self.pop_expr()?;
                    self.exprs.push(ir::IrExpr::InList {
                        lhs: Box::new(lhs),
                        not,
                        rhs,
                    });
                }
                IrTask::MakeInSelect { not } => {
                    let select = self.pop_select()?;
                    let lhs = self.pop_expr()?;
                    self.exprs.push(ir::IrExpr::InSelect {
                        lhs: Box::new(lhs),
                        not,
                        select: Box::new(select),
                    });
                }
                IrTask::MakeExists => {
                    let select = self.pop_select()?;
                    self.exprs.push(ir::IrExpr::Exists(Box::new(select)));
                }
                IrTask::MakeSubquery => {
                    let select = self.pop_select()?;
                    self.exprs.push(ir::IrExpr::Subquery(Box::new(select)));
                }
                IrTask::MakeCase { pairs, has_else } => {
                    let else_expr = if has_else {
                        Some(Box::new(self.pop_expr()?))
                    } else {
                        None
                    };
                    let flat = self.pop_exprs(pairs.saturating_mul(2))?;
                    let mut iter = flat.into_iter();
                    let mut when_then = Vec::with_capacity(pairs);
                    for _ in 0..pairs {
                        let cond = iter
                            .next()
                            .ok_or_else(|| Error::internal("CASE cond missing"))?;
                        let res = iter
                            .next()
                            .ok_or_else(|| Error::internal("CASE res missing"))?;
                        when_then.push((cond, res));
                    }
                    self.exprs.push(ir::IrExpr::Case {
                        when_then,
                        else_expr,
                    });
                }
                IrTask::MakeShortCircuitChain {
                    op,
                    count,
                    append_null,
                } => {
                    let mut items = self.pop_exprs(count)?;
                    let mut acc = items
                        .pop()
                        .ok_or_else(|| Error::internal("empty short-circuit chain"))?;
                    while let Some(prev) = items.pop() {
                        acc = ir::IrExpr::Binary {
                            left: Box::new(prev),
                            op,
                            right: Box::new(ir::IrExpr::Subquery(Box::new(scalar_select(acc)))),
                        };
                    }
                    if append_null {
                        let null_param = self.bind_param(type_oid::BOOL, None)?;
                        acc = ir::IrExpr::Binary {
                            left: Box::new(acc),
                            op,
                            right: Box::new(null_param),
                        };
                    }
                    self.exprs.push(acc);
                }
                IrTask::MakeBoolChain {
                    op,
                    count,
                    append_null,
                } => {
                    let items = self.pop_exprs(count)?;
                    let mut iter = items.into_iter();
                    let mut acc = iter
                        .next()
                        .ok_or_else(|| Error::internal("empty bool chain"))?;
                    for next in iter {
                        acc = ir::IrExpr::Binary {
                            left: Box::new(acc),
                            op,
                            right: Box::new(next),
                        };
                    }
                    if append_null {
                        let null_param = self.bind_param(type_oid::BOOL, None)?;
                        acc = ir::IrExpr::Binary {
                            left: Box::new(acc),
                            op,
                            right: Box::new(null_param),
                        };
                    }
                    self.exprs.push(acc);
                }
                IrTask::MakeGuardWrap { guard_count } => {
                    let cmp = self.pop_expr()?;
                    let guards = self.pop_exprs(guard_count)?;
                    let mut iter = guards.into_iter().map(|g| ir::IrExpr::Case {
                        when_then: vec![(
                            ir::IrExpr::IsNull {
                                expr: Box::new(g),
                                not: false,
                            },
                            ir::IrExpr::Int(1),
                        )],
                        else_expr: Some(Box::new(ir::IrExpr::Int(1))),
                    });
                    let mut sum = iter
                        .next()
                        .ok_or_else(|| Error::internal("guard list empty"))?;
                    for term in iter {
                        sum = ir::IrExpr::Binary {
                            left: Box::new(sum),
                            op: ir::IrBinOp::Add,
                            right: Box::new(term),
                        };
                    }
                    self.exprs.push(ir::IrExpr::Case {
                        when_then: vec![(
                            ir::IrExpr::Binary {
                                left: Box::new(sum),
                                op: ir::IrBinOp::Eq,
                                right: Box::new(ir::IrExpr::Int(0)),
                            },
                            ir::IrExpr::Null,
                        )],
                        else_expr: Some(Box::new(cmp)),
                    });
                }
                IrTask::MakeScalarDistinctCheck => {
                    let full = self.pop_select()?;
                    let tag = self.pop_select()?;
                    self.exprs.push(ir::IrExpr::Case {
                        when_then: vec![(
                            ir::IrExpr::IsNull {
                                expr: Box::new(ir::IrExpr::Subquery(Box::new(tag))),
                                not: true,
                            },
                            ir::IrExpr::Call {
                                name: format!("{PROC_FUNCTION}2803"),
                                distinct: false,
                                star: false,
                                args: Vec::new(),
                            },
                        )],
                        else_expr: Some(Box::new(ir::IrExpr::Subquery(Box::new(full)))),
                    });
                }
                IrTask::MakeScalarRow2Check => {
                    let row1_b = self.pop_select()?;
                    let row2 = self.pop_select()?;
                    let row1_a = self.pop_select()?;
                    let cond = ir::IrExpr::Binary {
                        left: Box::new(ir::IrExpr::Binary {
                            left: Box::new(ir::IrExpr::IsNull {
                                expr: Box::new(ir::IrExpr::Subquery(Box::new(row1_a))),
                                not: false,
                            }),
                            op: ir::IrBinOp::Or,
                            right: Box::new(ir::IrExpr::Int(1)),
                        }),
                        op: ir::IrBinOp::And,
                        right: Box::new(ir::IrExpr::Binary {
                            left: Box::new(ir::IrExpr::Subquery(Box::new(row2))),
                            op: ir::IrBinOp::Eq,
                            right: Box::new(ir::IrExpr::Int(1)),
                        }),
                    };
                    self.exprs.push(ir::IrExpr::Case {
                        when_then: vec![(
                            cond,
                            ir::IrExpr::Call {
                                name: format!("{PROC_FUNCTION}2803"),
                                distinct: false,
                                star: false,
                                args: Vec::new(),
                            },
                        )],
                        else_expr: Some(Box::new(ir::IrExpr::Subquery(Box::new(row1_b)))),
                    });
                }
                IrTask::MakeScalarUncorrelatedCheck => {
                    let aliased = self.pop_select()?;
                    let outer_expr = ir::IrExpr::Case {
                        when_then: vec![(
                            ir::IrExpr::Binary {
                                left: Box::new(ir::IrExpr::Call {
                                    name: "count".to_owned(),
                                    distinct: false,
                                    star: true,
                                    args: Vec::new(),
                                }),
                                op: ir::IrBinOp::Gt,
                                right: Box::new(ir::IrExpr::Int(1)),
                            },
                            ir::IrExpr::Call {
                                name: format!("{PROC_FUNCTION}2803"),
                                distinct: false,
                                star: false,
                                args: Vec::new(),
                            },
                        )],
                        else_expr: Some(Box::new(ir::IrExpr::Call {
                            name: "max".to_owned(),
                            distinct: false,
                            star: false,
                            args: vec![ir::IrExpr::Column {
                                table: None,
                                name: "_pg_s".to_owned(),
                            }],
                        })),
                    };
                    self.exprs.push(ir::IrExpr::Subquery(Box::new(ir::IrSelect {
                        with: None,
                        distinct: false,
                        columns: vec![ir::IrResultCol {
                            expr: outer_expr,
                            alias: None,
                        }],
                        from: Some(ir::IrFrom {
                            first: ir::IrTableRef::Subquery {
                                select: Box::new(aliased),
                                alias: None,
                            },
                            joins: Vec::new(),
                        }),
                        where_clause: None,
                        group_by: Vec::new(),
                        having: None,
                        union_all: Vec::new(),
                        order_by: Vec::new(),
                        limit: None,
                        offset: None,
                    })));
                }
                IrTask::MakeSnapshotProbe { snap_name } => {
                    let expr = self.pop_expr()?;
                    let probe = ir::IrExpr::Binary {
                        left: Box::new(ir::IrExpr::Exists(Box::new(ir::IrSelect {
                            with: None,
                            distinct: false,
                            columns: vec![ir::IrResultCol {
                                expr: ir::IrExpr::Int(1),
                                alias: None,
                            }],
                            from: Some(ir::IrFrom {
                                first: ir::IrTableRef::Table {
                                    name: snap_name,
                                    alias: None,
                                },
                                joins: Vec::new(),
                            }),
                            where_clause: None,
                            group_by: Vec::new(),
                            having: None,
                            union_all: Vec::new(),
                            order_by: Vec::new(),
                            limit: None,
                            offset: None,
                        }))),
                        op: ir::IrBinOp::Eq,
                        right: Box::new(ir::IrExpr::Int(-1)),
                    };
                    self.exprs.push(ir::IrExpr::Case {
                        when_then: vec![(probe, ir::IrExpr::Null)],
                        else_expr: Some(Box::new(expr)),
                    });
                }
            }
        }
        Ok(())
    }

    fn finish_select(&mut self, meta: IrSelectMeta) -> Result<(), Error> {
        let (wrap_offset, wrap_limit) = if let Some(ref wrap) = meta.wrap_distinct_bpchar {
            let wo = if wrap.has_offset {
                Some(Box::new(self.pop_expr()?))
            } else {
                None
            };
            let wl = if wrap.has_limit {
                Some(Box::new(self.pop_expr()?))
            } else {
                None
            };
            (wo, wl)
        } else {
            (None, None)
        };
        let offset = if meta.has_offset {
            Some(Box::new(self.pop_expr()?))
        } else {
            None
        };
        let limit = if meta.has_limit {
            Some(Box::new(self.pop_expr()?))
        } else {
            None
        };
        let order_exprs = self.pop_exprs(meta.order_specs.len())?;
        let order_by: Vec<ir::IrSort> = order_exprs
            .into_iter()
            .zip(meta.order_specs)
            .map(|(expr, (descending, nulls_first))| ir::IrSort {
                expr,
                descending,
                nulls_first,
            })
            .collect();
        let having = if meta.has_having {
            let h = self.pop_expr()?;
            if meta.having_anchor {
                Some(Box::new(ir::IrExpr::Binary {
                    left: Box::new(count_star_ge_zero()),
                    op: ir::IrBinOp::And,
                    right: Box::new(h),
                }))
            } else {
                Some(Box::new(h))
            }
        } else if meta.having_anchor {
            Some(Box::new(count_star_ge_zero()))
        } else {
            None
        };
        let group_by = self.pop_exprs(meta.group_count)?;
        let wheres = self.pop_exprs(meta.where_count)?;
        let from = if meta.has_from {
            self.pop_from()?
        } else {
            None
        };
        let col_exprs = self.pop_exprs(meta.col_aliases.len())?;
        let columns: Vec<ir::IrResultCol> = col_exprs
            .into_iter()
            .zip(meta.col_aliases)
            .map(|(expr, alias)| ir::IrResultCol { expr, alias })
            .collect();
        let mut with = if meta.has_with {
            Some(self.pop_with()?)
        } else {
            None
        };
        let mut select = ir::IrSelect {
            with: if meta.wrap_distinct_bpchar.is_some() {
                None
            } else {
                with.take()
            },
            distinct: meta.distinct,
            columns,
            from,
            where_clause: chain_and(wheres).map(Box::new),
            group_by,
            having,
            union_all: Vec::new(),
            order_by,
            limit,
            offset,
        };
        if let Some(wrap) = meta.wrap_distinct_bpchar {
            let outer_cols: Vec<ir::IrResultCol> = (0..wrap.col_is_bpchar.len())
                .map(|i| ir::IrResultCol {
                    expr: ir::IrExpr::Column {
                        table: None,
                        name: format!("d{i}"),
                    },
                    alias: if i == 0 {
                        wrap.alias_first.clone()
                    } else {
                        None
                    },
                })
                .collect();
            let outer_group: Vec<ir::IrExpr> = wrap
                .col_is_bpchar
                .iter()
                .enumerate()
                .map(|(i, &bp)| {
                    let col = ir::IrExpr::Column {
                        table: None,
                        name: format!("d{i}"),
                    };
                    if bp { bpchar_trim_call(col) } else { col }
                })
                .collect();
            let outer_order: Vec<ir::IrSort> = wrap
                .order_cols
                .into_iter()
                .map(|(d_idx, descending, nulls_first)| {
                    let col = ir::IrExpr::Column {
                        table: None,
                        name: format!("d{d_idx}"),
                    };
                    let expr = if wrap.col_is_bpchar.get(d_idx) == Some(&true) {
                        bpchar_trim_call(col)
                    } else {
                        col
                    };
                    ir::IrSort {
                        expr,
                        descending,
                        nulls_first,
                    }
                })
                .collect();
            select = ir::IrSelect {
                with,
                distinct: false,
                columns: outer_cols,
                from: Some(ir::IrFrom {
                    first: ir::IrTableRef::Subquery {
                        select: Box::new(select),
                        alias: None,
                    },
                    joins: Vec::new(),
                }),
                where_clause: None,
                group_by: outer_group,
                having: None,
                union_all: Vec::new(),
                order_by: outer_order,
                limit: wrap_limit,
                offset: wrap_offset,
            };
        }
        self.selects.push(select);
        Ok(())
    }

    fn expand_select(&mut self, spec: IrSelectSpec) -> Result<(), Error> {
        let is_top = matches!(spec, IrSelectSpec::Top);
        let (core_ref, correlated, mode, force_limit, cte_demanded) = match spec {
            IrSelectSpec::Top => {
                let top_core = SelectCore {
                    distinct: self.query.exprs.distinct,
                    from: self.query.from,
                    targets: self.query.targets.clone(),
                    filter: self.query.filter,
                    group: self.query.group.clone(),
                    having: self.query.exprs.having,
                    sort: self.query.sort.clone(),
                    limit: self.query.limit,
                    has_aggregates: self.query.exprs.has_aggregates,
                    query_id: self.query.exprs.top_query_id,
                    local_ctes: Vec::new(),
                };
                return self.expand_select_body(
                    &top_core,
                    false,
                    SelectMode::Full { alias_first: None },
                    None,
                    None,
                    true,
                );
            }
            IrSelectSpec::Cte(idx) => {
                let cte = self
                    .query
                    .exprs
                    .ctes
                    .get(idx)
                    .ok_or_else(|| Error::internal("CTE missing during lowering"))?;
                let demanded = self.plan.cte_col_demanded.get(idx).map(Vec::as_slice);
                (
                    &cte.query,
                    cte.min_outer_table.is_some(),
                    SelectMode::Full { alias_first: None },
                    None,
                    demanded,
                )
            }
            IrSelectSpec::SubQuery(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                (
                    &subq.query,
                    subq.correlated,
                    SelectMode::Full { alias_first: None },
                    None,
                    None,
                )
            }
            IrSelectSpec::SubQueryIn(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                (
                    &subq.query,
                    subq.correlated,
                    SelectMode::InSubquery,
                    None,
                    None,
                )
            }
            IrSelectSpec::SubQueryExists(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                (
                    &subq.query,
                    subq.correlated,
                    SelectMode::ExistsOne,
                    None,
                    None,
                )
            }
            IrSelectSpec::SubQueryScalarAliased(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                (
                    &subq.query,
                    subq.correlated,
                    SelectMode::Full {
                        alias_first: Some("_pg_s"),
                    },
                    Some((2i64, None)),
                    None,
                )
            }
            IrSelectSpec::SubQueryScalarRow1(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                (
                    &subq.query,
                    subq.correlated,
                    SelectMode::Full { alias_first: None },
                    Some((1i64, None)),
                    None,
                )
            }
            IrSelectSpec::SubQueryScalarRow2Check(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                (
                    &subq.query,
                    subq.correlated,
                    SelectMode::Row2Check,
                    Some((1i64, Some(1i64))),
                    None,
                )
            }
            IrSelectSpec::SubQueryScalarDistinctTag(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                (
                    &subq.query,
                    subq.correlated,
                    SelectMode::DistinctTag,
                    Some((1i64, Some(1i64))),
                    None,
                )
            }
        };
        let core = core_ref.clone();
        self.expand_select_body(&core, correlated, mode, force_limit, cte_demanded, is_top)
    }

    fn expand_select_body(
        &mut self,
        core: &SelectCore,
        correlated: bool,
        mode: SelectMode,
        force_limit: Option<(i64, Option<i64>)>,
        cte_demanded: Option<&[bool]>,
        is_top: bool,
    ) -> Result<(), Error> {
        if matches!(mode, SelectMode::Full { .. }) && core.targets.iter().all(|t| t.junk) {
            return Err(Error::unsupported("a SELECT of no columns"));
        }
        let is_locking_top = is_top && self.query.locking.is_some();
        let evaluated_limit = if force_limit.is_none() && !is_locking_top {
            match mode {
                SelectMode::ExistsOne => None,
                SelectMode::Full { alias_first } => match self.eval_limit_opt(core.limit)? {
                    Some(0) => {
                        let count = core.targets.iter().filter(|t| !t.junk).count();
                        let cols = (0..count)
                            .map(|i| ir::IrResultCol {
                                expr: ir::IrExpr::Null,
                                alias: if i == 0 {
                                    alias_first.map(str::to_owned)
                                } else {
                                    None
                                },
                            })
                            .collect();
                        self.selects.push(ir::IrSelect {
                            with: None,
                            distinct: false,
                            columns: cols,
                            from: None,
                            where_clause: Some(Box::new(ir::IrExpr::Int(0))),
                            group_by: Vec::new(),
                            having: None,
                            union_all: Vec::new(),
                            order_by: Vec::new(),
                            limit: None,
                            offset: None,
                        });
                        return Ok(());
                    }
                    limit => limit,
                },
                SelectMode::InSubquery => match self.eval_limit_opt(core.limit)? {
                    Some(0) => {
                        self.selects.push(ir::IrSelect {
                            with: None,
                            distinct: false,
                            columns: vec![ir::IrResultCol {
                                expr: ir::IrExpr::Null,
                                alias: None,
                            }],
                            from: None,
                            where_clause: Some(Box::new(ir::IrExpr::Int(0))),
                            group_by: Vec::new(),
                            having: None,
                            union_all: Vec::new(),
                            order_by: Vec::new(),
                            limit: None,
                            offset: None,
                        });
                        return Ok(());
                    }
                    limit => limit,
                },
                SelectMode::Row2Check | SelectMode::DistinctTag => {
                    match self.eval_limit_opt(core.limit)? {
                        Some(0) => {
                            self.selects.push(ir::IrSelect {
                                with: None,
                                distinct: false,
                                columns: vec![ir::IrResultCol {
                                    expr: ir::IrExpr::Int(1),
                                    alias: None,
                                }],
                                from: None,
                                where_clause: Some(Box::new(ir::IrExpr::Int(0))),
                                group_by: Vec::new(),
                                having: None,
                                union_all: Vec::new(),
                                order_by: Vec::new(),
                                limit: None,
                                offset: None,
                            });
                            return Ok(());
                        }
                        limit => limit,
                    }
                }
            }
        } else {
            None
        };

        let mut planned_tasks: Vec<IrTask> = Vec::new();

        let local_ctes_to_emit: Vec<usize> = core
            .local_ctes
            .iter()
            .copied()
            .filter(|&i| {
                self.plan.emit_ctes.get(i) == Some(&true)
                    && self.plan.local_cte.get(i) == Some(&true)
            })
            .collect();
        let has_local_with = !local_ctes_to_emit.is_empty();
        if has_local_with {
            let mut cte_specs = Vec::with_capacity(local_ctes_to_emit.len());
            for &cte_idx in &local_ctes_to_emit {
                let cte = self
                    .query
                    .exprs
                    .ctes
                    .get(cte_idx)
                    .ok_or_else(|| Error::internal("a CTE is missing"))?;
                let cte_name = self
                    .cte_names
                    .get(cte_idx)
                    .ok_or_else(|| Error::internal("a CTE name is missing"))?
                    .clone();
                let cols: Vec<String> = (0..cte.columns.len()).map(|c| format!("c{c}")).collect();
                cte_specs.push((cte_name, cols));
                planned_tasks.push(IrTask::EnterSelect(IrSelectSpec::Cte(cte_idx)));
            }
            planned_tasks.push(IrTask::FinishLocalWith { cte_specs });
        }

        let lifted_alias = if is_top {
            self.lifted_alias.clone()
        } else {
            format!("{}_{}", self.lifted_alias, core.query_id)
        };
        let lifted_plan = if (core.has_aggregates || !core.group.is_empty())
            && !matches!(mode, SelectMode::ExistsOne)
            && !is_locking_top
        {
            find_lifted_agg_plan(LiftedAggCtx {
                query: self.query,
                fold_cache: &self.plan.fold_cache,
                emit_ctes: &self.plan.emit_ctes,
                local_cte: &self.plan.local_cte,
                owner_qid: core.query_id,
                from: core.from,
                filter: core.filter,
                targets: &core.targets,
                group: &core.group,
                having: core.having,
                alias: &lifted_alias,
                correlated,
            })?
        } else {
            None
        };
        let own_block_tables = tables_in_from(self.query, core.from)?;
        planned_tasks.push(IrTask::PushBlockTables(own_block_tables));
        let is_derived_lifted = matches!(lifted_plan, Some(LiftedAggPlan::Derived { .. }));
        let correlated_scalar_probe = match &lifted_plan {
            Some(LiftedAggPlan::CorrelatedScalar {
                owner_qid,
                aggs,
                from,
                filter,
            }) => Some((*owner_qid, aggs.clone(), *from, *filter)),
            _ => None,
        };
        let is_correlated_scalar = correlated_scalar_probe.is_some();
        let has_lifted = lifted_plan.is_some();
        let positional_targets = matches!(mode, SelectMode::Full { .. } | SelectMode::InSubquery);
        let skip_order = matches!(mode, SelectMode::ExistsOne | SelectMode::DistinctTag);
        let distinct_bpchar = matches!(mode, SelectMode::Full { .. })
            && core.distinct
            && core
                .targets
                .iter()
                .any(|t| !t.junk && self.is_unconstrained_bpchar(t.expr));
        let wrap_distinct_bpchar = distinct_bpchar
            && !is_correlated_scalar
            && (!core.group.is_empty()
                || core.having.is_some()
                || core.has_aggregates
                || is_derived_lifted);
        let use_group_distinct = distinct_bpchar
            && !wrap_distinct_bpchar
            && !is_correlated_scalar
            && core.from.is_some();

        let lifted_clone = lifted_plan.clone();
        if let Some(plan) = lifted_plan {
            planned_tasks.push(IrTask::PushLifted(Box::new(plan)));
        }

        // Columns
        let mut col_aliases: Vec<Option<String>> = Vec::new();
        let mut distinct_col_bpchar: Vec<bool> = Vec::new();
        let mut select_distinct = false;
        match mode {
            SelectMode::Full { alias_first } => {
                select_distinct = core.distinct && !distinct_bpchar;
                let mut col_idx = 0usize;
                for target in core.targets.iter().filter(|t| !t.junk) {
                    let bp = self.is_unconstrained_bpchar(target.expr);
                    distinct_col_bpchar.push(bp);
                    if cte_demanded.is_some_and(|cols| cols.get(col_idx) == Some(&false)) {
                        planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Null));
                    } else {
                        planned_tasks.push(IrTask::Expr {
                            id: target.expr,
                            in_filter: false,
                            padded: bp,
                        });
                    }
                    let alias = if wrap_distinct_bpchar {
                        Some(format!("d{col_idx}"))
                    } else if col_idx == 0 {
                        alias_first.map(str::to_owned)
                    } else {
                        None
                    };
                    col_aliases.push(alias);
                    col_idx = col_idx.saturating_add(1);
                }
                if is_top && let (Some(locking), Some(rid)) = (self.query.locking, self.rowid_alias)
                {
                    planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Column {
                        table: if self.aliased {
                            Some(self.table_alias(locking.table))
                        } else {
                            None
                        },
                        name: rid.to_owned(),
                    }));
                    col_aliases.push(None);
                }
            }
            SelectMode::InSubquery => {
                select_distinct = core.distinct;
                let target = core
                    .targets
                    .iter()
                    .find(|t| !t.junk)
                    .ok_or_else(|| Error::internal("IN subquery target missing"))?;
                planned_tasks.push(IrTask::Expr {
                    id: target.expr,
                    in_filter: false,
                    padded: false,
                });
                if self.is_unconstrained_bpchar(target.expr) {
                    planned_tasks.push(IrTask::MakeCall {
                        name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
                        distinct: false,
                        arity: 1,
                    });
                }
                col_aliases.push(None);
            }
            SelectMode::ExistsOne => {
                planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Int(1)));
                col_aliases.push(None);
            }
            SelectMode::Row2Check => {
                let target = core
                    .targets
                    .iter()
                    .find(|t| !t.junk)
                    .ok_or_else(|| Error::internal("scalar subquery target missing"))?;
                planned_tasks.push(IrTask::Expr {
                    id: target.expr,
                    in_filter: false,
                    padded: false,
                });
                planned_tasks.push(IrTask::MakeIsNull(false));
                planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Int(1)));
                planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Int(1)));
                planned_tasks.push(IrTask::MakeCase {
                    pairs: 1,
                    has_else: true,
                });
                col_aliases.push(None);
            }
            SelectMode::DistinctTag => {
                select_distinct = true;
                let target = core
                    .targets
                    .iter()
                    .find(|t| !t.junk)
                    .ok_or_else(|| Error::internal("scalar subquery target missing"))?;
                let bp = self.is_unconstrained_bpchar(target.expr);
                planned_tasks.push(IrTask::Expr {
                    id: target.expr,
                    in_filter: false,
                    padded: false,
                });
                planned_tasks.push(IrTask::MakeIsNull(false));
                planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Str("N".to_owned())));
                planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Str("V".to_owned())));
                planned_tasks.push(IrTask::Expr {
                    id: target.expr,
                    in_filter: false,
                    padded: false,
                });
                if bp {
                    planned_tasks.push(IrTask::MakeCall {
                        name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
                        distinct: false,
                        arity: 1,
                    });
                }
                planned_tasks.push(IrTask::MakeBinary(ir::IrBinOp::Concat));
                planned_tasks.push(IrTask::MakeCase {
                    pairs: 1,
                    has_else: true,
                });
                col_aliases.push(None);
            }
        }

        // FROM, WHERE, GROUP BY, HAVING
        let mut has_from = false;
        let mut where_count = 0usize;
        let mut group_count = 0usize;
        let mut has_having = false;
        let mut having_anchor = false;

        if is_derived_lifted && let Some(plan) = lifted_clone.as_ref() {
            has_from = true;
            planned_tasks.push(IrTask::SuspendLifted(plan.owner_qid()));
            self.push_derived_inner_tasks(plan, core, lifted_alias.clone(), &mut planned_tasks)?;
            planned_tasks.push(IrTask::ResumeLifted);
            if let Some(having) = core.having {
                where_count = 1;
                planned_tasks.push(IrTask::Expr {
                    id: having,
                    in_filter: true,
                    padded: false,
                });
            }
        } else if let Some((owner_qid, aggs, from, filter)) = correlated_scalar_probe {
            let (pre_having, post_having) = if let Some(having) = core.having {
                split_having_for_probe(self.query, &self.plan.fold_cache, having, owner_qid)?
            } else {
                (Vec::new(), Vec::new())
            };
            let pre_count = pre_having.len();
            let post_count = post_having.len();
            for cond in pre_having {
                planned_tasks.push(IrTask::Expr {
                    id: cond,
                    in_filter: true,
                    padded: false,
                });
            }
            planned_tasks.push(IrTask::SuspendLifted(owner_qid));
            for &agg_id in &aggs {
                planned_tasks.push(IrTask::Expr {
                    id: agg_id,
                    in_filter: false,
                    padded: false,
                });
            }
            let flat = self.flatten_from(from)?;
            let mut pulled = flat.as_ref().map_or_else(Vec::new, |f| f.pulled.clone());
            let inner_has_from = flat.is_some();
            if inner_has_from {
                self.push_from_tasks(flat, &mut planned_tasks)?;
            }
            pulled.extend(filter);
            let inner_where_count = pulled.len();
            for cond in pulled {
                planned_tasks.push(IrTask::Expr {
                    id: cond,
                    in_filter: true,
                    padded: false,
                });
            }
            planned_tasks.push(IrTask::ResumeLifted);
            for cond in post_having {
                planned_tasks.push(IrTask::Expr {
                    id: cond,
                    in_filter: true,
                    padded: false,
                });
            }
            planned_tasks.push(IrTask::FinishCorrelatedProbe(CorrelatedProbeMeta {
                pre_count,
                agg_count: aggs.len(),
                has_from: inner_has_from,
                inner_where_count,
                post_count,
            }));
            where_count = 1;
        } else {
            let flat = self.flatten_from(core.from)?;
            let mut pulled = flat.as_ref().map_or_else(Vec::new, |f| f.pulled.clone());
            has_from = flat.is_some();
            if has_from {
                self.push_from_tasks(flat, &mut planned_tasks)?;
            }
            pulled.extend(core.filter);
            where_count = pulled.len();
            for cond in pulled {
                planned_tasks.push(IrTask::Expr {
                    id: cond,
                    in_filter: true,
                    padded: false,
                });
            }
            if use_group_distinct {
                for target in core.targets.iter().filter(|t| !t.junk) {
                    group_count = group_count.saturating_add(1);
                    planned_tasks.push(IrTask::Expr {
                        id: target.expr,
                        in_filter: false,
                        padded: false,
                    });
                    if self.is_unconstrained_bpchar(target.expr) {
                        planned_tasks.push(IrTask::MakeCall {
                            name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
                            distinct: false,
                            arity: 1,
                        });
                    }
                }
            } else if !matches!(mode, SelectMode::ExistsOne) {
                for &target_idx in &core.group {
                    group_count = group_count.saturating_add(1);
                    let target = core
                        .targets
                        .get(target_idx)
                        .ok_or_else(|| Error::internal("GROUP BY target missing"))?;
                    if self.is_unconstrained_bpchar(target.expr) {
                        planned_tasks.push(IrTask::Expr {
                            id: target.expr,
                            in_filter: false,
                            padded: false,
                        });
                        planned_tasks.push(IrTask::MakeCall {
                            name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
                            distinct: false,
                            arity: 1,
                        });
                    } else if wrap_distinct_bpchar || target.junk || !positional_targets {
                        planned_tasks.push(IrTask::Expr {
                            id: target.expr,
                            in_filter: false,
                            padded: false,
                        });
                    } else {
                        let pos = i64::try_from(target_idx.saturating_add(1))
                            .map_err(|_| Error::internal("GROUP BY target out of range"))?;
                        planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Int(pos)));
                    }
                }
            }
            let emitted_roots = emitted_non_junk_targets(&core.targets, cte_demanded);
            // Temporarily account for `lifted_clone` when checking unlifted aggs (in this branch
            // `lifted_clone` is None so current `self.lifted_plans` is exact).
            if let Some(having) = core.having {
                let need_anchor = core.group.is_empty()
                    && (!core.has_aggregates
                        || (!self.any_has_unlifted_agg(&emitted_roots)?
                            && !self.any_has_unlifted_agg(&[having])?));
                has_having = true;
                having_anchor = need_anchor;
                planned_tasks.push(IrTask::Expr {
                    id: having,
                    in_filter: true,
                    padded: false,
                });
            } else if core.has_aggregates
                && core.group.is_empty()
                && !matches!(mode, SelectMode::ExistsOne)
                && !self.any_has_unlifted_agg(&emitted_roots)?
            {
                having_anchor = true;
            }
        }

        // ORDER BY & LIMIT/OFFSET (either on inner select or outer distinct_bpchar wrapper)
        let mut order_specs: Vec<(bool, bool)> = Vec::new();
        let mut has_limit = false;
        let mut has_offset = false;
        let wrap_meta = if wrap_distinct_bpchar {
            let mut order_cols = Vec::new();
            if !skip_order {
                for sort in &core.sort {
                    let d_idx = core
                        .targets
                        .iter()
                        .take(sort.target)
                        .filter(|t| !t.junk)
                        .count();
                    order_cols.push((d_idx, sort.descending, sort.nulls_first));
                }
            }
            let mut wrap_has_limit = false;
            let mut wrap_has_offset = false;
            if let Some((lim, off)) = force_limit {
                wrap_has_limit = true;
                planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Int(lim)));
                if let Some(off_val) = off {
                    wrap_has_offset = true;
                    planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Int(off_val)));
                }
            } else if let Some(lim_val) = evaluated_limit {
                wrap_has_limit = true;
                planned_tasks.push(IrTask::BindParam(
                    type_oid::INT8,
                    Some(Value::Int8(lim_val)),
                ));
            }
            let alias_first = match mode {
                SelectMode::Full { alias_first } => alias_first.map(str::to_owned),
                _ => None,
            };
            Some(WrapDistinctBpchar {
                col_is_bpchar: distinct_col_bpchar,
                alias_first,
                order_cols,
                has_limit: wrap_has_limit,
                has_offset: wrap_has_offset,
            })
        } else {
            if !skip_order {
                for sort in &core.sort {
                    order_specs.push((sort.descending, sort.nulls_first));
                    let target = core
                        .targets
                        .get(sort.target)
                        .ok_or_else(|| Error::internal("ORDER BY target missing"))?;
                    if self.is_unconstrained_bpchar(target.expr) {
                        planned_tasks.push(IrTask::Expr {
                            id: target.expr,
                            in_filter: false,
                            padded: false,
                        });
                        planned_tasks.push(IrTask::MakeCall {
                            name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
                            distinct: false,
                            arity: 1,
                        });
                    } else if target.junk || !positional_targets {
                        planned_tasks.push(IrTask::Expr {
                            id: target.expr,
                            in_filter: false,
                            padded: false,
                        });
                    } else {
                        let pos = i64::try_from(sort.target.saturating_add(1))
                            .map_err(|_| Error::internal("ORDER BY target out of range"))?;
                        planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Int(pos)));
                    }
                }
            }
            if let Some((lim, off)) = force_limit {
                has_limit = true;
                planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Int(lim)));
                if let Some(off_val) = off {
                    has_offset = true;
                    planned_tasks.push(IrTask::PushExpr(ir::IrExpr::Int(off_val)));
                }
            } else if let Some(lim_val) = evaluated_limit {
                has_limit = true;
                planned_tasks.push(IrTask::BindParam(
                    type_oid::INT8,
                    Some(Value::Int8(lim_val)),
                ));
            }
            None
        };

        planned_tasks.push(IrTask::FinishSelect(IrSelectMeta {
            has_with: has_local_with,
            distinct: select_distinct,
            col_aliases,
            has_from,
            where_count,
            group_count,
            has_having,
            having_anchor,
            order_specs,
            has_limit,
            has_offset,
            wrap_distinct_bpchar: wrap_meta,
        }));
        if has_lifted {
            planned_tasks.push(IrTask::PopLifted);
        }
        planned_tasks.push(IrTask::PopBlockTables);

        for task in planned_tasks.into_iter().rev() {
            self.tasks.push(task);
        }
        Ok(())
    }

    fn expand_expr(&mut self, id: ExprId, in_filter: bool) -> Result<(), Error> {
        let query = self.query;
        let expr = query.exprs.get(id)?;
        if let Some(hit) = self.lifted_ref_ir(id)? {
            match hit {
                IrLiftedHit::Column { table, col } => {
                    self.exprs.push(ir::IrExpr::Column {
                        table: Some(table),
                        name: col,
                    });
                    return Ok(());
                }
                IrLiftedHit::CorrelatedAgg {
                    owner_qid,
                    from,
                    filter,
                } => {
                    let flat = self.flatten_from(from)?;
                    let mut pulled = flat.as_ref().map_or_else(Vec::new, |f| f.pulled.clone());
                    let has_from = flat.is_some();
                    let mut tasks = vec![
                        IrTask::SuspendLifted(owner_qid),
                        IrTask::Expr {
                            id,
                            in_filter: false,
                            padded: false,
                        },
                    ];
                    if has_from {
                        self.push_from_tasks(flat, &mut tasks)?;
                    }
                    pulled.extend(filter);
                    let where_count = pulled.len();
                    for cond in pulled {
                        tasks.push(IrTask::Expr {
                            id: cond,
                            in_filter: true,
                            padded: false,
                        });
                    }
                    tasks.push(IrTask::FinishSelect(IrSelectMeta {
                        has_with: false,
                        distinct: false,
                        col_aliases: vec![None],
                        has_from,
                        where_count,
                        group_count: 0,
                        has_having: false,
                        having_anchor: false,
                        order_specs: Vec::new(),
                        has_limit: false,
                        has_offset: false,
                        wrap_distinct_bpchar: None,
                    }));
                    tasks.push(IrTask::MakeSubquery);
                    tasks.push(IrTask::ResumeLifted);
                    for t in tasks.into_iter().rev() {
                        self.tasks.push(t);
                    }
                    return Ok(());
                }
            }
        }
        if !self.is_cte_var(id)
            && let Some(value) = self.folded_const(id).cloned()
        {
            if let Some(&number) = self.bound.get(id.index()).filter(|n| **n > 0) {
                let idx = u32::try_from(number)
                    .map_err(|_| Error::internal("parameter index overflow"))?;
                self.exprs.push(ir::IrExpr::Param(idx));
                return Ok(());
            }
            let param = self.bind_param(expr.type_oid, value)?;
            if let Some(slot) = self.bound.get_mut(id.index()) {
                *slot = self.binds.len();
            }
            self.exprs.push(param);
            return Ok(());
        }
        if self.constant.get(id.index()) == Some(&true) {
            if let Some(&number) = self.bound.get(id.index()).filter(|n| **n > 0) {
                let idx = u32::try_from(number)
                    .map_err(|_| Error::internal("parameter index overflow"))?;
                self.exprs.push(ir::IrExpr::Param(idx));
                return Ok(());
            }
            let value = self.value(id)?;
            let param = self.bind_param(expr.type_oid, value)?;
            if let Some(slot) = self.bound.get_mut(id.index()) {
                *slot = self.binds.len();
            }
            self.exprs.push(param);
            return Ok(());
        }
        let refuse = |what: &str| Err(Error::unsupported(what).at(expr.location));
        match &expr.kind {
            ExprKind::Var { table, attnum } => {
                if self.plan.null_extended_tables.get(*table) == Some(&true) {
                    let param = self.bind_param(expr.type_oid, None)?;
                    self.exprs.push(param);
                    return Ok(());
                }
                if let Some(output) = self.output(*table, *attnum)? {
                    self.tasks.push(IrTask::Expr {
                        id: output,
                        in_filter: false,
                        padded: false,
                    });
                } else {
                    let col = self.read_column_expr(*table, *attnum)?;
                    self.exprs.push(col);
                }
                Ok(())
            }
            ExprKind::Agg {
                function,
                args,
                distinct,
            } => {
                match args.as_slice() {
                    [arg] => {
                        let trim_bpchar = *distinct
                            && function.name == "count"
                            && self
                                .query
                                .exprs
                                .get(*arg)
                                .is_ok_and(|e| e.type_oid == type_oid::BPCHAR);
                        self.tasks.push(IrTask::MakeCall {
                            name: function.name.to_owned(),
                            distinct: *distinct,
                            arity: 1,
                        });
                        if trim_bpchar {
                            self.tasks.push(IrTask::MakeCall {
                                name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
                                distinct: false,
                                arity: 1,
                            });
                        }
                        self.tasks.push(IrTask::Expr {
                            id: *arg,
                            in_filter: false,
                            padded: false,
                        });
                    }
                    _ => {
                        self.exprs.push(ir::IrExpr::Call {
                            name: function.name.to_owned(),
                            distinct: *distinct,
                            star: true,
                            args: Vec::new(),
                        });
                    }
                }
                Ok(())
            }
            ExprKind::ScalarArrayOp {
                function,
                use_or,
                left,
                right,
                ..
            } => self.expand_scalar_array_op(function, *use_or, *left, *right, expr.location),
            ExprKind::Array { .. } => refuse("an ARRAY over a column"),
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::SUBLINK_EXISTS_SRC =>
            {
                let idx = self.sublink_index(args)?;
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("EXISTS SubQuery missing"))?;
                let has_unrewritten_agg =
                    subquery_has_unrewritten_agg(self.query, idx, &self.lifted_plans)?;
                let simplify = !subq.query.has_aggregates
                    && !has_unrewritten_agg
                    && subq.query.having.is_none()
                    && subq.query.limit.is_none_or(|l| {
                        self.plan
                            .fold_cache
                            .get(l.index())
                            .is_some_and(FoldedVal::allows_exists_simplify)
                    });
                let spec = if simplify {
                    IrSelectSpec::SubQueryExists(idx)
                } else {
                    IrSelectSpec::SubQuery(idx)
                };
                self.tasks.push(IrTask::MakeExists);
                self.tasks.push(IrTask::EnterSelect(spec));
                Ok(())
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::SUBLINK_IN_SRC =>
            {
                let idx = self.sublink_index(args)?;
                let lhs = args
                    .get(1)
                    .copied()
                    .ok_or_else(|| Error::internal("IN SubLink missing LHS"))?;
                self.tasks.push(IrTask::MakeInSelect { not: false });
                self.tasks
                    .push(IrTask::EnterSelect(IrSelectSpec::SubQueryIn(idx)));
                if self.is_unconstrained_bpchar(lhs) {
                    self.tasks.push(IrTask::MakeCall {
                        name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
                        distinct: false,
                        arity: 1,
                    });
                }
                self.tasks.push(IrTask::Expr {
                    id: lhs,
                    in_filter: false,
                    padded: false,
                });
                Ok(())
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::SUBLINK_SCALAR_SRC =>
            {
                let idx = self.sublink_index(args)?;
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("scalar SubQuery missing"))?;
                let provably_at_most_one = subq.query.from.is_none()
                    || ((subq.query.has_aggregates || subq.query.having.is_some())
                        && subq.query.group.is_empty())
                    || matches!(self.eval_limit_opt(subq.query.limit)?, Some(n) if n <= 1);
                if provably_at_most_one {
                    self.tasks.push(IrTask::MakeSubquery);
                    self.tasks
                        .push(IrTask::EnterSelect(IrSelectSpec::SubQuery(idx)));
                } else if !subq.correlated {
                    self.tasks.push(IrTask::MakeScalarUncorrelatedCheck);
                    self.tasks
                        .push(IrTask::EnterSelect(IrSelectSpec::SubQueryScalarAliased(
                            idx,
                        )));
                } else if subq.query.distinct {
                    self.tasks.push(IrTask::MakeScalarDistinctCheck);
                    self.tasks
                        .push(IrTask::EnterSelect(IrSelectSpec::SubQuery(idx)));
                    self.tasks.push(IrTask::EnterSelect(
                        IrSelectSpec::SubQueryScalarDistinctTag(idx),
                    ));
                } else {
                    self.tasks.push(IrTask::MakeScalarRow2Check);
                    self.tasks
                        .push(IrTask::EnterSelect(IrSelectSpec::SubQueryScalarRow1(idx)));
                    self.tasks
                        .push(IrTask::EnterSelect(IrSelectSpec::SubQueryScalarRow2Check(
                            idx,
                        )));
                    self.tasks
                        .push(IrTask::EnterSelect(IrSelectSpec::SubQueryScalarRow1(idx)));
                }
                Ok(())
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
            {
                self.expand_case(args, false)
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
            {
                self.expand_coalesce(args, false)
            }
            ExprKind::Op { function, args, .. } | ExprKind::Func { function, args, .. } => {
                if let ([arg], true) = (args.as_slice(), is_engine_identity_proc(function.src)) {
                    self.tasks.push(IrTask::Expr {
                        id: *arg,
                        in_filter: false,
                        padded: false,
                    });
                    return Ok(());
                }
                if let ([left, right], true) = (args.as_slice(), function.src == "textcat") {
                    self.tasks.push(IrTask::MakeBinary(ir::IrBinOp::Concat));
                    self.tasks.push(IrTask::Expr {
                        id: *right,
                        in_filter: false,
                        padded: false,
                    });
                    self.tasks.push(IrTask::Expr {
                        id: *left,
                        in_filter: false,
                        padded: false,
                    });
                    return Ok(());
                }
                match (args.as_slice(), ir_comparison(function.src)) {
                    ([left, right], Some((op, needs_plain)))
                        if !needs_plain || (self.plain(*left) && self.plain(*right)) =>
                    {
                        self.tasks.push(IrTask::MakeBinary(op));
                        self.tasks.push(IrTask::Expr {
                            id: *right,
                            in_filter: false,
                            padded: false,
                        });
                        self.tasks.push(IrTask::Expr {
                            id: *left,
                            in_filter: false,
                            padded: false,
                        });
                        Ok(())
                    }
                    _ if func::has_body(function) && !session_dependent(function.src) => {
                        self.expand_pg_proc_call(function, args)
                    }
                    _ => refuse(&format!("function {} over a column", function.name)),
                }
            }
            ExprKind::Bool { op, args } => match op {
                BoolOp::Not => {
                    let Some(&only) = args.first() else {
                        return Err(Error::internal("NOT expression missing argument"));
                    };
                    self.tasks.push(IrTask::MakeNot);
                    self.tasks.push(IrTask::Expr {
                        id: only,
                        in_filter: false,
                        padded: false,
                    });
                    Ok(())
                }
                BoolOp::And => self.expand_bool(args, true, in_filter),
                BoolOp::Or => self.expand_bool(args, false, in_filter),
            },
            ExprKind::NullTest { arg, not } => {
                self.tasks.push(IrTask::MakeIsNull(*not));
                self.tasks.push(IrTask::Expr {
                    id: *arg,
                    in_filter: false,
                    padded: false,
                });
                Ok(())
            }
            ExprKind::Relabel { arg, .. } => {
                let from = query.exprs.get(*arg)?.type_oid;
                if text(from) && text(expr.type_oid) {
                    self.tasks.push(IrTask::Expr {
                        id: *arg,
                        in_filter: false,
                        padded: false,
                    });
                    return Ok(());
                }
                refuse("a cast to a binary-compatible type over a column")
            }
            ExprKind::Const(_) | ExprKind::CurrentTimestamp | ExprKind::Param(_) => {
                refuse("a parameter")
            }
            ExprKind::ViaIo { .. } => refuse("a cast by way of text over a column"),
        }
    }

    fn expand_padded_expr(&mut self, id: ExprId) -> Result<(), Error> {
        let expr = self.query.exprs.get(id)?;
        if expr.type_oid != type_oid::BPCHAR {
            return self.expand_expr(id, false);
        }
        if let Some(hit) = self.lifted_ref_ir(id)? {
            match hit {
                IrLiftedHit::Column { table, col } => {
                    let col_expr = ir::IrExpr::Column {
                        table: Some(table),
                        name: col,
                    };
                    if let Some(width) = expr.typmod.checked_sub(4).filter(|w| *w >= 0) {
                        let wrapped = self.wrap_rpad_ir(col_expr, width)?;
                        self.exprs.push(wrapped);
                    } else {
                        self.exprs.push(col_expr);
                    }
                    return Ok(());
                }
                IrLiftedHit::CorrelatedAgg {
                    owner_qid,
                    from,
                    filter,
                } => {
                    let width = expr.typmod.checked_sub(4).filter(|w| *w >= 0);
                    let flat = self.flatten_from(from)?;
                    let mut pulled = flat.as_ref().map_or_else(Vec::new, |f| f.pulled.clone());
                    let has_from = flat.is_some();
                    let mut tasks = vec![
                        IrTask::SuspendLifted(owner_qid),
                        IrTask::Expr {
                            id,
                            in_filter: false,
                            padded: false,
                        },
                    ];
                    if has_from {
                        self.push_from_tasks(flat, &mut tasks)?;
                    }
                    pulled.extend(filter);
                    let where_count = pulled.len();
                    for cond in pulled {
                        tasks.push(IrTask::Expr {
                            id: cond,
                            in_filter: true,
                            padded: false,
                        });
                    }
                    tasks.push(IrTask::FinishSelect(IrSelectMeta {
                        has_with: false,
                        distinct: false,
                        col_aliases: vec![None],
                        has_from,
                        where_count,
                        group_count: 0,
                        has_having: false,
                        having_anchor: false,
                        order_specs: Vec::new(),
                        has_limit: false,
                        has_offset: false,
                        wrap_distinct_bpchar: None,
                    }));
                    tasks.push(IrTask::MakeSubquery);
                    tasks.push(IrTask::ResumeLifted);
                    if let Some(w) = width {
                        tasks.push(IrTask::BindParam(type_oid::INT4, Some(Value::Int4(w))));
                        tasks.push(IrTask::BindParam(
                            type_oid::TEXT,
                            Some(Value::Text(" ".to_owned())),
                        ));
                        tasks.push(IrTask::MakeCall {
                            name: format!("{PROC_FUNCTION}874"),
                            distinct: false,
                            arity: 3,
                        });
                    }
                    for t in tasks.into_iter().rev() {
                        self.tasks.push(t);
                    }
                    return Ok(());
                }
            }
        }
        let folded_val = if !self.is_cte_var(id)
            && let Some(v) = self.folded_const(id)
        {
            Some(v.clone())
        } else if self.constant.get(id.index()) == Some(&true) {
            Some(self.value(id)?)
        } else {
            None
        };
        if let Some(value) = folded_val {
            let param = match value {
                Some(Value::Text(mut s)) => {
                    if let Some(width) = expr
                        .typmod
                        .checked_sub(4)
                        .and_then(|w| usize::try_from(w).ok())
                    {
                        let len = s.chars().count();
                        if len < width {
                            s.extend(std::iter::repeat_n(' ', width.saturating_sub(len)));
                        }
                    }
                    self.bind_param(type_oid::TEXT, Some(Value::Text(s)))?
                }
                None => self.bind_param(type_oid::TEXT, None)?,
                other => self.bind_param(expr.type_oid, other)?,
            };
            self.exprs.push(param);
            return Ok(());
        }
        match &expr.kind {
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
            {
                self.expand_case(args, true)
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
            {
                self.expand_coalesce(args, true)
            }
            ExprKind::Var { table, attnum } => {
                if self.plan.null_extended_tables.get(*table) == Some(&true) {
                    let param = self.bind_param(type_oid::TEXT, None)?;
                    self.exprs.push(param);
                    return Ok(());
                }
                if let Some(output) = self.output(*table, *attnum)? {
                    self.tasks.push(IrTask::Expr {
                        id: output,
                        in_filter: false,
                        padded: true,
                    });
                    return Ok(());
                }
                let col = self.read_column_expr(*table, *attnum)?;
                if let Some(width) = expr.typmod.checked_sub(4).filter(|w| *w >= 0) {
                    let wrapped = self.wrap_rpad_ir(col, width)?;
                    self.exprs.push(wrapped);
                } else {
                    self.exprs.push(col);
                }
                Ok(())
            }
            ExprKind::Relabel { arg, .. } if expr.typmod < 0 => {
                self.tasks.push(IrTask::Expr {
                    id: *arg,
                    in_filter: false,
                    padded: true,
                });
                Ok(())
            }
            _ => {
                if let Some(width) = expr.typmod.checked_sub(4).filter(|w| *w >= 0) {
                    self.tasks.push(IrTask::MakeCall {
                        name: format!("{PROC_FUNCTION}874"),
                        distinct: false,
                        arity: 3,
                    });
                    self.tasks.push(IrTask::BindParam(
                        type_oid::TEXT,
                        Some(Value::Text(" ".to_owned())),
                    ));
                    self.tasks
                        .push(IrTask::BindParam(type_oid::INT4, Some(Value::Int4(width))));
                    self.tasks.push(IrTask::Expr {
                        id,
                        in_filter: false,
                        padded: false,
                    });
                    Ok(())
                } else {
                    self.expand_expr(id, false)
                }
            }
        }
    }

    fn wrap_rpad_ir(&mut self, inner: ir::IrExpr, width: i32) -> Result<ir::IrExpr, Error> {
        let width_param = self.bind_param(type_oid::INT4, Some(Value::Int4(width)))?;
        let space_param = self.bind_param(type_oid::TEXT, Some(Value::Text(" ".to_owned())))?;
        Ok(ir::IrExpr::Call {
            name: format!("{PROC_FUNCTION}874"),
            distinct: false,
            star: false,
            args: vec![inner, width_param, space_param],
        })
    }

    fn expand_case(&mut self, args: &[ExprId], padded: bool) -> Result<(), Error> {
        let pairs = args.len() >> 1;
        let mut kept: Vec<(ExprId, ExprId)> = Vec::new();
        let mut forced_else: Option<ExprId> = None;
        for i in 0..pairs {
            let Some(&cond) = args.get(i.saturating_mul(2)) else {
                return Err(Error::internal("CASE condition missing"));
            };
            let Some(&res) = args.get(i.saturating_mul(2).saturating_add(1)) else {
                return Err(Error::internal("CASE result missing"));
            };
            if let Some(cond_val) = self.folded_const(cond) {
                if matches!(cond_val, Some(Value::Bool(true))) {
                    forced_else = Some(res);
                    break;
                }
                continue;
            }
            kept.push((cond, res));
        }
        let else_id = forced_else.or_else(|| args.last().copied());
        if kept.is_empty() {
            let def = else_id.ok_or_else(|| Error::internal("CASE default missing"))?;
            self.tasks.push(IrTask::Expr {
                id: def,
                in_filter: false,
                padded,
            });
            return Ok(());
        }
        self.tasks.push(IrTask::MakeCase {
            pairs: kept.len(),
            has_else: else_id.is_some(),
        });
        if let Some(def) = else_id {
            self.tasks.push(IrTask::Expr {
                id: def,
                in_filter: false,
                padded,
            });
        }
        for &(cond, res) in kept.iter().rev() {
            self.tasks.push(IrTask::Expr {
                id: res,
                in_filter: false,
                padded,
            });
            self.tasks.push(IrTask::Expr {
                id: cond,
                in_filter: false,
                padded: false,
            });
        }
        Ok(())
    }

    fn expand_coalesce(&mut self, args: &[ExprId], padded: bool) -> Result<(), Error> {
        let mut kept: Vec<ExprId> = Vec::new();
        for &arg in args {
            if let Some(arg_val) = self.folded_const(arg) {
                if arg_val.is_some() {
                    kept.push(arg);
                    break;
                }
                continue;
            }
            kept.push(arg);
        }
        if kept.is_empty() {
            let Some(&first) = args.first() else {
                return Err(Error::internal("COALESCE has no arguments"));
            };
            self.tasks.push(IrTask::Expr {
                id: first,
                in_filter: false,
                padded,
            });
            return Ok(());
        }
        if kept.len() == 1 {
            let Some(&only) = kept.first() else {
                return Err(Error::internal("COALESCE argument missing"));
            };
            self.tasks.push(IrTask::Expr {
                id: only,
                in_filter: false,
                padded,
            });
            return Ok(());
        }
        self.tasks.push(IrTask::MakeCall {
            name: "COALESCE".to_owned(),
            distinct: false,
            arity: kept.len(),
        });
        for &arg in kept.iter().rev() {
            self.tasks.push(IrTask::Expr {
                id: arg,
                in_filter: false,
                padded,
            });
        }
        Ok(())
    }

    fn expand_bool(&mut self, args: &[ExprId], is_and: bool, in_filter: bool) -> Result<(), Error> {
        let mut flat_args: Vec<ExprId> = Vec::with_capacity(args.len());
        let mut work: Vec<ExprId> = args.iter().rev().copied().collect();
        while let Some(a) = work.pop() {
            if self.folded_const(a).is_none()
                && let ExprKind::Bool {
                    op: sub_op,
                    args: sub_args,
                } = &self.query.exprs.get(a)?.kind
                && matches!((is_and, sub_op), (true, BoolOp::And) | (false, BoolOp::Or))
            {
                work.extend(sub_args.iter().rev().copied());
            } else {
                flat_args.push(a);
            }
        }
        let mut kept: Vec<ExprId> = Vec::with_capacity(flat_args.len());
        let mut seen_null = false;
        for arg in flat_args {
            if let Some(val) = self.folded_const(arg) {
                match val {
                    Some(Value::Bool(b)) if *b != is_and => {
                        let p = self.bind_param(type_oid::BOOL, Some(Value::Bool(*b)))?;
                        self.exprs.push(p);
                        return Ok(());
                    }
                    Some(Value::Bool(_)) => {}
                    None => seen_null = true,
                    Some(_) => {
                        return Err(Error::internal("a boolean operand isn't a boolean"));
                    }
                }
            } else {
                kept.push(arg);
            }
        }
        if kept.is_empty() {
            let outcome = if seen_null {
                None
            } else {
                Some(Value::Bool(is_and))
            };
            let p = self.bind_param(type_oid::BOOL, outcome)?;
            self.exprs.push(p);
            return Ok(());
        }
        if kept.len() == 1 && !seen_null {
            let Some(&only) = kept.first() else {
                return Err(Error::internal("boolean operand missing"));
            };
            self.tasks.push(IrTask::Expr {
                id: only,
                in_filter,
                padded: false,
            });
            return Ok(());
        }
        let op = if is_and {
            ir::IrBinOp::And
        } else {
            ir::IrBinOp::Or
        };
        let short_circuit_value = !in_filter
            && kept.len() >= 2
            && !self.any_has_unlifted_agg(kept.get(1..).unwrap_or_default())?;
        if short_circuit_value {
            self.tasks.push(IrTask::MakeShortCircuitChain {
                op,
                count: kept.len(),
                append_null: seen_null,
            });
            for &arg in kept.iter().rev() {
                self.tasks.push(IrTask::Expr {
                    id: arg,
                    in_filter: false,
                    padded: false,
                });
            }
        } else {
            self.tasks.push(IrTask::MakeBoolChain {
                op,
                count: kept.len(),
                append_null: seen_null,
            });
            for &arg in kept.iter().rev() {
                self.tasks.push(IrTask::Expr {
                    id: arg,
                    in_filter,
                    padded: false,
                });
            }
        }
        Ok(())
    }

    fn expand_pg_proc_call(
        &mut self,
        function: &'static Proc,
        args: &[ExprId],
    ) -> Result<(), Error> {
        let mut name = format!("{PROC_FUNCTION}{}", function.oid);
        if function.args.iter().any(|t| coerce::is_polymorphic(*t)) {
            for arg in args {
                let type_oid = self.query.exprs.get(*arg)?.type_oid;
                name.push_str(&format!("_{type_oid}"));
            }
        }
        let pad_bpchar = matches!(function.oid, 1631 | 1632 | 1660 | 1661);
        self.tasks.push(IrTask::MakeCall {
            name,
            distinct: false,
            arity: args.len(),
        });
        for (i, &arg) in args.iter().enumerate().rev() {
            let padded =
                i == 0 && pad_bpchar && self.query.exprs.get(arg)?.type_oid == type_oid::BPCHAR;
            self.tasks.push(IrTask::Expr {
                id: arg,
                in_filter: false,
                padded,
            });
        }
        Ok(())
    }

    fn expand_scalar_array_op(
        &mut self,
        function: &'static Proc,
        use_or: bool,
        left: ExprId,
        right: ExprId,
        location: i32,
    ) -> Result<(), Error> {
        let right_is_const = self.constant.get(right.index()) == Some(&true);
        if !right_is_const && let ExprKind::Array { elements } = &self.query.exprs.get(right)?.kind
        {
            let cur_tables = self
                .block_tables
                .last()
                .map(Vec::as_slice)
                .unwrap_or_default();
            let mut has_current_var = false;
            for &elem in elements {
                if expr_has_var_in(self.query, elem, cur_tables)? {
                    has_current_var = true;
                    break;
                }
            }
            if !has_current_var {
                let plain_op = ir_comparison(function.src);
                let callable = plain_op.is_some()
                    || (func::has_body(function) && !session_dependent(function.src));
                if !callable {
                    return Err(Error::unsupported(&format!(
                        "op ANY/ALL (array) of function {} over this expression",
                        function.name
                    ))
                    .at(location));
                }
                let mut guard_exprs: Vec<ExprId> = Vec::new();
                if self.folded_const(left).is_none() && !self.table_column(left)? {
                    guard_exprs.push(left);
                }
                for &elem in elements {
                    if self.folded_const(elem).is_none() {
                        guard_exprs.push(elem);
                    }
                }
                let mut tasks: Vec<IrTask> = Vec::new();
                let guard_count = guard_exprs.len();
                for g in guard_exprs {
                    tasks.push(IrTask::Expr {
                        id: g,
                        in_filter: false,
                        padded: false,
                    });
                }
                if elements.is_empty() {
                    let b = self.bind_param(type_oid::BOOL, Some(Value::Bool(!use_or)))?;
                    tasks.push(IrTask::PushExpr(b));
                } else if matches!(
                    (plain_op, use_or),
                    (Some((ir::IrBinOp::Eq, false)), true)
                        | (Some((ir::IrBinOp::Ne, false)), false)
                ) || (matches!(
                    (plain_op, use_or),
                    (Some((ir::IrBinOp::Eq, true)), true) | (Some((ir::IrBinOp::Ne, true)), false)
                ) && self.plain(left)
                    && elements.iter().all(|&e| self.plain(e)))
                {
                    tasks.push(IrTask::Expr {
                        id: left,
                        in_filter: false,
                        padded: false,
                    });
                    for &elem in elements {
                        tasks.push(IrTask::Expr {
                            id: elem,
                            in_filter: false,
                            padded: false,
                        });
                    }
                    tasks.push(IrTask::MakeInList {
                        not: !use_or,
                        rhs_len: elements.len(),
                    });
                } else {
                    let comb = if use_or {
                        ir::IrBinOp::Or
                    } else {
                        ir::IrBinOp::And
                    };
                    for &elem in elements {
                        match plain_op {
                            Some((op, needs_plain))
                                if !needs_plain || (self.plain(left) && self.plain(elem)) =>
                            {
                                tasks.push(IrTask::Expr {
                                    id: left,
                                    in_filter: false,
                                    padded: false,
                                });
                                tasks.push(IrTask::Expr {
                                    id: elem,
                                    in_filter: false,
                                    padded: false,
                                });
                                tasks.push(IrTask::MakeBinary(op));
                            }
                            _ => {
                                let mut name = format!("{PROC_FUNCTION}{}", function.oid);
                                if function.args.iter().any(|t| coerce::is_polymorphic(*t)) {
                                    for a in [left, elem] {
                                        let oid = self.query.exprs.get(a)?.type_oid;
                                        name.push_str(&format!("_{oid}"));
                                    }
                                }
                                tasks.push(IrTask::Expr {
                                    id: left,
                                    in_filter: false,
                                    padded: false,
                                });
                                tasks.push(IrTask::Expr {
                                    id: elem,
                                    in_filter: false,
                                    padded: false,
                                });
                                tasks.push(IrTask::MakeCall {
                                    name,
                                    distinct: false,
                                    arity: 2,
                                });
                            }
                        }
                    }
                    if elements.len() > 1 {
                        tasks.push(IrTask::MakeBoolChain {
                            op: comb,
                            count: elements.len(),
                            append_null: false,
                        });
                    }
                }
                if guard_count > 0 {
                    tasks.push(IrTask::MakeGuardWrap { guard_count });
                }
                for t in tasks.into_iter().rev() {
                    self.tasks.push(t);
                }
                return Ok(());
            }
        }
        let column = self.table_column(left)?;
        let Some((op, needs_plain)) = ir_comparison(function.src).filter(|_| column) else {
            return Err(Error::unsupported(&format!(
                "op ANY/ALL (array) of function {} over this expression",
                function.name
            ))
            .at(location));
        };
        let trim_left = needs_plain && !self.plain(left);
        if !right_is_const {
            return Err(
                Error::unsupported("op ANY/ALL (array) of an array over a column").at(location),
            );
        }
        let element =
            coerce::element_type(coerce::base_type(self.query.exprs.get(right)?.type_oid));
        let array = match self.value(right)? {
            None => {
                let p = self.bind_param(type_oid::BOOL, None)?;
                self.exprs.push(p);
                return Ok(());
            }
            Some(Value::Array(array)) => array,
            Some(_) => return Err(Error::internal("the array of op ANY/ALL isn't one")),
        };
        let mut null = false;
        let mut sorted: Vec<(Key, Value)> = Vec::with_capacity(array.elements.len());
        for value in array.elements {
            match value {
                Some(value) => sorted.push((key(element, &value)?, value)),
                None => null = true,
            }
        }
        sorted.sort_by(|a, b| a.0.cmp(&b.0));
        sorted.dedup_by(|a, b| a.0 == b.0);
        let (Some((_, smallest)), Some((_, largest))) = (sorted.first(), sorted.last()) else {
            let outcome = if null {
                None
            } else {
                Some(Value::Bool(!use_or))
            };
            let p = self.bind_param(type_oid::BOOL, outcome)?;
            self.exprs.push(p);
            return Ok(());
        };
        let (smallest, largest, several) = (smallest.clone(), largest.clone(), sorted.len() > 1);
        let pivot = match (op, use_or) {
            (ir::IrBinOp::Eq, true) | (ir::IrBinOp::Ne, false) => {
                let mut rhs_params =
                    Vec::with_capacity(sorted.len().saturating_add(usize::from(null)));
                for (_, value) in sorted {
                    rhs_params.push(self.bind_param(element, Some(value))?);
                }
                if null {
                    rhs_params.push(self.bind_param(element, None)?);
                }
                self.tasks.push(IrTask::MakeInList {
                    not: !use_or,
                    rhs_len: rhs_params.len(),
                });
                for p in rhs_params.into_iter().rev() {
                    self.tasks.push(IrTask::PushExpr(p));
                }
                if trim_left {
                    self.tasks.push(IrTask::MakeCall {
                        name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
                        distinct: false,
                        arity: 1,
                    });
                }
                self.tasks.push(IrTask::Expr {
                    id: left,
                    in_filter: false,
                    padded: false,
                });
                return Ok(());
            }
            (ir::IrBinOp::Ne, true) | (ir::IrBinOp::Eq, false) if several => {
                let null_param = self.bind_param(type_oid::BOOL, None)?;
                let comb = if use_or {
                    ir::IrBinOp::Or
                } else {
                    ir::IrBinOp::And
                };
                self.tasks.push(IrTask::MakeBinary(comb));
                self.tasks.push(IrTask::PushExpr(null_param));
                self.tasks.push(IrTask::MakeIsNull(use_or));
                self.tasks.push(IrTask::Expr {
                    id: left,
                    in_filter: false,
                    padded: false,
                });
                return Ok(());
            }
            (ir::IrBinOp::Ne | ir::IrBinOp::Eq, _) => smallest,
            (ir::IrBinOp::Lt | ir::IrBinOp::Le, true)
            | (ir::IrBinOp::Gt | ir::IrBinOp::Ge, false) => largest,
            _ => smallest,
        };
        let pivot_param = self.bind_param(element, Some(pivot))?;
        if null {
            let null_param = self.bind_param(type_oid::BOOL, None)?;
            let comb = if use_or {
                ir::IrBinOp::Or
            } else {
                ir::IrBinOp::And
            };
            self.tasks.push(IrTask::MakeBinary(comb));
            self.tasks.push(IrTask::PushExpr(null_param));
        }
        self.tasks.push(IrTask::MakeBinary(op));
        self.tasks.push(IrTask::PushExpr(pivot_param));
        if trim_left {
            self.tasks.push(IrTask::MakeCall {
                name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
                distinct: false,
                arity: 1,
            });
        }
        self.tasks.push(IrTask::Expr {
            id: left,
            in_filter: false,
            padded: false,
        });
        Ok(())
    }
}

enum IrLiftedHit {
    Column {
        table: String,
        col: String,
    },
    CorrelatedAgg {
        owner_qid: usize,
        from: Option<usize>,
        filter: Option<ExprId>,
    },
}

fn scalar_select(expr: ir::IrExpr) -> ir::IrSelect {
    ir::IrSelect {
        with: None,
        distinct: false,
        columns: vec![ir::IrResultCol { expr, alias: None }],
        from: None,
        where_clause: None,
        group_by: Vec::new(),
        having: None,
        union_all: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    }
}

fn empty_select_with_cols(names: &[&str]) -> ir::IrSelect {
    ir::IrSelect {
        with: None,
        distinct: false,
        columns: names
            .iter()
            .map(|&n| ir::IrResultCol {
                expr: ir::IrExpr::Null,
                alias: Some(n.to_owned()),
            })
            .collect(),
        from: None,
        where_clause: Some(Box::new(ir::IrExpr::Int(0))),
        group_by: Vec::new(),
        having: None,
        union_all: Vec::new(),
        order_by: Vec::new(),
        limit: None,
        offset: None,
    }
}

fn bpchar_trim_call(arg: ir::IrExpr) -> ir::IrExpr {
    ir::IrExpr::Call {
        name: format!("{PROC_FUNCTION}{BPCHAR_TRIM_OID}"),
        distinct: false,
        star: false,
        args: vec![arg],
    }
}

fn count_star_ge_zero() -> ir::IrExpr {
    ir::IrExpr::Binary {
        left: Box::new(ir::IrExpr::Call {
            name: "count".to_owned(),
            distinct: false,
            star: true,
            args: Vec::new(),
        }),
        op: ir::IrBinOp::Ge,
        right: Box::new(ir::IrExpr::Int(0)),
    }
}

fn chain_and(conds: Vec<ir::IrExpr>) -> Option<ir::IrExpr> {
    let mut iter = conds.into_iter();
    let mut acc = iter.next()?;
    for next in iter {
        acc = ir::IrExpr::Binary {
            left: Box::new(acc),
            op: ir::IrBinOp::And,
            right: Box::new(next),
        };
    }
    Some(acc)
}

fn lower_ir_impl(
    query: &Query,
    session: &Session<'_>,
    params: &[Option<Value>],
) -> Result<ir::LoweredIr, Error> {
    if query.command == Command::Select && query.targets.iter().all(|target| target.junk) {
        return Err(Error::unsupported("a SELECT of no columns"));
    }
    if query.command == Command::Update
        && let Some(filter) = query.filter
        && let Some(sub_id) = query.exprs.first(
            filter,
            |e| {
                matches!(
                    &e.kind,
                    ExprKind::Func { function, .. } if crate::expr::is_sublink_proc(function)
                )
            },
            |_, _| Ok(false),
        )?
    {
        return Err(Error::unsupported("a subquery in an UPDATE's WHERE clause")
            .at(query.exprs.get(sub_id)?.location));
    }
    let read = query
        .joins
        .iter()
        .filter(|join| match join {
            Join::Table(at) => query.tables.get(*at).is_some_and(|t| t.outputs.is_none()),
            Join::Of { .. } => false,
        })
        .count();
    let names = InternalNames::for_query(query, session);
    let aliased = read > 1 || !query.exprs.subqueries.is_empty() || !query.exprs.ctes.is_empty();
    let constant = query.exprs.constant();
    let folded = query.exprs.folded();
    let check_target = match query.command {
        Command::Update => {
            let target_idx = query
                .exprs
                .result_relation
                .ok_or_else(|| Error::internal("a statement has no table to assign to"))?;
            let target_oid = query
                .tables
                .get(target_idx)
                .ok_or_else(|| Error::internal("a table of the statement's is missing"))?
                .oid;
            Some((target_idx, target_oid))
        }
        Command::Insert => {
            if let Some(oc) = query.exprs.on_conflict.as_ref()
                && matches!(oc.action, OnConflictAction::Update { .. })
                && (query.exprs.values_width > 0 || query.from.is_some())
            {
                let target_idx = query
                    .exprs
                    .result_relation
                    .ok_or_else(|| Error::internal("a statement has no table to assign to"))?;
                let target_oid = query
                    .tables
                    .get(target_idx)
                    .ok_or_else(|| Error::internal("a table of the statement's is missing"))?
                    .oid;
                Some((target_idx, target_oid))
            } else {
                None
            }
        }
        Command::Select | Command::Delete => None,
    };
    let plan = plan_statement(query, session, params, &constant, &folded, check_target)?;
    let mut snapshot_cte = None;
    if plan.reads_target {
        match query.command {
            Command::Update => {
                if let Some((target_idx, target_oid)) = check_target {
                    snapshot_cte = Some(SnapshotCte {
                        name: names.snapshot_name.clone(),
                        target_oid,
                        target_idx,
                    });
                }
            }
            Command::Insert => {
                return Err(Error::unsupported(
                    "a subquery reading the target table in a multi-row INSERT ... ON CONFLICT DO UPDATE",
                ));
            }
            Command::Select | Command::Delete => {}
        }
    }
    let rowid_alias = match query.locking {
        Some(locking) => {
            let lock_table = query
                .tables
                .get(locking.table)
                .ok_or_else(|| Error::internal("a table of the statement's is missing"))?;
            Some(unshadowed_rowid_alias(lock_table)?)
        }
        None => None,
    };
    let mut top_tables = tables_in_from(query, query.from)?;
    if let Some(t) = query.exprs.result_relation
        && !top_tables.contains(&t)
    {
        top_tables.push(t);
    }
    if let Some(t) = query.exprs.excluded_table
        && !top_tables.contains(&t)
    {
        top_tables.push(t);
    }
    let mut builder = IrBuilder {
        query,
        session,
        params,
        constant,
        folded,
        plan: &plan,
        aliased: aliased || snapshot_cte.is_some(),
        cte_names: names.cte_names.clone(),
        series_name: names.series_name.clone(),
        upsert_target_alias: names.upsert_target_alias.clone(),
        lifted_alias: names.lifted_alias.clone(),
        snapshot_cte,
        row_lock_table: None,
        rowid_alias,
        lifted_plans: Vec::new(),
        suspended_lifted: Vec::new(),
        block_tables: vec![top_tables],
        binds: Vec::new(),
        bound: vec![0; query.exprs.iter().count()],
        in_upsert_update: false,
        tasks: Vec::new(),
        exprs: Vec::new(),
        selects: Vec::new(),
        froms: Vec::new(),
        withs: Vec::new(),
    };

    if query.command == Command::Select
        && query.locking.is_none()
        && builder.eval_limit_opt(query.limit)? == Some(0)
    {
        let count = query.targets.iter().filter(|t| !t.junk).count();
        let columns = (0..count)
            .map(|_| ir::IrResultCol {
                expr: ir::IrExpr::Null,
                alias: None,
            })
            .collect();
        return Ok(ir::LoweredIr {
            stmt: ir::IrStmt::Select(ir::IrSelect {
                with: None,
                distinct: false,
                columns,
                from: None,
                where_clause: Some(Box::new(ir::IrExpr::Int(0))),
                group_by: Vec::new(),
                having: None,
                union_all: Vec::new(),
                order_by: Vec::new(),
                limit: None,
                offset: None,
            }),
            binds: builder.binds,
            fields: Vec::new(),
            lock: None,
        });
    }

    let top_with = builder.build_top_with()?;
    let mut lock = None;
    let stmt = match query.command {
        Command::Select => {
            let mut select = builder.eval_select_ir(IrSelectSpec::Top)?;
            select.with = top_with;
            if let (Some(locking), Some(rid)) = (query.locking, rowid_alias) {
                let limit = builder.eval_limit_opt(query.limit)?;
                lock = Some(Box::new(build_row_lock_ir(RowLockCtx {
                    query,
                    session,
                    params,
                    locking,
                    rowid_alias: rid,
                    limit,
                    names: &names,
                    plan: &plan,
                    aliased: builder.aliased,
                })?));
            }
            ir::IrStmt::Select(select)
        }
        Command::Update => {
            let target_idx = builder.assigned_table_idx()?;
            let table_name = builder.raw_table_name(builder.table(target_idx)?)?;
            let alias = if builder.aliased {
                Some(builder.table_alias(target_idx))
            } else {
                None
            };
            let snap_probe = builder.snapshot_cte.as_ref().map(|s| s.name.clone());
            let mut sets = Vec::new();
            for (set_idx, target) in query.targets.iter().filter(|t| !t.junk).enumerate() {
                let col_name = builder.assigned_column(target.attnum)?;
                let val_expr = if set_idx == 0
                    && let Some(snap_name) = snap_probe.clone()
                {
                    builder.tasks.push(IrTask::MakeSnapshotProbe { snap_name });
                    builder.tasks.push(IrTask::Expr {
                        id: target.expr,
                        in_filter: false,
                        padded: false,
                    });
                    builder.run_tasks()?;
                    builder.pop_expr()?
                } else {
                    builder.eval_expr_ir(target.expr, false, false)?
                };
                sets.push((col_name, val_expr));
            }
            let where_clause = match query.filter {
                Some(f) => Some(builder.eval_expr_ir(f, true, false)?),
                None => None,
            };
            ir::IrStmt::Update(ir::IrUpdate {
                with: top_with,
                table: table_name,
                alias,
                sets,
                where_clause,
                returning: Vec::new(),
            })
        }
        Command::Delete => {
            let target_idx = builder.assigned_table_idx()?;
            let table_name = builder.raw_table_name(builder.table(target_idx)?)?;
            let alias = if builder.aliased {
                Some(builder.table_alias(target_idx))
            } else {
                None
            };
            let where_clause = match query.filter {
                Some(f) => Some(builder.eval_expr_ir(f, true, false)?),
                None => None,
            };
            ir::IrStmt::Delete(ir::IrDelete {
                with: top_with,
                table: table_name,
                alias,
                where_clause,
            })
        }
        Command::Insert => {
            let target_idx = builder.assigned_table_idx()?;
            let table_name = builder.raw_table_name(builder.table(target_idx)?)?;
            let has_do_update = matches!(
                query.exprs.on_conflict.as_ref().map(|oc| &oc.action),
                Some(OnConflictAction::Update { .. })
            );
            let alias = if has_do_update {
                Some(builder.upsert_target_alias.clone())
            } else {
                None
            };
            let mut columns = Vec::new();
            for target in query.targets.iter().filter(|t| !t.junk) {
                columns.push(builder.assigned_column(target.attnum)?);
            }
            let source = if query.from.is_none() {
                if query.exprs.values_width > 0 {
                    let mut rows = Vec::new();
                    for row in query.targets.chunks(query.exprs.values_width) {
                        let mut vals = Vec::with_capacity(row.len());
                        for target in row {
                            vals.push(builder.eval_expr_ir(target.expr, false, false)?);
                        }
                        rows.push(vals);
                    }
                    ir::IrInsertSource::Values(rows)
                } else {
                    let mut row = Vec::new();
                    for target in query.targets.iter().filter(|t| !t.junk) {
                        row.push(builder.eval_expr_ir(target.expr, false, false)?);
                    }
                    ir::IrInsertSource::Values(vec![row])
                }
            } else {
                let mut select_cols = Vec::new();
                for target in query.targets.iter().filter(|t| !t.junk) {
                    select_cols.push(ir::IrResultCol {
                        expr: builder.eval_expr_ir(target.expr, false, false)?,
                        alias: None,
                    });
                }
                let flat = builder.flatten_from(query.from)?;
                let mut pulled = flat.as_ref().map_or_else(Vec::new, |f| f.pulled.clone());
                let from = if flat.is_some() {
                    let mut f_tasks = Vec::new();
                    builder.push_from_tasks(flat, &mut f_tasks)?;
                    for t in f_tasks.into_iter().rev() {
                        builder.tasks.push(t);
                    }
                    builder.run_tasks()?;
                    builder.pop_from()?
                } else {
                    None
                };
                pulled.extend(query.filter);
                let mut wheres = Vec::with_capacity(pulled.len());
                for cond in pulled {
                    wheres.push(builder.eval_expr_ir(cond, true, false)?);
                }
                ir::IrInsertSource::Select(Box::new(ir::IrSelect {
                    with: None,
                    distinct: false,
                    columns: select_cols,
                    from,
                    where_clause: chain_and(wheres).map(Box::new),
                    group_by: Vec::new(),
                    having: None,
                    union_all: Vec::new(),
                    order_by: Vec::new(),
                    limit: None,
                    offset: None,
                }))
            };
            let on_conflict = if let Some(oc) = query.exprs.on_conflict.as_ref() {
                let arbiter_where = if let Some(w) = oc.arbiter_where {
                    if has_do_update {
                        builder.in_upsert_update = true;
                    }
                    let expr = builder.eval_expr_ir(w, true, false)?;
                    if has_do_update {
                        builder.in_upsert_update = false;
                    }
                    Some(expr)
                } else {
                    None
                };
                let action = match &oc.action {
                    OnConflictAction::Nothing => ir::IrOnConflictAction::Nothing,
                    OnConflictAction::Update {
                        targets,
                        where_clause,
                    } => {
                        builder.in_upsert_update = true;
                        let mut sets = Vec::with_capacity(targets.len());
                        for target in targets {
                            let col = builder.assigned_column(target.attnum)?;
                            let val = builder.eval_expr_ir(target.expr, false, false)?;
                            sets.push((col, val));
                        }
                        let w_expr = match where_clause {
                            Some(w) => Some(builder.eval_expr_ir(*w, true, false)?),
                            None => None,
                        };
                        builder.in_upsert_update = false;
                        ir::IrOnConflictAction::Update {
                            sets,
                            where_clause: w_expr,
                        }
                    }
                };
                Some(ir::IrOnConflict {
                    arbiter_cols: oc.arbiter_cols.clone(),
                    arbiter_where,
                    action,
                })
            } else {
                None
            };
            ir::IrStmt::Insert(ir::IrInsert {
                with: top_with,
                table: table_name,
                alias,
                columns,
                source,
                on_conflict,
            })
        }
    };
    Ok(ir::LoweredIr {
        stmt,
        binds: builder.binds,
        fields: Vec::new(),
        lock,
    })
}

fn build_row_lock_ir(ctx: RowLockCtx<'_>) -> Result<ir::IrRowLock, Error> {
    let RowLockCtx {
        query,
        session,
        params,
        locking,
        rowid_alias,
        limit,
        names,
        plan,
        aliased,
    } = ctx;
    if let Some(filter) = query.filter
        && let Some(sub_id) = query.exprs.first(
            filter,
            |e| {
                matches!(
                    &e.kind,
                    ExprKind::Func { function, .. } if crate::expr::is_sublink_proc(function)
                )
            },
            |_, _| Ok(false),
        )?
    {
        return Err(
            Error::unsupported("a subquery in a SELECT ... FOR UPDATE's WHERE clause")
                .at(query.exprs.get(sub_id)?.location),
        );
    }
    let lock_table = query
        .tables
        .get(locking.table)
        .ok_or_else(|| Error::internal("a table of the statement's is missing"))?;
    let (_, relation) = session
        .relations
        .name(lock_table.oid)
        .ok_or_else(|| Error::internal("the statement's table is missing"))?;
    let mut builder = IrBuilder {
        query,
        session,
        params,
        constant: query.exprs.constant(),
        folded: query.exprs.folded(),
        plan,
        aliased,
        cte_names: names.cte_names.clone(),
        series_name: names.series_name.clone(),
        upsert_target_alias: names.upsert_target_alias.clone(),
        lifted_alias: names.lifted_alias.clone(),
        snapshot_cte: None,
        row_lock_table: Some((locking.table, relation.clone())),
        rowid_alias: Some(rowid_alias),
        lifted_plans: Vec::new(),
        suspended_lifted: Vec::new(),
        block_tables: vec![tables_in_from(query, query.from)?],
        binds: Vec::new(),
        bound: vec![0; query.exprs.iter().count()],
        in_upsert_update: false,
        tasks: Vec::new(),
        exprs: Vec::new(),
        selects: Vec::new(),
        froms: Vec::new(),
        withs: Vec::new(),
    };
    let top_with = builder.build_top_with()?;
    let mut where_terms = Vec::new();
    if let Some(filter) = query.filter {
        let f_expr = builder.eval_expr_ir(filter, true, false)?;
        where_terms.push(ir::IrExpr::Binary {
            left: Box::new(f_expr),
            op: ir::IrBinOp::Is,
            right: Box::new(ir::IrExpr::Bool(true)),
        });
    }
    // Lower RETURNING before numbering `?{rowid}` so `rowid` is always the final bind parameter.
    let mut returning = Vec::new();
    for target in query.targets.iter().filter(|t| !t.junk) {
        let padded = builder.is_unconstrained_bpchar(target.expr);
        returning.push(ir::IrResultCol {
            expr: builder.eval_expr_ir(target.expr, false, padded)?,
            alias: None,
        });
    }
    let rowid_idx = builder
        .binds
        .len()
        .checked_add(1)
        .and_then(|n| u32::try_from(n).ok())
        .ok_or_else(|| Error::internal("a statement has too many parameters"))?;
    let rowid_col = || ir::IrExpr::Column {
        table: None,
        name: rowid_alias.to_owned(),
    };
    where_terms.push(ir::IrExpr::Binary {
        left: Box::new(rowid_col()),
        op: ir::IrBinOp::Ge,
        right: Box::new(ir::IrExpr::Param(rowid_idx)),
    });
    where_terms.push(ir::IrExpr::Binary {
        left: Box::new(rowid_col()),
        op: ir::IrBinOp::Le,
        right: Box::new(ir::IrExpr::Param(rowid_idx)),
    });
    let stmt = ir::IrStmt::Update(ir::IrUpdate {
        with: top_with,
        table: relation.clone(),
        alias: None,
        sets: vec![(rowid_alias.to_owned(), rowid_col())],
        where_clause: chain_and(where_terms),
        returning,
    });
    Ok(ir::IrRowLock {
        stmt,
        binds: builder.binds,
        limit,
        strength: locking.strength,
        wait: locking.wait,
        relation,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Column, Relations, analyze};
    use amphora_pg_catalog::SearchPath;
    use amphora_pg_parser::gram;

    struct Accounts;

    impl Relations for Accounts {
        fn namespace(&self, name: &str) -> Option<u32> {
            match name {
                "pg_catalog" => Some(amphora_pg_catalog::PG_CATALOG_NAMESPACE),
                "public" => Some(2200),
                _ => None,
            }
        }

        fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
            match (namespace, name) {
                (2200, "pgbench_accounts") => Some(16384),
                (2200, "notes") => Some(16385),
                _ => None,
            }
        }

        fn name(&self, oid: u32) -> Option<(u32, String)> {
            match oid {
                16384 => Some((2200, "pgbench_accounts".to_owned())),
                16385 => Some((2200, "notes".to_owned())),
                _ => None,
            }
        }

        fn namespace_name(&self, oid: u32) -> Option<String> {
            (oid == 2200).then(|| "public".to_owned())
        }

        fn columns(&self, oid: u32) -> Vec<Column> {
            let columns: &[(&str, u32)] = if oid == 16385 {
                &[("id", type_oid::INT4), ("vc", type_oid::VARCHAR)]
            } else {
                &[("aid", type_oid::INT4), ("abalance", type_oid::INT4)]
            };
            columns
                .iter()
                .map(|(name, type_oid)| Column {
                    name: (*name).to_owned(),
                    type_oid: *type_oid,
                    typmod: -1,
                    not_null: matches!(*name, "aid" | "id"),
                })
                .collect()
        }
    }

    fn lowered(sql: &str) -> Result<Lowered, Error> {
        let zone = crate::tz::time_zone("UTC").unwrap();
        let path = SearchPath::new(&["public"], "postgres", None, |name| {
            Accounts.namespace(name)
        });
        let session = Session {
            path: &path,
            relations: &Accounts,
            time_zone: &zone,
            now: Some(7),
        };
        let (tree, statements) = gram::parse(sql.as_bytes()).unwrap();
        let query = analyze(&tree, statements[0], &session, &[])?;
        lower(&query, &session, &[])
    }

    /// The relations of a database that does or doesn't replay another server's log.
    struct Recovering(bool);

    impl Relations for Recovering {
        fn namespace(&self, name: &str) -> Option<u32> {
            Accounts.namespace(name)
        }
        fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
            Accounts.relation(namespace, name)
        }
        fn name(&self, oid: u32) -> Option<(u32, String)> {
            Accounts.name(oid)
        }
        fn namespace_name(&self, oid: u32) -> Option<String> {
            Accounts.namespace_name(oid)
        }
        fn columns(&self, oid: u32) -> Vec<Column> {
            Accounts.columns(oid)
        }
        fn in_recovery(&self) -> bool {
            self.0
        }
    }

    /// AC-PG.1.3 (libpq's `target_session_attrs` asks `SELECT pg_catalog.pg_is_in_recovery()` of a
    /// server, fe-connect.c:4466-4496): `pg_is_in_recovery()`, bare or schema-qualified, is computed
    /// from the session's database each time it is lowered, never folded as if immutable. Expect
    /// `true` where that database replays another server's log, `false` where it doesn't, and the
    /// one-row result typed `boolean`.
    #[test]
    fn pg_is_in_recovery_answers_what_the_sessions_database_is_each_time_it_runs() {
        let zone = crate::tz::time_zone("UTC").unwrap();
        let path = SearchPath::new(&["public"], "postgres", None, |name| {
            Accounts.namespace(name)
        });
        for sql in [
            "SELECT pg_is_in_recovery()",
            "SELECT pg_catalog.pg_is_in_recovery()",
        ] {
            for recovering in [false, true, false] {
                let relations = Recovering(recovering);
                let session = Session {
                    path: &path,
                    relations: &relations,
                    time_zone: &zone,
                    now: Some(7),
                };
                let (tree, statements) = gram::parse(sql.as_bytes()).unwrap();
                let query = analyze(&tree, statements[0], &session, &[]).unwrap();
                let got = lower(&query, &session, &[]).unwrap();
                assert_eq!(
                    got.binds,
                    [(type_oid::BOOL, Some(Value::Bool(recovering)))],
                    "{sql} in recovery {recovering}"
                );
                assert_eq!(got.fields.len(), 1, "{sql}");
                assert_eq!(got.fields[0].type_oid, type_oid::BOOL, "{sql}");
                assert_eq!(got.fields[0].name, "pg_is_in_recovery", "{sql}");
            }
        }
    }

    /// T-PG.9.2: TPC-B's account update lowers to the engine's update, its key compared by the engine,
    /// its sum by int4pl, so 22003 is raised where 19 raises it.
    #[test]
    fn t_pg_9_2_an_update_of_a_sum_calls_int4pl_over_the_column() {
        let got =
            lowered("UPDATE pgbench_accounts SET abalance = abalance + 5 WHERE aid = 3").unwrap();
        assert_eq!(
            got.sql,
            "UPDATE \"pgbench_accounts\" SET \"abalance\" = pg_proc_177(\"abalance\", ?1) WHERE (\"aid\" = ?2)"
        );
        assert_eq!(
            got.binds,
            [
                (type_oid::INT4, Some(Value::Int4(5))),
                (type_oid::INT4, Some(Value::Int4(3)))
            ]
        );
    }

    /// T-PG.9.2: a constant's value is computed once, and refuses with 19's SQLSTATE.
    #[test]
    fn t_pg_9_2_a_constant_is_computed_and_bound() {
        let got = lowered("SELECT 1 + 2, abalance FROM pgbench_accounts").unwrap();
        assert_eq!(got.sql, "SELECT ?1, \"abalance\" FROM \"pgbench_accounts\"");
        assert_eq!(got.binds, [(type_oid::INT4, Some(Value::Int4(3)))]);
        let refused = lowered("SELECT 1 / 0").unwrap_err();
        assert_eq!(refused.sqlstate, crate::sqlstate::DIVISION_BY_ZERO);
    }

    /// T-PG.9.2: the forms of UPDATE the grammar's DELETE port also reaches. With no WHERE every
    /// row is updated; ONLY and an alias name the same table (there is no inheritance), and once
    /// aliased the table's own name no longer reaches it (errorMissingRTE's 42P01).
    #[test]
    fn t_pg_9_2_an_update_without_where_or_through_only_and_an_alias() {
        let every = lowered("UPDATE pgbench_accounts SET abalance = 0").unwrap();
        assert_eq!(
            every.sql,
            "UPDATE \"pgbench_accounts\" SET \"abalance\" = ?1"
        );
        assert_eq!(every.binds, [(type_oid::INT4, Some(Value::Int4(0)))]);
        let aliased =
            lowered("UPDATE ONLY pgbench_accounts AS a SET abalance = 0 WHERE a.aid = 3").unwrap();
        assert_eq!(
            aliased.sql,
            "UPDATE \"pgbench_accounts\" SET \"abalance\" = ?1 WHERE (\"aid\" = ?2)"
        );
        assert_eq!(
            aliased.binds,
            [
                (type_oid::INT4, Some(Value::Int4(0))),
                (type_oid::INT4, Some(Value::Int4(3)))
            ]
        );
        let hidden =
            lowered("UPDATE pgbench_accounts a SET abalance = 0 WHERE pgbench_accounts.aid = 3")
                .unwrap_err();
        assert_eq!(hidden.sqlstate, crate::sqlstate::UNDEFINED_TABLE);
    }

    /// T-PG.9.2: DELETE lowers to the engine's DELETE of the same table: every row with no WHERE;
    /// ONLY, an alias and a qualified name name the same table; a `$1` compares as the type
    /// analysis gave it; once aliased the table's own name no longer reaches it (42P01); and
    /// a column that isn't there is 42703.
    #[test]
    fn t_pg_9_2_a_delete_lowers_with_or_without_where_alias_qualified_name_and_parameter() {
        let every = lowered("DELETE FROM pgbench_accounts").unwrap();
        assert_eq!(every.sql, "DELETE FROM \"pgbench_accounts\"");
        assert!(every.binds.is_empty());
        assert!(every.fields.is_empty());
        for sql in [
            "DELETE FROM ONLY pgbench_accounts AS a WHERE a.aid = 3",
            "DELETE FROM public.pgbench_accounts WHERE aid = 3",
        ] {
            let one = lowered(sql).unwrap();
            assert_eq!(
                one.sql, "DELETE FROM \"pgbench_accounts\" WHERE (\"aid\" = ?1)",
                "{sql}"
            );
            assert_eq!(one.binds, [(type_oid::INT4, Some(Value::Int4(3)))], "{sql}");
        }

        let zone = crate::tz::time_zone("UTC").unwrap();
        let path = SearchPath::new(&["public"], "postgres", None, |name| {
            Accounts.namespace(name)
        });
        let session = Session {
            path: &path,
            relations: &Accounts,
            time_zone: &zone,
            now: Some(7),
        };
        let (tree, statements) =
            gram::parse(b"DELETE FROM pgbench_accounts WHERE aid = $1").unwrap();
        let query = analyze(&tree, statements[0], &session, &[]).unwrap();
        assert_eq!(query.command, Command::Delete);
        assert_eq!(query.params, [type_oid::INT4]);
        let bound = lower(&query, &session, &[Some(Value::Int4(5))]).unwrap();
        assert_eq!(
            bound.sql,
            "DELETE FROM \"pgbench_accounts\" WHERE (\"aid\" = ?1)"
        );
        assert_eq!(bound.binds, [(type_oid::INT4, Some(Value::Int4(5)))]);

        let hidden =
            lowered("DELETE FROM pgbench_accounts a WHERE pgbench_accounts.aid = 3").unwrap_err();
        assert_eq!(hidden.sqlstate, crate::sqlstate::UNDEFINED_TABLE);
        let missing = lowered("DELETE FROM pgbench_accounts WHERE nope = 3").unwrap_err();
        assert_eq!(missing.sqlstate, crate::sqlstate::UNDEFINED_COLUMN);
    }
    /// The statement `sql` lowered with its parameters' values `params`, and the types analysis gave them.
    fn bound(sql: &str, params: &[Option<Value>]) -> Result<(Lowered, Vec<u32>), Error> {
        let zone = crate::tz::time_zone("UTC").unwrap();
        let path = SearchPath::new(&["public"], "postgres", None, |name| {
            Accounts.namespace(name)
        });
        let session = Session {
            path: &path,
            relations: &Accounts,
            time_zone: &zone,
            now: Some(7),
        };
        let (tree, statements) = gram::parse(sql.as_bytes()).unwrap();
        let query = analyze(&tree, statements[0], &session, &[])?;
        Ok((lower(&query, &session, params)?, query.params))
    }

    fn int4s(values: &[Option<i32>]) -> Value {
        let length = i32::try_from(values.len()).unwrap();
        Value::Array(crate::array::Array {
            element: type_oid::INT4,
            dimensions: if values.is_empty() {
                Vec::new()
            } else {
                vec![crate::array::Dimension { lower: 1, length }]
            },
            elements: values.iter().map(|v| v.map(Value::Int4)).collect(),
        })
    }

    /// T-PG.9.2: op ANY/ALL (array) of constants is computed as `ExecEvalScalarArrayOp` (REL_19_0
    /// execExprInterp.c) computes it: a NULL array is NULL; an empty one FALSE for ANY and TRUE for
    /// ALL, whatever the scalar; a NULL scalar of a non-empty array NULL; a NULL element NULL unless
    /// another element decides. Each expected value is 19's, worked by hand from that loop.
    #[test]
    fn t_pg_9_2_any_and_all_of_constants_answer_19s_truth_table() {
        let cases: [(&str, Option<bool>); 18] = [
            ("1 = ANY('{1,NULL}'::int4[])", Some(true)),
            ("2 = ANY('{1,NULL}'::int4[])", None),
            ("1 <> ALL('{2,NULL}'::int4[])", None),
            ("2 <> ALL('{2,NULL}'::int4[])", Some(false)),
            ("$1::int4 = ANY('{}'::int4[])", Some(false)),
            ("$1::int4 = ALL('{}'::int4[])", Some(true)),
            ("$1::int4 = ANY('{1}'::int4[])", None),
            ("1 = ANY($1::int4[])", None),
            ("1 = ALL($1::int4[])", None),
            ("3 = ANY(ARRAY[1, 2, 3])", Some(true)),
            ("4 = ANY(ARRAY[1, 2, 3])", Some(false)),
            ("3 < ALL(ARRAY[4, 5])", Some(true)),
            ("3 < ALL(ARRAY[4, 2])", Some(false)),
            ("'b' = ANY(ARRAY['a', 'b'])", Some(true)),
            ("5::int8 > ALL(ARRAY[1, 2])", Some(true)),
            ("1 = ANY('{{1,2},{3,4}}'::int4[])", Some(true)),
            ("2 = ANY(ARRAY[]::int8[])", Some(false)),
            ("1 = ANY('{1,2}')", Some(true)),
        ];
        for (expr, want) in cases {
            // `$1`, where there is one, is NULL.
            let (got, _) = bound(&format!("SELECT {expr}"), &[None]).unwrap();
            assert_eq!(got.sql, "SELECT ?1", "{expr}");
            assert_eq!(
                got.binds,
                [(type_oid::BOOL, want.map(Value::Bool))],
                "{expr}"
            );
        }
    }

    /// T-PG.9.2: `col op ANY/ALL ($1)` with its array bound lowers to the engine's own predicate on the
    /// column, the array's values its parameters: `= ANY` an `IN` list the planner seeks each key of,
    /// `<> ALL` `NOT IN`, an ordering comparison one bound against the largest or smallest element, a
    /// NULL element `OR NULL`/`AND NULL` or a NULL in the list, and an empty, NULL or all-NULL array its
    /// value. `$1`'s type is the array of the column's (`make_scalar_array_op`).
    #[test]
    fn t_pg_9_2_any_and_all_over_a_column_lower_to_indexable_engine_predicates() {
        let from = "SELECT abalance FROM pgbench_accounts WHERE ";
        let int4 = |i: i32| (type_oid::INT4, Some(Value::Int4(i)));
        let null4 = (type_oid::INT4, None);
        let boolean = |b: Option<bool>| (type_oid::BOOL, b.map(Value::Bool));
        let cases = vec![
            (
                "aid = ANY($1)",
                int4s(&[Some(3), Some(1), None, Some(3)]),
                "(\"aid\" IN (?1, ?2, ?3))",
                vec![int4(1), int4(3), null4.clone()],
            ),
            (
                "aid <> ALL($1)",
                int4s(&[Some(2), Some(1)]),
                "(\"aid\" NOT IN (?1, ?2))",
                vec![int4(1), int4(2)],
            ),
            (
                "aid < ANY($1)",
                int4s(&[Some(5), Some(9)]),
                "(\"aid\" < ?1)",
                vec![int4(9)],
            ),
            (
                "aid >= ALL($1)",
                int4s(&[Some(5), None, Some(9)]),
                "(\"aid\" >= ?1 AND ?2)",
                vec![int4(9), boolean(None)],
            ),
            (
                "aid > ANY($1)",
                int4s(&[Some(5), None, Some(9)]),
                "(\"aid\" > ?1 OR ?2)",
                vec![int4(5), boolean(None)],
            ),
            (
                "aid <= ALL($1)",
                int4s(&[Some(5), Some(9)]),
                "(\"aid\" <= ?1)",
                vec![int4(5)],
            ),
            (
                "aid <> ANY($1)",
                int4s(&[Some(1), Some(2)]),
                "(\"aid\" IS NOT NULL OR ?1)",
                vec![boolean(None)],
            ),
            (
                "aid <> ANY($1)",
                int4s(&[Some(4), Some(4)]),
                "(\"aid\" <> ?1)",
                vec![int4(4)],
            ),
            (
                "aid = ALL($1)",
                int4s(&[Some(1), Some(2)]),
                "(\"aid\" IS NULL AND ?1)",
                vec![boolean(None)],
            ),
            (
                "aid = ALL($1)",
                int4s(&[Some(4), None]),
                "(\"aid\" = ?1 AND ?2)",
                vec![int4(4), boolean(None)],
            ),
            (
                "aid = ANY($1)",
                int4s(&[]),
                "?1",
                vec![boolean(Some(false))],
            ),
            (
                "aid <> ALL($1)",
                int4s(&[]),
                "?1",
                vec![boolean(Some(true))],
            ),
            (
                "aid = ANY($1)",
                int4s(&[None, None]),
                "?1",
                vec![boolean(None)],
            ),
        ];
        for (condition, array, want, binds) in cases {
            let sql = format!("{from}{condition}");
            let (got, params) = bound(&sql, &[Some(array)]).unwrap();
            // `_int4`'s OID in REL_19_0 src/include/catalog/pg_type.dat.
            assert_eq!(params, [1007], "{condition}");
            assert_eq!(
                got.sql,
                format!("SELECT \"abalance\" FROM \"pgbench_accounts\" WHERE {want}"),
                "{condition}"
            );
            assert_eq!(got.binds, binds, "{condition}");
        }
        let (null_array, _) = bound(&format!("{from}aid = ANY($1)"), &[None]).unwrap();
        assert!(null_array.sql.ends_with("WHERE ?1"));
        assert_eq!(null_array.binds, [boolean(None)]);
        let (literal, _) = bound(&format!("{from}aid = ANY(ARRAY[7, 5])"), &[]).unwrap();
        assert!(literal.sql.ends_with("WHERE (\"aid\" IN (?1, ?2))"));
        assert_eq!(literal.binds, [int4(5), int4(7)]);
    }

    /// T-PG.9.2: a `varchar` column, stored as `text` is (section 5), is a column `= ANY` compares
    /// through texteq's cast to `text`: the engine's IN over its distinct elements.
    #[test]
    fn t_pg_9_2_any_over_a_varchar_column_is_an_in_list() {
        let text = |s: &str| Some(Value::Text(s.to_owned()));
        let array = Value::Array(crate::array::Array {
            element: type_oid::TEXT,
            dimensions: vec![crate::array::Dimension {
                lower: 1,
                length: 3,
            }],
            elements: vec![text("b"), text("a"), text("b")],
        });
        let (got, _) = bound("SELECT id FROM notes WHERE vc = ANY($1)", &[Some(array)]).unwrap();
        assert_eq!(
            got.sql,
            "SELECT \"id\" FROM \"notes\" WHERE (\"vc\" IN (?1, ?2))"
        );
        let values: Vec<Option<Value>> = got.binds.into_iter().map(|(_, v)| v).collect();
        assert_eq!(values, [text("a"), text("b")]);
    }

    /// T-PG.9.2: what make_scalar_array_op and transformArrayExpr refuse, they refuse with 19's
    /// SQLSTATE; what the engine can't compute over a column is refused 0A000, never answered wrongly.
    /// An ARRAY of any array-typed element is 19's multidimensional array (parse_expr.c:2077), and a
    /// subquery's column on the left is an expression 19 computes, and raises the errors of, even
    /// where the array alone decides: both refuse 0A000.
    #[test]
    fn t_pg_9_2_any_all_and_array_refusals() {
        let lateral = |array: &str| {
            format!(
                "SELECT o.n = ANY({array}) FROM pgbench_accounts CROSS JOIN LATERAL (SELECT pgbench_accounts.aid / 0) AS o(n)"
            )
        };
        for (array, params) in [
            ("'{}'::int4[]", vec![]),
            ("'{NULL}'::int4[]", vec![]),
            ("$1", vec![None]),
        ] {
            let sql = lateral(array);
            let refused = bound(&sql, &params).map(|_| ()).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(sqlstate::FEATURE_NOT_SUPPORTED), "{sql}");
        }
        for (sql, state) in [
            ("SELECT 1 = ANY(1)", sqlstate::WRONG_OBJECT_TYPE),
            ("SELECT 1 + ANY('{1}'::int4[])", sqlstate::WRONG_OBJECT_TYPE),
            ("SELECT ARRAY[]", sqlstate::INDETERMINATE_DATATYPE),
            ("SELECT ARRAY[1, 'a'::text]", sqlstate::DATATYPE_MISMATCH),
            ("SELECT ARRAY[ARRAY[1]]", sqlstate::FEATURE_NOT_SUPPORTED),
            (
                "SELECT ARRAY['{1,2}'::int4[]]::text[]",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT '1' = ANY(ARRAY['{1,2}'::int4[]]::text[])",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT ARRAY[current_schemas(true)]::text[]",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT ARRAY['{1,2}'::int4[], '{3,4}'::int4[]]",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT ARRAY[ARRAY[1,2]::int4[]]::int4[]",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT ARRAY[$1::int4[]]::text[]",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT aid FROM pgbench_accounts WHERE aid + 1 = ANY('{1}')",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT aid FROM pgbench_accounts WHERE 1 = ANY(ARRAY[aid])",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
        ] {
            let refused = bound(sql, &[]).map(|_| ()).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(state), "{sql}");
        }
    }

    /// T-PG.9.2: count, sum of int4 (an int8, `int4_sum`), min and max are the engine's aggregates, each
    /// with DISTINCT where it is written, their columns typed as pg_proc types them; avg and sum of int8
    /// (numeric, which the engine stores no value of) refuse 0A000 after 19's own refusals (42803,
    /// 42809).
    #[test]
    fn t_pg_9_2_aggregates_lower_to_the_engines_with_19s_types() {
        let (got, _) = bound(
            "SELECT count(DISTINCT abalance), sum(abalance), sum(DISTINCT abalance), min(aid), max(DISTINCT aid), count(*) FROM pgbench_accounts",
            &[],
        )
        .unwrap();
        assert_eq!(
            got.sql,
            "SELECT count(DISTINCT \"abalance\"), sum(\"abalance\"), sum(DISTINCT \"abalance\"), min(\"aid\"), max(DISTINCT \"aid\"), count(*) FROM \"pgbench_accounts\""
        );
        let types: Vec<u32> = got.fields.iter().map(|f| f.type_oid).collect();
        assert_eq!(
            types,
            [
                type_oid::INT8,
                type_oid::INT8,
                type_oid::INT8,
                type_oid::INT4,
                type_oid::INT4,
                type_oid::INT8
            ]
        );
        for (sql, state) in [
            (
                "SELECT avg(abalance) FROM pgbench_accounts",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT sum(abalance::int8) FROM pgbench_accounts",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT abs(DISTINCT aid) FROM pgbench_accounts",
                sqlstate::WRONG_OBJECT_TYPE,
            ),
            (
                "SELECT aid FROM pgbench_accounts WHERE avg(aid) > 1",
                sqlstate::GROUPING_ERROR,
            ),
            (
                "SELECT aid, sum(abalance) FROM pgbench_accounts",
                sqlstate::GROUPING_ERROR,
            ),
            (
                "SELECT avg(sum(aid)) FROM pgbench_accounts",
                sqlstate::GROUPING_ERROR,
            ),
            (
                "SELECT aid, avg(aid) FROM pgbench_accounts",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT sum(avg(aid)) FROM pgbench_accounts",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT avg(aid) FROM pgbench_accounts WHERE avg(aid) > 1",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            ("SELECT max(true)", sqlstate::UNDEFINED_FUNCTION),
        ] {
            let refused = bound(sql, &[]).map(|_| ()).map_err(|e| e.sqlstate);
            assert_eq!(refused, Err(state), "{sql}");
        }
    }

    /// T-PG.9.2: analysis, evaluation and lowering walk their own stacks (CLAUDE.md section 11): an
    /// array's element nested thousands of operators deep, an aggregate over such an expression, and
    /// ARRAYs nested thousands deep each finish on a 256 KiB thread stack.
    #[test]
    fn t_pg_9_2_deep_any_array_and_aggregate_expressions_need_no_deep_stack() {
        let depth = 4000;
        let sum = vec!["1"; depth].join(" + ");
        let deep_array =
            format!("SELECT abalance FROM pgbench_accounts WHERE aid = ANY(ARRAY[{sum}])");
        let over_column = vec!["aid"; depth].join(" + ");
        let deep_agg = format!("SELECT count(DISTINCT {over_column}) FROM pgbench_accounts");
        let nested = format!(
            "SELECT {}1{}",
            "ARRAY[".repeat(depth / 4),
            "]".repeat(depth / 4)
        );
        let done = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let (array, _) = bound(&deep_array, &[]).unwrap();
                let want = i32::try_from(depth).unwrap();
                assert_eq!(array.binds, [(type_oid::INT4, Some(Value::Int4(want)))]);
                let (agg, _) = bound(&deep_agg, &[]).unwrap();
                assert!(agg.sql.starts_with("SELECT count(DISTINCT pg_proc_177("));
                let refused = bound(&nested, &[]).map(|_| ()).map_err(|e| e.sqlstate);
                assert_eq!(refused, Err(sqlstate::FEATURE_NOT_SUPPORTED));
            })
            .unwrap()
            .join();
        assert!(done.is_ok());
    }

    /// W4-B4a2: SELECT */t.*, DISTINCT, HAVING, CASE, COALESCE, BETWEEN, LIKE/ILIKE/ESCAPE,
    /// IN (list), non-recursive WITH CTEs, EXISTS/IN/scalar SubLinks, multi-column UPDATE,
    /// multi-row INSERT, ON CONFLICT DO NOTHING/UPDATE, and parameterized FOR UPDATE lower cleanly
    /// and enforce PG 19 SQLSTATEs.
    #[test]
    fn t_pg_9_2_olap2_lowering_and_sqlstates() {
        let star = lowered("SELECT * FROM pgbench_accounts").unwrap();
        assert_eq!(
            star.sql,
            "SELECT \"aid\", \"abalance\" FROM \"pgbench_accounts\""
        );
        let qstar = lowered("SELECT a.* FROM pgbench_accounts AS a").unwrap();
        assert_eq!(
            qstar.sql,
            "SELECT \"aid\", \"abalance\" FROM \"pgbench_accounts\""
        );
        let dist =
            lowered("SELECT DISTINCT abalance FROM pgbench_accounts ORDER BY abalance").unwrap();
        assert_eq!(
            dist.sql,
            "SELECT DISTINCT \"abalance\" FROM \"pgbench_accounts\" ORDER BY 1 ASC NULLS LAST"
        );
        let hav = lowered(
            "SELECT abalance, count(*) FROM pgbench_accounts GROUP BY abalance HAVING count(*) > 1",
        )
        .unwrap();
        assert!(hav.sql.contains("GROUP BY 1 HAVING "));
        assert!(hav.sql.contains("count(*)"));

        // CASE & COALESCE: prune provably-dead branches, propagate constant-folding errors in
        // remaining branches (PG 19 eval_const_expressions), and short-circuit column expressions.
        let case_sc = lowered("SELECT CASE WHEN true THEN 1 ELSE 1 / 0 END").unwrap();
        assert_eq!(case_sc.binds, [(type_oid::INT4, Some(Value::Int4(1)))]);
        let coal_sc = lowered("SELECT COALESCE(42, 1 / 0)").unwrap();
        assert_eq!(coal_sc.binds, [(type_oid::INT4, Some(Value::Int4(42)))]);
        let case_pruned =
            lowered("SELECT CASE WHEN aid = 1 THEN 10 WHEN true THEN 20 ELSE 1 / 0 END FROM pgbench_accounts")
                .unwrap();
        assert!(
            case_pruned
                .sql
                .contains("CASE WHEN (\"aid\" = ?1) THEN ?2 ELSE ?3 END")
        );
        assert_eq!(
            lowered("SELECT CASE WHEN aid = 1 THEN 10 ELSE 1 / 0 END FROM pgbench_accounts")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            lowered("SELECT COALESCE(aid, 1 / 0) FROM pgbench_accounts")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        let case_col = lowered(
            "SELECT CASE WHEN aid = 1 THEN 10 ELSE 1 / (aid - aid) END FROM pgbench_accounts",
        )
        .unwrap();
        assert!(
            case_col
                .sql
                .contains("CASE WHEN (\"aid\" = ?1) THEN ?2 ELSE pg_proc_154(")
        );

        // BETWEEN / LIKE / ILIKE / IN (list).
        let bet = lowered(
            "SELECT aid FROM pgbench_accounts WHERE aid BETWEEN 1 AND 10 AND abalance NOT BETWEEN SYMMETRIC 5 AND 2",
        )
        .unwrap();
        assert!(bet.sql.contains("(\"aid\" >= ?1) AND (\"aid\" <= ?2)"));
        let like =
            lowered("SELECT vc FROM notes WHERE vc LIKE 'a!%b' ESCAPE '!' AND vc NOT ILIKE 'Z%'")
                .unwrap();
        assert!(like.sql.contains("pg_proc_850("));
        assert!(like.sql.contains("pg_proc_1634("));
        let in_list = lowered("SELECT aid FROM pgbench_accounts WHERE aid IN (1, 2, 3)").unwrap();
        assert_eq!(
            in_list.sql,
            "SELECT \"aid\" FROM \"pgbench_accounts\" WHERE (\"aid\" IN (?1, ?2, ?3))"
        );

        // Non-recursive WITH CTEs & SubLinks.
        let cte = lowered(
            "WITH a(x) AS (SELECT aid FROM pgbench_accounts), b AS (SELECT x FROM a) SELECT x FROM b",
        )
        .unwrap();
        assert!(cte.sql.starts_with(
            "WITH \"__pg_cte_0\"(\"c0\") AS (SELECT t0.\"aid\" FROM \"pgbench_accounts\" AS t0), \"__pg_cte_1\"(\"c0\") AS (SELECT t1.\"c0\" FROM \"__pg_cte_0\" AS t1) SELECT t2.\"c0\" FROM \"__pg_cte_1\" AS t2"
        ));
        let sub = lowered(
            "SELECT aid, (SELECT count(*) FROM notes), (SELECT abalance FROM pgbench_accounts) FROM pgbench_accounts WHERE EXISTS (SELECT 1 FROM notes) AND aid IN (SELECT id FROM notes)",
        )
        .unwrap();
        assert!(sub.sql.contains("pg_proc_2803()"));
        assert!(sub.sql.contains("EXISTS (SELECT 1 "));
        assert!(sub.sql.contains(" IN (SELECT "));

        // Multi-col UPDATE, multi-row INSERT, ON CONFLICT DO NOTHING / DO UPDATE.
        let upd =
            lowered("UPDATE pgbench_accounts SET aid = 1, abalance = abalance + 2 WHERE aid = 3")
                .unwrap();
        assert!(
            upd.sql
                .contains("SET \"aid\" = ?1, \"abalance\" = pg_proc_177(\"abalance\", ?2)")
        );
        let ins = lowered("INSERT INTO pgbench_accounts (aid, abalance) VALUES (1, 10), (2, 20)")
            .unwrap();
        assert_eq!(
            ins.sql,
            "INSERT INTO \"pgbench_accounts\" (\"aid\", \"abalance\") VALUES (?1, ?2), (?3, ?4)"
        );
        let upsert = lowered(
            "INSERT INTO pgbench_accounts (aid, abalance) VALUES (1, 5) ON CONFLICT (aid) DO UPDATE SET abalance = pgbench_accounts.abalance + excluded.abalance WHERE pgbench_accounts.abalance > 0",
        )
        .unwrap();
        assert!(upsert.sql.contains(
            "INSERT INTO \"pgbench_accounts\" AS \"__pg_tgt\" (\"aid\", \"abalance\") VALUES (?1, ?2) ON CONFLICT (\"aid\") DO UPDATE SET \"abalance\" = pg_proc_177(\"__pg_tgt\".\"abalance\", excluded.\"abalance\") WHERE (\"__pg_tgt\".\"abalance\" > ?3)"
        ));

        // Parameterized SELECT ... FOR UPDATE analyzes and lowers cleanly in pg-analysis.
        let zone = crate::tz::time_zone("UTC").unwrap();
        let path = SearchPath::new(&["public"], "postgres", None, |name| {
            Accounts.namespace(name)
        });
        let session = Session {
            path: &path,
            relations: &Accounts,
            time_zone: &zone,
            now: Some(7),
        };
        let (tree, statements) =
            gram::parse(b"SELECT abalance FROM pgbench_accounts WHERE aid = $1 FOR UPDATE")
                .unwrap();
        let lock_query = analyze(&tree, statements[0], &session, &[]).unwrap();
        let lock_q = lower(&lock_query, &session, &[Some(Value::Int4(7))]).unwrap();
        assert!(lock_q.lock.is_some());

        // Exact PG 19 error SQLSTATEs.
        for (sql, expected) in [
            ("SELECT *", sqlstate::SYNTAX_ERROR),
            (
                "SELECT DISTINCT abalance FROM pgbench_accounts ORDER BY aid",
                sqlstate::INVALID_COLUMN_REFERENCE,
            ),
            (
                "SELECT DISTINCT ON (abalance) abalance FROM pgbench_accounts",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT aid FROM pgbench_accounts HAVING count(*) > 0",
                sqlstate::GROUPING_ERROR,
            ),
            (
                "SELECT CASE WHEN true THEN 1 ELSE true END",
                sqlstate::DATATYPE_MISMATCH,
            ),
            ("SELECT COALESCE(1, true)", sqlstate::DATATYPE_MISMATCH),
            (
                "SELECT 'a' LIKE 'a' ESCAPE '!!'",
                sqlstate::INVALID_ESCAPE_SEQUENCE,
            ),
            (
                "WITH c AS (SELECT 1), c AS (SELECT 2) SELECT * FROM c",
                sqlstate::DUPLICATE_ALIAS,
            ),
            (
                "WITH c(a, b) AS (SELECT 1) SELECT * FROM c",
                sqlstate::INVALID_COLUMN_REFERENCE,
            ),
            (
                "WITH RECURSIVE c AS (SELECT 1) SELECT * FROM c",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "WITH c AS MATERIALIZED (SELECT 1) SELECT * FROM c",
                sqlstate::FEATURE_NOT_SUPPORTED,
            ),
            (
                "SELECT (SELECT aid, abalance FROM pgbench_accounts LIMIT 1)",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "SELECT 1 IN (SELECT aid, abalance FROM pgbench_accounts)",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "UPDATE pgbench_accounts SET abalance = 1, abalance = 2",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "INSERT INTO pgbench_accounts (aid, abalance) VALUES (1, 2), (3, 4, 5)",
                sqlstate::SYNTAX_ERROR,
            ),
            (
                "INSERT INTO pgbench_accounts (aid, abalance) VALUES (1, 2) ON CONFLICT (aid) DO UPDATE SET abalance = abalance + 1",
                sqlstate::AMBIGUOUS_COLUMN,
            ),
            (
                "INSERT INTO pgbench_accounts (aid, abalance) VALUES (1, 2) ON CONFLICT ON CONSTRAINT nope DO NOTHING",
                sqlstate::UNDEFINED_OBJECT,
            ),
        ] {
            let err = lowered(sql).unwrap_err();
            assert_eq!(err.sqlstate, expected, "{sql}: {}", err.message);
        }
    }

    /// Deeply nested CASE, COALESCE, and scalar SubLinks take O(1) Rust call stack (CLAUDE.md §11).
    #[test]
    fn t_pg_9_2_deep_case_coalesce_and_sublink_take_no_stack() {
        let mut case_sql = String::from("aid");
        for _ in 0..200 {
            case_sql = format!("CASE WHEN aid > 0 THEN {case_sql} ELSE 0 END");
        }
        let case_query = format!("SELECT {case_sql} FROM pgbench_accounts");

        let mut coal_sql = String::from("aid");
        for _ in 0..200 {
            coal_sql = format!("COALESCE(abalance, {coal_sql})");
        }
        let coal_query = format!("SELECT {coal_sql} FROM pgbench_accounts");

        let mut sub_sql = String::from("1");
        for _ in 0..80 {
            sub_sql = format!("(SELECT {sub_sql})");
        }
        let sub_query = format!("SELECT {sub_sql}");

        let done = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let c = lowered(&case_query).unwrap();
                assert!(c.sql.starts_with("SELECT (CASE WHEN "));
                let k = lowered(&coal_query).unwrap();
                assert!(k.sql.starts_with("SELECT COALESCE("));
                let s = lowered(&sub_query).unwrap();
                assert!(s.sql.starts_with("SELECT (SELECT "));
            })
            .unwrap()
            .join();
        assert!(done.is_ok());
    }

    /// W4-B4a2-FIX-1: regression tests for all blind-review PG 19 differential blockers —
    /// `WITH ... INSERT/UPDATE/DELETE` target relation (`result_relation`), duplicate CTE columns
    /// and CTE name/scope isolation, `bpchar` padding through `CASE`/`COALESCE`/`NULLIF`, `UPDATE`
    /// and `DELETE` subqueries (including honest `0A000` on `UPDATE ... WHERE <subquery>`),
    /// correlated `SELECT DISTINCT` scalar sublinks, correlated/outer-aggregate `42803`, `HAVING`
    /// without `GROUP BY`, prefix `INSERT`, `EXISTS` target simplification, unused CTE omission,
    /// `rpad` empty fill, `CASE` `ELSE`-first type resolution, `FigureColname` for scalar sublinks
    /// and `NULLIF`, CTE column origins, and `DISTINCT`+`ORDER BY`/`GROUP BY` sublink equality.
    #[test]
    fn t_pg_9_2_w4_b4a2_fix1_pg19_differential_regressions() {
        struct FixFixture;
        impl Relations for FixFixture {
            fn namespace(&self, name: &str) -> Option<u32> {
                match name {
                    "pg_catalog" => Some(amphora_pg_catalog::PG_CATALOG_NAMESPACE),
                    "public" => Some(2200),
                    _ => None,
                }
            }
            fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
                match (namespace, name) {
                    (2200, "incoming") => Some(17001),
                    (2200, "archive") => Some(17002),
                    (2200, "bw") => Some(17003),
                    (2200, "gr") => Some(17004),
                    _ => None,
                }
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                match oid {
                    17001 => Some((2200, "incoming".to_owned())),
                    17002 => Some((2200, "archive".to_owned())),
                    17003 => Some((2200, "bw".to_owned())),
                    17004 => Some((2200, "gr".to_owned())),
                    _ => None,
                }
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                (oid == 2200).then(|| "public".to_owned())
            }
            fn columns(&self, oid: u32) -> Vec<Column> {
                match oid {
                    17001 | 17002 => vec![Column {
                        name: "id".to_owned(),
                        type_oid: type_oid::INT4,
                        typmod: -1,
                        not_null: false,
                    }],
                    17003 => vec![
                        Column {
                            name: "a".to_owned(),
                            type_oid: type_oid::BPCHAR,
                            typmod: 6,
                            not_null: false,
                        },
                        Column {
                            name: "b".to_owned(),
                            type_oid: type_oid::BPCHAR,
                            typmod: 8,
                            not_null: false,
                        },
                        Column {
                            name: "i".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                    ],
                    17004 => vec![
                        Column {
                            name: "i".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                        Column {
                            name: "j".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                    ],
                    _ => Vec::new(),
                }
            }
        }
        let run = |sql: &str| -> Result<Lowered, Error> {
            let zone = crate::tz::time_zone("UTC").unwrap();
            let path = SearchPath::new(&["public"], "review", None, |n| FixFixture.namespace(n));
            let session = Session {
                path: &path,
                relations: &FixFixture,
                time_zone: &zone,
                now: Some(7),
            };
            let (tree, stmts) = gram::parse(sql.as_bytes()).unwrap();
            let query = analyze(&tree, stmts[0], &session, &[])?;
            lower(&query, &session, &[])
        };

        // 1. P0: WITH ... INSERT/UPDATE/DELETE always target the DML relation, never CTE source.
        let plan_ins =
            run("WITH batch AS (SELECT id FROM incoming) INSERT INTO archive(id) VALUES (1)")
                .unwrap();
        assert_eq!(plan_ins.sql, "INSERT INTO \"archive\" (\"id\") VALUES (?1)");
        let plan_ins_ref = run(
            "WITH batch AS (SELECT id FROM incoming) INSERT INTO archive(id) VALUES ((SELECT max(id) FROM batch))",
        )
        .unwrap();
        assert!(
            plan_ins_ref
                .sql
                .contains("INSERT INTO \"archive\" (\"id\")")
        );
        assert!(plan_ins_ref.sql.contains("FROM \"incoming\""));
        let plan_upd = run(
            "WITH batch AS (SELECT id FROM incoming) UPDATE archive SET id = (SELECT max(id) FROM batch) WHERE id = 1",
        )
        .unwrap();
        assert!(
            plan_upd
                .sql
                .contains("UPDATE \"archive\" AS t1 SET \"id\" =")
        );
        assert!(plan_upd.sql.contains("WHERE (t1.\"id\" = "));
        let plan_del = run(
            "WITH batch AS (SELECT id FROM incoming) DELETE FROM archive WHERE id IN (SELECT id FROM batch)",
        )
        .unwrap();
        assert!(
            plan_del
                .sql
                .contains("DELETE FROM \"archive\" AS t1 WHERE (t1.\"id\" IN")
        );

        // 2. Duplicate CTE columns & CTE name/scope collision isolation.
        let dup = run("WITH c(x, x) AS (SELECT 1, 2) SELECT * FROM c").unwrap();
        assert!(dup.sql.contains("(\"c0\", \"c1\")"));
        assert!(dup.sql.contains("t0.\"c0\", t0.\"c1\""));
        assert_eq!(
            dup.fields
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            ["x", "x"]
        );
        assert_eq!(
            run("WITH c(x, x) AS (SELECT 1, 2) SELECT x FROM c")
                .unwrap_err()
                .sqlstate,
            sqlstate::AMBIGUOUS_COLUMN
        );
        let cap = run("WITH incoming AS (SELECT id FROM public.incoming) SELECT * FROM incoming")
            .unwrap();
        assert!(cap.sql.contains("\"__pg_cte_0\"(\"c0\")"));
        assert!(cap.sql.contains("FROM \"incoming\" AS t0"));
        let later = run(
            "WITH early AS (SELECT id FROM incoming), incoming(id) AS (SELECT 17) SELECT * FROM early",
        )
        .unwrap();
        assert!(later.sql.contains("FROM \"incoming\" AS t0"));
        assert!(!later.sql.contains("__pg_cte_1"));

        // 3. bpchar mixed-width padding through CASE / COALESCE / NULLIF preserves each leaf width.
        let bp_case = run("SELECT (CASE WHEN i = 1 THEN a ELSE b END) LIKE '_ ' FROM bw").unwrap();
        assert!(
            bp_case.sql.contains("pg_proc_874(t0.\"a\"")
                || bp_case.sql.contains("pg_proc_874(\"a\"")
        );
        assert!(
            bp_case.sql.contains("pg_proc_874(t0.\"b\"")
                || bp_case.sql.contains("pg_proc_874(\"b\"")
        );
        let bp_coal = run("SELECT COALESCE(b, NULL) LIKE 'xy__' FROM bw").unwrap();
        assert!(bp_coal.sql.contains("pg_proc_874(\"b\""));
        let bp_nullif = run("SELECT NULLIF(b, 'zz') LIKE 'xy__' FROM bw").unwrap();
        assert!(bp_nullif.sql.contains("pg_proc_874(\"b\""));
        // Condition inside CASE WHEN stays unpadded so blank-padded equality works.
        let bp_cond =
            run("SELECT (CASE WHEN a = 'p' THEN a ELSE b END) LIKE '_ ' FROM bw").unwrap();
        assert!(
            bp_cond
                .sql
                .contains("WHEN (\"a\" = ?1) THEN pg_proc_874(\"a\"")
        );

        // 4. UPDATE/DELETE subqueries alias target cleanly; UPDATE WHERE subquery refuses 0A000.
        let upd_sub = run("UPDATE gr SET j = (SELECT gr.j + 1) WHERE i = 1").unwrap();
        assert!(upd_sub.sql.starts_with("UPDATE \"gr\" AS t0 SET \"j\" ="));
        assert!(upd_sub.sql.contains("WHERE (t0.\"i\" = "));
        let del_sub = run("DELETE FROM gr WHERE EXISTS (SELECT 1 WHERE gr.i = 2)").unwrap();
        assert!(
            del_sub
                .sql
                .starts_with("DELETE FROM \"gr\" AS t0 WHERE (EXISTS (SELECT 1 ")
        );
        assert_eq!(
            run("UPDATE gr SET j = 1 WHERE EXISTS (SELECT 1 WHERE gr.i = 1)")
                .unwrap_err()
                .sqlstate,
            sqlstate::FEATURE_NOT_SUPPORTED
        );

        // 5. Correlated SELECT DISTINCT scalar sublink uses DistinctTag check (not stripped by EXISTS).
        let dist_sub =
            run("SELECT (SELECT DISTINCT i FROM gr WHERE i = outerr.i) FROM gr AS outerr").unwrap();
        assert!(dist_sub.sql.contains("SELECT DISTINCT (CASE WHEN ("));
        assert!(dist_sub.sql.contains("LIMIT 1 OFFSET 1"));

        // 7. Correlated ungrouped column & outer-aggregate 42803.
        assert_eq!(
            run("SELECT i, (SELECT gr.j) FROM gr GROUP BY i")
                .unwrap_err()
                .sqlstate,
            sqlstate::GROUPING_ERROR
        );
        assert_eq!(
            run("SELECT i FROM gr GROUP BY i HAVING (SELECT gr.j) > 0")
                .unwrap_err()
                .sqlstate,
            sqlstate::GROUPING_ERROR
        );
        assert_eq!(
            run("SELECT i, (SELECT count(gr.i)) FROM gr")
                .unwrap_err()
                .sqlstate,
            sqlstate::GROUPING_ERROR
        );
        assert!(run("SELECT (SELECT sum(gr.i)) FROM gr").is_ok());

        // 8. HAVING without GROUP BY or aggregate emits single-group aggregate HAVING.
        let hav_no_agg = run("SELECT 4 FROM gr HAVING true").unwrap();
        assert!(hav_no_agg.sql.contains("HAVING (count(*) >= 0 AND ("));
        let hav_no_from = run("SELECT 4 HAVING false").unwrap();
        assert!(hav_no_from.sql.contains("HAVING (count(*) >= 0 AND ("));
        assert_eq!(
            run("SELECT i FROM gr HAVING true").unwrap_err().sqlstate,
            sqlstate::GROUPING_ERROR
        );

        // 10. Prefix INSERT with omitted column list succeeds; explicit column list refuses 42601.
        let pref = run("INSERT INTO gr VALUES (1), (2)").unwrap();
        assert_eq!(pref.sql, "INSERT INTO \"gr\" (\"i\") VALUES (?1), (?2)");
        assert_eq!(
            run("INSERT INTO gr(i, j) VALUES (1), (2)")
                .unwrap_err()
                .sqlstate,
            sqlstate::SYNTAX_ERROR
        );

        // 11. EXISTS target simplification (PG 19 simplify_EXISTS_query) & unused CTE omission.
        assert_eq!(
            run("SELECT EXISTS (SELECT 1 / 0)").unwrap().sql,
            "SELECT (EXISTS (SELECT 1))"
        );
        assert_eq!(
            run("SELECT EXISTS (SELECT 1 / 0 WHERE false)").unwrap().sql,
            "SELECT (EXISTS (SELECT 1 WHERE ?1))"
        );
        assert_eq!(
            run("SELECT EXISTS (SELECT 1 / 0 LIMIT 0)")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert!(
            run("SELECT EXISTS (SELECT count(*) FROM gr)")
                .unwrap()
                .sql
                .contains("SELECT count(*)")
        );
        assert_eq!(
            run("WITH unused AS (SELECT 1 / 0) SELECT 7").unwrap().sql,
            "SELECT ?1"
        );

        // 12. rpad empty fill with huge length returns source immediately.
        let rp = run("SELECT rpad('a', 10485761, '')").unwrap();
        assert_eq!(
            rp.binds,
            [(type_oid::TEXT, Some(Value::Text("a".to_owned())))]
        );

        // 13a. CASE common type puts ELSE first (PG 19 parse_expr.c:1740).
        let c_vt = run("SELECT CASE WHEN true THEN 'a'::varchar ELSE 'b'::text END").unwrap();
        assert_eq!(c_vt.fields[0].type_oid, type_oid::TEXT);
        let c_tv = run("SELECT CASE WHEN true THEN 'a'::text ELSE 'b'::varchar END").unwrap();
        assert_eq!(c_tv.fields[0].type_oid, type_oid::VARCHAR);

        // 13b. FigureColname for scalar SubLink and NULLIF.
        let names = run("SELECT (SELECT 7 AS y), NULLIF(1, 2)").unwrap();
        assert_eq!(
            names
                .fields
                .iter()
                .map(|f| f.name.as_str())
                .collect::<Vec<_>>(),
            ["y", "nullif"]
        );

        // 13c. CTE output column origin propagation.
        let orig = run("WITH c AS (SELECT j, i FROM gr) SELECT * FROM c").unwrap();
        assert_eq!(
            orig.fields
                .iter()
                .map(|f| (f.name.as_str(), f.table, f.attnum))
                .collect::<Vec<_>>(),
            [("j", 17004, 2), ("i", 17004, 1)]
        );

        // 13d. Structural SubLink equality in DISTINCT + ORDER BY and GROUP BY.
        assert!(run("SELECT DISTINCT (SELECT gr.i) FROM gr ORDER BY (SELECT gr.i)").is_ok());
        assert!(run("SELECT (SELECT gr.i) FROM gr GROUP BY (SELECT gr.i)").is_ok());
        assert!(
            run("SELECT DISTINCT (SELECT i FROM gr LIMIT 1) ORDER BY (SELECT i FROM gr LIMIT 1)")
                .is_ok()
        );
        assert_eq!(
            run("SELECT DISTINCT (SELECT gr.i) FROM gr ORDER BY (SELECT gr.j)")
                .unwrap_err()
                .sqlstate,
            sqlstate::INVALID_COLUMN_REFERENCE
        );
    }

    /// T-PG.9.2: W4-B4a2-FIX-2 regression tests covering PG 19 differential fixes:
    /// UPDATE pre-write snapshot CTE + deferred-branch probe, multi-row UPSERT self-read 0A000,
    /// UPSERT target alias / `excluded` base table, collision-free reachable `generate_series`,
    /// `FOR UPDATE` alias/CTE/bind ordering + WHERE subquery 0A000, lifted outer aggregates and
    /// nested/GROUP BY 42803, unconstrained `BPCHAR` padding + blank-insensitive ops, mixed-literal
    /// IN common type, CASE FigureColname, CASE/COALESCE folding/pruning, EXISTS dropping GROUP BY,
    /// SubLink alias/name equality, LIKE post-`%` escape 22025, rpad >10 MiB, `$1 IS DISTINCT FROM
    /// NULL` 42P18, and correlated scalar row-1/row-2 error ordering.
    #[test]
    fn t_pg_9_2_w4_b4a2_fix2_pg19_differential_regressions() {
        struct Fix2Fixture;
        impl Relations for Fix2Fixture {
            fn namespace(&self, name: &str) -> Option<u32> {
                match name {
                    "pg_catalog" => Some(amphora_pg_catalog::PG_CATALOG_NAMESPACE),
                    "public" => Some(2200),
                    _ => None,
                }
            }
            fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
                match (namespace, name) {
                    (2200, "upd") => Some(18001),
                    (2200, "excluded") => Some(18002),
                    (2200, "pg_generate_series") => Some(18003),
                    (2200, "codes") => Some(18004),
                    (2200, "ranks") => Some(18005),
                    _ => None,
                }
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                match oid {
                    18001 => Some((2200, "upd".to_owned())),
                    18002 => Some((2200, "excluded".to_owned())),
                    18003 => Some((2200, "pg_generate_series".to_owned())),
                    18004 => Some((2200, "codes".to_owned())),
                    18005 => Some((2200, "ranks".to_owned())),
                    _ => None,
                }
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                (oid == 2200).then(|| "public".to_owned())
            }
            fn columns(&self, oid: u32) -> Vec<Column> {
                match oid {
                    18001 | 18002 => vec![
                        Column {
                            name: "k".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: true,
                        },
                        Column {
                            name: "v".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                    ],
                    18003 => vec![Column {
                        name: "value".to_owned(),
                        type_oid: type_oid::INT4,
                        typmod: -1,
                        not_null: false,
                    }],
                    18004 => vec![
                        Column {
                            name: "k".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                        Column {
                            name: "a".to_owned(),
                            type_oid: type_oid::BPCHAR,
                            typmod: 6,
                            not_null: false,
                        },
                        Column {
                            name: "b".to_owned(),
                            type_oid: type_oid::BPCHAR,
                            typmod: 8,
                            not_null: false,
                        },
                    ],
                    18005 => vec![
                        Column {
                            name: "a".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                        Column {
                            name: "b".to_owned(),
                            type_oid: type_oid::INT4,
                            typmod: -1,
                            not_null: false,
                        },
                    ],
                    _ => Vec::new(),
                }
            }
            fn primary_key(&self, relation: u32) -> Vec<usize> {
                match relation {
                    18001 | 18002 => vec![1],
                    _ => Vec::new(),
                }
            }
        }
        let run_with = |sql: &str, params: &[u32]| -> Result<Lowered, Error> {
            let zone = crate::tz::time_zone("UTC").unwrap();
            let path = SearchPath::new(&["public"], "review", None, |n| Fix2Fixture.namespace(n));
            let session = Session {
                path: &path,
                relations: &Fix2Fixture,
                time_zone: &zone,
                now: Some(7),
            };
            let (tree, stmts) = gram::parse(sql.as_bytes()).unwrap();
            let query = analyze(&tree, stmts[0], &session, params)?;
            let vals: Vec<Option<Value>> = params.iter().map(|_| None).collect();
            lower(&query, &session, &vals)
        };
        let run = |sql: &str| run_with(sql, &[]);

        // 1. UPDATE reading target table emits materialized snapshot CTE + pre-write probe.
        let upd = run("UPDATE upd AS u SET v = (SELECT sum(i.v) FROM upd AS i WHERE i.k <= u.k)")
            .unwrap();
        assert!(upd.sql.contains("AS MATERIALIZED (SELECT"));
        assert!(
            upd.sql
                .contains("EXISTS (SELECT 1 FROM \"__pg_snap\")) = -1")
        );
        assert!(upd.sql.contains("FROM \"__pg_snap\""));
        // Multi-row INSERT ... ON CONFLICT DO UPDATE reading target fails closed with 0A000.
        assert_eq!(
            run("INSERT INTO upd VALUES (1,10),(2,20) ON CONFLICT(k) DO UPDATE SET v = (SELECT sum(v) FROM upd)")
                .unwrap_err()
                .sqlstate,
            sqlstate::FEATURE_NOT_SUPPORTED
        );

        // 2. UPSERT target alias and aliased table literally named `excluded`.
        let up_alias = run(
            "INSERT INTO upd AS t2 VALUES (1,5) ON CONFLICT(k) DO UPDATE SET v = t2.v + excluded.v",
        )
        .unwrap();
        assert!(up_alias.sql.contains("AS \"__pg_tgt\""));
        assert!(up_alias.sql.contains("\"__pg_tgt\".\"v\""));
        let up_excl = run(
            "INSERT INTO excluded AS dest VALUES (1,5) ON CONFLICT(k) DO UPDATE SET v = dest.v + excluded.v",
        )
        .unwrap();
        assert!(
            up_excl
                .sql
                .contains("INSERT INTO \"excluded\" AS \"__pg_tgt\"")
        );
        assert!(up_excl.sql.contains("\"__pg_tgt\".\"v\""));

        // 3. Collision-free reachable generate_series avoids shadowing `pg_generate_series`.
        let gs = run(
            "WITH unused AS (SELECT i FROM generate_series(1,3,0) AS g(i)) SELECT value FROM public.pg_generate_series",
        )
        .unwrap();
        assert!(!gs.sql.contains("WITH RECURSIVE"));
        let gs2 = run(
            "WITH q AS (SELECT i FROM generate_series(1,3) AS g(i)) SELECT value FROM public.pg_generate_series WHERE EXISTS(SELECT 1 FROM q)",
        )
        .unwrap();
        assert!(gs2.sql.contains("\"__pg_series\""));
        assert!(gs2.sql.contains("FROM \"pg_generate_series\""));

        // 4. FOR UPDATE alias + CTE + bind ordering (rowid last) + WHERE subquery 0A000.
        let fu = run(
            "WITH ct(k) AS (SELECT 1) SELECT l.k, (SELECT max(c.k) FROM ct AS c) FROM upd AS l FOR UPDATE",
        )
        .unwrap();
        let lock = fu.lock.expect("row lock");
        assert!(lock.sql.contains("WITH \"__pg_cte_0\""));
        let rowid_slot = lock.binds.len() + 1;
        assert!(lock.sql.contains(&format!(
            "rowid >= ?{rowid_slot} AND rowid <= ?{rowid_slot}"
        )));
        assert_eq!(
            run("SELECT l.k FROM upd AS l WHERE EXISTS(SELECT 1 FROM upd AS i WHERE i.k = l.k) FOR UPDATE")
                .unwrap_err()
                .sqlstate,
            sqlstate::FEATURE_NOT_SUPPORTED
        );

        // 5 & 6. Outer-owned aggregates lifted into derived table; nested & GROUP BY sublink aggs raise 42803.
        let lifted = run("SELECT EXISTS(SELECT sum(o.k)) FROM upd AS o").unwrap();
        assert!(lifted.sql.contains("\"__pg_lagg\""), "{}", lifted.sql);
        assert!(run("SELECT (SELECT 1 WHERE max(o.k) > 0) FROM upd AS o").is_ok());
        assert!(run("SELECT (SELECT max((SELECT o.k))) FROM upd AS o").is_ok());
        assert_eq!(
            run("SELECT max((SELECT max(o.k))) FROM upd AS o")
                .unwrap_err()
                .sqlstate,
            sqlstate::GROUPING_ERROR
        );
        assert_eq!(
            run("SELECT (SELECT max(o.k)) FROM upd AS o GROUP BY 1")
                .unwrap_err()
                .sqlstate,
            sqlstate::GROUPING_ERROR
        );

        // 7. Unconstrained BPCHAR preserves per-branch padding through CTEs/scalars/DISTINCT.
        let bp = run(
            "WITH q AS (SELECT k, CASE WHEN k=1 THEN a ELSE b END AS s FROM codes) SELECT k, s, s LIKE '_ ' FROM q",
        )
        .unwrap();
        assert!(bp.sql.contains("pg_proc_874"), "{}", bp.sql);
        let bp_dist =
            run("SELECT DISTINCT CASE WHEN k=1 THEN a ELSE b END AS s FROM codes ORDER BY s")
                .unwrap();
        assert!(bp_dist.sql.contains("pg_proc_401"));

        // 8. Mixed-literal IN / NOT IN resolves common type across all RHS constants.
        let in_mix = run("SELECT '02' IN ('2', 1), '02' NOT IN ('2', 1)").unwrap();
        assert_eq!(
            in_mix.binds,
            [
                (type_oid::BOOL, Some(Value::Bool(true))),
                (type_oid::BOOL, Some(Value::Bool(false))),
            ]
        );

        // 9. CASE FigureColname follows PG 19 weak/strong precedence.
        let cc = run("SELECT CASE WHEN true THEN a ELSE b END FROM ranks ORDER BY b").unwrap();
        assert_eq!(cc.fields[0].name, "b");

        // 10. CASE/COALESCE prune dead constant branches and fold errors in surviving branches.
        assert_eq!(
            run("SELECT CASE WHEN a > 0 THEN a ELSE 1 / 0 END FROM ranks")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT COALESCE(a, 1 / 0) FROM ranks")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT CASE WHEN true THEN 7 ELSE 1 / 0 END, COALESCE(7, 1 / 0)")
                .unwrap()
                .binds,
            [
                (type_oid::INT4, Some(Value::Int4(7))),
                (type_oid::INT4, Some(Value::Int4(7))),
            ]
        );

        // 12. EXISTS drops GROUP BY (matching simplify_EXISTS_query).
        let ex_grp = run("SELECT EXISTS(SELECT 1 / 0 FROM ranks GROUP BY a)").unwrap();
        assert!(!ex_grp.sql.contains("GROUP BY"));

        // 13. Structural SubLink equality compares target names & range aliases.
        assert_eq!(
            run("SELECT DISTINCT (SELECT 1 AS x) ORDER BY (SELECT 1 AS y)")
                .unwrap_err()
                .sqlstate,
            sqlstate::INVALID_COLUMN_REFERENCE
        );
        assert!(run("SELECT DISTINCT (SELECT 1 AS x) ORDER BY (SELECT 1 AS x)").is_ok());

        // P3s: LIKE post-% trailing escape 22025, rpad >10 MiB, $1 IS DISTINCT FROM NULL 42P18.
        assert_eq!(
            run("SELECT '' LIKE '%_!' ESCAPE '!'").unwrap().binds,
            [(type_oid::BOOL, Some(Value::Bool(false)))]
        );
        assert_eq!(
            run("SELECT 'a' LIKE '%_!' ESCAPE '!'")
                .unwrap_err()
                .sqlstate,
            sqlstate::INVALID_ESCAPE_SEQUENCE
        );
        assert_eq!(
            run("SELECT '' LIKE '%!' ESCAPE '!'").unwrap().binds,
            [(type_oid::BOOL, Some(Value::Bool(false)))]
        );
        assert_eq!(
            run("SELECT 'a' LIKE '%!' ESCAPE '!'").unwrap_err().sqlstate,
            sqlstate::INVALID_ESCAPE_SEQUENCE
        );
        assert_eq!(
            run("SELECT rpad('x', 10485761, 'a') IS NULL")
                .unwrap()
                .binds,
            [(type_oid::BOOL, Some(Value::Bool(false)))]
        );
        assert_eq!(
            run_with("SELECT $1 IS DISTINCT FROM NULL", &[0])
                .unwrap_err()
                .sqlstate,
            sqlstate::INDETERMINATE_DATATYPE
        );
    }

    /// W4-B4a2-FIX-3 (`T-PG.9.2`, `CLAUDE.md §11`): deeply nested lifted aggregates (60 levels)
    /// and deeply nested non-recursive `WITH` clauses (80 levels) analyze and lower on a 256 KiB
    /// stack with zero direct or mutual Rust recursion.
    #[test]
    fn t_pg_9_2_deep_lifted_aggs_and_nested_with_take_no_stack() {
        let mut lifted_sql =
            String::from("(SELECT (SELECT max(j.aid)) FROM pgbench_accounts AS j)");
        for i in 0..60 {
            lifted_sql = format!(
                "(SELECT (SELECT max(a{i}.aid)) FROM pgbench_accounts AS a{i} WHERE {lifted_sql} > 0)"
            );
        }
        let lifted_query = format!("SELECT {lifted_sql}");

        let mut with_sql = String::from("SELECT 1 AS v");
        for _ in 0..80 {
            with_sql = format!("WITH c(v) AS ({with_sql}) SELECT v FROM c");
        }

        let done = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                let l = lowered(&lifted_query).unwrap();
                assert!(l.sql.contains("\"__pg_lagg_"));
                let w = lowered(&with_sql).unwrap();
                assert!(w.sql.contains("\"__pg_cte_0\""));
                assert!(w.sql.contains("\"__pg_cte_79\""));
            })
            .unwrap()
            .join();
        assert!(done.is_ok());
    }

    /// W4-B4a2-FIX-3 (`T-PG.9.2`): regression coverage for all R3 blind-review findings —
    /// CTE `JOIN ON` target-read snapshot/UPSERT detection, grouped `BPCHAR` `SELECT DISTINCT` &
    /// `count(DISTINCT)` blank-insensitive keys, unshadowed `FOR UPDATE` rowid alias fallback +
    /// 3-way shadow `0A000`, pruned dead-branch CTE/`generate_series` & `LIMIT 0` deferral,
    /// correlated nested lifted aggregates, lexically scoped nested `WITH` & shadowing, mixed
    /// `IN`/`NOT IN` short-circuiting, nested-agg `EXISTS` `GROUP BY` simplification, scalar
    /// subquery `FigureColname` precedence under `CASE`/cast, and left-to-right `CASE`/`COALESCE`
    /// constant-folding error order.
    #[test]
    fn t_pg_9_2_w4_b4a2_fix3_r3_regressions() {
        struct Fix3Fixture;
        impl Relations for Fix3Fixture {
            fn namespace(&self, name: &str) -> Option<u32> {
                match name {
                    "pg_catalog" => Some(amphora_pg_catalog::PG_CATALOG_NAMESPACE),
                    "public" => Some(2200),
                    _ => None,
                }
            }
            fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
                if namespace != 2200 {
                    return None;
                }
                match name {
                    "ledger" => Some(19001),
                    "f" => Some(19002),
                    "codes" => Some(19003),
                    "lid" => Some(19004),
                    "lid2" => Some(19005),
                    "lid3" => Some(19006),
                    "il" => Some(19007),
                    "lift" => Some(19008),
                    _ => None,
                }
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                match oid {
                    19001 => Some((2200, "ledger".to_owned())),
                    19002 => Some((2200, "f".to_owned())),
                    19003 => Some((2200, "codes".to_owned())),
                    19004 => Some((2200, "lid".to_owned())),
                    19005 => Some((2200, "lid2".to_owned())),
                    19006 => Some((2200, "lid3".to_owned())),
                    19007 => Some((2200, "il".to_owned())),
                    19008 => Some((2200, "lift".to_owned())),
                    _ => None,
                }
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                (oid == 2200).then(|| "public".to_owned())
            }
            fn columns(&self, oid: u32) -> Vec<Column> {
                let int_col = |n: &str| Column {
                    name: n.to_owned(),
                    type_oid: type_oid::INT4,
                    typmod: -1,
                    not_null: false,
                };
                match oid {
                    19001 => vec![int_col("k"), int_col("v")],
                    19002 | 19008 => vec![int_col("k")],
                    19003 => vec![
                        int_col("k"),
                        Column {
                            name: "a".to_owned(),
                            type_oid: type_oid::BPCHAR,
                            typmod: 5,
                            not_null: false,
                        },
                        Column {
                            name: "b".to_owned(),
                            type_oid: type_oid::BPCHAR,
                            typmod: 8,
                            not_null: false,
                        },
                    ],
                    19004 => vec![int_col("k"), int_col("rowid")],
                    19005 => vec![int_col("k"), int_col("ROWID"), int_col("_rowid_")],
                    19006 => vec![int_col("rowid"), int_col("_RowId_"), int_col("OID")],
                    19007 => vec![int_col("v")],
                    _ => Vec::new(),
                }
            }
            fn primary_key(&self, relation: u32) -> Vec<usize> {
                if relation == 19001 {
                    vec![1]
                } else {
                    Vec::new()
                }
            }
        }
        let run = |sql: &str| -> Result<Lowered, Error> {
            let zone = crate::tz::time_zone("UTC").unwrap();
            let path = SearchPath::new(&["public"], "review", None, |n| Fix3Fixture.namespace(n));
            let session = Session {
                path: &path,
                relations: &Fix3Fixture,
                time_zone: &zone,
                now: Some(7),
            };
            let (tree, stmts) = gram::parse(sql.as_bytes()).unwrap();
            let query = analyze(&tree, stmts[0], &session, &[])?;
            lower(&query, &session, &[])
        };

        // 1. CTE `JOIN ON` target read triggers UPDATE snapshot and refuses multi-row UPSERT.
        let upd_join = run(
            "WITH j AS (SELECT a.k FROM f AS a JOIN f AS b ON EXISTS(SELECT 1 FROM ledger WHERE k=1 AND v=1)) \
             UPDATE ledger AS d SET v = CASE WHEN k=1 THEN 9 ELSE (SELECT count(*) FROM j) END",
        )
        .unwrap();
        assert!(upd_join.sql.contains("AS MATERIALIZED (SELECT"));
        assert!(upd_join.sql.contains("FROM \"__pg_snap\""));
        assert_eq!(
            run(
                "WITH j AS (SELECT a.k FROM f AS a JOIN f AS b ON EXISTS(SELECT 1 FROM ledger WHERE k=2)) \
                 INSERT INTO ledger VALUES (2,8),(1,0) ON CONFLICT(k) DO UPDATE SET v = (SELECT count(*) FROM j)"
            )
            .unwrap_err()
            .sqlstate,
            sqlstate::FEATURE_NOT_SUPPORTED
        );

        // 2. Grouped `SELECT DISTINCT` over mixed BPCHAR in CTE/scalar & `count(DISTINCT)`.
        let cte_dist = run(
            "WITH q AS (SELECT DISTINCT coalesce(a,b) AS s FROM codes GROUP BY k,a,b) SELECT count(*) FROM q",
        )
        .unwrap();
        assert!(cte_dist.sql.contains("GROUP BY pg_proc_401(\"d0\")"));
        let cnt_dist =
            run("WITH q AS (SELECT coalesce(a,b) AS s FROM codes) SELECT count(DISTINCT s) FROM q")
                .unwrap();
        assert!(cnt_dist.sql.contains("count(DISTINCT pg_proc_401("));

        // 3. `FOR UPDATE` avoids shadowed `rowid` / `_rowid_` and fails closed when all 3 are shadowed.
        let lk1 = run("SELECT k FROM lid ORDER BY k FOR UPDATE").unwrap();
        assert!(lk1.sql.contains("_rowid_"));
        assert!(
            lk1.lock
                .unwrap()
                .sql
                .contains("_rowid_ >= ?1 AND _rowid_ <= ?1")
        );
        let lk2 = run("SELECT k FROM lid2 ORDER BY k FOR UPDATE").unwrap();
        assert!(lk2.sql.contains(", oid"));
        assert!(lk2.lock.unwrap().sql.contains("oid >= ?1 AND oid <= ?1"));
        assert_eq!(
            run("SELECT rowid FROM lid3 FOR UPDATE")
                .unwrap_err()
                .sqlstate,
            sqlstate::FEATURE_NOT_SUPPORTED
        );

        // 5. Dead-branch CTE / `generate_series(..., 0)` pruned; `LIMIT 0` emits `WHERE 0`; live zero-step defers via `pg_proc_1068`.
        let dead_gs = run(
            "SELECT CASE WHEN false THEN (SELECT i FROM generate_series(1,2,0) AS g(i)) ELSE 7 END",
        )
        .unwrap();
        assert!(!dead_gs.sql.contains("__pg_series"));
        assert_eq!(dead_gs.binds, [(type_oid::INT4, Some(Value::Int4(7)))]);
        let dead_cte = run(
            "WITH q(i) AS (SELECT 1/0) SELECT CASE WHEN true THEN 7 ELSE (SELECT i FROM q) END",
        )
        .unwrap();
        assert!(!dead_cte.sql.contains("__pg_cte_0"));
        let lim0_gs = run("SELECT i FROM generate_series(1,4,0) AS g(i) LIMIT 0").unwrap();
        assert_eq!(lim0_gs.sql, "SELECT NULL WHERE 0");
        let live_gs0 = run("SELECT i FROM generate_series(1,4,0) AS g(i)").unwrap();
        assert!(live_gs0.sql.contains("pg_proc_1068("));

        // 6. Correlated ungrouped lifted aggregate succeeds; grouped correlated lifted refuses 0A000.
        let corr_lift = run(
            "SELECT (SELECT (SELECT max(i.k)) FROM lift AS i WHERE i.k = o.k) FROM lift AS o ORDER BY o.k",
        )
        .unwrap();
        assert!(corr_lift.sql.contains("max(t1.\"k\")"));
        assert_eq!(
            run(
                "SELECT (SELECT (SELECT max(i.k)) FROM lift AS i WHERE i.k = o.k GROUP BY i.k LIMIT 1) FROM lift AS o"
            )
            .unwrap_err()
            .sqlstate,
            sqlstate::FEATURE_NOT_SUPPORTED
        );

        // 8. Nested non-recursive `WITH` scoping & shadowing; sibling isolation raises 42P01.
        let ncte = run(
            "WITH topq AS (WITH localq(v) AS (SELECT 8) SELECT v FROM localq) SELECT * FROM topq",
        )
        .unwrap();
        assert!(ncte.sql.contains("\"__pg_cte_0\""));
        assert!(ncte.sql.contains("\"__pg_cte_1\""));
        assert!(
            run(
                "WITH t(x) AS (SELECT 1) SELECT (WITH t(x) AS (SELECT 2) SELECT x FROM t), x FROM t"
            )
            .is_ok()
        );
        assert_eq!(
            run(
                "WITH a AS (WITH localq(v) AS (SELECT 8) SELECT v FROM localq), b AS (SELECT v FROM localq) SELECT * FROM b"
            )
            .unwrap_err()
            .sqlstate,
            sqlstate::UNDEFINED_TABLE
        );

        // 9. Mixed `IN` / `NOT IN` constant folding and runtime short-circuiting.
        let in_t = run("SELECT 1 IN (10/v, 1) FROM il").unwrap();
        assert_eq!(in_t.binds, [(type_oid::BOOL, Some(Value::Bool(true)))]);
        let notin_f = run("SELECT 1 NOT IN (10/v, 1) FROM il").unwrap();
        assert_eq!(notin_f.binds, [(type_oid::BOOL, Some(Value::Bool(false)))]);
        assert_eq!(
            run("SELECT 1 IN (v, 1/0) FROM il").unwrap_err().sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        let in_rt = run("SELECT v IN (0, 10/v) FROM il").unwrap();
        assert!(in_rt.sql.contains(" OR (SELECT ("));

        // 10. Nested local aggregate inside discarded `EXISTS` target drops outer `GROUP BY`.
        let ex_nest =
            run("SELECT EXISTS(SELECT (SELECT count(*) FROM lift) FROM lift GROUP BY k/(k-k))")
                .unwrap();
        assert!(!ex_nest.sql.contains("GROUP BY"));

        // 11. Scalar subquery output name propagates through `CASE` and outer cast with PG precedence.
        let cn1 = run(
            "WITH q AS (SELECT CASE WHEN true THEN 1 ELSE (SELECT 2::int) END) SELECT int4 FROM q",
        )
        .unwrap();
        assert_eq!(cn1.fields[0].name, "int4");
        let cn2 = run("WITH q AS (SELECT (SELECT 2::int)::bigint) SELECT int4 FROM q").unwrap();
        assert_eq!(cn2.fields[0].name, "int4");
        let cn3 = run("SELECT (SELECT 1 + 2)::bigint").unwrap();
        assert_eq!(cn3.fields[0].name, "?column?");

        // 13 (P3). Left-to-right folding error order in `CASE` and `COALESCE`.
        assert_eq!(
            run("SELECT CASE WHEN k=1 THEN 2147483647+1 WHEN 1/0=0 THEN 3 ELSE 4 END FROM lift")
                .unwrap_err()
                .sqlstate,
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE
        );
        assert_eq!(
            run("SELECT CASE WHEN k=1 THEN 1/0 WHEN 2147483647+1=0 THEN 3 ELSE 4 END FROM lift")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT COALESCE(CASE WHEN k=1 THEN 2147483647+1 ELSE 0 END, 1/0) FROM lift")
                .unwrap_err()
                .sqlstate,
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE
        );
    }

    /// W4-B4a2-FIX-4 (`T-PG.9.2`): regression coverage for all R4 blind-review findings —
    /// `transformAExprIn` non-Var array folding and ordering (`in_constant`, `mixed_in`),
    /// correlated lifted aggregate pre-evaluation phase (`lift_phase`), strict NULL simplification
    /// after folding constant children (`null_in`), correlated nested CTE scopes & local `WITH`
    /// emission (`nested_scope`), structural local-CTE identity in `SELECT DISTINCT ... ORDER BY`
    /// (`cte_identity`), `LIMIT 0` surviving subquery/CTE/JOIN ON planning (`limit_planning`),
    /// left-to-right boolean child folding before short-circuit (`bool_planning`), `LEFT JOIN ...
    /// ON false` / `EXISTS (... WHERE false)` series demand (`series_demand`), single-ref CTE
    /// column demand (`unused_projection`), `LIMIT 0` `CASE`/`COALESCE` error order
    /// (`limit_order`), enclosing-expression-before-SubLink folding (`sublink_order`), and
    /// upfront duplicate CTE name check (`duplicate_names`).
    #[test]
    fn t_pg_9_2_w4_b4a2_fix4_r4_regressions() {
        struct Fix4Fixture;
        impl Relations for Fix4Fixture {
            fn namespace(&self, name: &str) -> Option<u32> {
                match name {
                    "pg_catalog" => Some(amphora_pg_catalog::PG_CATALOG_NAMESPACE),
                    "public" => Some(2200),
                    _ => None,
                }
            }
            fn relation(&self, ns: u32, name: &str) -> Option<u32> {
                if ns != 2200 {
                    return None;
                }
                match name {
                    "prices" => Some(22001),
                    "items" => Some(22002),
                    "denom" => Some(22003),
                    "members" => Some(22004),
                    "pairs" => Some(22005),
                    "amounts" => Some(22006),
                    "ac" => Some(22007),
                    "derived" => Some(22008),
                    "driving" => Some(22009),
                    "switches" => Some(22010),
                    "ratings" => Some(22011),
                    _ => None,
                }
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                let n = match oid {
                    22001 => "prices",
                    22002 => "items",
                    22003 => "denom",
                    22004 => "members",
                    22005 => "pairs",
                    22006 => "amounts",
                    22007 => "ac",
                    22008 => "derived",
                    22009 => "driving",
                    22010 => "switches",
                    22011 => "ratings",
                    _ => return None,
                };
                Some((2200, n.to_owned()))
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                (oid == 2200).then(|| "public".to_owned())
            }
            fn columns(&self, oid: u32) -> Vec<Column> {
                let col = |name: &str| Column {
                    name: name.to_owned(),
                    type_oid: type_oid::INT4,
                    typmod: -1,
                    not_null: false,
                };
                match oid {
                    22001 | 22007 | 22008 => vec![col("k"), col("v")],
                    22002 => vec![col("k"), col("z")],
                    22003 => vec![col("z")],
                    22004 | 22005 | 22006 | 22009 | 22010 | 22011 => vec![col("k")],
                    _ => Vec::new(),
                }
            }
        }
        let run = |sql: &str| -> Result<Lowered, Error> {
            let zone = crate::tz::time_zone("UTC").unwrap();
            let path = SearchPath::new(&["public"], "postgres", None, |n| Fix4Fixture.namespace(n));
            let session = Session {
                path: &path,
                relations: &Fix4Fixture,
                time_zone: &zone,
                now: Some(7),
            };
            let (tree, stmts) = gram::parse(sql.as_bytes()).expect(sql);
            let query = analyze(&tree, stmts[0], &session, &[])?;
            lower(&query, &session, &[])
        };

        // 1. `in_constant` & `mixed_in`.
        assert_eq!(
            run("UPDATE prices SET v=0 WHERE 1 IN (1,1/0)")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT 1 IN (1,1/0)").unwrap_err().sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT 1 NOT IN (1,2147483647+1)")
                .unwrap_err()
                .sqlstate,
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE
        );
        let mix_in = run("SELECT k IN (10/z,1,2) FROM items").unwrap();
        assert!(mix_in.sql.contains("\"k\" IN (?1, ?2)"));
        let mix_not = run("SELECT k NOT IN (10/z,1,2) FROM items").unwrap();
        assert!(mix_not.sql.contains("\"k\" NOT IN (?1, ?2)"));
        let single_const = run("SELECT k IN (10/z,1) FROM items").unwrap();
        assert!(!single_const.sql.contains("\"k\" IN ("));

        // 2. `lift_phase`: correlated lifted aggregates pre-evaluate before CASE and HAVING.
        let lp_case = run(
            "SELECT o.k,(SELECT CASE WHEN o.k=1 THEN 7 ELSE (SELECT max(1/i.v)) END FROM ac AS i WHERE i.k=o.k) FROM ac AS o ORDER BY o.k",
        )
        .unwrap();
        assert!(lp_case.sql.contains("WHERE (SELECT (CASE WHEN (max("));
        let lp_hav = run(
            "SELECT o.k,(SELECT (SELECT max(1/i.v)) FROM ac AS i WHERE i.k=o.k HAVING count(*)>9) FROM ac AS o ORDER BY o.k",
        )
        .unwrap();
        let probe_pos = lp_hav.sql.find("WHERE (SELECT (CASE WHEN (max(");
        let having_pos = lp_hav.sql.find(" AND (pg_proc_");
        assert!(probe_pos.is_some() && having_pos.is_some() && probe_pos < having_pos);

        // 3. `null_in` & strict NULL simplification.
        let ni1 = run("SELECT NULL::int IN (z,10/z) FROM denom").unwrap();
        assert_eq!(ni1.binds, [(type_oid::BOOL, None)]);
        assert!(!ni1.sql.contains("pg_proc_154"));
        let ni2 = run("SELECT NULL::int NOT IN (z,10/z) FROM denom").unwrap();
        assert_eq!(ni2.binds, [(type_oid::BOOL, None)]);
        let eq_null = run("SELECT NULL::int = 10/z FROM denom").unwrap();
        assert_eq!(eq_null.binds, [(type_oid::BOOL, None)]);
        assert_eq!(
            run("SELECT NULL::int = z+(1/0) FROM denom")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );

        // 4. `nested_scope`: correlated nested CTE emits locally where outer `t0` is visible.
        let nscope = run(
            "SELECT o.k,(WITH local(x) AS (SELECT o.k+1) SELECT x FROM local) FROM members AS o ORDER BY o.k",
        )
        .unwrap();
        assert!(nscope.sql.contains("(WITH \"__pg_cte_0\"(\"c0\") AS ("));
        assert!(!nscope.sql.starts_with("WITH "));

        // 5. `cte_identity`: structural equality compares local CTE definitions & bindings.
        assert!(
            run("SELECT DISTINCT (WITH q(x) AS (SELECT 1) SELECT x FROM q) ORDER BY (WITH q(x) AS (SELECT 1) SELECT x FROM q)")
                .is_ok()
        );
        assert_eq!(
            run("SELECT DISTINCT (WITH q(x) AS (SELECT 1) SELECT 8) ORDER BY (WITH q(x) AS (SELECT 2) SELECT 8)")
                .unwrap_err()
                .sqlstate,
            sqlstate::INVALID_COLUMN_REFERENCE
        );

        // 6. `limit_planning`.
        assert_eq!(
            run("SELECT (SELECT 1/0) LIMIT 0").unwrap_err().sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("WITH q(x) AS (SELECT 1/0) SELECT x FROM q LIMIT 0")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT 1 FROM pairs AS a JOIN pairs AS b ON a.k=b.k AND 1/0=0 LIMIT 0")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT 1 FROM generate_series(1,5,0) AS s(i) LIMIT 0")
                .unwrap()
                .sql,
            "SELECT NULL WHERE 0"
        );
        assert_eq!(
            run("WITH q(x) AS (SELECT 1/0) SELECT 5 FROM q LIMIT 0")
                .unwrap()
                .sql,
            "SELECT NULL WHERE 0"
        );

        // 7. `bool_planning`.
        assert_eq!(
            run("SELECT (k+1/0>0) AND false FROM amounts")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT k FROM amounts WHERE (k+1/0>0) AND (2147483647+1>0)")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );

        // 8. `series_demand`.
        let lj = run(
            "SELECT d.k,g.x FROM driving AS d LEFT JOIN generate_series(1,3,0) AS g(x) ON false ORDER BY d.k",
        )
        .unwrap();
        assert!(!lj.sql.contains("__pg_series"));
        assert!(!lj.sql.contains("LEFT JOIN"));
        let ex_gs = run(
            "SELECT x FROM generate_series(1,2,1) AS g(x) WHERE NOT EXISTS(SELECT 1 FROM generate_series(1,2,0) AS h(x) WHERE false)",
        )
        .unwrap();
        assert!(ex_gs.sql.contains("WITH RECURSIVE \"__pg_series\""));
        assert!(!ex_gs.sql.contains("pg_proc_1068"));

        // 9. `unused_projection`.
        let up_ok = run("WITH c(x,y) AS (SELECT 42,1/0) SELECT x FROM c").unwrap();
        assert!(up_ok.sql.contains("SELECT ?1, NULL"));
        assert_eq!(
            run("WITH c(x,y) AS (SELECT 42,1/0) SELECT y FROM c")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("WITH c(x,y) AS (SELECT 42,1/0) SELECT (SELECT x FROM c),(SELECT x FROM c)")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );

        // 11. `limit_order`.
        assert_eq!(
            run(
                "SELECT CASE WHEN k=0 THEN 1/0 WHEN 2147483647+1=0 THEN 4 END FROM switches LIMIT 0"
            )
            .unwrap_err()
            .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT COALESCE(CASE WHEN k=0 THEN 2147483647+1 END,1/0) FROM switches LIMIT 0")
                .unwrap_err()
                .sqlstate,
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE
        );

        // 12. `sublink_order`.
        assert_eq!(
            run("SELECT (SELECT 1/0),2147483647+1")
                .unwrap_err()
                .sqlstate,
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE
        );
        assert_eq!(
            run(
                "SELECT CASE WHEN k=0 THEN (SELECT 1/0) WHEN 2147483647+1=0 THEN 2 END FROM ratings"
            )
            .unwrap_err()
            .sqlstate,
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE
        );

        // 13. `duplicate_names`.
        assert_eq!(
            run("WITH q(x) AS (SELECT missing),q(x) AS (SELECT 2) SELECT x FROM q")
                .unwrap_err()
                .sqlstate,
            sqlstate::DUPLICATE_ALIAS
        );
    }

    /// W4-B4a2-FIX-4 (`T-PG.9.2`): new iterative planner (`fold_expr` / `drain_tasks`),
    /// structural `local_ctes` equality, and correlated nested `WITH` stay flat on a 256 KiB stack.
    #[test]
    fn t_pg_9_2_deep_r4_planner_and_cte_equality_take_no_stack() {
        let mut bool_expr = String::from("(aid > 0)");
        for _ in 0..80 {
            bool_expr = format!("({bool_expr} AND true)");
        }
        let bool_sql = format!("SELECT {bool_expr} FROM pgbench_accounts");

        let mut corr_with = String::from("SELECT o.aid + 1 AS v");
        for _ in 0..40 {
            corr_with = format!("WITH c(v) AS ({corr_with}) SELECT v FROM c");
        }
        let corr_sql = format!("SELECT ({corr_with}) FROM pgbench_accounts AS o");

        let mut nested_eq = String::from("SELECT 1 AS v");
        for _ in 0..40 {
            nested_eq = format!("WITH q(v) AS ({nested_eq}) SELECT v FROM q");
        }
        let eq_sql = format!("SELECT DISTINCT ({nested_eq}) ORDER BY ({nested_eq})");

        let done = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                assert!(lowered(&bool_sql).is_ok());
                let c = lowered(&corr_sql).unwrap();
                assert!(c.sql.contains("(WITH \"__pg_cte_"));
                assert!(lowered(&eq_sql).is_ok());
            })
            .unwrap()
            .join();
        assert!(done.is_ok());
    }

    /// W4-B4a2-R5-FOLLOWUP (`T-PG.9.2`): unit regressions for all 8 P1-P2 and 5 P3 R5 findings
    /// (IN-list level-0 Var partition + eager array evaluation, syntactic CTE refcount pre-pruning,
    /// grouped correlated local WITH lifting, pre-probe HAVING gate, transaction-STABLE clock,
    /// inlinable CTE pull-up folding, unused aggregate target elision, bpchar DISTINCT empty-group
    /// anchor, sort-only aggregate anchor, IN(SELECT) LHS-first order, post-order JOIN ON,
    /// CTE planning order, and EXISTS limit eligibility).
    #[test]
    fn t_pg_9_2_w4_b4a2_r5_followup_regressions() {
        struct R5Fixture;
        impl Relations for R5Fixture {
            fn namespace(&self, name: &str) -> Option<u32> {
                match name {
                    "pg_catalog" => Some(amphora_pg_catalog::PG_CATALOG_NAMESPACE),
                    "public" => Some(2200),
                    _ => None,
                }
            }
            fn relation(&self, ns: u32, name: &str) -> Option<u32> {
                if ns != 2200 {
                    return None;
                }
                match name {
                    "choices" => Some(50001),
                    "pending" => Some(50002),
                    "rates" => Some(50003),
                    "postings" => Some(50004),
                    "invoices" => Some(50005),
                    "weight" => Some(50006),
                    "empty" => Some(50007),
                    "ordering" => Some(50008),
                    "items" => Some(50009),
                    "edges" => Some(50010),
                    "clocked" => Some(50011),
                    _ => None,
                }
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                let n = match oid {
                    50001 => "choices",
                    50002 => "pending",
                    50003 => "rates",
                    50004 => "postings",
                    50005 => "invoices",
                    50006 => "weight",
                    50007 => "empty",
                    50008 => "ordering",
                    50009 => "items",
                    50010 => "edges",
                    50011 => "clocked",
                    _ => return None,
                };
                Some((2200, n.to_owned()))
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                (oid == 2200).then(|| "public".to_owned())
            }
            fn columns(&self, oid: u32) -> Vec<Column> {
                let c = |name: &str, type_oid: u32| Column {
                    name: name.to_owned(),
                    type_oid,
                    typmod: -1,
                    not_null: false,
                };
                match oid {
                    50001 | 50002 | 50004 | 50007 | 50008 | 50009 | 50010 => {
                        vec![c("k", type_oid::INT4)]
                    }
                    50003 => vec![c("factor", type_oid::INT4)],
                    50005 => vec![c("k", type_oid::INT4), c("v", type_oid::INT4)],
                    50006 => vec![c("v", type_oid::INT4)],
                    50011 => vec![c("id", type_oid::INT4)],
                    _ => Vec::new(),
                }
            }
        }
        let run = |sql: &str| -> Result<Lowered, Error> {
            let zone = crate::tz::time_zone("UTC").unwrap();
            let path = SearchPath::new(&["public"], "postgres", None, |n| R5Fixture.namespace(n));
            let session = Session {
                path: &path,
                relations: &R5Fixture,
                time_zone: &zone,
                now: Some(820_000_000_000_000),
            };
            let (tree, stmts) = gram::parse(sql.as_bytes()).expect(sql);
            let q = analyze(&tree, stmts[0], &session, &[])?;
            lower(&q, &session, &[])
        };

        // 1. P1 `in_sublink` & `in_cardinality`: uncorrelated SubLink is non-Var and evaluated eagerly.
        for sql in [
            "SELECT 1 IN (1, (SELECT 1/0))",
            "SELECT 1 NOT IN (1, (SELECT 1/0))",
            "DELETE FROM pending WHERE 1 IN (1, (SELECT 1/0))",
        ] {
            assert_eq!(
                run(sql).unwrap_err().sqlstate,
                sqlstate::DIVISION_BY_ZERO,
                "{sql}"
            );
        }
        let in_card = run("DELETE FROM pending WHERE 1 IN (1, (SELECT k FROM choices))").unwrap();
        assert!(in_card.sql.contains("pg_proc_2803"));
        assert!(in_card.sql.contains("= 0) THEN NULL ELSE"));
        let in_short = run("SELECT k IN (10/(k-1), (SELECT 1), 2) FROM pending").unwrap();
        assert!(in_short.sql.contains("IN ("));

        // 2. P1 `cte_refcount` & `cte_cardinality`: syntactic refs counted before pruning.
        assert_eq!(
            run(
                "WITH q(x,y) AS (SELECT 7,1/0) INSERT INTO postings VALUES (CASE WHEN false THEN (SELECT x FROM q) ELSE (SELECT x FROM q) END)"
            )
            .unwrap_err()
            .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run(
                "WITH q(x,y) AS (SELECT 8,1/0), unused(z) AS (SELECT x FROM q) INSERT INTO postings VALUES ((SELECT x FROM q))"
            )
            .unwrap_err()
            .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        let cte_card = run(
            "WITH q(k,factor) AS (SELECT 7,(SELECT factor FROM rates)) INSERT INTO postings VALUES (CASE WHEN false THEN (SELECT k FROM q) ELSE (SELECT k FROM q) END)",
        )
        .unwrap();
        assert!(cte_card.sql.contains("pg_proc_2803"));

        // 3. P2 `grouped_cte`: grouped query with correlated local WITH lifts into derived table.
        let gcte = run(
            "SELECT o.k, (WITH c(x) AS (SELECT o.k) SELECT x FROM c) FROM items AS o GROUP BY o.k ORDER BY o.k",
        )
        .unwrap();
        assert!(gcte.sql.contains("\"__pg_lagg\".\"v0\""));

        // 4. P2 `having_gate`: non-aggregate HAVING predicates precede the lifted-aggregate probe.
        let hgate = run(
            "UPDATE invoices AS o SET v=(SELECT (SELECT max(1/i.v)) FROM invoices AS i WHERE i.k=o.k HAVING false)",
        )
        .unwrap();
        let where_pos = hgate.sql.find("WHERE (?").unwrap();
        let probe_pos = hgate.sql.rfind("max(pg_proc_154").unwrap();
        assert!(where_pos < probe_pos);

        // 5. P2 `stable_clock`: CURRENT_TIMESTAMP is STABLE, not folded as IMMUTABLE at plan time.
        for sql in [
            "SELECT CASE WHEN CURRENT_TIMESTAMP IS NOT NULL THEN 7 ELSE (SELECT 1/0) END LIMIT 0",
            "INSERT INTO clocked VALUES (CASE WHEN CURRENT_TIMESTAMP IS NOT NULL THEN 7 ELSE 1/0 END)",
        ] {
            assert_eq!(
                run(sql).unwrap_err().sqlstate,
                sqlstate::DIVISION_BY_ZERO,
                "{sql}"
            );
        }

        // 6. P2 `cte_inline`: eligible single-ref CTE constants fold consumer; LIMIT blocks pull-up.
        for sql in [
            "WITH q(x) AS (SELECT 1) SELECT CASE WHEN x=1 THEN 7 ELSE 1/0 END FROM q",
            "WITH q(x) AS (SELECT NULL::int) SELECT x + (SELECT 1/0) FROM q",
            "WITH q(x) AS (SELECT 1) SELECT COALESCE(x, 1/0) FROM q",
            "WITH q(k) AS (SELECT 1), r(v) AS (SELECT k+1 FROM q) SELECT CASE WHEN v=2 THEN 3 ELSE 1/0 END FROM r",
        ] {
            assert!(run(sql).is_ok(), "{sql}");
        }
        assert_eq!(
            run("WITH q(x) AS (SELECT 1 LIMIT 1) SELECT COALESCE(x, 1/0) FROM q")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );

        // 7. P2 `cte_unused_agg`: unused aggregate column elided with single-group cardinality kept.
        let unused_agg =
            run("WITH q(x) AS (SELECT max(10/v) FROM weight) SELECT 1 FROM q").unwrap();
        assert!(!unused_agg.sql.contains("pg_proc_154"));
        assert!(unused_agg.sql.contains("HAVING count(*) >= 0"));
        let used_agg = run("WITH q(x) AS (SELECT max(10/v) FROM weight) SELECT x FROM q").unwrap();
        assert!(used_agg.sql.contains("pg_proc_154"));

        // 8. P2 `empty_group`: bpchar DISTINCT wrapper preserves aggregate cardinality.
        let eg1 = run(
            "SELECT DISTINCT CASE WHEN count(*)=0 AND false THEN 'b'::bpchar ELSE 'a'::bpchar END FROM empty",
        )
        .unwrap();
        assert!(eg1.sql.contains("HAVING count(*) >= 0"));
        let eg2 = run(
            "SELECT DISTINCT CASE WHEN count(*)=0 AND false THEN 'b'::bpchar ELSE 'a'::bpchar END FROM empty HAVING true",
        )
        .unwrap();
        assert!(eg2.sql.contains("HAVING (count(*) >= 0 AND ("));

        // 9. P3 `sort_aggregate`: ORDER BY-only aggregate anchors single-group aggregation.
        let sa = run("SELECT 5 FROM ordering ORDER BY count(*)").unwrap();
        assert!(sa.sql.contains("HAVING count(*) >= 0"));

        // 10. P3 `in_subquery_order`: left-side SubLinks plan before right query.
        assert_eq!(
            run("SELECT (SELECT 1/0) IN (SELECT 2147483647+1)")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT (SELECT 2147483647+1) IN (SELECT 1/0) LIMIT 0")
                .unwrap_err()
                .sqlstate,
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE
        );

        // 11. P3 `join_order`: child joins first and each ON's SubLinks finish before WHERE.
        assert_eq!(
            run("SELECT 1 FROM edges AS a LEFT JOIN edges AS b ON 1/0=0 LEFT JOIN edges AS c ON 2147483647+1=0")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT 1 FROM edges AS a JOIN edges AS b ON (SELECT 1/0)=0 WHERE 2147483647+1=0")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );

        // 12. P3 `cte_plan_order`: inlined CTEs plan in use order, materialized before parent.
        assert_eq!(
            run("WITH a(k) AS (SELECT 1/0), b(k) AS (SELECT 2147483647+1) SELECT (SELECT k FROM a),(SELECT k FROM b)")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("WITH a(k) AS (SELECT 2147483647+1), b(k) AS (SELECT 1/0) SELECT (SELECT k FROM a),(SELECT k FROM b)")
                .unwrap_err()
                .sqlstate,
            sqlstate::NUMERIC_VALUE_OUT_OF_RANGE
        );
        assert_eq!(
            run(
                "WITH a(k) AS (SELECT 1/0) SELECT (SELECT k FROM a),(SELECT k FROM a),2147483647+1"
            )
            .unwrap_err()
            .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );

        // 13. P3 `exists_limit`: negative LIMIT disqualifies EXISTS target dropping.
        assert_eq!(
            run("SELECT EXISTS(SELECT 1/0 LIMIT -1)")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert_eq!(
            run("SELECT EXISTS(SELECT 1/0 LIMIT 0)")
                .unwrap_err()
                .sqlstate,
            sqlstate::DIVISION_BY_ZERO
        );
        assert!(run("SELECT EXISTS(SELECT 1/0 LIMIT 1)").is_ok());
    }

    /// W4-B4a2-R5-FOLLOWUP (`T-PG.9.2`): deep chained inlinable CTEs, nested IN-list SubLinks,
    /// deep LEFT JOIN chains, and deep AND-nested HAVING probes stay flat on a 256 KiB stack.
    #[test]
    fn t_pg_9_2_deep_r5_followup_takes_no_stack() {
        let mut cte_parts = vec![String::from("q0(v) AS (SELECT 1)")];
        for i in 1..40 {
            let prev = i - 1;
            cte_parts.push(format!("q{i}(v) AS (SELECT v + 1 FROM q{prev})"));
        }
        let cte_sql = format!(
            "WITH {} SELECT CASE WHEN v = 40 THEN 7 ELSE 1/0 END FROM q39",
            cte_parts.join(", ")
        );

        let mut joins_sql = String::from("SELECT 1 FROM pgbench_accounts AS a0");
        for i in 1..30 {
            joins_sql.push_str(&format!(
                " LEFT JOIN pgbench_accounts AS a{i} ON a{i}.aid = a0.aid"
            ));
        }

        let mut in_nested = String::from("SELECT true");
        for _ in 0..25 {
            in_nested = format!("SELECT ({in_nested}) IN (SELECT true)");
        }

        let mut having_and = String::from("o.aid < 0");
        for _ in 0..60 {
            having_and = format!("({having_and} AND o.aid < 1)");
        }
        let having_sql = format!(
            "SELECT o.aid, (SELECT (SELECT max(i.aid)) FROM pgbench_accounts AS i WHERE i.aid = o.aid HAVING {having_and}) FROM pgbench_accounts AS o"
        );

        let done = std::thread::Builder::new()
            .stack_size(256 * 1024)
            .spawn(move || {
                assert!(lowered(&cte_sql).is_ok());
                assert!(lowered(&joins_sql).is_ok());
                assert!(lowered(&in_nested).is_ok());
                assert!(lowered(&having_sql).is_ok());
            })
            .unwrap()
            .join();
        assert!(done.is_ok());
    }

    /// W4-B4a2-R6 (`T-PG.9.2`): PG 19 `is_simple_subquery` CTE pull-up barriers (`ORDER BY` and
    /// nested `WITH`).
    #[test]
    fn t_pg_9_2_w4_b4a2_r6_cte_barriers() {
        struct R6Fixture;
        impl Relations for R6Fixture {
            fn namespace(&self, name: &str) -> Option<u32> {
                match name {
                    "pg_catalog" => Some(amphora_pg_catalog::PG_CATALOG_NAMESPACE),
                    "public" => Some(2200),
                    _ => None,
                }
            }
            fn relation(&self, ns: u32, name: &str) -> Option<u32> {
                if ns == 2200 && name == "totals" {
                    Some(60001)
                } else {
                    None
                }
            }
            fn name(&self, oid: u32) -> Option<(u32, String)> {
                (oid == 60001).then(|| (2200, "totals".to_owned()))
            }
            fn namespace_name(&self, oid: u32) -> Option<String> {
                (oid == 2200).then(|| "public".to_owned())
            }
            fn columns(&self, oid: u32) -> Vec<Column> {
                if oid == 60001 {
                    vec![Column {
                        name: "v".to_owned(),
                        type_oid: type_oid::INT4,
                        typmod: -1,
                        not_null: false,
                    }]
                } else {
                    Vec::new()
                }
            }
        }
        let run = |sql: &str| -> Result<Lowered, Error> {
            let zone = crate::tz::time_zone("UTC").unwrap();
            let path = SearchPath::new(&["public"], "postgres", None, |n| R6Fixture.namespace(n));
            let session = Session {
                path: &path,
                relations: &R6Fixture,
                time_zone: &zone,
                now: Some(820_000_000_000_000),
            };
            let (tree, stmts) = gram::parse(sql.as_bytes()).expect(sql);
            let q = analyze(&tree, stmts[0], &session, &[])?;
            lower(&q, &session, &[])
        };

        // ORDER BY, nested WITH, and LIMIT block PG 19 `is_simple_subquery` pull-up so
        // COALESCE(x, 1/0) still evaluates 1/0 -> 22012.
        for sql in [
            "WITH q(x) AS (SELECT 7 ORDER BY 1) INSERT INTO totals VALUES ((SELECT COALESCE(x,1/0) FROM q))",
            "WITH q(x) AS (WITH c AS (SELECT 1) SELECT 8) INSERT INTO totals VALUES ((SELECT COALESCE(x,1/0) FROM q))",
            "WITH q(x) AS (SELECT 9 LIMIT 1) INSERT INTO totals VALUES ((SELECT COALESCE(x,1/0) FROM q))",
            "WITH q(x) AS (SELECT 7 ORDER BY 1) SELECT COALESCE(x, 1/0) FROM q",
            "WITH q(x) AS (WITH c AS (SELECT 1) SELECT 8) SELECT COALESCE(x, 1/0) FROM q",
            "WITH q(x) AS (WITH c(y) AS (SELECT 8) SELECT y FROM c) SELECT COALESCE(x, 1/0) FROM q",
        ] {
            let err = run(sql).expect_err(sql);
            assert_eq!(err.sqlstate, sqlstate::DIVISION_BY_ZERO, "{sql}");
        }
        // Plain single-ref CTE without barriers still folds x = 10 and drops 1/0.
        let plain_insert = run(
            "WITH q(x) AS (SELECT 10) INSERT INTO totals VALUES ((SELECT COALESCE(x,1/0) FROM q))",
        )
        .unwrap();
        assert!(
            !plain_insert.sql.contains("pg_proc_154"),
            "{}",
            plain_insert.sql
        );
        assert!(
            plain_insert
                .binds
                .contains(&(type_oid::INT4, Some(Value::Int4(10)))),
            "{:?}",
            plain_insert.binds
        );
        // Non-erroring CTEs with ORDER BY or nested WITH still lower cleanly; inner simple CTE
        // pulls up inside outer CTE's own body.
        for sql in [
            "WITH q(x) AS (SELECT 7 ORDER BY 1) INSERT INTO totals VALUES ((SELECT COALESCE(x,0) FROM q))",
            "WITH q(x) AS (WITH c AS (SELECT 1) SELECT 8) INSERT INTO totals VALUES ((SELECT COALESCE(x,0) FROM q))",
            "WITH q(x) AS (WITH c(y) AS (SELECT 8) SELECT COALESCE(y, 1/0) FROM c) SELECT x FROM q",
        ] {
            assert!(run(sql).is_ok(), "{sql}");
        }
    }

    /// W4-B4a2-R6 (`T-PG.9.2`): PG 19 `simplify_EXISTS_query` folds `LIMIT` before targetlist when
    /// no aggregate or `HAVING` blocker prevents simplification.
    #[test]
    fn t_pg_9_2_w4_b4a2_r6_exists_error_order() {
        for (sql, expected) in [
            (
                "SELECT EXISTS(SELECT 1/0 LIMIT 2147483647+1)",
                sqlstate::NUMERIC_VALUE_OUT_OF_RANGE,
            ),
            (
                "SELECT EXISTS(SELECT 2147483647+1 LIMIT 1/0)",
                sqlstate::DIVISION_BY_ZERO,
            ),
            (
                "SELECT EXISTS(SELECT 1/0 LIMIT 0)",
                sqlstate::DIVISION_BY_ZERO,
            ),
            (
                "SELECT EXISTS(SELECT 1/0 LIMIT -1)",
                sqlstate::DIVISION_BY_ZERO,
            ),
            (
                "SELECT EXISTS(SELECT 1/0 LIMIT CASE WHEN false THEN 1 ELSE 2147483647+1 END)",
                sqlstate::NUMERIC_VALUE_OUT_OF_RANGE,
            ),
            (
                "SELECT EXISTS(SELECT 1/0 LIMIT (SELECT 1) + (2147483647+1))",
                sqlstate::NUMERIC_VALUE_OUT_OF_RANGE,
            ),
            (
                "SELECT EXISTS(SELECT 1/0 LIMIT (SELECT 2147483647+1))",
                sqlstate::DIVISION_BY_ZERO,
            ),
            (
                "SELECT EXISTS(SELECT max(1/0) LIMIT 2147483647+1)",
                sqlstate::DIVISION_BY_ZERO,
            ),
            (
                "SELECT EXISTS(SELECT 1/0 HAVING true LIMIT 2147483647+1)",
                sqlstate::DIVISION_BY_ZERO,
            ),
            (
                "SELECT (SELECT 1/0 LIMIT 2147483647+1)",
                sqlstate::DIVISION_BY_ZERO,
            ),
            (
                "SELECT 1 WHERE EXISTS(SELECT 1/0 LIMIT 2147483647+1)",
                sqlstate::NUMERIC_VALUE_OUT_OF_RANGE,
            ),
            (
                "SELECT EXISTS(SELECT 1/0 FROM pgbench_accounts GROUP BY aid LIMIT 2147483647+1)",
                sqlstate::NUMERIC_VALUE_OUT_OF_RANGE,
            ),
        ] {
            let err = lowered(sql).expect_err(sql);
            assert_eq!(err.sqlstate, expected, "{sql}");
        }
        for sql in [
            "SELECT EXISTS(SELECT 1/0 LIMIT 1)",
            "SELECT EXISTS(SELECT 1/0 LIMIT NULL)",
            "SELECT EXISTS(SELECT 1/0 LIMIT CASE WHEN true THEN 1 ELSE 2147483647+1 END)",
            "SELECT EXISTS(SELECT 1/0 LIMIT CASE WHEN true THEN 1 ELSE (SELECT 1/0) END)",
        ] {
            let out = lowered(sql).unwrap();
            assert_eq!(out.sql, "SELECT (EXISTS (SELECT 1))", "{sql}");
        }
    }

    /// W4-B4b: Typed `lower_ir` eliminates `pg_proc_*` comparison/identity-cast opacity barriers
    /// while preserving exact PG 19 checked arithmetic (`pg_proc_177`, `pg_proc_154`) and
    /// `bpchar` trailing-space semantics.
    #[test]
    fn w4_b4b_lower_ir_eliminates_comparison_barriers_and_preserves_checked_ops() {
        fn push_select<'a>(sel: &'a ir::IrSelect, stack: &mut Vec<&'a ir::IrExpr>) {
            for c in &sel.columns {
                stack.push(&c.expr);
            }
            if let Some(w) = &sel.where_clause {
                stack.push(w);
            }
            for g in &sel.group_by {
                stack.push(g);
            }
            if let Some(h) = &sel.having {
                stack.push(h);
            }
            for s in &sel.order_by {
                stack.push(&s.expr);
            }
        }
        let collect_calls = |stmt: &ir::IrStmt| -> Vec<String> {
            let mut calls = Vec::new();
            let mut expr_stack: Vec<&ir::IrExpr> = Vec::new();
            if let ir::IrStmt::Select(sel) = stmt {
                push_select(sel, &mut expr_stack);
            }
            while let Some(e) = expr_stack.pop() {
                match e {
                    ir::IrExpr::Call { name, args, .. } => {
                        calls.push(name.clone());
                        expr_stack.extend(args.iter());
                    }
                    ir::IrExpr::Binary { left, right, .. } => {
                        expr_stack.push(left);
                        expr_stack.push(right);
                    }
                    ir::IrExpr::Not(inner) | ir::IrExpr::IsNull { expr: inner, .. } => {
                        expr_stack.push(inner);
                    }
                    ir::IrExpr::Case {
                        when_then,
                        else_expr,
                    } => {
                        for (w, t) in when_then {
                            expr_stack.push(w);
                            expr_stack.push(t);
                        }
                        if let Some(el) = else_expr {
                            expr_stack.push(el);
                        }
                    }
                    ir::IrExpr::InList { lhs, rhs, .. } => {
                        expr_stack.push(lhs);
                        expr_stack.extend(rhs.iter());
                    }
                    ir::IrExpr::InSelect { lhs, select, .. } => {
                        expr_stack.push(lhs);
                        push_select(select, &mut expr_stack);
                    }
                    ir::IrExpr::Exists(sel) | ir::IrExpr::Subquery(sel) => {
                        push_select(sel, &mut expr_stack);
                    }
                    ir::IrExpr::Null
                    | ir::IrExpr::Bool(_)
                    | ir::IrExpr::Int(_)
                    | ir::IrExpr::Str(_)
                    | ir::IrExpr::Param(_)
                    | ir::IrExpr::Column { .. } => {}
                }
            }
            calls
        };

        let lower_sql_ir = |sql: &str| {
            let (tree, stmts) = gram::parse(sql.as_bytes()).unwrap();
            let rel = Accounts;
            let path = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
            let tz = crate::tz::time_zone("UTC").unwrap();
            let session = Session {
                relations: &rel,
                path: &path,
                time_zone: &tz,
                now: Some(0),
            };
            let query = analyze(&tree, stmts[0], &session, &[]).unwrap();
            ir::lower_ir(&query, &session, &[]).unwrap()
        };

        // 1. HAVING count(*) > 5 uses native `>` with ZERO `pg_proc_*` comparison wrapper!
        let having = lower_sql_ir(
            "SELECT aid, count(*) FROM pgbench_accounts GROUP BY aid HAVING count(*) > 5",
        );
        let having_calls = collect_calls(&having.stmt);
        assert!(
            !having_calls.iter().any(|c| c.starts_with("pg_proc_")),
            "expected zero pg_proc_* barriers on HAVING count(*) > 5, got {having_calls:?}"
        );

        // 2. Identity cast `aid::int8 = 10` lowers directly to native `=` with zero `pg_proc_*`!
        let cast_eq = lower_sql_ir("SELECT aid FROM pgbench_accounts WHERE aid::int8 = 10::int8");
        let cast_calls = collect_calls(&cast_eq.stmt);
        assert!(
            !cast_calls.iter().any(|c| c.starts_with("pg_proc_")),
            "expected zero pg_proc_* barriers on aid::int8 = 10::int8, got {cast_calls:?}"
        );

        // 3. Checked arithmetic `abalance + 1 = 10` eliminates the `int4eq` barrier while keeping
        //    checked `pg_proc_177` (`int4pl`) so PG 19 `22003` overflow semantics stay 100% exact!
        let arith_eq = lower_sql_ir("SELECT aid FROM pgbench_accounts WHERE abalance + 1 = 10");
        let arith_calls = collect_calls(&arith_eq.stmt);
        assert!(
            arith_calls.iter().any(|c| c == "pg_proc_177"),
            "expected checked int4pl (pg_proc_177) to be preserved, got {arith_calls:?}"
        );
        assert!(
            !arith_calls.iter().any(|c| c == "pg_proc_65"),
            "expected int4eq (pg_proc_65) comparison barrier to be eliminated, got {arith_calls:?}"
        );
    }
}
