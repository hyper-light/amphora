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

use amphora_pg_catalog::Proc;
use amphora_pg_catalog::data::type_oid;
use amphora_pg_parser::tree::{BoolOp, LockStrength, LockWait};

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
    let used_ctes = reachable_ctes(query);
    let mut snapshot_cte = None;
    match query.command {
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
            let roots: Vec<ExprId> = query.targets.iter().map(|t| t.expr).collect();
            if dml_subqueries_read_target(query, target_idx, target_oid, &roots)? {
                snapshot_cte = Some(SnapshotCte {
                    name: names.snapshot_name.clone(),
                    target_oid,
                    target_idx,
                });
            }
        }
        Command::Insert => {
            if let Some(oc) = query.exprs.on_conflict.as_ref()
                && let OnConflictAction::Update {
                    targets,
                    where_clause,
                } = &oc.action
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
                let mut roots: Vec<ExprId> = targets.iter().map(|t| t.expr).collect();
                roots.extend(*where_clause);
                if dml_subqueries_read_target(query, target_idx, target_oid, &roots)? {
                    return Err(Error::unsupported(
                        "a subquery reading the target table in a multi-row INSERT ... ON CONFLICT DO UPDATE",
                    ));
                }
            }
        }
        Command::Select | Command::Delete => {}
    }
    let mut writer = Writer {
        query,
        session,
        params,
        constant: query.exprs.constant(),
        folded: query.exprs.folded(),
        aliased: aliased || snapshot_cte.is_some(),
        cte_names: names.cte_names.clone(),
        series_name: names.series_name.clone(),
        upsert_target_alias: names.upsert_target_alias.clone(),
        lifted_alias: names.lifted_alias.clone(),
        snapshot_cte,
        row_lock_table: None,
        lifted_plans: Vec::new(),
        conditions: Vec::new(),
        sql: String::new(),
        binds: Vec::new(),
        bound: vec![0; query.exprs.iter().count()],
        in_upsert_update: false,
    };
    let mut lock = None;
    writer.with_preamble(&used_ctes)?;
    match query.command {
        Command::Select => {
            if query.targets.iter().all(|target| target.junk) {
                return Err(Error::unsupported("a SELECT of no columns"));
            }
            let lifted_plan = if query.exprs.has_aggregates && query.locking.is_none() {
                find_lifted_agg_plan(
                    query,
                    query.exprs.top_query_id,
                    query.from,
                    &query.targets,
                    &query.group,
                    query.exprs.having,
                    &writer.lifted_alias,
                )?
            } else {
                None
            };
            let distinct_bpchar = query.exprs.distinct
                && query
                    .targets
                    .iter()
                    .any(|t| !t.junk && writer.is_unconstrained_bpchar(t.expr));
            if let Some(plan) = lifted_plan {
                let inner_sql = writer.emit_lifted_inner_select(
                    &plan,
                    query.from,
                    query.filter,
                    &query.targets,
                    &query.group,
                )?;
                writer.lifted_plans.push(plan);
                let head = if query.exprs.distinct && !distinct_bpchar {
                    "SELECT DISTINCT "
                } else {
                    "SELECT "
                };
                writer.sql.push_str(head);
                writer.emit_top_select_targets()?;
                writer.sql.push_str(" FROM (");
                writer.sql.push_str(&inner_sql);
                writer.sql.push_str(") AS ");
                writer.sql.push_str(&quoted(&writer.lifted_alias.clone()));
                if let Some(having) = query.exprs.having {
                    writer.sql.push_str(" WHERE ");
                    writer.expr(having)?;
                }
                if distinct_bpchar {
                    writer.emit_distinct_bpchar_group_by(&query.targets)?;
                }
                writer.ordered()?;
                writer.limit()?;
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
                    aliased: writer.aliased,
                    cte_names: writer.cte_names.clone(),
                    series_name: writer.series_name.clone(),
                    upsert_target_alias: writer.upsert_target_alias.clone(),
                    lifted_alias: writer.lifted_alias.clone(),
                    snapshot_cte: None,
                    row_lock_table: None,
                    lifted_plans: Vec::new(),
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
                if let Some(having) = query.exprs.having {
                    if query.group.is_empty() && !query.exprs.has_aggregates {
                        inner_writer.sql.push_str(" HAVING (count(*) >= 0 AND (");
                        inner_writer.expr(having)?;
                        inner_writer.sql.push_str("))");
                    } else {
                        inner_writer.sql.push_str(" HAVING ");
                        inner_writer.expr(having)?;
                    }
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
                if let Some(locking) = query.locking {
                    if writer.aliased {
                        writer
                            .sql
                            .push_str(&format!(", {}.rowid", writer.table_alias(locking.table)));
                    } else {
                        writer.sql.push_str(", rowid");
                    }
                }
                writer.from()?;
                writer.filter()?;
                if use_group_distinct {
                    writer.emit_distinct_bpchar_group_by(&query.targets)?;
                } else {
                    writer.grouped()?;
                }
                if let Some(having) = query.exprs.having {
                    if query.group.is_empty() && !query.exprs.has_aggregates {
                        writer.sql.push_str(" HAVING (count(*) >= 0 AND (");
                        writer.expr(having)?;
                        writer.sql.push_str("))");
                    } else {
                        writer.sql.push_str(" HAVING ");
                        writer.expr(having)?;
                    }
                }
                writer.ordered()?;
                match query.locking {
                    None => writer.limit()?,
                    Some(locking) => {
                        let limit = writer.limit_value()?;
                        lock = Some(Box::new(row_lock(RowLockCtx {
                            query,
                            session,
                            params,
                            locking,
                            limit,
                            names: &names,
                            used_ctes: &used_ctes,
                            aliased: writer.aliased,
                        })?));
                    }
                }
            }
        }
        Command::Update => {
            if let Some(filter) = query.filter
                && let Some(sub_id) = query.exprs.first(
                    filter,
                    |e| {
                        matches!(
                            &e.kind,
                            ExprKind::Func { function, .. }
                                if crate::expr::is_sublink_proc(function)
                        )
                    },
                    |_, _| Ok(false),
                )?
            {
                return Err(Error::unsupported("a subquery in an UPDATE's WHERE clause")
                    .at(query.exprs.get(sub_id)?.location));
            }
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
struct RowLockCtx<'a> {
    query: &'a Query,
    session: &'a Session<'a>,
    params: &'a [Option<Value>],
    locking: Locking,
    limit: Option<i64>,
    names: &'a InternalNames,
    used_ctes: &'a [bool],
    aliased: bool,
}

fn row_lock(ctx: RowLockCtx<'_>) -> Result<RowLock, Error> {
    let RowLockCtx {
        query,
        session,
        params,
        locking,
        limit,
        names,
        used_ctes,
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
        aliased,
        cte_names: names.cte_names.clone(),
        series_name: names.series_name.clone(),
        upsert_target_alias: names.upsert_target_alias.clone(),
        lifted_alias: names.lifted_alias.clone(),
        snapshot_cte: None,
        row_lock_table: Some((locking.table, relation.clone())),
        lifted_plans: Vec::new(),
        conditions: Vec::new(),
        sql: String::new(),
        binds: Vec::new(),
        bound: vec![0; query.exprs.iter().count()],
        in_upsert_update: false,
    };
    writer.with_preamble(used_ctes)?;
    let name = quoted(&relation);
    writer
        .sql
        .push_str(&format!("UPDATE {name} SET rowid = rowid WHERE "));
    if let Some(filter) = query.filter {
        writer.sql.push('(');
        writer.expr(filter)?;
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
    writer.sql = format!("{prefix_sql}rowid >= ?{rowid} AND rowid <= ?{rowid}{returning_sql}");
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
    PaddedExpr(ExprId),
    Select(SelectRef),
    EnterUpsert,
    LeaveUpsert,
    PushLifted(Box<LiftedAggPlan>),
    PopLifted,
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

/// Derived-table projection plan for a query block whose own aggregates appear inside child
/// `SubLink`s (e.g. `SELECT EXISTS(SELECT sum(o.k))`, `SELECT (SELECT 1 WHERE max(o.k) > 0)`).
#[derive(Clone)]
struct LiftedAggPlan {
    alias: String,
    aggs: Vec<(ExprId, String)>,
    group_exprs: Vec<(ExprId, String)>,
    vars: Vec<((usize, usize), String)>,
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
    /// Active derived-table rewrite plans for lifted outer-owned aggregates.
    lifted_plans: Vec<LiftedAggPlan>,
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
                    self.expr(on)?;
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

    /// Lower the inner aggregation subquery for a query block with lifted outer-owned aggregates.
    fn emit_lifted_inner_select(
        &mut self,
        plan: &LiftedAggPlan,
        from: Option<usize>,
        filter: Option<ExprId>,
        targets: &[Target],
        group: &[usize],
    ) -> Result<String, Error> {
        let saved_sql = std::mem::take(&mut self.sql);
        let saved_conds = std::mem::take(&mut self.conditions);
        self.sql.push_str("SELECT ");
        let mut first = true;
        for &(agg_id, ref col) in &plan.aggs {
            if !first {
                self.sql.push_str(", ");
            }
            first = false;
            self.sql.push('(');
            self.expr(agg_id)?;
            self.sql.push_str(&format!(") AS {}", quoted(col)));
        }
        for &((table, attnum), ref col) in &plan.vars {
            if !first {
                self.sql.push_str(", ");
            }
            first = false;
            if let Some(output) = self.output(table, attnum)? {
                self.sql.push('(');
                self.expr(output)?;
                self.sql.push_str(&format!(") AS {}", quoted(col)));
            } else {
                let rn = self.read_name(table, attnum)?;
                self.sql.push_str(&format!("{rn} AS {}", quoted(col)));
            }
        }
        for &(g_expr, ref col) in &plan.group_exprs {
            if !first {
                self.sql.push_str(", ");
            }
            first = false;
            self.sql.push('(');
            self.expr(g_expr)?;
            self.sql.push_str(&format!(") AS {}", quoted(col)));
        }
        let (from_pcs, mut pulled) = self.build_from_pieces(from)?;
        self.drain_pieces(from_pcs)?;
        pulled.extend(filter);
        for (i, cond) in pulled.into_iter().enumerate() {
            self.sql.push_str(if i == 0 { " WHERE " } else { " AND " });
            self.expr(cond)?;
        }
        for (i, &g_idx) in group.iter().enumerate() {
            self.sql.push_str(if i == 0 { " GROUP BY " } else { ", " });
            let target = targets
                .get(g_idx)
                .ok_or_else(|| Error::internal("GROUP BY target missing"))?;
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
        let inner = std::mem::replace(&mut self.sql, saved_sql);
        self.conditions = saved_conds;
        Ok(inner)
    }

    /// A table of FROM's, under its alias where there are several (or subqueries/CTEs are present).
    fn relation_sql(&self, at: usize) -> Result<String, Error> {
        let table = self.table(at)?;
        let name = if table.series.is_some() {
            quoted(&self.series_name)
        } else if let Some((_, cte_idx)) = self.query.exprs.cte_refs.iter().find(|(t, _)| *t == at)
        {
            let cte_name = self
                .cte_names
                .get(*cte_idx)
                .ok_or_else(|| Error::internal("a CTE reference is missing"))?;
            quoted(cte_name)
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

    /// Emit `WITH [RECURSIVE] ...` preamble combining any pre-write snapshot CTE, reachable user
    /// non-recursive CTEs (under collision-free mangled names and positional column aliases), and
    /// any reachable `generate_series` CTE.
    fn with_preamble(&mut self, used_ctes: &[bool]) -> Result<(), Error> {
        let has_snap = self.snapshot_cte.is_some();
        let has_used_ctes = used_ctes.iter().any(|u| *u);
        let has_series =
            self.query.tables.iter().enumerate().any(|(idx, t)| {
                t.series.is_some() && table_is_reachable(self.query, used_ctes, idx)
            });
        if !has_snap && !has_used_ctes && !has_series {
            return Ok(());
        }
        let series_def = self.series_cte_def(used_ctes)?;
        let mut pieces: Vec<Piece> = Vec::new();
        pieces.push(Piece::Text(
            if series_def.is_some() {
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
            if used_ctes.get(i) != Some(&true) {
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
        if let Some(series_sql) = series_def {
            if emitted {
                pieces.push(Piece::Text(", ".into()));
            }
            pieces.push(Piece::Text(series_sql.into()));
        }
        pieces.push(Piece::Text(" ".into()));
        self.drain_pieces(pieces)
    }

    /// `generate_series_step_int8` (src/backend/utils/adt/int8.c) CTE definition, without leading
    /// `WITH RECURSIVE `. Enumerates strictly reachable query blocks.
    fn series_cte_def(&mut self, used_ctes: &[bool]) -> Result<Option<String>, Error> {
        let query = self.query;
        let mut given = query
            .tables
            .iter()
            .enumerate()
            .filter(|(idx, _)| table_is_reachable(query, used_ctes, *idx))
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
        if step == 0 {
            return Err(Error::new(
                sqlstate::INVALID_PARAMETER_VALUE,
                "step size cannot equal zero".to_owned(),
            )
            .of_its_run());
        }
        let rows = (step > 0) == (start <= stop);
        let past = i128::from(stop).saturating_add(i128::from(step));
        if rows && i64::try_from(past).is_err() {
            return Err(
                Error::unsupported("a generate_series this near the largest bigint")
                    .at(series.location),
            );
        }
        let mut bind = |value: i64| {
            self.binds.push((type_oid::INT8, Some(Value::Int8(value))));
            format!("?{}", self.binds.len())
        };
        let (first, last, by) = (bind(start), bind(stop), bind(step));
        let within = if step > 0 { "<=" } else { ">=" };
        let series_ident = quoted(&self.series_name);
        Ok(Some(format!(
            "{series_ident}(value) AS (SELECT {first} WHERE {first} {within} {last} UNION ALL SELECT value + {by} FROM {series_ident} WHERE value + {by} {within} {last})"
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
                pieces.push(Piece::Expr(w));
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
                    pieces.push(Piece::Expr(*w));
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
            self.expr(condition)?;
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
        let value = match self.value(limit)? {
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
                Piece::Expr(id) => {
                    let mut made = self.pieces(id)?;
                    made.reverse();
                    pieces.append(&mut made);
                }
                Piece::PaddedExpr(id) => {
                    let mut made = self.padded_pieces(id)?;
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
                    out.push(Piece::Expr(on));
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
                self.expand_select_core(
                    &cte.query,
                    false,
                    SelectMode::Full { alias_first: None },
                    None,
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
                )
            }
            SelectRef::SubQueryIn(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(&subq.query, subq.correlated, SelectMode::InSubquery, None)
            }
            SelectRef::SubQueryExists(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(&subq.query, subq.correlated, SelectMode::ExistsOne, None)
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
    ) -> Result<Vec<Piece>, Error> {
        let mut pieces = Vec::new();
        let lifted_alias = format!("{}_{}", self.lifted_alias, core.query_id);
        let lifted_plan = if core.has_aggregates && !matches!(mode, SelectMode::ExistsOne) {
            find_lifted_agg_plan(
                self.query,
                core.query_id,
                core.from,
                &core.targets,
                &core.group,
                core.having,
                &lifted_alias,
            )?
        } else {
            None
        };
        if lifted_plan.is_some() && correlated {
            return Err(Error::unsupported(
                "an aggregate of a correlated subquery referenced inside a nested subquery",
            ));
        }
        let inner_lifted_sql = match &lifted_plan {
            Some(plan) => Some(self.emit_lifted_inner_select(
                plan,
                core.from,
                core.filter,
                &core.targets,
                &core.group,
            )?),
            None => None,
        };
        let has_lifted = lifted_plan.is_some();
        if let Some(plan) = lifted_plan {
            pieces.push(Piece::PushLifted(Box::new(plan)));
        }
        let positional_targets = matches!(mode, SelectMode::Full { .. } | SelectMode::InSubquery);
        let skip_order = matches!(mode, SelectMode::ExistsOne | SelectMode::DistinctTag);
        let distinct_bpchar = matches!(mode, SelectMode::Full { .. })
            && core.distinct
            && core
                .targets
                .iter()
                .any(|t| !t.junk && self.is_unconstrained_bpchar(t.expr));
        let use_group_distinct = distinct_bpchar
            && core.from.is_some()
            && core.group.is_empty()
            && core.having.is_none()
            && !core.has_aggregates;
        match mode {
            SelectMode::Full { alias_first } => {
                if core.targets.iter().all(|t| t.junk) {
                    return Err(Error::unsupported("a SELECT of no columns"));
                }
                pieces.push(Piece::Text(
                    if core.distinct && !distinct_bpchar {
                        "SELECT DISTINCT "
                    } else {
                        "SELECT "
                    }
                    .into(),
                ));
                let mut first = true;
                for target in core.targets.iter().filter(|t| !t.junk) {
                    if !first {
                        pieces.push(Piece::Text(", ".into()));
                    }
                    let expr_piece = if self.is_unconstrained_bpchar(target.expr) {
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
        if let Some(inner_sql) = inner_lifted_sql {
            pieces.push(Piece::Text(
                format!(" FROM ({inner_sql}) AS {}", quoted(&lifted_alias)).into(),
            ));
            if let Some(having) = core.having {
                pieces.push(Piece::Text(" WHERE ".into()));
                pieces.push(Piece::Expr(having));
            }
        } else {
            let (from_pcs, mut pulled) = self.build_from_pieces(core.from)?;
            pieces.extend(from_pcs);
            pulled.extend(core.filter);
            for (i, cond) in pulled.into_iter().enumerate() {
                pieces.push(Piece::Text(if i == 0 { " WHERE " } else { " AND " }.into()));
                pieces.push(Piece::Expr(cond));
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
            if let Some(having) = core.having {
                if core.group.is_empty() && !core.has_aggregates {
                    pieces.push(Piece::Text(" HAVING (count(*) >= 0 AND (".into()));
                    pieces.push(Piece::Expr(having));
                    pieces.push(Piece::Text("))".into()));
                } else {
                    pieces.push(Piece::Text(" HAVING ".into()));
                    pieces.push(Piece::Expr(having));
                }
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
        } else if let Some(limit_val) = self.eval_limit_opt(core.limit)? {
            let lim_piece = self.bind(type_oid::INT8, Some(Value::Int8(limit_val)));
            pieces.push(Piece::Text(" LIMIT ".into()));
            pieces.push(lim_piece);
        }
        if has_lifted {
            pieces.push(Piece::PopLifted);
        }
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

    /// Check if `id` is rewritten to a column of an active lifted-aggregate derived table.
    fn lifted_ref(&self, id: ExprId) -> Result<Option<String>, Error> {
        let expr = self.query.exprs.get(id)?;
        for plan in self.lifted_plans.iter().rev() {
            if let Some((_, col)) = plan.aggs.iter().find(|(eid, _)| *eid == id) {
                return Ok(Some(format!("{}.{}", quoted(&plan.alias), quoted(col))));
            }
            for &(g_expr, ref col) in &plan.group_exprs {
                if self
                    .query
                    .exprs
                    .equal(g_expr, id, &self.query.tables, &self.query.joins)?
                {
                    return Ok(Some(format!("{}.{}", quoted(&plan.alias), quoted(col))));
                }
            }
            if let ExprKind::Var { table, attnum } = expr.kind
                && let Some((_, col)) = plan.vars.iter().find(|(k, _)| *k == (table, attnum))
            {
                return Ok(Some(format!("{}.{}", quoted(&plan.alias), quoted(col))));
            }
        }
        Ok(None)
    }

    /// Lower a `CASE` expression, pruning branches whose conditions are constant and propagating
    /// immutable constant-folding errors in surviving branches (REL_19_0 `eval_const_expressions`).
    fn lower_case(&mut self, args: &[ExprId], padded: bool) -> Result<Vec<Piece>, Error> {
        let pairs = args.len() >> 1;
        let mut kept: Vec<(ExprId, ExprId)> = Vec::with_capacity(pairs);
        let mut resolved_else: Option<ExprId> = None;
        for i in 0..pairs {
            let Some(&cond) = args.get(i.saturating_mul(2)) else {
                return Err(Error::internal("CASE condition missing"));
            };
            let Some(&res) = args.get(i.saturating_mul(2).saturating_add(1)) else {
                return Err(Error::internal("CASE result missing"));
            };
            if self.constant.get(cond.index()) == Some(&true) {
                if matches!(self.value(cond)?, Some(Value::Bool(true))) {
                    resolved_else = Some(res);
                    break;
                }
                continue;
            }
            kept.push((cond, res));
        }
        let default = resolved_else.or_else(|| args.last().copied());
        let res_piece = |id: ExprId| {
            if padded {
                Piece::PaddedExpr(id)
            } else {
                Piece::Expr(id)
            }
        };
        if kept.is_empty() {
            let Some(def) = default else {
                return Err(Error::internal("CASE default missing"));
            };
            return Ok(vec![res_piece(def)]);
        }
        let mut pieces = vec![Piece::Text("(CASE".into())];
        for (cond, res) in kept {
            pieces.push(Piece::Text(" WHEN ".into()));
            pieces.push(Piece::Expr(cond));
            pieces.push(Piece::Text(" THEN ".into()));
            pieces.push(res_piece(res));
        }
        if let Some(def) = default {
            pieces.push(Piece::Text(" ELSE ".into()));
            pieces.push(res_piece(def));
        }
        pieces.push(Piece::Text(" END)".into()));
        Ok(pieces)
    }

    /// Lower a `COALESCE` expression, pruning arguments past a provably non-NULL constant and
    /// propagating constant-folding errors in surviving arguments (REL_19_0 `eval_const_expressions`).
    fn lower_coalesce(&mut self, args: &[ExprId], padded: bool) -> Result<Vec<Piece>, Error> {
        let res_piece = |id: ExprId| {
            if padded {
                Piece::PaddedExpr(id)
            } else {
                Piece::Expr(id)
            }
        };
        let mut kept: Vec<ExprId> = Vec::with_capacity(args.len());
        for &arg in args {
            if self.constant.get(arg.index()) == Some(&true) {
                if self.value(arg)?.is_some() {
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
            return Ok(vec![res_piece(first)]);
        }
        if let [only] = kept.as_slice() {
            return Ok(vec![
                Piece::Text("(".into()),
                res_piece(*only),
                Piece::Text(")".into()),
            ]);
        }
        let mut pieces = vec![Piece::Text("COALESCE(".into())];
        for (i, &arg) in kept.iter().enumerate() {
            if i > 0 {
                pieces.push(Piece::Text(", ".into()));
            }
            pieces.push(res_piece(arg));
        }
        pieces.push(Piece::Text(")".into()));
        Ok(pieces)
    }

    /// One expression's pieces, in order.
    fn pieces(&mut self, id: ExprId) -> Result<Vec<Piece>, Error> {
        let query = self.query;
        let expr = query.exprs.get(id)?;
        if let Some(lifted) = self.lifted_ref(id)? {
            return Ok(vec![Piece::Text(lifted.into())]);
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
            ExprKind::Var { table, attnum } => Ok(vec![match self.output(*table, *attnum)? {
                Some(output) => Piece::Expr(output),
                None => Piece::Text(self.read_name(*table, *attnum)?.into()),
            }]),
            ExprKind::Agg {
                function,
                args,
                distinct,
            } => {
                let open = if *distinct { "(DISTINCT " } else { "(" };
                let mut pieces = vec![Piece::Text(format!("{}{open}", function.name).into())];
                pieces.push(match args.as_slice() {
                    [arg] => Piece::Expr(*arg),
                    _ => Piece::Text("*".into()),
                });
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
                // GROUP BY to `SELECT 1` unless aggregates, HAVING, or LIMIT 0 prevent dropping it.
                let limit_val = self.eval_limit_opt(subq.query.limit)?;
                let has_unrewritten_agg =
                    subquery_has_unrewritten_agg(self.query, idx, &self.lifted_plans)?;
                let simplify = !subq.query.has_aggregates
                    && !has_unrewritten_agg
                    && subq.query.having.is_none()
                    && !matches!(limit_val, Some(0));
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
                self.lower_case(args, false)
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
            {
                self.lower_coalesce(args, false)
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
            ExprKind::Bool { op, args } => Ok(match op {
                BoolOp::Not => {
                    let mut pieces = vec![Piece::Text("(NOT ".into())];
                    pieces.extend(args.iter().map(|id| Piece::Expr(*id)));
                    pieces.push(Piece::Text(")".into()));
                    pieces
                }
                BoolOp::And => joined(args, " AND "),
                BoolOp::Or => joined(args, " OR "),
            }),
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
        let column = self.table_column(left)?;
        let Some(op) = comparison(function.src).filter(|_| column) else {
            return Err(Error::unsupported(&format!(
                "op ANY/ALL (array) of function {} over this expression",
                function.name
            ))
            .at(location));
        };
        if self.constant.get(right.index()) != Some(&true) {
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
                let mut pieces = vec![
                    Piece::Text("(".into()),
                    Piece::Expr(left),
                    Piece::Text(if use_or { " IN (" } else { " NOT IN (" }.into()),
                ];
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
        let mut pieces = vec![
            Piece::Text("(".into()),
            Piece::Expr(left),
            Piece::Text(op.into()),
            self.bind(element, Some(pivot)),
        ];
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
            return self.pieces(id);
        }
        if let Some(lifted) = self.lifted_ref(id)? {
            let col = Piece::Text(lifted.into());
            if let Some(width) = expr.typmod.checked_sub(4).filter(|w| *w >= 0) {
                return Ok(self.wrap_rpad(col, width));
            }
            return Ok(vec![col]);
        }
        if self.constant.get(id.index()) == Some(&true) {
            return match self.value(id)? {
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
                self.lower_case(args, true)
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
            {
                self.lower_coalesce(args, true)
            }
            ExprKind::Var { table, attnum } => {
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
                    self.pieces(id)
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

/// Whether `table_idx` belongs to a reachable query block (either outside all CTEs or inside a
/// CTE marked reachable in `used_ctes`).
fn table_is_reachable(query: &Query, used_ctes: &[bool], table_idx: usize) -> bool {
    for (i, cte) in query.exprs.ctes.iter().enumerate() {
        if table_idx >= cte.tables_start && table_idx < cte.tables_end {
            return used_ctes.get(i) == Some(&true);
        }
    }
    true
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

/// Whether any subquery reachable from `roots` (including transitively via referenced CTEs) reads
/// a table instance `!= target_idx` whose OID matches `target_oid`.
fn dml_subqueries_read_target(
    query: &Query,
    target_idx: usize,
    target_oid: u32,
    roots: &[ExprId],
) -> Result<bool, Error> {
    let mut expr_stack: Vec<ExprId> = roots.to_vec();
    let mut visited_subq = vec![false; query.exprs.subqueries.len()];
    let mut visited_cte = vec![false; query.exprs.ctes.len()];
    let check_from = |from: Option<usize>,
                      expr_stack: &mut Vec<ExprId>,
                      visited_cte: &mut [bool]|
     -> Result<bool, Error> {
        for t_idx in tables_in_from(query, from)? {
            let tbl = query
                .tables
                .get(t_idx)
                .ok_or_else(|| Error::internal("table missing"))?;
            if t_idx != target_idx && tbl.oid == target_oid {
                return Ok(true);
            }
            if let Some((_, cte_idx)) = query.exprs.cte_refs.iter().find(|(t, _)| *t == t_idx)
                && visited_cte.get(*cte_idx) == Some(&false)
            {
                if let Some(slot) = visited_cte.get_mut(*cte_idx) {
                    *slot = true;
                }
                if let Some(cte) = query.exprs.ctes.get(*cte_idx) {
                    for target in &cte.query.targets {
                        expr_stack.push(target.expr);
                    }
                    expr_stack.extend(cte.query.filter);
                    expr_stack.extend(cte.query.having);
                    expr_stack.extend(cte.query.limit);
                    // Also inspect CTE's own FROM chain on the next pass via a small queue.
                    let mut cte_queue = vec![*cte_idx];
                    while let Some(c_id) = cte_queue.pop() {
                        let Some(c) = query.exprs.ctes.get(c_id) else {
                            continue;
                        };
                        for ct_idx in tables_in_from(query, c.query.from)? {
                            let ctbl = query
                                .tables
                                .get(ct_idx)
                                .ok_or_else(|| Error::internal("table missing"))?;
                            if ct_idx != target_idx && ctbl.oid == target_oid {
                                return Ok(true);
                            }
                            if let Some((_, dep)) =
                                query.exprs.cte_refs.iter().find(|(t, _)| *t == ct_idx)
                                && visited_cte.get(*dep) == Some(&false)
                            {
                                if let Some(s) = visited_cte.get_mut(*dep) {
                                    *s = true;
                                }
                                if let Some(dc) = query.exprs.ctes.get(*dep) {
                                    for t in &dc.query.targets {
                                        expr_stack.push(t.expr);
                                    }
                                    expr_stack.extend(dc.query.filter);
                                    expr_stack.extend(dc.query.having);
                                    expr_stack.extend(dc.query.limit);
                                    cte_queue.push(*dep);
                                }
                            }
                        }
                    }
                }
            }
        }
        Ok(false)
    };
    while let Some(id) = expr_stack.pop() {
        let e = query.exprs.get(id)?;
        match &e.kind {
            ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                if let Some(&lhs) = args.get(1) {
                    expr_stack.push(lhs);
                }
                let idx = query.exprs.sublink_index_of(args)?;
                if visited_subq.get(idx) == Some(&true) {
                    continue;
                }
                if let Some(slot) = visited_subq.get_mut(idx) {
                    *slot = true;
                }
                let subq = query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing"))?;
                if check_from(subq.query.from, &mut expr_stack, &mut visited_cte)? {
                    return Ok(true);
                }
                let sub_roots = query
                    .exprs
                    .subquery_roots(idx, &query.tables, &query.joins)?;
                expr_stack.extend(sub_roots);
            }
            _ => {
                expr_stack.extend(query.exprs.below(id)?);
            }
        }
    }
    Ok(false)
}

/// Detect whether any aggregate owned by `owner_qid` appears inside a `SubLink` of this query
/// block; if so, build a `LiftedAggPlan` so the owning query evaluates its aggregation in a
/// derived table and child `SubLink`s reference the aggregated columns cleanly.
fn find_lifted_agg_plan(
    query: &Query,
    owner_qid: usize,
    from: Option<usize>,
    targets: &[Target],
    group: &[usize],
    having: Option<ExprId>,
    alias: &str,
) -> Result<Option<LiftedAggPlan>, Error> {
    if owner_qid == 0 {
        return Ok(None);
    }
    let mut has_lifted = false;
    let mut all_aggs: Vec<ExprId> = Vec::new();
    let mut stack: Vec<(ExprId, bool)> = targets
        .iter()
        .map(|t| (t.expr, false))
        .chain(having.map(|h| (h, false)))
        .collect();
    while let Some((id, in_sublink)) = stack.pop() {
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
            ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                if let Some(&lhs) = args.get(1) {
                    stack.push((lhs, in_sublink));
                }
                let idx = query.exprs.sublink_index_of(args)?;
                let sub_roots = query
                    .exprs
                    .subquery_roots(idx, &query.tables, &query.joins)?;
                for r in sub_roots {
                    stack.push((r, true));
                }
            }
            _ => {
                for child in query.exprs.below(id)? {
                    stack.push((child, in_sublink));
                }
            }
        }
    }
    if !has_lifted {
        return Ok(None);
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
    Ok(Some(LiftedAggPlan {
        alias: alias.to_owned(),
        aggs,
        group_exprs,
        vars,
    }))
}

/// Whether `subqueries[idx]` contains any aggregate that is NOT already lifted into `lifted_plans`.
fn subquery_has_unrewritten_agg(
    query: &Query,
    idx: usize,
    lifted_plans: &[LiftedAggPlan],
) -> Result<bool, Error> {
    let mut stack = query
        .exprs
        .subquery_roots(idx, &query.tables, &query.joins)?;
    while let Some(id) = stack.pop() {
        let e = query.exprs.get(id)?;
        match &e.kind {
            ExprKind::Agg { .. } => {
                let lifted = lifted_plans
                    .iter()
                    .any(|p| p.aggs.iter().any(|(eid, _)| *eid == id));
                if !lifted {
                    return Ok(true);
                }
            }
            ExprKind::Func { function, args, .. } if crate::expr::is_sublink_proc(function) => {
                if let Some(&lhs) = args.get(1) {
                    stack.push(lhs);
                }
                let child = query.exprs.sublink_index_of(args)?;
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

/// Reachability over the CTE dependency graph starting from references outside any CTE body.
fn reachable_ctes(query: &Query) -> Vec<bool> {
    let mut used = vec![false; query.exprs.ctes.len()];
    let mut worklist: Vec<usize> = Vec::new();
    for &(table_idx, cte_idx) in &query.exprs.cte_refs {
        let inside_any_cte = query
            .exprs
            .ctes
            .iter()
            .any(|c| table_idx >= c.tables_start && table_idx < c.tables_end);
        if !inside_any_cte
            && let Some(slot) = used.get_mut(cte_idx)
            && !*slot
        {
            *slot = true;
            worklist.push(cte_idx);
        }
    }
    while let Some(cur) = worklist.pop() {
        let Some(cte) = query.exprs.ctes.get(cur) else {
            continue;
        };
        for &(table_idx, dep_idx) in &query.exprs.cte_refs {
            if table_idx >= cte.tables_start
                && table_idx < cte.tables_end
                && let Some(slot) = used.get_mut(dep_idx)
                && !*slot
            {
                *slot = true;
                worklist.push(dep_idx);
            }
        }
    }
    used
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

/// The arguments of a BoolExpr of several, joined.
fn joined(args: &[ExprId], operator: &'static str) -> Vec<Piece> {
    let mut pieces = vec![Piece::Text("(".into())];
    let mut first = true;
    for arg in args {
        if !first {
            pieces.push(Piece::Text(operator.into()));
        }
        first = false;
        pieces.push(Piece::Expr(*arg));
    }
    pieces.push(Piece::Text(")".into()));
    pieces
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

/// Whether a function's value turns on more than its arguments: the session's `TimeZone` or its
/// `search_path`, which the engine's dialect doesn't have.
fn session_dependent(src: &str) -> bool {
    src.contains("timestamptz") || src.contains("regclass") || src == "current_schemas"
}

/// `text` and `varchar`, stored alike (section 5).
fn text(oid: u32) -> bool {
    matches!(oid, type_oid::TEXT | type_oid::VARCHAR)
}

/// A quoted identifier of the engine's, whose rule for a `"` is 19's: doubled.
pub(crate) fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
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
}
