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

/// The engine's name of the rows of a generate_series.
const SERIES: &str = "pg_generate_series";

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
    let cte_names = mangled_cte_names(query, session);
    let mut writer = Writer {
        query,
        session,
        params,
        constant: query.exprs.constant(),
        folded: query.exprs.folded(),
        aliased: read > 1 || !query.exprs.subqueries.is_empty() || !query.exprs.ctes.is_empty(),
        cte_names,
        conditions: Vec::new(),
        sql: String::new(),
        binds: Vec::new(),
        bound: vec![0; query.exprs.iter().count()],
        cond_depth: 0,
        in_upsert_update: false,
    };
    let mut lock = None;
    writer.with_preamble()?;
    match query.command {
        Command::Select => {
            if query.targets.iter().all(|target| target.junk) {
                return Err(Error::unsupported("a SELECT of no columns"));
            }
            let head = if query.exprs.distinct {
                "SELECT DISTINCT "
            } else {
                "SELECT "
            };
            writer.sql.push_str(head);
            let mut first = true;
            for (idx, target) in query.targets.iter().enumerate() {
                if target.junk {
                    continue;
                }
                if !first {
                    writer.sql.push_str(", ");
                }
                first = false;
                let expr = query.exprs.get(target.expr)?;
                let in_group_or_sort =
                    query.group.contains(&idx) || query.sort.iter().any(|s| s.target == idx);
                if !query.exprs.distinct
                    && !in_group_or_sort
                    && expr.type_oid == type_oid::BPCHAR
                    && expr.typmod < 0
                {
                    writer.padded_expr(target.expr)?;
                } else {
                    writer.expr(target.expr)?;
                }
            }
            if query.locking.is_some() {
                writer.sql.push_str(", rowid");
            }
            writer.from()?;
            writer.filter()?;
            writer.grouped()?;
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
                    lock = Some(Box::new(row_lock(query, session, params, locking, limit)?));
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
                writer.sql.push_str(&alias(target_idx));
            }
            writer.list(" SET ", &query.targets, |w, target| {
                w.assigned_name(target)?;
                w.sql.push_str(" = ");
                w.expr(target.expr)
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
                writer.sql.push_str(&alias(target_idx));
            }
            writer.filter()?;
        }
        Command::Insert => {
            let table = writer.assigned()?;
            writer.sql.push_str("INSERT INTO ");
            writer.sql.push_str(&table);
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
fn row_lock(
    query: &Query,
    session: &Session<'_>,
    params: &[Option<Value>],
    locking: Locking,
    limit: Option<i64>,
) -> Result<RowLock, Error> {
    let mut writer = Writer {
        query,
        session,
        params,
        constant: query.exprs.constant(),
        folded: query.exprs.folded(),
        aliased: false,
        cte_names: Vec::new(),
        conditions: Vec::new(),
        sql: String::new(),
        binds: Vec::new(),
        bound: vec![0; query.exprs.iter().count()],
        cond_depth: 0,
        in_upsert_update: false,
    };
    let table = writer.table(locking.table)?;
    let name = writer.name(table)?;
    let (_, relation) = session
        .relations
        .name(table.oid)
        .ok_or_else(|| Error::internal("the statement's table is missing"))?;
    writer.sql = format!("UPDATE {name} SET rowid = rowid WHERE ");
    if let Some(filter) = query.filter {
        writer.sql.push('(');
        writer.expr(filter)?;
        writer.sql.push_str(") IS TRUE AND ");
    }
    let rowid = writer
        .binds
        .len()
        .checked_add(1)
        .ok_or_else(|| Error::internal("a statement has too many parameters"))?;
    writer
        .sql
        .push_str(&format!("rowid >= ?{rowid} AND rowid <= ?{rowid}"));
    writer.list(" RETURNING ", &query.targets, |w, target| {
        w.expr(target.expr)
    })?;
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
    SubQueryExists(usize),
    SubQueryScalarAliased(usize),
    SubQueryScalarOffsetCheck(usize),
    SubQueryScalarDistinctTag(usize),
}

/// A piece of an expression's or nested SELECT's text.
enum Piece {
    Text(Cow<'static, str>),
    Expr(ExprId),
    PaddedExpr(ExprId),
    Select(SelectRef),
    EnterCond,
    LeaveCond,
    EnterUpsert,
    LeaveUpsert,
}

/// A piece of FROM's text.
enum Place {
    Text(&'static str),
    Condition(ExprId),
    /// A place in the join tree.
    Join(usize),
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
    /// The conditions of joins with a subquery that is one row, which WHERE holds.
    conditions: Vec<ExprId>,
    sql: String,
    binds: Vec<(u32, Option<Value>)>,
    /// Each expression's parameter's number, 0 for one that isn't bound.
    bound: Vec<usize>,
    /// Depth inside conditional branches (`CASE` / `COALESCE`) where a constant subexpression that
    /// raises an error must stay un-folded so runtime short-circuiting skips dead branches.
    cond_depth: usize,
    /// True while lowering `ON CONFLICT DO UPDATE SET/WHERE` so target table columns qualify by
    /// table name (`"t"."col"`) alongside `excluded."col"`.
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

    /// A table of FROM's, under its alias where there are several (or subqueries/CTEs are present).
    fn relation_sql(&self, at: usize) -> Result<String, Error> {
        let table = self.table(at)?;
        let name = if table.series.is_some() {
            SERIES.to_owned()
        } else if let Some((_, cte_idx)) = self.query.exprs.cte_refs.iter().find(|(t, _)| *t == at)
        {
            let cte_name = self
                .cte_names
                .get(*cte_idx)
                .ok_or_else(|| Error::internal("a CTE reference is missing"))?;
            quoted(cte_name)
        } else {
            self.name(table)?
        };
        Ok(if self.aliased {
            format!("{name} AS {}", alias(at))
        } else {
            name
        })
    }

    fn relation(&mut self, at: usize) -> Result<(), Error> {
        let text = self.relation_sql(at)?;
        self.sql.push_str(&text);
        Ok(())
    }

    /// Emit `WITH [RECURSIVE] ...` preamble combining referenced user non-recursive CTEs (under
    /// collision-free mangled names and positional column aliases) and any `generate_series` CTE.
    fn with_preamble(&mut self) -> Result<(), Error> {
        let used_ctes = reachable_ctes(self.query);
        let has_used_ctes = used_ctes.iter().any(|u| *u);
        let has_series = self.query.tables.iter().any(|t| t.series.is_some());
        if !has_used_ctes && !has_series {
            return Ok(());
        }
        let series_def = self.series_cte_def()?;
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
    /// `WITH RECURSIVE `.
    fn series_cte_def(&mut self) -> Result<Option<String>, Error> {
        let query = self.query;
        let mut given = query.tables.iter().filter_map(|t| t.series.as_ref());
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
        Ok(Some(format!(
            "{SERIES}(value) AS (SELECT {first} WHERE {first} {within} {last} UNION ALL SELECT value + {by} FROM {SERIES} WHERE value + {by} {within} {last})"
        )))
    }

    /// Emit `ON CONFLICT ... DO NOTHING / DO UPDATE ...` after INSERT.
    fn on_conflict(&mut self) -> Result<(), Error> {
        let Some(oc) = self.query.exprs.on_conflict.as_ref() else {
            return Ok(());
        };
        let mut pieces = vec![Piece::Text(" ON CONFLICT".into())];
        if !oc.arbiter_cols.is_empty() {
            let cols: Vec<String> = oc.arbiter_cols.iter().map(|c| quoted(c)).collect();
            pieces.push(Piece::Text(format!(" ({})", cols.join(", ")).into()));
            if let Some(w) = oc.arbiter_where {
                pieces.push(Piece::Text(" WHERE ".into()));
                pieces.push(Piece::Expr(w));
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
            return Ok(format!("{}.{}", self.name(table)?, quoted(&name)));
        }
        Ok(if self.aliased {
            format!("{}.{}", alias(at), quoted(&name))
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
    /// result's.
    fn target(&mut self, at: usize) -> Result<(), Error> {
        let query = self.query;
        let target = query
            .targets
            .get(at)
            .ok_or_else(|| Error::internal("a target is missing"))?;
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
                Piece::EnterCond => self.cond_depth = self.cond_depth.saturating_add(1),
                Piece::LeaveCond => self.cond_depth = self.cond_depth.saturating_sub(1),
                Piece::EnterUpsert => self.in_upsert_update = true,
                Piece::LeaveUpsert => self.in_upsert_update = false,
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
                self.expand_select_core(&cte.query, SelectMode::Full { alias_first: None }, None)
            }
            SelectRef::SubQuery(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(&subq.query, SelectMode::Full { alias_first: None }, None)
            }
            SelectRef::SubQueryExists(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(&subq.query, SelectMode::ExistsOne, None)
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
                    SelectMode::Full {
                        alias_first: Some("_pg_s"),
                    },
                    Some(" LIMIT 2"),
                )
            }
            SelectRef::SubQueryScalarOffsetCheck(idx) => {
                let subq = self
                    .query
                    .exprs
                    .subqueries
                    .get(idx)
                    .ok_or_else(|| Error::internal("SubQuery missing during lowering"))?;
                self.expand_select_core(
                    &subq.query,
                    SelectMode::OffsetCheck {
                        distinct_as_group: subq.query.distinct && subq.query.group.is_empty(),
                    },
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
                    SelectMode::DistinctTag,
                    Some(" LIMIT 1 OFFSET 1"),
                )
            }
        }
    }

    fn expand_select_core(
        &mut self,
        core: &SelectCore,
        mode: SelectMode,
        force_limit: Option<&'static str>,
    ) -> Result<Vec<Piece>, Error> {
        let mut pieces = Vec::new();
        let positional_targets = matches!(mode, SelectMode::Full { .. });
        let skip_order = matches!(
            mode,
            SelectMode::ExistsOne | SelectMode::OffsetCheck { .. } | SelectMode::DistinctTag
        );
        match mode {
            SelectMode::Full { alias_first } => {
                if core.targets.iter().all(|t| t.junk) {
                    return Err(Error::unsupported("a SELECT of no columns"));
                }
                pieces.push(Piece::Text(
                    if core.distinct {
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
                    if first && let Some(alias_name) = alias_first {
                        pieces.push(Piece::Text("(".into()));
                        pieces.push(Piece::Expr(target.expr));
                        pieces.push(Piece::Text(format!(") AS {alias_name}").into()));
                    } else {
                        pieces.push(Piece::Expr(target.expr));
                    }
                    first = false;
                }
            }
            SelectMode::ExistsOne | SelectMode::OffsetCheck { .. } => {
                pieces.push(Piece::Text("SELECT 1".into()));
            }
            SelectMode::DistinctTag => {
                let target = core
                    .targets
                    .iter()
                    .find(|t| !t.junk)
                    .ok_or_else(|| Error::internal("scalar subquery target missing"))?;
                pieces.push(Piece::Text("SELECT DISTINCT (CASE WHEN (".into()));
                pieces.push(Piece::Expr(target.expr));
                pieces.push(Piece::Text(") IS NULL THEN 'N' ELSE 'V' || (".into()));
                pieces.push(Piece::Expr(target.expr));
                pieces.push(Piece::Text(") END)".into()));
            }
        }
        let (from_pcs, mut pulled) = self.build_from_pieces(core.from)?;
        pieces.extend(from_pcs);
        pulled.extend(core.filter);
        for (i, cond) in pulled.into_iter().enumerate() {
            pieces.push(Piece::Text(if i == 0 { " WHERE " } else { " AND " }.into()));
            pieces.push(Piece::Expr(cond));
        }
        if matches!(
            mode,
            SelectMode::OffsetCheck {
                distinct_as_group: true
            }
        ) {
            let target = core
                .targets
                .iter()
                .find(|t| !t.junk)
                .ok_or_else(|| Error::internal("scalar subquery target missing"))?;
            pieces.push(Piece::Text(" GROUP BY (".into()));
            pieces.push(Piece::Expr(target.expr));
            pieces.push(Piece::Text(")".into()));
        } else {
            for (i, &target_idx) in core.group.iter().enumerate() {
                pieces.push(Piece::Text(if i == 0 { " GROUP BY " } else { ", " }.into()));
                let target = core
                    .targets
                    .get(target_idx)
                    .ok_or_else(|| Error::internal("GROUP BY target missing"))?;
                if target.junk || !positional_targets {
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
        if !skip_order {
            for (i, sort) in core.sort.iter().enumerate() {
                pieces.push(Piece::Text(if i == 0 { " ORDER BY " } else { ", " }.into()));
                let target = core
                    .targets
                    .get(sort.target)
                    .ok_or_else(|| Error::internal("ORDER BY target missing"))?;
                if target.junk {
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

    /// One expression's pieces, in order.
    fn pieces(&mut self, id: ExprId) -> Result<Vec<Piece>, Error> {
        let query = self.query;
        let expr = query.exprs.get(id)?;
        if self.constant.get(id.index()) == Some(&true) {
            if let Some(number) = self.bound.get(id.index()).filter(|number| **number > 0) {
                return Ok(vec![Piece::Text(format!("?{number}").into())]);
            }
            match self.value(id) {
                Ok(value) => {
                    let piece = self.bind(expr.type_oid, value);
                    if let Some(number) = self.bound.get_mut(id.index()) {
                        *number = self.binds.len();
                    }
                    return Ok(vec![piece]);
                }
                Err(_)
                    if self.cond_depth > 0
                        && !matches!(
                            expr.kind,
                            ExprKind::Const(_) | ExprKind::Param(_) | ExprKind::CurrentTimestamp
                        ) =>
                {
                    // Inside a non-constant CASE/COALESCE branch, defer failing constant
                    // expressions to SQL execution so untaken branches short-circuit cleanly.
                }
                Err(error) => return Err(error),
            }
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
                // REL_19_0 `simplify_EXISTS_query` (subselect.c:1888): simplify target list to
                // `SELECT 1` unless aggregates, HAVING, or LIMIT 0 prevent dropping it.
                let limit_val = self.eval_limit_opt(subq.query.limit)?;
                let simplify = !subq.query.has_aggregates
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
                Ok(vec![
                    Piece::Text("(".into()),
                    Piece::Expr(lhs),
                    Piece::Text(" IN (".into()),
                    Piece::Select(SelectRef::SubQuery(idx)),
                    Piece::Text("))".into()),
                ])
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
                } else if subq.query.distinct && !subq.query.group.is_empty() {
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
                        Piece::Text("(CASE WHEN EXISTS (".into()),
                        Piece::Select(SelectRef::SubQueryScalarOffsetCheck(idx)),
                        Piece::Text(format!(") THEN {PROC_FUNCTION}2803() ELSE (").into()),
                        Piece::Select(SelectRef::SubQuery(idx)),
                        Piece::Text(") END)".into()),
                    ])
                }
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
            {
                let mut pieces = vec![Piece::Text("(CASE".into())];
                let pairs = args.len() / 2;
                for i in 0..pairs {
                    let Some(&cond) = args.get(i.saturating_mul(2)) else {
                        return Err(Error::internal("CASE condition missing"));
                    };
                    let Some(&res) = args.get(i.saturating_mul(2).saturating_add(1)) else {
                        return Err(Error::internal("CASE result missing"));
                    };
                    pieces.push(Piece::Text(" WHEN ".into()));
                    if i > 0 {
                        pieces.push(Piece::EnterCond);
                    }
                    pieces.push(Piece::Expr(cond));
                    if i > 0 {
                        pieces.push(Piece::LeaveCond);
                    }
                    pieces.push(Piece::Text(" THEN ".into()));
                    pieces.push(Piece::EnterCond);
                    pieces.push(Piece::Expr(res));
                    pieces.push(Piece::LeaveCond);
                }
                if let Some(&default) = args.last() {
                    pieces.push(Piece::Text(" ELSE ".into()));
                    pieces.push(Piece::EnterCond);
                    pieces.push(Piece::Expr(default));
                    pieces.push(Piece::LeaveCond);
                }
                pieces.push(Piece::Text(" END)".into()));
                Ok(pieces)
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
            {
                if let [only] = args.as_slice() {
                    return Ok(vec![
                        Piece::Text("(".into()),
                        Piece::Expr(*only),
                        Piece::Text(")".into()),
                    ]);
                }
                let mut pieces = vec![Piece::Text("COALESCE(".into())];
                for (i, &arg) in args.iter().enumerate() {
                    if i > 0 {
                        pieces.push(Piece::Text(", ".into()));
                        pieces.push(Piece::EnterCond);
                        pieces.push(Piece::Expr(arg));
                        pieces.push(Piece::LeaveCond);
                    } else {
                        pieces.push(Piece::Expr(arg));
                    }
                }
                pieces.push(Piece::Text(")".into()));
                Ok(pieces)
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
    /// its type: what a comparison of the engine's compares.
    fn plain(&self, id: ExprId) -> bool {
        match self.query.exprs.get(id) {
            Ok(expr) => {
                matches!(expr.kind, ExprKind::Var { .. })
                    || self.constant.get(id.index()) == Some(&true)
            }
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
        if self.constant.get(id.index()) == Some(&true) {
            match self.value(id) {
                Ok(Some(Value::Text(mut s))) => {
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
                    return Ok(vec![self.bind(type_oid::TEXT, Some(Value::Text(s)))]);
                }
                Ok(None) => return Ok(vec![self.bind(type_oid::TEXT, None)]),
                Ok(other) => return Ok(vec![self.bind(expr.type_oid, other)]),
                Err(_)
                    if self.cond_depth > 0
                        && !matches!(
                            expr.kind,
                            ExprKind::Const(_) | ExprKind::Param(_) | ExprKind::CurrentTimestamp
                        ) => {}
                Err(error) => return Err(error),
            }
        }
        match &expr.kind {
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::CASE_SRC =>
            {
                let mut pieces = vec![Piece::Text("(CASE".into())];
                let pairs = args.len() / 2;
                for i in 0..pairs {
                    let Some(&cond) = args.get(i.saturating_mul(2)) else {
                        return Err(Error::internal("CASE condition missing"));
                    };
                    let Some(&res) = args.get(i.saturating_mul(2).saturating_add(1)) else {
                        return Err(Error::internal("CASE result missing"));
                    };
                    pieces.push(Piece::Text(" WHEN ".into()));
                    if i > 0 {
                        pieces.push(Piece::EnterCond);
                    }
                    pieces.push(Piece::Expr(cond));
                    if i > 0 {
                        pieces.push(Piece::LeaveCond);
                    }
                    pieces.push(Piece::Text(" THEN ".into()));
                    pieces.push(Piece::EnterCond);
                    pieces.push(Piece::PaddedExpr(res));
                    pieces.push(Piece::LeaveCond);
                }
                if let Some(&default) = args.last() {
                    pieces.push(Piece::Text(" ELSE ".into()));
                    pieces.push(Piece::EnterCond);
                    pieces.push(Piece::PaddedExpr(default));
                    pieces.push(Piece::LeaveCond);
                }
                pieces.push(Piece::Text(" END)".into()));
                Ok(pieces)
            }
            ExprKind::Func { function, args, .. }
                if function.oid == 0 && function.src == crate::expr::COALESCE_SRC =>
            {
                if let [only] = args.as_slice() {
                    return Ok(vec![
                        Piece::Text("(".into()),
                        Piece::PaddedExpr(*only),
                        Piece::Text(")".into()),
                    ]);
                }
                let mut pieces = vec![Piece::Text("COALESCE(".into())];
                for (i, &arg) in args.iter().enumerate() {
                    if i > 0 {
                        pieces.push(Piece::Text(", ".into()));
                        pieces.push(Piece::EnterCond);
                        pieces.push(Piece::PaddedExpr(arg));
                        pieces.push(Piece::LeaveCond);
                    } else {
                        pieces.push(Piece::PaddedExpr(arg));
                    }
                }
                pieces.push(Piece::Text(")".into()));
                Ok(pieces)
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
    ExistsOne,
    OffsetCheck { distinct_as_group: bool },
    DistinctTag,
}

/// Assign each CTE a unique SQLite identifier (`__pg_cte_<i>`, extended if a real table shares
/// that name) so CTEs can never shadow schema-qualified base tables or later CTEs.
fn mangled_cte_names(query: &Query, session: &Session<'_>) -> Vec<String> {
    let real_names: Vec<String> = query
        .tables
        .iter()
        .filter(|t| t.oid != 0)
        .filter_map(|t| session.relations.name(t.oid).map(|(_, name)| name))
        .collect();
    let mut out = Vec::with_capacity(query.exprs.ctes.len());
    for i in 0..query.exprs.ctes.len() {
        let mut candidate = format!("__pg_cte_{i}");
        for _ in 0..=real_names.len() {
            if !real_names.iter().any(|n| n == &candidate) {
                break;
            }
            candidate.insert(0, '_');
        }
        out.push(candidate);
    }
    out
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

        // CASE & COALESCE short-circuit constant folding and column lowering.
        let case_sc = lowered("SELECT CASE WHEN true THEN 1 ELSE 1 / 0 END").unwrap();
        assert_eq!(case_sc.binds, [(type_oid::INT4, Some(Value::Int4(1)))]);
        let coal_sc = lowered("SELECT COALESCE(42, 1 / 0)").unwrap();
        assert_eq!(coal_sc.binds, [(type_oid::INT4, Some(Value::Int4(42)))]);
        let case_col =
            lowered("SELECT CASE WHEN aid = 1 THEN 10 ELSE 1 / 0 END FROM pgbench_accounts")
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
            "ON CONFLICT (\"aid\") DO UPDATE SET \"abalance\" = pg_proc_177(\"pgbench_accounts\".\"abalance\", excluded.\"abalance\") WHERE (\"pgbench_accounts\".\"abalance\" > ?3)"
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
            coal_sql = format!("COALESCE(NULL, {coal_sql})");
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

        // 5. Correlated SELECT DISTINCT scalar sublink uses GROUP BY check (not stripped by EXISTS).
        let dist_sub =
            run("SELECT (SELECT DISTINCT i FROM gr WHERE i = outerr.i) FROM gr AS outerr").unwrap();
        assert!(
            dist_sub
                .sql
                .contains("GROUP BY (t1.\"i\") LIMIT 1 OFFSET 1")
        );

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
}
