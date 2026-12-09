//! Direct typed PostgreSQL 19 -> Engine AST bridge (`W4-B4b`).
//!
//! Converts [`amphora_pg_analysis::Query`] / [`amphora_pg_analysis::lower::ir::IrStmt`] directly
//! into [`amphora_engine_parser::ast::Stmt`] and engine [`Value`] bindings without formatting a
//! SQL string or invoking `amphora_engine_parser::Parser`.
//!
//! All tree conversions, depth checks, and heap-size walks use explicit heap stacks with zero
//! runtime recursion (`CLAUDE.md §11`).

use std::num::NonZeroU32;

use amphora_engine_parser::{ast, MAX_EXPR_DEPTH};
use amphora_pg_analysis::lower::ir::{
    self, IrBinOp, IrCte, IrDelete, IrExpr, IrFrom, IrInsert, IrInsertSource, IrJoinKind,
    IrOnConflict, IrOnConflictAction, IrRowLock, IrSelect, IrStmt, IrTableRef, IrUpdate, IrWith,
    LoweredIr,
};
use amphora_pg_analysis::{Field, Query, Session, Value as PgValue};

use crate::dialect::postgres::to_engine;
use crate::error::LimboError;
use crate::schema::{Schema, Table};
use crate::sync::Arc;
use crate::{Result, Value};

/// Standard IETF FNV-1a 128-bit offset basis (`draft-eastlake-fnv`).
const FNV1A_128_OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
/// Standard IETF FNV-1a 128-bit prime (`draft-eastlake-fnv`).
const FNV1A_128_PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;

/// Owned PostgreSQL-bridged AST attached directly to [`crate::vdbe::PreparedProgram`].
///
/// Replaces any connection-global synthetic SQL key registry: dropping `PreparedProgram` drops the
/// `Arc<BridgedAst>` deterministically with zero residual state, `PreparedProgram::heap_bytes()`
/// charges its footprint directly to `Use::Sessions`, and DDL invalidation validates the schema
/// before allowing zero-parse reprepare.
#[derive(Debug)]
pub(crate) struct BridgedAst {
    pub(crate) stmt: Arc<ast::Stmt>,
    pub(crate) heap_bytes: usize,
    pub(crate) compiled_schema_version: u32,
    pub(crate) compiled_schema_fingerprint: u128,
}

impl BridgedAst {
    pub(crate) fn new(
        stmt: Arc<ast::Stmt>,
        heap_bytes: usize,
        compiled_schema_version: u32,
        compiled_schema_fingerprint: u128,
    ) -> Self {
        Self {
            stmt,
            heap_bytes,
            compiled_schema_version,
            compiled_schema_fingerprint,
        }
    }

    /// Returns true if `schema` still matches the DDL definitions this AST was analyzed against.
    ///
    /// Fast-paths on `schema_version` equality (`ANALYZE` after stats tables exist, `choose_plan`,
    /// `hand_off`, `PrepareContext` change, MVCC root refresh, `BackgroundSearch`). When
    /// `schema_version` advanced, falls back to [`schema_ddl_fingerprint`] so first-ever `ANALYZE`
    /// (which creates `sqlite_stat1` / `__turso_internal_column_stats`) still reprepares with zero
    /// SQL parses while any user/catalog DDL (`DROP`/`CREATE`/`ALTER`) fails closed with
    /// [`LimboError::SchemaUpdated`].
    pub(crate) fn matches_schema(&self, schema: &Schema) -> bool {
        schema.schema_version == self.compiled_schema_version
            || schema_ddl_fingerprint(schema) == self.compiled_schema_fingerprint
    }

    /// Returns an `Arc<Self>` updated to `schema_version` while sharing `self.stmt`.
    pub(crate) fn with_schema_version(self: &Arc<Self>, schema_version: u32) -> Arc<Self> {
        if self.compiled_schema_version == schema_version {
            Arc::clone(self)
        } else {
            Arc::new(Self {
                stmt: Arc::clone(&self.stmt),
                heap_bytes: self.heap_bytes,
                compiled_schema_version: schema_version,
                compiled_schema_fingerprint: self.compiled_schema_fingerprint,
            })
        }
    }
}

/// Typed source for statement planning and re-planning (`Statement::reprepare`,
/// `Statement::choose_plan`, `BackgroundSearch`, and `Connection::compile_cmd` schema retry).
#[derive(Clone, Copy)]
pub(crate) enum PlanSource<'a> {
    Sql(&'a str),
    Bridged(&'a Arc<BridgedAst>),
}

/// Deterministic FNV-1a 128-bit fingerprint of all non-stats DDL definitions in `schema`.
pub(crate) fn schema_ddl_fingerprint(schema: &Schema) -> u128 {
    let mut hash = FNV1A_128_OFFSET;
    let feed = |h: &mut u128, bytes: &[u8]| {
        for &b in bytes {
            *h ^= u128::from(b);
            *h = h.wrapping_mul(FNV1A_128_PRIME);
        }
        *h ^= 0xff;
        *h = h.wrapping_mul(FNV1A_128_PRIME);
    };

    let mut table_keys: Vec<&str> = schema
        .tables
        .keys()
        .map(String::as_str)
        .filter(|name| {
            *name != "sqlite_stat1" && *name != crate::translate::analyze::COLUMN_STATS_TABLE
        })
        .collect();
    table_keys.sort_unstable();
    feed(&mut hash, b"T");
    for key in table_keys {
        feed(&mut hash, key.as_bytes());
        if let Some(table) = schema.tables.get(key) {
            match table.as_ref() {
                Table::BTree(bt) => {
                    feed(&mut hash, b"B");
                    feed(&mut hash, bt.name.as_bytes());
                    feed(&mut hash, bt.pg_name.as_bytes());
                    feed(&mut hash, &bt.root_page.to_le_bytes());
                    feed(
                        &mut hash,
                        &[
                            u8::from(bt.has_rowid),
                            u8::from(bt.is_strict),
                            u8::from(bt.columnar),
                        ],
                    );
                    for (pk_col, order) in &bt.primary_key_columns {
                        feed(&mut hash, pk_col.as_bytes());
                        feed(&mut hash, &[u8::from(*order == ast::SortOrder::Desc)]);
                    }
                    for col in bt.columns() {
                        feed(&mut hash, col.name.as_deref().unwrap_or("").as_bytes());
                        feed(&mut hash, col.ty_str.as_bytes());
                        feed(
                            &mut hash,
                            &[
                                u8::from(col.notnull()),
                                u8::from(col.primary_key()),
                                u8::from(col.is_rowid_alias()),
                                u8::from(col.unique()),
                                u8::from(col.hidden()),
                            ],
                        );
                    }
                }
                Table::Virtual(vt) => {
                    feed(&mut hash, b"V");
                    feed(&mut hash, vt.name.as_bytes());
                    feed(&mut hash, &(vt.columns.len() as u64).to_le_bytes());
                }
                Table::FromClauseSubquery(_) => feed(&mut hash, b"S"),
                Table::RecursiveCteInput(_) => feed(&mut hash, b"R"),
            }
        }
    }

    let mut idx_tables: Vec<&str> = schema.indexes.keys().map(String::as_str).collect();
    idx_tables.sort_unstable();
    feed(&mut hash, b"I");
    for tbl in idx_tables {
        feed(&mut hash, tbl.as_bytes());
        if let Some(indices) = schema.indexes.get(tbl) {
            for idx in indices {
                feed(&mut hash, idx.name.as_bytes());
                feed(&mut hash, &idx.root_page.to_le_bytes());
                feed(&mut hash, &[u8::from(idx.unique), u8::from(idx.has_rowid)]);
                for col in &idx.columns {
                    feed(&mut hash, col.name.as_bytes());
                }
            }
        }
    }

    let mut view_keys: Vec<&str> = schema.views.keys().map(String::as_str).collect();
    view_keys.sort_unstable();
    feed(&mut hash, b"W");
    for key in view_keys {
        feed(&mut hash, key.as_bytes());
        if let Some(view) = schema.views.get(key) {
            feed(&mut hash, view.sql.as_bytes());
        }
    }

    let mut trigger_keys: Vec<&str> = schema.triggers.keys().map(String::as_str).collect();
    trigger_keys.sort_unstable();
    feed(&mut hash, b"G");
    for key in trigger_keys {
        feed(&mut hash, key.as_bytes());
        if let Some(triggers) = schema.triggers.get(key) {
            for trig in triggers {
                feed(&mut hash, trig.name.as_bytes());
                feed(&mut hash, trig.sql.as_bytes());
            }
        }
    }

    hash
}

fn expression_tree_too_large_error() -> LimboError {
    LimboError::ParseError(format!(
        "Expression tree is too large (maximum depth {MAX_EXPR_DEPTH})"
    ))
}

/// Outcome of attempting direct typed PG-to-Engine bridging.
#[derive(Debug)]
pub enum BridgeOutcome<T> {
    Bridged(T),
    FallbackToLower,
}

/// Result of direct typed PG-to-Engine lowering prior to `Connection::prepare_pg_ast_shared`.
#[derive(Debug, Clone)]
pub(crate) struct BridgedQuery {
    pub(crate) stmt: Arc<ast::Stmt>,
    pub(crate) binds: Vec<Value>,
    pub(crate) fields: Vec<Field>,
    pub(crate) lock: Option<Box<IrRowLock>>,
}

/// Lowers `query` directly into typed Engine [`ast::Stmt`] + [`Value`] binds with zero SQL-string
/// formatting and zero SQL re-parsing.
pub(crate) fn bridge_query(
    query: &Query,
    session: &Session<'_>,
    params: &[Option<PgValue>],
    include_fields: bool,
) -> std::result::Result<BridgeOutcome<BridgedQuery>, LimboError> {
    let lowered: LoweredIr = if include_fields {
        ir::lower_ir(query, session, params).map_err(LimboError::from)?
    } else {
        ir::lower_ir_without_fields(query, session, params).map_err(LimboError::from)?
    };
    if u32::try_from(lowered.binds.len()).is_err() {
        return Ok(BridgeOutcome::FallbackToLower);
    }
    let stmt = Arc::new(ir_stmt_to_ast(&lowered.stmt)?);
    let mut binds = Vec::with_capacity(lowered.binds.len());
    for (type_oid, val) in &lowered.binds {
        match val {
            None => binds.push(Value::Null),
            Some(v) => binds.push(to_engine(*type_oid, v)?),
        }
    }
    Ok(BridgeOutcome::Bridged(BridgedQuery {
        stmt,
        binds,
        fields: lowered.fields,
        lock: lowered.lock,
    }))
}

fn empty_tail() -> ast::FunctionTail {
    ast::FunctionTail {
        filter_clause: None,
        over_clause: None,
    }
}

fn map_bin_op(op: IrBinOp) -> ast::Operator {
    match op {
        IrBinOp::Eq => ast::Operator::Equals,
        IrBinOp::Ne => ast::Operator::NotEquals,
        IrBinOp::Lt => ast::Operator::Less,
        IrBinOp::Le => ast::Operator::LessEquals,
        IrBinOp::Gt => ast::Operator::Greater,
        IrBinOp::Ge => ast::Operator::GreaterEquals,
        IrBinOp::And => ast::Operator::And,
        IrBinOp::Or => ast::Operator::Or,
        IrBinOp::Add => ast::Operator::Add,
        IrBinOp::Concat => ast::Operator::Concat,
        IrBinOp::Is => ast::Operator::Is,
    }
}

fn qualified_name(table: &str, alias: Option<&str>) -> ast::QualifiedName {
    match alias {
        Some(a) => ast::QualifiedName::alias(
            ast::Name::exact(table.to_owned()),
            ast::Name::exact(a.to_owned()),
        ),
        None => ast::QualifiedName::single(ast::Name::exact(table.to_owned())),
    }
}

fn as_alias(alias: Option<&str>) -> Option<ast::As> {
    alias.map(|a| ast::As::As(ast::Name::exact(a.to_owned())))
}

/// Iteratively converts an [`IrStmt`] tree into an Engine [`ast::Stmt`] with zero recursion,
/// enforcing [`MAX_EXPR_DEPTH`] before constructing deep expression trees.
pub(crate) fn ir_stmt_to_ast(stmt: &IrStmt) -> Result<ast::Stmt> {
    let mut conv = AstConverter::default();
    conv.convert_stmt(stmt)
}

enum ConvTask<'a> {
    Expr(&'a IrExpr, usize),
    Select(&'a IrSelect, usize),
    From(&'a IrFrom, usize),
    TableRef(&'a IrTableRef, usize),
    With(&'a IrWith, usize),
    FinishWith {
        recursive: bool,
        ctes: Vec<(String, Vec<String>, bool)>,
    },
    FinishTableSubquery {
        alias: Option<String>,
    },
    FinishFrom {
        joins: Vec<(IrJoinKind, bool)>,
    },
    FinishSelect {
        has_with: bool,
        distinct: bool,
        col_aliases: Vec<Option<String>>,
        has_from: bool,
        has_where: bool,
        group_count: usize,
        has_having: bool,
        union_count: usize,
        order_specs: Vec<(bool, bool)>,
        has_limit: bool,
        has_offset: bool,
    },
    FinishBinary(IrBinOp),
    FinishNot,
    FinishIsNull(bool),
    FinishInList {
        not: bool,
        rhs_len: usize,
    },
    FinishInSelect {
        not: bool,
    },
    FinishExists,
    FinishSubquery,
    FinishCase {
        pairs: usize,
        has_else: bool,
    },
    FinishCall {
        name: String,
        distinct: bool,
        arity: usize,
    },
}

#[derive(Default)]
struct AstConverter<'a> {
    tasks: Vec<ConvTask<'a>>,
    exprs: Vec<ast::Expr>,
    selects: Vec<ast::Select>,
    tables: Vec<ast::SelectTable>,
    froms: Vec<ast::FromClause>,
    withs: Vec<ast::With>,
}

impl<'a> AstConverter<'a> {
    fn pop_expr(&mut self) -> Result<ast::Expr> {
        self.exprs
            .pop()
            .ok_or_else(|| LimboError::InternalError("pg_bridge expr stack underflow".to_owned()))
    }

    fn pop_exprs(&mut self, n: usize) -> Result<Vec<ast::Expr>> {
        let start = self.exprs.len().checked_sub(n).ok_or_else(|| {
            LimboError::InternalError("pg_bridge expr stack underflow".to_owned())
        })?;
        Ok(self.exprs.split_off(start))
    }

    fn pop_select(&mut self) -> Result<ast::Select> {
        self.selects
            .pop()
            .ok_or_else(|| LimboError::InternalError("pg_bridge select stack underflow".to_owned()))
    }

    fn pop_selects(&mut self, n: usize) -> Result<Vec<ast::Select>> {
        let start = self.selects.len().checked_sub(n).ok_or_else(|| {
            LimboError::InternalError("pg_bridge select stack underflow".to_owned())
        })?;
        Ok(self.selects.split_off(start))
    }

    fn pop_table(&mut self) -> Result<ast::SelectTable> {
        self.tables
            .pop()
            .ok_or_else(|| LimboError::InternalError("pg_bridge table stack underflow".to_owned()))
    }

    fn pop_tables(&mut self, n: usize) -> Result<Vec<ast::SelectTable>> {
        let start = self.tables.len().checked_sub(n).ok_or_else(|| {
            LimboError::InternalError("pg_bridge table stack underflow".to_owned())
        })?;
        Ok(self.tables.split_off(start))
    }

    fn pop_from(&mut self) -> Result<ast::FromClause> {
        self.froms
            .pop()
            .ok_or_else(|| LimboError::InternalError("pg_bridge from stack underflow".to_owned()))
    }

    fn pop_with(&mut self) -> Result<ast::With> {
        self.withs
            .pop()
            .ok_or_else(|| LimboError::InternalError("pg_bridge with stack underflow".to_owned()))
    }

    fn eval_expr(&mut self, expr: &'a IrExpr) -> Result<ast::Expr> {
        self.tasks.push(ConvTask::Expr(expr, 1));
        self.run()?;
        self.pop_expr()
    }

    fn eval_select(&mut self, sel: &'a IrSelect) -> Result<ast::Select> {
        self.tasks.push(ConvTask::Select(sel, 1));
        self.run()?;
        self.pop_select()
    }

    fn eval_with(&mut self, with: &'a IrWith) -> Result<ast::With> {
        self.tasks.push(ConvTask::With(with, 1));
        self.run()?;
        self.pop_with()
    }

    fn convert_stmt(&mut self, stmt: &'a IrStmt) -> Result<ast::Stmt> {
        match stmt {
            IrStmt::Select(sel) => Ok(ast::Stmt::Select(self.eval_select(sel)?)),
            IrStmt::Update(upd) => self.convert_update(upd),
            IrStmt::Delete(del) => self.convert_delete(del),
            IrStmt::Insert(ins) => self.convert_insert(ins),
        }
    }

    fn convert_update(&mut self, upd: &'a IrUpdate) -> Result<ast::Stmt> {
        let with = match upd.with.as_ref() {
            Some(w) => Some(self.eval_with(w)?),
            None => None,
        };
        let mut sets = Vec::with_capacity(upd.sets.len());
        for (col, expr) in &upd.sets {
            sets.push(ast::Set {
                col_names: vec![ast::Name::exact(col.clone())],
                expr: Box::new(self.eval_expr(expr)?),
            });
        }
        let where_clause = match upd.where_clause.as_ref() {
            Some(w) => Some(Box::new(self.eval_expr(w)?)),
            None => None,
        };
        let mut returning = Vec::with_capacity(upd.returning.len());
        for col in &upd.returning {
            returning.push(ast::ResultColumn::Expr(
                Box::new(self.eval_expr(&col.expr)?),
                as_alias(col.alias.as_deref()),
            ));
        }
        Ok(ast::Stmt::Update(ast::Update {
            with,
            or_conflict: None,
            tbl_name: qualified_name(&upd.table, upd.alias.as_deref()),
            indexed: None,
            sets,
            from: None,
            where_clause,
            returning,
        }))
    }

    fn convert_delete(&mut self, del: &'a IrDelete) -> Result<ast::Stmt> {
        let with = match del.with.as_ref() {
            Some(w) => Some(self.eval_with(w)?),
            None => None,
        };
        let where_clause = match del.where_clause.as_ref() {
            Some(w) => Some(Box::new(self.eval_expr(w)?)),
            None => None,
        };
        Ok(ast::Stmt::Delete {
            with,
            tbl_name: qualified_name(&del.table, del.alias.as_deref()),
            indexed: None,
            where_clause,
            returning: Vec::new(),
        })
    }

    fn convert_insert(&mut self, ins: &'a IrInsert) -> Result<ast::Stmt> {
        let with = match ins.with.as_ref() {
            Some(w) => Some(self.eval_with(w)?),
            None => None,
        };
        let columns: Vec<ast::Name> = ins
            .columns
            .iter()
            .map(|c| ast::Name::exact(c.clone()))
            .collect();
        let select = match &ins.source {
            IrInsertSource::Values(rows) => {
                let mut ast_rows = Vec::with_capacity(rows.len());
                for row in rows {
                    let mut ast_row = Vec::with_capacity(row.len());
                    for expr in row {
                        ast_row.push(Box::new(self.eval_expr(expr)?));
                    }
                    ast_rows.push(ast_row);
                }
                ast::Select {
                    with: None,
                    body: ast::SelectBody {
                        select: ast::OneSelect::Values(ast_rows),
                        compounds: Vec::new(),
                    },
                    order_by: Vec::new(),
                    limit: None,
                }
            }
            IrInsertSource::Select(sel) => self.eval_select(sel)?,
        };
        let upsert = match ins.on_conflict.as_ref() {
            Some(oc) => Some(Box::new(self.convert_on_conflict(oc)?)),
            None => None,
        };
        Ok(ast::Stmt::Insert {
            with,
            or_conflict: None,
            tbl_name: qualified_name(&ins.table, ins.alias.as_deref()),
            columns,
            body: ast::InsertBody::Select(select, upsert),
            returning: Vec::new(),
        })
    }

    fn convert_on_conflict(&mut self, oc: &'a IrOnConflict) -> Result<ast::Upsert> {
        let index = if oc.arbiter_cols.is_empty() {
            None
        } else {
            let targets = oc
                .arbiter_cols
                .iter()
                .map(|c| ast::SortedColumn {
                    expr: Box::new(ast::Expr::Id(ast::Name::exact(c.clone()))),
                    order: None,
                    nulls: None,
                })
                .collect();
            let where_clause = match oc.arbiter_where.as_ref() {
                Some(w) => Some(Box::new(self.eval_expr(w)?)),
                None => None,
            };
            Some(ast::UpsertIndex {
                targets,
                where_clause,
            })
        };
        let do_clause = match &oc.action {
            IrOnConflictAction::Nothing => ast::UpsertDo::Nothing,
            IrOnConflictAction::Update { sets, where_clause } => {
                let mut ast_sets = Vec::with_capacity(sets.len());
                for (col, expr) in sets {
                    ast_sets.push(ast::Set {
                        col_names: vec![ast::Name::exact(col.clone())],
                        expr: Box::new(self.eval_expr(expr)?),
                    });
                }
                let where_ast = match where_clause.as_ref() {
                    Some(w) => Some(Box::new(self.eval_expr(w)?)),
                    None => None,
                };
                ast::UpsertDo::Set {
                    sets: ast_sets,
                    where_clause: where_ast,
                }
            }
        };
        Ok(ast::Upsert {
            index,
            do_clause,
            next: None,
        })
    }

    fn run(&mut self) -> Result<()> {
        while let Some(task) = self.tasks.pop() {
            match task {
                ConvTask::Expr(e, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(expression_tree_too_large_error());
                    }
                    let next_depth = depth.saturating_add(1);
                    match e {
                        IrExpr::Null => self.exprs.push(ast::Expr::Literal(ast::Literal::Null)),
                        IrExpr::Int(n) => {
                            if *n >= 0 {
                                self.exprs
                                    .push(ast::Expr::Literal(ast::Literal::Numeric(n.to_string())));
                            } else {
                                if next_depth > MAX_EXPR_DEPTH {
                                    return Err(expression_tree_too_large_error());
                                }
                                self.exprs.push(ast::Expr::Unary(
                                    ast::UnaryOperator::Negative,
                                    Box::new(ast::Expr::Literal(ast::Literal::Numeric(
                                        n.unsigned_abs().to_string(),
                                    ))),
                                ));
                            }
                        }
                        IrExpr::Bool(b) => self.exprs.push(ast::Expr::Literal(if *b {
                            ast::Literal::True
                        } else {
                            ast::Literal::False
                        })),
                        IrExpr::Str(s) => {
                            self.exprs
                                .push(ast::Expr::Literal(ast::Literal::String(format!(
                                    "'{}'",
                                    s.replace('\'', "''")
                                ))));
                        }
                        IrExpr::Param(idx) => {
                            let nz = NonZeroU32::new(*idx).ok_or_else(|| {
                                LimboError::InternalError(
                                    "zero parameter index in pg_bridge".to_owned(),
                                )
                            })?;
                            self.exprs
                                .push(ast::Expr::Variable(ast::Variable::numbered(nz)));
                        }
                        IrExpr::Column { table, name } => match table {
                            None => self
                                .exprs
                                .push(ast::Expr::Id(ast::Name::exact(name.clone()))),
                            Some(t) => self.exprs.push(ast::Expr::Qualified(
                                ast::Name::exact(t.clone()),
                                ast::Name::exact(name.clone()),
                            )),
                        },
                        IrExpr::Binary { left, op, right } => {
                            self.tasks.push(ConvTask::FinishBinary(*op));
                            self.tasks.push(ConvTask::Expr(right, next_depth));
                            self.tasks.push(ConvTask::Expr(left, next_depth));
                        }
                        IrExpr::Not(inner) => {
                            self.tasks.push(ConvTask::FinishNot);
                            self.tasks.push(ConvTask::Expr(inner, next_depth));
                        }
                        IrExpr::IsNull { expr, not } => {
                            self.tasks.push(ConvTask::FinishIsNull(*not));
                            self.tasks.push(ConvTask::Expr(expr, next_depth));
                        }
                        IrExpr::InList { lhs, not, rhs } => {
                            self.tasks.push(ConvTask::FinishInList {
                                not: *not,
                                rhs_len: rhs.len(),
                            });
                            for r in rhs.iter().rev() {
                                self.tasks.push(ConvTask::Expr(r, next_depth));
                            }
                            self.tasks.push(ConvTask::Expr(lhs, next_depth));
                        }
                        IrExpr::InSelect { lhs, not, select } => {
                            self.tasks.push(ConvTask::FinishInSelect { not: *not });
                            self.tasks.push(ConvTask::Select(select, next_depth));
                            self.tasks.push(ConvTask::Expr(lhs, next_depth));
                        }
                        IrExpr::Exists(sel) => {
                            self.tasks.push(ConvTask::FinishExists);
                            self.tasks.push(ConvTask::Select(sel, next_depth));
                        }
                        IrExpr::Subquery(sel) => {
                            self.tasks.push(ConvTask::FinishSubquery);
                            self.tasks.push(ConvTask::Select(sel, next_depth));
                        }
                        IrExpr::Case {
                            when_then,
                            else_expr,
                        } => {
                            self.tasks.push(ConvTask::FinishCase {
                                pairs: when_then.len(),
                                has_else: else_expr.is_some(),
                            });
                            if let Some(el) = else_expr.as_deref() {
                                self.tasks.push(ConvTask::Expr(el, next_depth));
                            }
                            for (w, t) in when_then.iter().rev() {
                                self.tasks.push(ConvTask::Expr(t, next_depth));
                                self.tasks.push(ConvTask::Expr(w, next_depth));
                            }
                        }
                        IrExpr::Call {
                            name,
                            distinct,
                            star,
                            args,
                        } => {
                            if *star {
                                self.exprs.push(ast::Expr::FunctionCallStar {
                                    name: ast::Name::exact(name.clone()),
                                    filter_over: empty_tail(),
                                });
                            } else {
                                self.tasks.push(ConvTask::FinishCall {
                                    name: name.clone(),
                                    distinct: *distinct,
                                    arity: args.len(),
                                });
                                for arg in args.iter().rev() {
                                    self.tasks.push(ConvTask::Expr(arg, next_depth));
                                }
                            }
                        }
                    }
                }
                ConvTask::With(w, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(expression_tree_too_large_error());
                    }
                    let next_depth = depth.saturating_add(1);
                    let ctes: Vec<(String, Vec<String>, bool)> = w
                        .ctes
                        .iter()
                        .map(|c: &IrCte| (c.name.clone(), c.columns.clone(), c.materialized))
                        .collect();
                    self.tasks.push(ConvTask::FinishWith {
                        recursive: w.recursive,
                        ctes,
                    });
                    for cte in w.ctes.iter().rev() {
                        self.tasks.push(ConvTask::Select(&cte.select, next_depth));
                    }
                }
                ConvTask::FinishWith { recursive, ctes } => {
                    let selects = self.pop_selects(ctes.len())?;
                    let ast_ctes = ctes
                        .into_iter()
                        .zip(selects)
                        .map(
                            |((name, columns, materialized), select)| ast::CommonTableExpr {
                                tbl_name: ast::Name::exact(name),
                                columns: columns
                                    .into_iter()
                                    .map(|c| ast::IndexedColumn {
                                        col_name: ast::Name::exact(c),
                                        collation_name: None,
                                        order: None,
                                    })
                                    .collect(),
                                materialized: if materialized {
                                    ast::Materialized::Yes
                                } else {
                                    ast::Materialized::Any
                                },
                                select,
                            },
                        )
                        .collect();
                    self.withs.push(ast::With {
                        recursive,
                        ctes: ast_ctes,
                    });
                }
                ConvTask::TableRef(tr, depth) => match tr {
                    IrTableRef::Table { name, alias } => {
                        self.tables.push(ast::SelectTable::Table(
                            ast::QualifiedName::single(ast::Name::exact(name.clone())),
                            as_alias(alias.as_deref()),
                            None,
                        ));
                    }
                    IrTableRef::Subquery { select, alias } => {
                        self.tasks.push(ConvTask::FinishTableSubquery {
                            alias: alias.clone(),
                        });
                        self.tasks
                            .push(ConvTask::Select(select, depth.saturating_add(1)));
                    }
                },
                ConvTask::FinishTableSubquery { alias } => {
                    let select = self.pop_select()?;
                    self.tables.push(ast::SelectTable::Select {
                        select,
                        alias: as_alias(alias.as_deref()),
                        lateral: false,
                    });
                }
                ConvTask::From(from, depth) => {
                    let join_meta: Vec<(IrJoinKind, bool)> = from
                        .joins
                        .iter()
                        .map(|j| (j.kind, j.on.is_some()))
                        .collect();
                    self.tasks.push(ConvTask::FinishFrom { joins: join_meta });
                    for j in from.joins.iter().rev() {
                        if let Some(on) = j.on.as_ref() {
                            self.tasks.push(ConvTask::Expr(on, depth));
                        }
                        self.tasks.push(ConvTask::TableRef(&j.table, depth));
                    }
                    self.tasks.push(ConvTask::TableRef(&from.first, depth));
                }
                ConvTask::FinishFrom { joins } => {
                    let on_count = joins.iter().filter(|(_, has_on)| *has_on).count();
                    let mut on_exprs = self.pop_exprs(on_count)?.into_iter();
                    let join_tables = self.pop_tables(joins.len())?;
                    let first = self.pop_table()?;
                    let mut ast_joins = Vec::with_capacity(joins.len());
                    for ((kind, has_on), table) in joins.into_iter().zip(join_tables) {
                        let operator = match kind {
                            IrJoinKind::Inner => {
                                ast::JoinOperator::TypedJoin(Some(ast::JoinType::INNER))
                            }
                            IrJoinKind::Left => ast::JoinOperator::TypedJoin(Some(
                                ast::JoinType::LEFT | ast::JoinType::OUTER,
                            )),
                            IrJoinKind::Cross => ast::JoinOperator::TypedJoin(Some(
                                ast::JoinType::INNER | ast::JoinType::CROSS,
                            )),
                        };
                        let constraint = if has_on {
                            let cond = on_exprs.next().ok_or_else(|| {
                                LimboError::InternalError("missing JOIN ON expr".to_owned())
                            })?;
                            Some(ast::JoinConstraint::On(Box::new(cond)))
                        } else {
                            None
                        };
                        ast_joins.push(ast::JoinedSelectTable {
                            operator,
                            table: Box::new(table),
                            constraint,
                        });
                    }
                    self.froms.push(ast::FromClause {
                        select: Box::new(first),
                        joins: ast_joins,
                    });
                }
                ConvTask::Select(sel, depth) => {
                    if depth > MAX_EXPR_DEPTH {
                        return Err(expression_tree_too_large_error());
                    }
                    let child_depth = depth.saturating_add(1);
                    let col_aliases: Vec<Option<String>> =
                        sel.columns.iter().map(|c| c.alias.clone()).collect();
                    let order_specs: Vec<(bool, bool)> = sel
                        .order_by
                        .iter()
                        .map(|s| (s.descending, s.nulls_first))
                        .collect();
                    self.tasks.push(ConvTask::FinishSelect {
                        has_with: sel.with.is_some(),
                        distinct: sel.distinct,
                        col_aliases,
                        has_from: sel.from.is_some(),
                        has_where: sel.where_clause.is_some(),
                        group_count: sel.group_by.len(),
                        has_having: sel.having.is_some(),
                        union_count: sel.union_all.len(),
                        order_specs,
                        has_limit: sel.limit.is_some(),
                        has_offset: sel.offset.is_some(),
                    });
                    if let Some(off) = sel.offset.as_deref() {
                        self.tasks.push(ConvTask::Expr(off, depth));
                    }
                    if let Some(lim) = sel.limit.as_deref() {
                        self.tasks.push(ConvTask::Expr(lim, depth));
                    }
                    for s in sel.order_by.iter().rev() {
                        self.tasks.push(ConvTask::Expr(&s.expr, depth));
                    }
                    for u in sel.union_all.iter().rev() {
                        self.tasks.push(ConvTask::Select(u, child_depth));
                    }
                    if let Some(h) = sel.having.as_deref() {
                        self.tasks.push(ConvTask::Expr(h, depth));
                    }
                    for g in sel.group_by.iter().rev() {
                        self.tasks.push(ConvTask::Expr(g, depth));
                    }
                    if let Some(w) = sel.where_clause.as_deref() {
                        self.tasks.push(ConvTask::Expr(w, depth));
                    }
                    if let Some(f) = sel.from.as_ref() {
                        self.tasks.push(ConvTask::From(f, depth));
                    }
                    for c in sel.columns.iter().rev() {
                        self.tasks.push(ConvTask::Expr(&c.expr, depth));
                    }
                    if let Some(w) = sel.with.as_ref() {
                        self.tasks.push(ConvTask::With(w, child_depth));
                    }
                }
                ConvTask::FinishSelect {
                    has_with,
                    distinct,
                    col_aliases,
                    has_from,
                    has_where,
                    group_count,
                    has_having,
                    union_count,
                    order_specs,
                    has_limit,
                    has_offset,
                } => {
                    let offset = if has_offset {
                        Some(Box::new(self.pop_expr()?))
                    } else {
                        None
                    };
                    let limit = if has_limit {
                        Some(ast::Limit {
                            expr: Box::new(self.pop_expr()?),
                            offset,
                        })
                    } else if offset.is_some() {
                        Some(ast::Limit {
                            expr: Box::new(ast::Expr::Unary(
                                ast::UnaryOperator::Negative,
                                Box::new(ast::Expr::Literal(ast::Literal::Numeric("1".to_owned()))),
                            )),
                            offset,
                        })
                    } else {
                        None
                    };
                    let order_exprs = self.pop_exprs(order_specs.len())?;
                    let order_by: Vec<ast::SortedColumn> = order_exprs
                        .into_iter()
                        .zip(order_specs)
                        .map(|(expr, (descending, nulls_first))| ast::SortedColumn {
                            expr: Box::new(expr),
                            order: Some(if descending {
                                ast::SortOrder::Desc
                            } else {
                                ast::SortOrder::Asc
                            }),
                            nulls: Some(if nulls_first {
                                ast::NullsOrder::First
                            } else {
                                ast::NullsOrder::Last
                            }),
                        })
                        .collect();
                    let union_selects = self.pop_selects(union_count)?;
                    let compounds: Vec<ast::CompoundSelect> = union_selects
                        .into_iter()
                        .map(|s| ast::CompoundSelect {
                            operator: ast::CompoundOperator::UnionAll,
                            select: s.body.select,
                        })
                        .collect();
                    let having = if has_having {
                        Some(Box::new(self.pop_expr()?))
                    } else {
                        None
                    };
                    let group_exprs: Vec<Box<ast::Expr>> = self
                        .pop_exprs(group_count)?
                        .into_iter()
                        .map(Box::new)
                        .collect();
                    let group_by = if group_exprs.is_empty() && having.is_none() {
                        None
                    } else {
                        Some(ast::GroupBy {
                            exprs: group_exprs,
                            having,
                        })
                    };
                    let where_clause = if has_where {
                        Some(Box::new(self.pop_expr()?))
                    } else {
                        None
                    };
                    let from = if has_from {
                        Some(self.pop_from()?)
                    } else {
                        None
                    };
                    let col_exprs = self.pop_exprs(col_aliases.len())?;
                    let columns: Vec<ast::ResultColumn> = col_exprs
                        .into_iter()
                        .zip(col_aliases)
                        .map(|(expr, alias)| {
                            ast::ResultColumn::Expr(Box::new(expr), as_alias(alias.as_deref()))
                        })
                        .collect();
                    let with = if has_with {
                        Some(self.pop_with()?)
                    } else {
                        None
                    };
                    self.selects.push(ast::Select {
                        with,
                        body: ast::SelectBody {
                            select: ast::OneSelect::Select {
                                distinctness: if distinct {
                                    Some(ast::Distinctness::Distinct)
                                } else {
                                    None
                                },
                                columns,
                                from,
                                where_clause,
                                group_by,
                                window_clause: Vec::new(),
                            },
                            compounds,
                        },
                        order_by,
                        limit,
                    });
                }
                ConvTask::FinishBinary(op) => {
                    let right = self.pop_expr()?;
                    let left = self.pop_expr()?;
                    self.exprs.push(ast::Expr::Binary(
                        Box::new(left),
                        map_bin_op(op),
                        Box::new(right),
                    ));
                }
                ConvTask::FinishNot => {
                    let inner = self.pop_expr()?;
                    self.exprs
                        .push(ast::Expr::Unary(ast::UnaryOperator::Not, Box::new(inner)));
                }
                ConvTask::FinishIsNull(not) => {
                    let inner = self.pop_expr()?;
                    self.exprs.push(if not {
                        ast::Expr::NotNull(Box::new(inner))
                    } else {
                        ast::Expr::IsNull(Box::new(inner))
                    });
                }
                ConvTask::FinishInList { not, rhs_len } => {
                    let rhs: Vec<Box<ast::Expr>> =
                        self.pop_exprs(rhs_len)?.into_iter().map(Box::new).collect();
                    let lhs = self.pop_expr()?;
                    self.exprs.push(ast::Expr::InList {
                        lhs: Box::new(lhs),
                        not,
                        rhs,
                    });
                }
                ConvTask::FinishInSelect { not } => {
                    let rhs = self.pop_select()?;
                    let lhs = self.pop_expr()?;
                    self.exprs.push(ast::Expr::InSelect {
                        lhs: Box::new(lhs),
                        not,
                        rhs: Box::new(rhs),
                    });
                }
                ConvTask::FinishExists => {
                    let sel = self.pop_select()?;
                    self.exprs.push(ast::Expr::Exists(Box::new(sel)));
                }
                ConvTask::FinishSubquery => {
                    let sel = self.pop_select()?;
                    self.exprs.push(ast::Expr::Subquery(Box::new(sel)));
                }
                ConvTask::FinishCase { pairs, has_else } => {
                    let else_expr = if has_else {
                        Some(Box::new(self.pop_expr()?))
                    } else {
                        None
                    };
                    let flat = self.pop_exprs(pairs.saturating_mul(2))?;
                    let mut iter = flat.into_iter();
                    let mut when_then_pairs = Vec::with_capacity(pairs);
                    for _ in 0..pairs {
                        let w = iter.next().ok_or_else(|| {
                            LimboError::InternalError("pg_bridge CASE when missing".to_owned())
                        })?;
                        let t = iter.next().ok_or_else(|| {
                            LimboError::InternalError("pg_bridge CASE then missing".to_owned())
                        })?;
                        when_then_pairs.push((Box::new(w), Box::new(t)));
                    }
                    self.exprs.push(ast::Expr::Case {
                        base: None,
                        when_then_pairs,
                        else_expr,
                    });
                }
                ConvTask::FinishCall {
                    name,
                    distinct,
                    arity,
                } => {
                    let args: Vec<Box<ast::Expr>> =
                        self.pop_exprs(arity)?.into_iter().map(Box::new).collect();
                    self.exprs.push(ast::Expr::FunctionCall {
                        name: ast::Name::exact(name),
                        distinctness: if distinct {
                            Some(ast::Distinctness::Distinct)
                        } else {
                            None
                        },
                        args,
                        order_by: Vec::new(),
                        within_group: Vec::new(),
                        filter_over: empty_tail(),
                    });
                }
            }
        }
        Ok(())
    }
}

/// Iteratively verifies that every expression and subquery nesting chain in `stmt` stays within
/// [`MAX_EXPR_DEPTH`] before entering recursive `translate` / `Clone` (`CLAUDE.md §11`).
pub(crate) fn check_ast_expr_depth(stmt: &ast::Stmt) -> Result<()> {
    enum Item<'a> {
        Select(&'a ast::Select, usize),
        OneSelect(&'a ast::OneSelect, usize),
        From(&'a ast::FromClause, usize),
        Table(&'a ast::SelectTable, usize),
        With(&'a ast::With, usize),
        Expr(&'a ast::Expr, usize),
        ResultCol(&'a ast::ResultColumn, usize),
        Upsert(&'a ast::Upsert, usize),
    }

    let mut stack: Vec<Item<'_>> = Vec::new();
    match stmt {
        ast::Stmt::Select(sel) => stack.push(Item::Select(sel, 1)),
        ast::Stmt::Update(u) => {
            if let Some(w) = u.with.as_ref() {
                stack.push(Item::With(w, 1));
            }
            for s in &u.sets {
                stack.push(Item::Expr(&s.expr, 1));
            }
            if let Some(f) = u.from.as_ref() {
                stack.push(Item::From(f, 1));
            }
            if let Some(w) = u.where_clause.as_deref() {
                stack.push(Item::Expr(w, 1));
            }
            for r in &u.returning {
                stack.push(Item::ResultCol(r, 1));
            }
        }
        ast::Stmt::Delete {
            with,
            where_clause,
            returning,
            ..
        } => {
            if let Some(w) = with.as_ref() {
                stack.push(Item::With(w, 1));
            }
            if let Some(w) = where_clause.as_deref() {
                stack.push(Item::Expr(w, 1));
            }
            for r in returning {
                stack.push(Item::ResultCol(r, 1));
            }
        }
        ast::Stmt::Insert {
            with,
            body,
            returning,
            ..
        } => {
            if let Some(w) = with.as_ref() {
                stack.push(Item::With(w, 1));
            }
            if let ast::InsertBody::Select(sel, upsert) = body {
                stack.push(Item::Select(sel, 1));
                if let Some(u) = upsert.as_deref() {
                    stack.push(Item::Upsert(u, 1));
                }
            }
            for r in returning {
                stack.push(Item::ResultCol(r, 1));
            }
        }
        _ => {}
    }

    while let Some(item) = stack.pop() {
        match item {
            Item::Select(sel, depth) => {
                if depth > MAX_EXPR_DEPTH {
                    return Err(expression_tree_too_large_error());
                }
                let child = depth.saturating_add(1);
                if let Some(w) = sel.with.as_ref() {
                    stack.push(Item::With(w, child));
                }
                stack.push(Item::OneSelect(&sel.body.select, depth));
                for c in &sel.body.compounds {
                    stack.push(Item::OneSelect(&c.select, child));
                }
                for o in &sel.order_by {
                    stack.push(Item::Expr(&o.expr, depth));
                }
                if let Some(lim) = sel.limit.as_ref() {
                    stack.push(Item::Expr(&lim.expr, depth));
                    if let Some(off) = lim.offset.as_deref() {
                        stack.push(Item::Expr(off, depth));
                    }
                }
            }
            Item::OneSelect(one, depth) => match one {
                ast::OneSelect::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    ..
                } => {
                    for c in columns {
                        stack.push(Item::ResultCol(c, depth));
                    }
                    if let Some(f) = from.as_ref() {
                        stack.push(Item::From(f, depth));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(Item::Expr(w, depth));
                    }
                    if let Some(gb) = group_by.as_ref() {
                        for e in &gb.exprs {
                            stack.push(Item::Expr(e, depth));
                        }
                        if let Some(h) = gb.having.as_deref() {
                            stack.push(Item::Expr(h, depth));
                        }
                    }
                }
                ast::OneSelect::Values(rows) => {
                    for row in rows {
                        for e in row {
                            stack.push(Item::Expr(e, depth));
                        }
                    }
                }
            },
            Item::From(f, depth) => {
                stack.push(Item::Table(&f.select, depth));
                for j in &f.joins {
                    stack.push(Item::Table(&j.table, depth));
                    if let Some(ast::JoinConstraint::On(on)) = j.constraint.as_ref() {
                        stack.push(Item::Expr(on, depth));
                    }
                }
            }
            Item::Table(t, depth) => match t {
                ast::SelectTable::Table(..) => {}
                ast::SelectTable::Select { select, .. } => {
                    stack.push(Item::Select(select, depth.saturating_add(1)));
                }
                ast::SelectTable::Sub(f, _) => {
                    stack.push(Item::From(f, depth.saturating_add(1)));
                }
                ast::SelectTable::TableCall(_, args, _) => {
                    for a in args {
                        stack.push(Item::Expr(a, depth));
                    }
                }
            },
            Item::With(w, depth) => {
                if depth > MAX_EXPR_DEPTH {
                    return Err(expression_tree_too_large_error());
                }
                let child = depth.saturating_add(1);
                for cte in &w.ctes {
                    stack.push(Item::Select(&cte.select, child));
                }
            }
            Item::ResultCol(rc, depth) => {
                if let ast::ResultColumn::Expr(e, _) = rc {
                    stack.push(Item::Expr(e, depth));
                }
            }
            Item::Upsert(u, depth) => {
                if depth > MAX_EXPR_DEPTH {
                    return Err(expression_tree_too_large_error());
                }
                if let Some(idx) = u.index.as_ref() {
                    for t in &idx.targets {
                        stack.push(Item::Expr(&t.expr, depth));
                    }
                    if let Some(w) = idx.where_clause.as_deref() {
                        stack.push(Item::Expr(w, depth));
                    }
                }
                if let ast::UpsertDo::Set { sets, where_clause } = &u.do_clause {
                    for s in sets {
                        stack.push(Item::Expr(&s.expr, depth));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(Item::Expr(w, depth));
                    }
                }
                if let Some(next) = u.next.as_deref() {
                    stack.push(Item::Upsert(next, depth.saturating_add(1)));
                }
            }
            Item::Expr(e, depth) => {
                if depth > MAX_EXPR_DEPTH {
                    return Err(expression_tree_too_large_error());
                }
                let child = depth.saturating_add(1);
                match e {
                    ast::Expr::Between {
                        lhs, start, end, ..
                    } => {
                        stack.push(Item::Expr(lhs, child));
                        stack.push(Item::Expr(start, child));
                        stack.push(Item::Expr(end, child));
                    }
                    ast::Expr::Binary(l, _, r) => {
                        stack.push(Item::Expr(r, child));
                        stack.push(Item::Expr(l, child));
                    }
                    ast::Expr::Case {
                        base,
                        when_then_pairs,
                        else_expr,
                    } => {
                        if let Some(b) = base.as_deref() {
                            stack.push(Item::Expr(b, child));
                        }
                        for (w, t) in when_then_pairs {
                            stack.push(Item::Expr(w, child));
                            stack.push(Item::Expr(t, child));
                        }
                        if let Some(el) = else_expr.as_deref() {
                            stack.push(Item::Expr(el, child));
                        }
                    }
                    ast::Expr::Cast { expr, .. }
                    | ast::Expr::Collate(expr, _)
                    | ast::Expr::FieldAccess { base: expr, .. }
                    | ast::Expr::IsNull(expr)
                    | ast::Expr::NotNull(expr)
                    | ast::Expr::Unary(_, expr) => {
                        stack.push(Item::Expr(expr, child));
                    }
                    ast::Expr::Exists(sel) | ast::Expr::Subquery(sel) => {
                        stack.push(Item::Select(sel, child));
                    }
                    ast::Expr::FunctionCall {
                        args,
                        order_by,
                        within_group,
                        filter_over,
                        ..
                    } => {
                        for a in args {
                            stack.push(Item::Expr(a, child));
                        }
                        for o in order_by {
                            stack.push(Item::Expr(&o.expr, child));
                        }
                        for o in within_group {
                            stack.push(Item::Expr(&o.expr, child));
                        }
                        if let Some(f) = filter_over.filter_clause.as_deref() {
                            stack.push(Item::Expr(f, child));
                        }
                    }
                    ast::Expr::FunctionCallStar { filter_over, .. } => {
                        if let Some(f) = filter_over.filter_clause.as_deref() {
                            stack.push(Item::Expr(f, child));
                        }
                    }
                    ast::Expr::MergedColumn(exprs)
                    | ast::Expr::Parenthesized(exprs)
                    | ast::Expr::Array { elements: exprs } => {
                        for ex in exprs {
                            stack.push(Item::Expr(ex, child));
                        }
                    }
                    ast::Expr::InList { lhs, rhs, .. } => {
                        stack.push(Item::Expr(lhs, child));
                        for r in rhs {
                            stack.push(Item::Expr(r, child));
                        }
                    }
                    ast::Expr::InSelect { lhs, rhs, .. } => {
                        stack.push(Item::Expr(lhs, child));
                        stack.push(Item::Select(rhs, child));
                    }
                    ast::Expr::InTable { lhs, args, .. } => {
                        stack.push(Item::Expr(lhs, child));
                        for a in args {
                            stack.push(Item::Expr(a, child));
                        }
                    }
                    ast::Expr::Like {
                        lhs, rhs, escape, ..
                    } => {
                        stack.push(Item::Expr(lhs, child));
                        stack.push(Item::Expr(rhs, child));
                        if let Some(esc) = escape.as_deref() {
                            stack.push(Item::Expr(esc, child));
                        }
                    }
                    ast::Expr::Raise(_, msg) => {
                        if let Some(m) = msg.as_deref() {
                            stack.push(Item::Expr(m, child));
                        }
                    }
                    ast::Expr::SubqueryResult { lhs, .. } => {
                        if let Some(l) = lhs.as_deref() {
                            stack.push(Item::Expr(l, child));
                        }
                    }
                    ast::Expr::Subscript { base, index } => {
                        stack.push(Item::Expr(base, child));
                        stack.push(Item::Expr(index, child));
                    }
                    ast::Expr::Register(_)
                    | ast::Expr::TriggerRegister(..)
                    | ast::Expr::DoublyQualified(..)
                    | ast::Expr::Id(_)
                    | ast::Expr::Column { .. }
                    | ast::Expr::RowId { .. }
                    | ast::Expr::Literal(_)
                    | ast::Expr::Name(_)
                    | ast::Expr::Qualified(..)
                    | ast::Expr::Variable(_)
                    | ast::Expr::Default => {}
                }
            }
        }
    }
    Ok(())
}

/// Estimates owned heap bytes of an [`ast::Stmt`] iteratively, including `Vec::capacity()`
/// backing arrays (`CLAUDE.md §2`, `CLAUDE.md §11`).
pub(crate) fn stmt_heap_bytes(stmt: &ast::Stmt) -> usize {
    enum Item<'a> {
        Select(&'a ast::Select),
        OneSelect(&'a ast::OneSelect),
        From(&'a ast::FromClause),
        Table(&'a ast::SelectTable),
        With(&'a ast::With),
        Expr(&'a ast::Expr),
        ResultCol(&'a ast::ResultColumn),
        Upsert(&'a ast::Upsert),
    }

    fn vec_buf<T>(v: &Vec<T>) -> usize {
        v.capacity().saturating_mul(std::mem::size_of::<T>())
    }

    let name_bytes = |n: &ast::Name| n.as_str().len();
    let qname_bytes = |q: &ast::QualifiedName| {
        q.db_name
            .as_ref()
            .map_or(0, name_bytes)
            .saturating_add(name_bytes(&q.name))
            .saturating_add(q.alias.as_ref().map_or(0, name_bytes))
    };

    let mut total = std::mem::size_of::<ast::Stmt>();
    let mut stack: Vec<Item<'_>> = Vec::new();
    match stmt {
        ast::Stmt::Select(sel) => stack.push(Item::Select(sel)),
        ast::Stmt::Update(u) => {
            total = total
                .saturating_add(qname_bytes(&u.tbl_name))
                .saturating_add(vec_buf(&u.sets))
                .saturating_add(vec_buf(&u.returning));
            if let Some(w) = u.with.as_ref() {
                stack.push(Item::With(w));
            }
            for s in &u.sets {
                total = total.saturating_add(vec_buf(&s.col_names));
                for n in &s.col_names {
                    total = total.saturating_add(name_bytes(n));
                }
                stack.push(Item::Expr(&s.expr));
            }
            if let Some(f) = u.from.as_ref() {
                stack.push(Item::From(f));
            }
            if let Some(w) = u.where_clause.as_deref() {
                stack.push(Item::Expr(w));
            }
            for r in &u.returning {
                stack.push(Item::ResultCol(r));
            }
        }
        ast::Stmt::Delete {
            with,
            tbl_name,
            where_clause,
            returning,
            ..
        } => {
            total = total
                .saturating_add(qname_bytes(tbl_name))
                .saturating_add(vec_buf(returning));
            if let Some(w) = with.as_ref() {
                stack.push(Item::With(w));
            }
            if let Some(w) = where_clause.as_deref() {
                stack.push(Item::Expr(w));
            }
            for r in returning {
                stack.push(Item::ResultCol(r));
            }
        }
        ast::Stmt::Insert {
            with,
            tbl_name,
            columns,
            body,
            returning,
            ..
        } => {
            total = total
                .saturating_add(qname_bytes(tbl_name))
                .saturating_add(vec_buf(columns))
                .saturating_add(vec_buf(returning));
            if let Some(w) = with.as_ref() {
                stack.push(Item::With(w));
            }
            for c in columns {
                total = total.saturating_add(name_bytes(c));
            }
            if let ast::InsertBody::Select(sel, upsert) = body {
                stack.push(Item::Select(sel));
                if let Some(u) = upsert.as_deref() {
                    stack.push(Item::Upsert(u));
                }
            }
            for r in returning {
                stack.push(Item::ResultCol(r));
            }
        }
        _ => {}
    }

    while let Some(item) = stack.pop() {
        match item {
            Item::Select(sel) => {
                total = total
                    .saturating_add(std::mem::size_of::<ast::Select>())
                    .saturating_add(vec_buf(&sel.body.compounds))
                    .saturating_add(vec_buf(&sel.order_by));
                if let Some(w) = sel.with.as_ref() {
                    stack.push(Item::With(w));
                }
                stack.push(Item::OneSelect(&sel.body.select));
                for c in &sel.body.compounds {
                    stack.push(Item::OneSelect(&c.select));
                }
                for o in &sel.order_by {
                    stack.push(Item::Expr(&o.expr));
                }
                if let Some(lim) = sel.limit.as_ref() {
                    stack.push(Item::Expr(&lim.expr));
                    if let Some(off) = lim.offset.as_deref() {
                        stack.push(Item::Expr(off));
                    }
                }
            }
            Item::OneSelect(one) => match one {
                ast::OneSelect::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    ..
                } => {
                    total = total.saturating_add(vec_buf(columns));
                    for c in columns {
                        stack.push(Item::ResultCol(c));
                    }
                    if let Some(f) = from.as_ref() {
                        stack.push(Item::From(f));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(Item::Expr(w));
                    }
                    if let Some(gb) = group_by.as_ref() {
                        total = total.saturating_add(vec_buf(&gb.exprs));
                        for e in &gb.exprs {
                            stack.push(Item::Expr(e));
                        }
                        if let Some(h) = gb.having.as_deref() {
                            stack.push(Item::Expr(h));
                        }
                    }
                }
                ast::OneSelect::Values(rows) => {
                    total = total.saturating_add(vec_buf(rows));
                    for row in rows {
                        total = total.saturating_add(vec_buf(row));
                        for e in row {
                            stack.push(Item::Expr(e));
                        }
                    }
                }
            },
            Item::From(f) => {
                total = total.saturating_add(vec_buf(&f.joins));
                stack.push(Item::Table(&f.select));
                for j in &f.joins {
                    stack.push(Item::Table(&j.table));
                    if let Some(ast::JoinConstraint::On(on)) = j.constraint.as_ref() {
                        stack.push(Item::Expr(on));
                    }
                }
            }
            Item::Table(t) => {
                total = total.saturating_add(std::mem::size_of::<ast::SelectTable>());
                match t {
                    ast::SelectTable::Table(qn, alias, _) => {
                        total = total
                            .saturating_add(qname_bytes(qn))
                            .saturating_add(alias.as_ref().map_or(0, |a| name_bytes(a.name())));
                    }
                    ast::SelectTable::Select { select, alias, .. } => {
                        total = total
                            .saturating_add(alias.as_ref().map_or(0, |a| name_bytes(a.name())));
                        stack.push(Item::Select(select));
                    }
                    ast::SelectTable::Sub(f, alias) => {
                        total = total
                            .saturating_add(alias.as_ref().map_or(0, |a| name_bytes(a.name())));
                        stack.push(Item::From(f));
                    }
                    ast::SelectTable::TableCall(qn, args, alias) => {
                        total = total
                            .saturating_add(qname_bytes(qn))
                            .saturating_add(alias.as_ref().map_or(0, |a| name_bytes(a.name())))
                            .saturating_add(vec_buf(args));
                        for a in args {
                            stack.push(Item::Expr(a));
                        }
                    }
                }
            }
            Item::With(w) => {
                total = total.saturating_add(vec_buf(&w.ctes));
                for cte in &w.ctes {
                    total = total
                        .saturating_add(name_bytes(&cte.tbl_name))
                        .saturating_add(vec_buf(&cte.columns));
                    for c in &cte.columns {
                        total = total.saturating_add(name_bytes(&c.col_name));
                    }
                    stack.push(Item::Select(&cte.select));
                }
            }
            Item::ResultCol(rc) => {
                if let ast::ResultColumn::Expr(e, alias) = rc {
                    total =
                        total.saturating_add(alias.as_ref().map_or(0, |a| name_bytes(a.name())));
                    stack.push(Item::Expr(e));
                }
            }
            Item::Upsert(u) => {
                total = total.saturating_add(std::mem::size_of::<ast::Upsert>());
                if let Some(idx) = u.index.as_ref() {
                    total = total.saturating_add(vec_buf(&idx.targets));
                    for t in &idx.targets {
                        stack.push(Item::Expr(&t.expr));
                    }
                    if let Some(w) = idx.where_clause.as_deref() {
                        stack.push(Item::Expr(w));
                    }
                }
                if let ast::UpsertDo::Set { sets, where_clause } = &u.do_clause {
                    total = total.saturating_add(vec_buf(sets));
                    for s in sets {
                        total = total.saturating_add(vec_buf(&s.col_names));
                        for n in &s.col_names {
                            total = total.saturating_add(name_bytes(n));
                        }
                        stack.push(Item::Expr(&s.expr));
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(Item::Expr(w));
                    }
                }
                if let Some(next) = u.next.as_deref() {
                    stack.push(Item::Upsert(next));
                }
            }
            Item::Expr(e) => {
                total = total.saturating_add(std::mem::size_of::<ast::Expr>());
                match e {
                    ast::Expr::Between {
                        lhs, start, end, ..
                    } => {
                        stack.push(Item::Expr(lhs));
                        stack.push(Item::Expr(start));
                        stack.push(Item::Expr(end));
                    }
                    ast::Expr::Binary(l, _, r) => {
                        stack.push(Item::Expr(r));
                        stack.push(Item::Expr(l));
                    }
                    ast::Expr::Case {
                        base,
                        when_then_pairs,
                        else_expr,
                    } => {
                        total = total.saturating_add(vec_buf(when_then_pairs));
                        if let Some(b) = base.as_deref() {
                            stack.push(Item::Expr(b));
                        }
                        for (w, t) in when_then_pairs {
                            stack.push(Item::Expr(w));
                            stack.push(Item::Expr(t));
                        }
                        if let Some(el) = else_expr.as_deref() {
                            stack.push(Item::Expr(el));
                        }
                    }
                    ast::Expr::Cast { expr, type_name } => {
                        if let Some(t) = type_name {
                            total = total.saturating_add(t.name.len());
                        }
                        stack.push(Item::Expr(expr));
                    }
                    ast::Expr::Collate(expr, name) => {
                        total = total.saturating_add(name_bytes(name));
                        stack.push(Item::Expr(expr));
                    }
                    ast::Expr::DoublyQualified(db, t, c) => {
                        total = total
                            .saturating_add(name_bytes(db))
                            .saturating_add(name_bytes(t))
                            .saturating_add(name_bytes(c));
                    }
                    ast::Expr::Exists(sel) | ast::Expr::Subquery(sel) => {
                        stack.push(Item::Select(sel));
                    }
                    ast::Expr::FieldAccess { base, field, .. } => {
                        total = total.saturating_add(name_bytes(field));
                        stack.push(Item::Expr(base));
                    }
                    ast::Expr::FunctionCall {
                        name,
                        args,
                        order_by,
                        within_group,
                        filter_over,
                        ..
                    } => {
                        total = total
                            .saturating_add(name_bytes(name))
                            .saturating_add(vec_buf(args))
                            .saturating_add(vec_buf(order_by))
                            .saturating_add(vec_buf(within_group));
                        for a in args {
                            stack.push(Item::Expr(a));
                        }
                        for o in order_by {
                            stack.push(Item::Expr(&o.expr));
                        }
                        for o in within_group {
                            stack.push(Item::Expr(&o.expr));
                        }
                        if let Some(f) = filter_over.filter_clause.as_deref() {
                            stack.push(Item::Expr(f));
                        }
                    }
                    ast::Expr::FunctionCallStar {
                        name, filter_over, ..
                    } => {
                        total = total.saturating_add(name_bytes(name));
                        if let Some(f) = filter_over.filter_clause.as_deref() {
                            stack.push(Item::Expr(f));
                        }
                    }
                    ast::Expr::MergedColumn(exprs)
                    | ast::Expr::Parenthesized(exprs)
                    | ast::Expr::Array { elements: exprs } => {
                        total = total.saturating_add(vec_buf(exprs));
                        for ex in exprs {
                            stack.push(Item::Expr(ex));
                        }
                    }
                    ast::Expr::Id(n) | ast::Expr::Name(n) => {
                        total = total.saturating_add(name_bytes(n));
                    }
                    ast::Expr::InList { lhs, rhs, .. } => {
                        total = total.saturating_add(vec_buf(rhs));
                        stack.push(Item::Expr(lhs));
                        for r in rhs {
                            stack.push(Item::Expr(r));
                        }
                    }
                    ast::Expr::InSelect { lhs, rhs, .. } => {
                        stack.push(Item::Expr(lhs));
                        stack.push(Item::Select(rhs));
                    }
                    ast::Expr::InTable { lhs, rhs, args, .. } => {
                        total = total
                            .saturating_add(qname_bytes(rhs))
                            .saturating_add(vec_buf(args));
                        stack.push(Item::Expr(lhs));
                        for a in args {
                            stack.push(Item::Expr(a));
                        }
                    }
                    ast::Expr::Unary(_, inner)
                    | ast::Expr::IsNull(inner)
                    | ast::Expr::NotNull(inner) => {
                        stack.push(Item::Expr(inner));
                    }
                    ast::Expr::Like {
                        lhs, rhs, escape, ..
                    } => {
                        stack.push(Item::Expr(lhs));
                        stack.push(Item::Expr(rhs));
                        if let Some(esc) = escape.as_deref() {
                            stack.push(Item::Expr(esc));
                        }
                    }
                    ast::Expr::Literal(
                        ast::Literal::Numeric(s)
                        | ast::Literal::String(s)
                        | ast::Literal::Blob(s)
                        | ast::Literal::Keyword(s),
                    ) => {
                        total = total.saturating_add(s.capacity());
                    }
                    ast::Expr::Literal(_) => {}
                    ast::Expr::Qualified(t, c) => {
                        total = total
                            .saturating_add(name_bytes(t))
                            .saturating_add(name_bytes(c));
                    }
                    ast::Expr::Raise(_, msg) => {
                        if let Some(m) = msg.as_deref() {
                            stack.push(Item::Expr(m));
                        }
                    }
                    ast::Expr::Variable(v) => {
                        if let Some(name) = v.name.as_deref() {
                            total = total.saturating_add(name.len());
                        }
                        if let Some(col_type) = v.col_type.as_deref() {
                            total = total.saturating_add(col_type.len());
                        }
                    }
                    ast::Expr::SubqueryResult { lhs, .. } => {
                        if let Some(l) = lhs.as_deref() {
                            stack.push(Item::Expr(l));
                        }
                    }
                    ast::Expr::Subscript { base, index } => {
                        stack.push(Item::Expr(base));
                        stack.push(Item::Expr(index));
                    }
                    ast::Expr::Register(_)
                    | ast::Expr::TriggerRegister(..)
                    | ast::Expr::Column { .. }
                    | ast::Expr::RowId { .. }
                    | ast::Expr::Default => {}
                }
            }
        }
    }
    total
}
