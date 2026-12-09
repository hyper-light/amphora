//! Direct typed PostgreSQL 19 -> Engine AST bridge (`W4-B4b`).
//!
//! Converts [`amphora_pg_analysis::Query`] / [`amphora_pg_analysis::lower::ir::IrStmt`] directly
//! into [`amphora_engine_parser::ast::Stmt`] and engine [`Value`] bindings without formatting a
//! SQL string or invoking `amphora_engine_parser::Parser`.
//!
//! All tree conversions, depth checks, and heap-size walks use explicit heap stacks with zero
//! runtime recursion (`CLAUDE.md §11`).

use std::hash::Hash as _;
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
use crate::schema::{
    Column, GeneratedType, IndexState, PrimaryKeyLayout, Schema, Table, TypeDefKind,
};
use crate::sync::Arc;
use crate::translate::collate::CollationSeq;
use crate::{Result, Value};

/// Standard IETF FNV-1a 128-bit offset basis (`draft-eastlake-fnv`).
const FNV1A_128_OFFSET: u128 = 0x6c62_272e_07bb_0142_62b8_2175_6295_c58d;
/// Standard IETF FNV-1a 128-bit prime (`draft-eastlake-fnv`).
const FNV1A_128_PRIME: u128 = 0x0000_0000_0100_0000_0000_0000_0000_013b;

/// Deterministic FNV-1a 128-bit hasher for canonical schema DDL fingerprinting.
pub(crate) struct Fnv128(u128);

impl Fnv128 {
    pub(crate) fn new() -> Self {
        Self(FNV1A_128_OFFSET)
    }

    pub(crate) fn finish_u128(self) -> u128 {
        self.0
    }

    fn mix_byte(&mut self, b: u8) {
        self.0 ^= u128::from(b);
        self.0 = self.0.wrapping_mul(FNV1A_128_PRIME);
    }

    pub(crate) fn bytes(&mut self, bytes: &[u8]) {
        for &b in bytes {
            self.mix_byte(b);
        }
        self.mix_byte(0xff);
    }

    pub(crate) fn tag(&mut self, tag: u8) {
        self.mix_byte(tag);
    }

    pub(crate) fn bool(&mut self, v: bool) {
        self.mix_byte(u8::from(v));
    }

    pub(crate) fn u32(&mut self, v: u32) {
        self.bytes(&v.to_le_bytes());
    }

    pub(crate) fn u64(&mut self, v: u64) {
        self.bytes(&v.to_le_bytes());
    }

    pub(crate) fn i64(&mut self, v: i64) {
        self.bytes(&v.to_le_bytes());
    }

    pub(crate) fn u128(&mut self, v: u128) {
        self.bytes(&v.to_le_bytes());
    }

    pub(crate) fn usize(&mut self, v: usize) {
        self.u64(u64::try_from(v).unwrap_or(u64::MAX));
    }

    pub(crate) fn str(&mut self, s: &str) {
        self.bytes(s.as_bytes());
    }

    pub(crate) fn opt_str(&mut self, s: Option<&str>) {
        match s {
            Some(v) => {
                self.tag(1);
                self.str(v);
            }
            None => self.tag(0),
        }
    }

    fn resolve_type(&mut self, r: Option<ast::ResolveType>) {
        self.tag(match r {
            None => 0,
            Some(ast::ResolveType::Rollback) => 1,
            Some(ast::ResolveType::Abort) => 2,
            Some(ast::ResolveType::Fail) => 3,
            Some(ast::ResolveType::Ignore) => 4,
            Some(ast::ResolveType::Replace) => 5,
        });
    }

    fn sort_order(&mut self, o: ast::SortOrder) {
        self.tag(match o {
            ast::SortOrder::Asc => 1,
            ast::SortOrder::Desc => 2,
        });
    }

    fn opt_sort_order(&mut self, o: Option<ast::SortOrder>) {
        match o {
            None => self.tag(0),
            Some(v) => self.sort_order(v),
        }
    }

    fn opt_nulls_order(&mut self, n: Option<ast::NullsOrder>) {
        self.tag(match n {
            None => 0,
            Some(ast::NullsOrder::First) => 1,
            Some(ast::NullsOrder::Last) => 2,
        });
    }

    fn ref_act(&mut self, a: ast::RefAct) {
        self.tag(match a {
            ast::RefAct::SetNull => 1,
            ast::RefAct::SetDefault => 2,
            ast::RefAct::Cascade => 3,
            ast::RefAct::Restrict => 4,
            ast::RefAct::NoAction => 5,
        });
    }

    fn index_state(&mut self, state: IndexState) {
        self.tag(match state {
            IndexState::DeleteOnly => 1,
            IndexState::WriteOnly => 2,
            IndexState::Public => 3,
        });
    }

    fn opt_collation(&mut self, c: Option<CollationSeq>) {
        match c {
            None => self.tag(0),
            Some(seq) => {
                self.tag(1);
                seq.hash(self);
            }
        }
    }
}

impl std::hash::Hasher for Fnv128 {
    fn finish(&self) -> u64 {
        u64::try_from(self.0 & u128::from(u64::MAX)).unwrap_or(0)
    }

    fn write(&mut self, bytes: &[u8]) {
        self.bytes(bytes);
    }
}

/// Owned PostgreSQL-bridged AST attached directly to [`crate::vdbe::PreparedProgram`].
///
/// Replaces any connection-global synthetic SQL key registry: dropping `PreparedProgram` drops the
/// `Arc<BridgedAst>` deterministically with zero residual state, `PreparedProgram::heap_bytes()`
/// charges its footprint directly to `Use::Sessions`, and DDL invalidation validates main, `temp`,
/// and attached schemas before allowing zero-parse reprepare.
#[derive(Debug)]
pub(crate) struct BridgedAst {
    pub(crate) stmt: Arc<ast::Stmt>,
    pub(crate) heap_bytes: usize,
    pub(crate) compiled_schema_fingerprint: u128,
    pub(crate) compiled_non_main_fingerprint: u128,
}

impl BridgedAst {
    pub(crate) fn new(
        stmt: Arc<ast::Stmt>,
        heap_bytes: usize,
        compiled_schema_fingerprint: u128,
        compiled_non_main_fingerprint: u128,
    ) -> Self {
        Self {
            stmt,
            heap_bytes,
            compiled_schema_fingerprint,
            compiled_non_main_fingerprint,
        }
    }

    /// Returns true if `schema` and the connection's `temp`/attached schemas still match the DDL
    /// definitions this AST was analyzed against.
    ///
    /// Unconditionally validates both `non_main_fingerprint` (`temp` and attached databases) and
    /// the lazily cached canonical [`Schema::ddl_fingerprint`] (an `OnceLock<u128>` initialized at
    /// prepare time so unchanged `Arc<Schema>` snapshots check it in one atomic load with zero
    /// allocations). This prevents `schema_version` rollback ABA / same-cookie `Versioned` swaps
    /// from bypassing invalidation while still allowing first-ever `ANALYZE` (which creates
    /// `sqlite_stat1` / `__turso_internal_column_stats`) to reprepare with zero SQL parses.
    pub(crate) fn matches_schema(&self, schema: &Schema, non_main_fingerprint: u128) -> bool {
        non_main_fingerprint == self.compiled_non_main_fingerprint
            && schema.ddl_fingerprint() == self.compiled_schema_fingerprint
    }
}

/// Typed source for statement planning and re-planning (`Statement::reprepare`,
/// `Statement::choose_plan`, `BackgroundSearch`, and `Connection::compile_cmd` schema retry).
#[derive(Clone, Copy)]
pub(crate) enum PlanSource<'a> {
    Sql(&'a str),
    Bridged(&'a Arc<BridgedAst>),
}

#[inline]
fn is_analyze_stats_table(name: &str) -> bool {
    name == "sqlite_stat1" || name == crate::translate::analyze::COLUMN_STATS_TABLE
}

fn hash_ast_name(h: &mut Fnv128, n: &ast::Name) {
    h.str(n.as_str());
}

fn hash_ast_qname(h: &mut Fnv128, q: &ast::QualifiedName) {
    h.opt_str(q.db_name.as_ref().map(ast::Name::as_str));
    hash_ast_name(h, &q.name);
    h.opt_str(q.alias.as_ref().map(ast::Name::as_str));
}

fn hash_ast_as(h: &mut Fnv128, alias: Option<&ast::As>) {
    match alias {
        None => h.tag(0),
        Some(ast::As::As(n)) => {
            h.tag(1);
            hash_ast_name(h, n);
        }
        Some(ast::As::Elided(n)) => {
            h.tag(2);
            hash_ast_name(h, n);
        }
        Some(ast::As::ImplicitColumnName(n)) => {
            h.tag(3);
            hash_ast_name(h, n);
        }
    }
}

/// Iteratively hashes an Engine [`ast::Expr`] into `h` with zero runtime recursion (`CLAUDE.md §11`)
/// and zero `String` allocations.
fn hash_ast_expr(h: &mut Fnv128, root: &ast::Expr) {
    hash_ast_items(h, vec![HashItem::Expr(root)]);
}

/// Iteratively hashes an Engine [`ast::Select`] into `h` with zero runtime recursion (`CLAUDE.md §11`)
/// and zero `String` allocations.
fn hash_ast_select(h: &mut Fnv128, root: &ast::Select) {
    hash_ast_items(h, vec![HashItem::Select(root)]);
}

enum HashItem<'a> {
    Expr(&'a ast::Expr),
    Select(&'a ast::Select),
    OneSelect(&'a ast::OneSelect),
    From(&'a ast::FromClause),
    Table(&'a ast::SelectTable),
    With(&'a ast::With),
    Window(&'a ast::Window),
    ResultCol(&'a ast::ResultColumn),
}

fn hash_ast_items<'a>(h: &mut Fnv128, mut stack: Vec<HashItem<'a>>) {
    fn push_over<'a>(h: &mut Fnv128, stack: &mut Vec<HashItem<'a>>, tail: &'a ast::FunctionTail) {
        match tail.filter_clause.as_deref() {
            Some(f) => {
                h.tag(1);
                stack.push(HashItem::Expr(f));
            }
            None => h.tag(0),
        }
        match tail.over_clause.as_deref() {
            None => h.tag(0),
            Some(ast::Over::Name(n)) => {
                h.tag(1);
                hash_ast_name(h, n);
            }
            Some(ast::Over::Window(w)) => {
                h.tag(2);
                stack.push(HashItem::Window(w));
            }
        }
    }

    while let Some(item) = stack.pop() {
        match item {
            HashItem::Expr(e) => match e {
                ast::Expr::Between {
                    lhs,
                    not,
                    start,
                    end,
                } => {
                    h.tag(1);
                    h.bool(*not);
                    stack.push(HashItem::Expr(end));
                    stack.push(HashItem::Expr(start));
                    stack.push(HashItem::Expr(lhs));
                }
                ast::Expr::Binary(l, op, r) => {
                    h.tag(2);
                    h.tag(*op as u8);
                    stack.push(HashItem::Expr(r));
                    stack.push(HashItem::Expr(l));
                }
                ast::Expr::Register(reg) => {
                    h.tag(3);
                    h.usize(*reg);
                }
                ast::Expr::TriggerRegister(reg, col) => {
                    h.tag(4);
                    h.usize(*reg);
                    match col {
                        ast::TriggerColumn::Declared { collation } => {
                            h.tag(1);
                            h.opt_str(collation.as_deref());
                        }
                        ast::TriggerColumn::Rowid => h.tag(2),
                    }
                }
                ast::Expr::Case {
                    base,
                    when_then_pairs,
                    else_expr,
                } => {
                    h.tag(5);
                    h.bool(base.is_some());
                    h.usize(when_then_pairs.len());
                    h.bool(else_expr.is_some());
                    if let Some(el) = else_expr.as_deref() {
                        stack.push(HashItem::Expr(el));
                    }
                    for (w, t) in when_then_pairs.iter().rev() {
                        stack.push(HashItem::Expr(t));
                        stack.push(HashItem::Expr(w));
                    }
                    if let Some(b) = base.as_deref() {
                        stack.push(HashItem::Expr(b));
                    }
                }
                ast::Expr::Cast { expr, type_name } => {
                    h.tag(6);
                    match type_name {
                        None => h.tag(0),
                        Some(ty) => {
                            h.tag(1);
                            h.str(&ty.name);
                            h.u32(ty.array_dimensions);
                            match ty.size.as_ref() {
                                None => h.tag(0),
                                Some(ast::TypeSize::MaxSize(sz)) => {
                                    h.tag(1);
                                    stack.push(HashItem::Expr(sz));
                                }
                                Some(ast::TypeSize::TypeSize(a, b)) => {
                                    h.tag(2);
                                    stack.push(HashItem::Expr(b));
                                    stack.push(HashItem::Expr(a));
                                }
                            }
                        }
                    }
                    stack.push(HashItem::Expr(expr));
                }
                ast::Expr::Collate(inner, name) => {
                    h.tag(7);
                    hash_ast_name(h, name);
                    stack.push(HashItem::Expr(inner));
                }
                ast::Expr::DoublyQualified(db, t, c) => {
                    h.tag(8);
                    hash_ast_name(h, db);
                    hash_ast_name(h, t);
                    hash_ast_name(h, c);
                }
                ast::Expr::Exists(sel) => {
                    h.tag(9);
                    stack.push(HashItem::Select(sel));
                }
                ast::Expr::FieldAccess { base, field, .. } => {
                    h.tag(10);
                    hash_ast_name(h, field);
                    stack.push(HashItem::Expr(base));
                }
                ast::Expr::FunctionCall {
                    name,
                    distinctness,
                    args,
                    order_by,
                    within_group,
                    filter_over,
                } => {
                    h.tag(11);
                    hash_ast_name(h, name);
                    h.tag(match distinctness {
                        None => 0,
                        Some(ast::Distinctness::Distinct) => 1,
                        Some(ast::Distinctness::All) => 2,
                    });
                    h.usize(args.len());
                    h.usize(order_by.len());
                    h.usize(within_group.len());
                    push_over(h, &mut stack, filter_over);
                    for o in within_group.iter().rev() {
                        h.opt_sort_order(o.order);
                        h.opt_nulls_order(o.nulls);
                        stack.push(HashItem::Expr(&o.expr));
                    }
                    for o in order_by.iter().rev() {
                        h.opt_sort_order(o.order);
                        h.opt_nulls_order(o.nulls);
                        stack.push(HashItem::Expr(&o.expr));
                    }
                    for a in args.iter().rev() {
                        stack.push(HashItem::Expr(a));
                    }
                }
                ast::Expr::FunctionCallStar { name, filter_over } => {
                    h.tag(12);
                    hash_ast_name(h, name);
                    push_over(h, &mut stack, filter_over);
                }
                ast::Expr::MergedColumn(exprs) => {
                    h.tag(13);
                    h.usize(exprs.len());
                    for ex in exprs.iter().rev() {
                        stack.push(HashItem::Expr(ex));
                    }
                }
                ast::Expr::Id(n) => {
                    h.tag(14);
                    hash_ast_name(h, n);
                }
                ast::Expr::Column {
                    database,
                    table,
                    column,
                    is_rowid_alias,
                } => {
                    h.tag(15);
                    h.bool(database.is_some());
                    if let Some(db) = database {
                        h.usize(*db);
                    }
                    h.usize((*table).into());
                    h.usize(*column);
                    h.bool(*is_rowid_alias);
                }
                ast::Expr::RowId { database, table } => {
                    h.tag(16);
                    h.bool(database.is_some());
                    if let Some(db) = database {
                        h.usize(*db);
                    }
                    h.usize((*table).into());
                }
                ast::Expr::InList { lhs, not, rhs } => {
                    h.tag(17);
                    h.bool(*not);
                    h.usize(rhs.len());
                    for r in rhs.iter().rev() {
                        stack.push(HashItem::Expr(r));
                    }
                    stack.push(HashItem::Expr(lhs));
                }
                ast::Expr::InSelect { lhs, not, rhs } => {
                    h.tag(18);
                    h.bool(*not);
                    stack.push(HashItem::Select(rhs));
                    stack.push(HashItem::Expr(lhs));
                }
                ast::Expr::InTable {
                    lhs,
                    not,
                    rhs,
                    args,
                } => {
                    h.tag(19);
                    h.bool(*not);
                    hash_ast_qname(h, rhs);
                    h.usize(args.len());
                    for a in args.iter().rev() {
                        stack.push(HashItem::Expr(a));
                    }
                    stack.push(HashItem::Expr(lhs));
                }
                ast::Expr::IsNull(inner) => {
                    h.tag(20);
                    stack.push(HashItem::Expr(inner));
                }
                ast::Expr::Like {
                    lhs,
                    not,
                    op,
                    rhs,
                    escape,
                } => {
                    h.tag(21);
                    h.bool(*not);
                    h.tag(*op as u8);
                    h.bool(escape.is_some());
                    if let Some(esc) = escape.as_deref() {
                        stack.push(HashItem::Expr(esc));
                    }
                    stack.push(HashItem::Expr(rhs));
                    stack.push(HashItem::Expr(lhs));
                }
                ast::Expr::Literal(lit) => {
                    h.tag(22);
                    match lit {
                        ast::Literal::Numeric(s) => {
                            h.tag(1);
                            h.str(s);
                        }
                        ast::Literal::String(s) => {
                            h.tag(2);
                            h.str(s);
                        }
                        ast::Literal::Blob(s) => {
                            h.tag(3);
                            h.str(s);
                        }
                        ast::Literal::Keyword(s) => {
                            h.tag(4);
                            h.str(s);
                        }
                        ast::Literal::Null => h.tag(5),
                        ast::Literal::True => h.tag(6),
                        ast::Literal::False => h.tag(7),
                        ast::Literal::CurrentDate => h.tag(8),
                        ast::Literal::CurrentTime => h.tag(9),
                        ast::Literal::CurrentTimestamp => h.tag(10),
                    }
                }
                ast::Expr::Name(n) => {
                    h.tag(23);
                    hash_ast_name(h, n);
                }
                ast::Expr::NotNull(inner) => {
                    h.tag(24);
                    stack.push(HashItem::Expr(inner));
                }
                ast::Expr::Parenthesized(exprs) => {
                    h.tag(25);
                    h.usize(exprs.len());
                    for ex in exprs.iter().rev() {
                        stack.push(HashItem::Expr(ex));
                    }
                }
                ast::Expr::Qualified(t, c) => {
                    h.tag(26);
                    hash_ast_name(h, t);
                    hash_ast_name(h, c);
                }
                ast::Expr::Raise(rt, msg) => {
                    h.tag(27);
                    h.resolve_type(Some(*rt));
                    h.bool(msg.is_some());
                    if let Some(m) = msg.as_deref() {
                        stack.push(HashItem::Expr(m));
                    }
                }
                ast::Expr::Subquery(sel) => {
                    h.tag(28);
                    stack.push(HashItem::Select(sel));
                }
                ast::Expr::Unary(op, inner) => {
                    h.tag(29);
                    h.tag(*op as u8);
                    stack.push(HashItem::Expr(inner));
                }
                ast::Expr::Variable(v) => {
                    h.tag(30);
                    h.u32(v.index.get());
                    h.opt_str(v.name.as_deref());
                    h.opt_str(v.col_type.as_deref());
                }
                ast::Expr::SubqueryResult {
                    subquery_id,
                    lhs,
                    not_in,
                    ..
                } => {
                    h.tag(31);
                    h.usize((*subquery_id).into());
                    h.bool(*not_in);
                    h.bool(lhs.is_some());
                    if let Some(l) = lhs.as_deref() {
                        stack.push(HashItem::Expr(l));
                    }
                }
                ast::Expr::Default => h.tag(32),
                ast::Expr::Array { elements } => {
                    h.tag(33);
                    h.usize(elements.len());
                    for ex in elements.iter().rev() {
                        stack.push(HashItem::Expr(ex));
                    }
                }
                ast::Expr::Subscript { base, index } => {
                    h.tag(34);
                    stack.push(HashItem::Expr(index));
                    stack.push(HashItem::Expr(base));
                }
            },
            HashItem::Select(sel) => {
                h.tag(40);
                h.bool(sel.with.is_some());
                h.usize(sel.body.compounds.len());
                h.usize(sel.order_by.len());
                h.bool(sel.limit.is_some());
                if let Some(lim) = sel.limit.as_ref() {
                    h.bool(lim.offset.is_some());
                    if let Some(off) = lim.offset.as_deref() {
                        stack.push(HashItem::Expr(off));
                    }
                    stack.push(HashItem::Expr(&lim.expr));
                }
                for o in sel.order_by.iter().rev() {
                    h.opt_sort_order(o.order);
                    h.opt_nulls_order(o.nulls);
                    stack.push(HashItem::Expr(&o.expr));
                }
                for c in sel.body.compounds.iter().rev() {
                    h.tag(c.operator as u8);
                    stack.push(HashItem::OneSelect(&c.select));
                }
                stack.push(HashItem::OneSelect(&sel.body.select));
                if let Some(w) = sel.with.as_ref() {
                    stack.push(HashItem::With(w));
                }
            }
            HashItem::OneSelect(one) => match one {
                ast::OneSelect::Select {
                    distinctness,
                    columns,
                    from,
                    where_clause,
                    group_by,
                    window_clause,
                } => {
                    h.tag(41);
                    h.tag(match distinctness {
                        None => 0,
                        Some(ast::Distinctness::Distinct) => 1,
                        Some(ast::Distinctness::All) => 2,
                    });
                    h.usize(columns.len());
                    h.bool(from.is_some());
                    h.bool(where_clause.is_some());
                    h.bool(group_by.is_some());
                    h.usize(window_clause.len());
                    for wd in window_clause.iter().rev() {
                        hash_ast_name(h, &wd.name);
                        stack.push(HashItem::Window(&wd.window));
                    }
                    if let Some(gb) = group_by.as_ref() {
                        h.usize(gb.exprs.len());
                        h.bool(gb.having.is_some());
                        if let Some(hv) = gb.having.as_deref() {
                            stack.push(HashItem::Expr(hv));
                        }
                        for e in gb.exprs.iter().rev() {
                            stack.push(HashItem::Expr(e));
                        }
                    }
                    if let Some(w) = where_clause.as_deref() {
                        stack.push(HashItem::Expr(w));
                    }
                    if let Some(f) = from.as_ref() {
                        stack.push(HashItem::From(f));
                    }
                    for c in columns.iter().rev() {
                        stack.push(HashItem::ResultCol(c));
                    }
                }
                ast::OneSelect::Values(rows) => {
                    h.tag(42);
                    h.usize(rows.len());
                    for row in rows.iter().rev() {
                        h.usize(row.len());
                        for e in row.iter().rev() {
                            stack.push(HashItem::Expr(e));
                        }
                    }
                }
            },
            HashItem::From(f) => {
                h.tag(43);
                h.usize(f.joins.len());
                for j in f.joins.iter().rev() {
                    match j.operator {
                        ast::JoinOperator::Comma => h.tag(0),
                        ast::JoinOperator::TypedJoin(None) => h.tag(1),
                        ast::JoinOperator::TypedJoin(Some(jt)) => {
                            h.tag(2);
                            h.tag(jt.bits());
                        }
                    }
                    match j.constraint.as_ref() {
                        None => h.tag(0),
                        Some(ast::JoinConstraint::On(on)) => {
                            h.tag(1);
                            stack.push(HashItem::Expr(on));
                        }
                        Some(ast::JoinConstraint::Using(cols)) => {
                            h.tag(2);
                            h.usize(cols.len());
                            for c in cols {
                                hash_ast_name(h, c);
                            }
                        }
                    }
                    stack.push(HashItem::Table(&j.table));
                }
                stack.push(HashItem::Table(&f.select));
            }
            HashItem::Table(t) => match t {
                ast::SelectTable::Table(qn, alias, indexed) => {
                    h.tag(44);
                    hash_ast_qname(h, qn);
                    hash_ast_as(h, alias.as_ref());
                    match indexed {
                        None => h.tag(0),
                        Some(ast::Indexed::NotIndexed) => h.tag(1),
                        Some(ast::Indexed::IndexedBy(n)) => {
                            h.tag(2);
                            hash_ast_name(h, n);
                        }
                    }
                }
                ast::SelectTable::TableCall(qn, args, alias) => {
                    h.tag(45);
                    hash_ast_qname(h, qn);
                    hash_ast_as(h, alias.as_ref());
                    h.usize(args.len());
                    for a in args.iter().rev() {
                        stack.push(HashItem::Expr(a));
                    }
                }
                ast::SelectTable::Select {
                    select,
                    alias,
                    lateral,
                } => {
                    h.tag(46);
                    hash_ast_as(h, alias.as_ref());
                    h.bool(*lateral);
                    stack.push(HashItem::Select(select));
                }
                ast::SelectTable::Sub(f, alias) => {
                    h.tag(47);
                    hash_ast_as(h, alias.as_ref());
                    stack.push(HashItem::From(f));
                }
            },
            HashItem::With(w) => {
                h.tag(48);
                h.bool(w.recursive);
                h.usize(w.ctes.len());
                for cte in w.ctes.iter().rev() {
                    hash_ast_name(h, &cte.tbl_name);
                    h.tag(match cte.materialized {
                        ast::Materialized::Any => 0,
                        ast::Materialized::Yes => 1,
                        ast::Materialized::No => 2,
                    });
                    h.usize(cte.columns.len());
                    for c in &cte.columns {
                        hash_ast_name(h, &c.col_name);
                        h.opt_str(c.collation_name.as_ref().map(ast::Name::as_str));
                        h.opt_sort_order(c.order);
                    }
                    stack.push(HashItem::Select(&cte.select));
                }
            }
            HashItem::Window(w) => {
                h.tag(49);
                h.opt_str(w.base.as_ref().map(ast::Name::as_str));
                h.usize(w.partition_by.len());
                h.usize(w.order_by.len());
                match w.frame_clause.as_ref() {
                    None => h.tag(0),
                    Some(fc) => {
                        h.tag(1);
                        h.tag(fc.mode as u8);
                        h.tag(match fc.exclude {
                            None => 0,
                            Some(ast::FrameExclude::NoOthers) => 1,
                            Some(ast::FrameExclude::CurrentRow) => 2,
                            Some(ast::FrameExclude::Group) => 3,
                            Some(ast::FrameExclude::Ties) => 4,
                        });
                        match &fc.start {
                            ast::FrameBound::CurrentRow => h.tag(1),
                            ast::FrameBound::UnboundedPreceding => h.tag(2),
                            ast::FrameBound::UnboundedFollowing => h.tag(3),
                            ast::FrameBound::Preceding(e) => {
                                h.tag(4);
                                stack.push(HashItem::Expr(e));
                            }
                            ast::FrameBound::Following(e) => {
                                h.tag(5);
                                stack.push(HashItem::Expr(e));
                            }
                        }
                        match fc.end.as_ref() {
                            None => h.tag(0),
                            Some(ast::FrameBound::CurrentRow) => h.tag(1),
                            Some(ast::FrameBound::UnboundedPreceding) => h.tag(2),
                            Some(ast::FrameBound::UnboundedFollowing) => h.tag(3),
                            Some(ast::FrameBound::Preceding(e)) => {
                                h.tag(4);
                                stack.push(HashItem::Expr(e));
                            }
                            Some(ast::FrameBound::Following(e)) => {
                                h.tag(5);
                                stack.push(HashItem::Expr(e));
                            }
                        }
                    }
                }
                for o in w.order_by.iter().rev() {
                    h.opt_sort_order(o.order);
                    h.opt_nulls_order(o.nulls);
                    stack.push(HashItem::Expr(&o.expr));
                }
                for p in w.partition_by.iter().rev() {
                    stack.push(HashItem::Expr(p));
                }
            }
            HashItem::ResultCol(rc) => match rc {
                ast::ResultColumn::Expr(e, alias) => {
                    h.tag(50);
                    hash_ast_as(h, alias.as_ref());
                    stack.push(HashItem::Expr(e));
                }
                ast::ResultColumn::Star => h.tag(51),
                ast::ResultColumn::TableStar(n) => {
                    h.tag(52);
                    hash_ast_name(h, n);
                }
            },
        }
    }
}

fn hash_column(h: &mut Fnv128, col: &Column) {
    h.opt_str(col.name.as_deref());
    h.str(&col.ty_str);
    h.usize(col.ty_params.len());
    for param in &col.ty_params {
        hash_ast_expr(h, param);
    }
    match col.default.as_deref() {
        Some(expr) => {
            h.tag(1);
            hash_ast_expr(h, expr);
        }
        None => h.tag(0),
    }
    match col.generated_type() {
        GeneratedType::NotGenerated => h.tag(0),
        GeneratedType::Virtual { expr, original_sql } => {
            h.tag(1);
            h.str(original_sql);
            hash_ast_expr(h, expr);
        }
    }
    h.bool(col.generated_always());
    h.u32(col.info_bits());
    h.bool(col.explicit_notnull());
    h.resolve_type(col.notnull_conflict_clause);
}

/// Deterministic FNV-1a 128-bit fingerprint of all non-stats DDL definitions in `schema`.
///
/// Called lazily once per `Schema` snapshot via [`Schema::ddl_fingerprint`]. Excludes only
/// `schema_version`, `analyze_stats`, `sqlite_stat1`, and `__turso_internal_column_stats` so
/// first-ever `ANALYZE` reprepares cleanly while every user/catalog DDL change invalidates.
pub(crate) fn schema_ddl_fingerprint_uncached(schema: &Schema) -> u128 {
    let mut h = Fnv128::new();

    let mut table_keys: Vec<&str> = schema
        .tables
        .keys()
        .map(String::as_str)
        .filter(|name| !is_analyze_stats_table(name))
        .collect();
    table_keys.sort_unstable();
    h.bytes(b"T");
    h.usize(table_keys.len());
    for key in table_keys {
        h.str(key);
        if let Some(table) = schema.tables.get(key) {
            match table.as_ref() {
                Table::BTree(bt) => {
                    h.bytes(b"B");
                    h.str(&bt.name);
                    h.str(&bt.pg_name);
                    h.i64(bt.root_page);
                    h.bool(bt.has_rowid);
                    h.bool(bt.is_strict);
                    h.bool(bt.columnar);
                    h.bool(bt.has_autoincrement);
                    h.bool(bt.has_virtual_columns);
                    h.tag(match bt.pk_layout {
                        PrimaryKeyLayout::Sqlite => 1,
                        PrimaryKeyLayout::PostgresLegacy => 2,
                        PrimaryKeyLayout::Postgres => 3,
                    });
                    h.resolve_type(bt.rowid_alias_conflict_clause);
                    h.usize(bt.primary_key_columns.len());
                    for (pk_col, order) in &bt.primary_key_columns {
                        h.str(pk_col);
                        h.sort_order(*order);
                    }
                    h.usize(bt.unique_sets.len());
                    for us in &bt.unique_sets {
                        h.bool(us.is_primary_key);
                        h.resolve_type(us.conflict_clause);
                        h.usize(us.columns.len());
                        for uc in &us.columns {
                            h.str(&uc.name);
                            h.sort_order(uc.sort_order);
                            h.opt_collation(uc.collation);
                            h.opt_nulls_order(uc.nulls_order);
                        }
                    }
                    h.usize(bt.foreign_keys.len());
                    for fk in &bt.foreign_keys {
                        h.usize(fk.child_columns.len());
                        for c in &fk.child_columns {
                            h.str(c);
                        }
                        h.str(&fk.parent_table);
                        h.usize(fk.parent_columns.len());
                        for c in &fk.parent_columns {
                            h.str(c);
                        }
                        h.ref_act(fk.on_delete);
                        h.ref_act(fk.on_update);
                        h.bool(fk.deferred);
                        h.usize(fk.decl_order);
                    }
                    h.usize(bt.check_constraints.len());
                    for cc in &bt.check_constraints {
                        h.opt_str(cc.name.as_deref());
                        h.opt_str(cc.source.as_deref());
                        h.opt_str(cc.column.as_deref());
                        hash_ast_expr(&mut h, &cc.expr);
                    }
                    h.usize(bt.columns().len());
                    for col in bt.columns() {
                        hash_column(&mut h, col);
                    }
                    h.usize(bt.logical_to_physical_map.len());
                    for &phys in &bt.logical_to_physical_map {
                        h.usize(phys);
                    }
                }
                Table::Virtual(vt) => {
                    h.bytes(b"V");
                    h.str(&vt.name);
                    h.u64(vt.vtab_id);
                    h.tag(match vt.kind {
                        amphora_engine_ext::VTabKind::VirtualTable => 1,
                        amphora_engine_ext::VTabKind::TableValuedFunction => 2,
                    });
                    h.bool(vt.is_droppable);
                    h.bool(vt.innocuous);
                    h.usize(vt.columns.len());
                    for col in &vt.columns {
                        hash_column(&mut h, col);
                    }
                }
                Table::FromClauseSubquery(sub) => {
                    h.bytes(b"S");
                    h.str(&sub.name);
                    h.usize(sub.columns.len());
                    for col in &sub.columns {
                        hash_column(&mut h, col);
                    }
                }
                Table::RecursiveCteInput(rec) => {
                    h.bytes(b"R");
                    h.str(&rec.name);
                    h.usize(rec.columns.len());
                    for col in &rec.columns {
                        hash_column(&mut h, col);
                    }
                }
            }
        }
    }

    let mut idx_tables: Vec<&str> = schema
        .indexes
        .keys()
        .map(String::as_str)
        .filter(|name| !is_analyze_stats_table(name))
        .collect();
    idx_tables.sort_unstable();
    h.bytes(b"I");
    h.usize(idx_tables.len());
    for tbl in idx_tables {
        h.str(tbl);
        if let Some(indices) = schema.indexes.get(tbl) {
            h.usize(indices.len());
            for idx in indices {
                h.str(&idx.name);
                h.str(&idx.table_name);
                h.i64(idx.root_page);
                h.bool(idx.unique);
                h.bool(idx.ephemeral);
                h.bool(idx.has_rowid);
                h.resolve_type(idx.on_conflict);
                h.index_state(idx.state);
                match idx.index_method.as_ref() {
                    Some(method) => {
                        let def = method.definition();
                        h.tag(1);
                        h.str(def.method_name);
                        h.str(def.table_name);
                        h.str(def.index_name);
                        h.bool(def.backing_btree);
                        h.bool(def.results_materialized);
                        h.tag(match def.mvcc_support {
                            crate::index_method::IndexMethodMvccSupport::Unsupported => 1,
                            crate::index_method::IndexMethodMvccSupport::ReadOnly => 2,
                            crate::index_method::IndexMethodMvccSupport::TransactionalBackingStore => {
                                3
                            }
                            crate::index_method::IndexMethodMvccSupport::ExternalTransactional => 4,
                        });
                        h.usize(def.patterns.len());
                        for pat in def.patterns {
                            hash_ast_select(&mut h, pat);
                        }
                    }
                    None => h.tag(0),
                }
                match idx.where_clause.as_deref() {
                    Some(w) => {
                        h.tag(1);
                        hash_ast_expr(&mut h, w);
                    }
                    None => h.tag(0),
                }
                h.usize(idx.columns.len());
                for col in &idx.columns {
                    h.str(&col.name);
                    h.usize(col.pos_in_table);
                    h.sort_order(col.order);
                    h.opt_nulls_order(col.nulls_order);
                    h.opt_collation(col.collation);
                    match col.default.as_deref() {
                        Some(d) => {
                            h.tag(1);
                            hash_ast_expr(&mut h, d);
                        }
                        None => h.tag(0),
                    }
                    match col.expr.as_deref() {
                        Some(e) => {
                            h.tag(1);
                            hash_ast_expr(&mut h, e);
                        }
                        None => h.tag(0),
                    }
                }
            }
        }
    }

    let mut idx_state_keys: Vec<&str> = schema.index_states.keys().map(String::as_str).collect();
    idx_state_keys.sort_unstable();
    h.bytes(b"IS");
    h.usize(idx_state_keys.len());
    for key in idx_state_keys {
        h.str(key);
        if let Some(st) = schema.index_states.get(key) {
            h.index_state(*st);
        }
    }

    let mut view_keys: Vec<&str> = schema.views.keys().map(String::as_str).collect();
    view_keys.sort_unstable();
    h.bytes(b"W");
    h.usize(view_keys.len());
    for key in view_keys {
        h.str(key);
        if let Some(view) = schema.views.get(key) {
            h.str(&view.name);
            h.str(&view.sql);
            h.usize(view.columns.len());
            for col in &view.columns {
                hash_column(&mut h, col);
            }
        }
    }

    let mut mat_view_keys: Vec<&str> = schema
        .materialized_view_names
        .iter()
        .map(String::as_str)
        .collect();
    mat_view_keys.sort_unstable();
    h.bytes(b"MV");
    h.usize(mat_view_keys.len());
    for key in mat_view_keys {
        h.str(key);
        h.opt_str(schema.materialized_view_sql.get(key).map(String::as_str));
    }

    let mut trigger_keys: Vec<&str> = schema.triggers.keys().map(String::as_str).collect();
    trigger_keys.sort_unstable();
    h.bytes(b"G");
    h.usize(trigger_keys.len());
    for key in trigger_keys {
        h.str(key);
        if let Some(triggers) = schema.triggers.get(key) {
            h.usize(triggers.len());
            for trig in triggers {
                h.str(&trig.name);
                h.str(&trig.table_name);
                h.str(&trig.sql);
                h.bool(trig.temporary);
                h.bool(trig.target_database_id.is_some());
                if let Some(db_id) = trig.target_database_id {
                    h.usize(db_id);
                }
            }
        }
    }

    let mut seq_keys: Vec<&str> = schema.sequences.keys().map(String::as_str).collect();
    seq_keys.sort_unstable();
    h.bytes(b"Q");
    h.usize(seq_keys.len());
    for key in seq_keys {
        h.str(key);
        if let Some(seq) = schema.sequences.get(key) {
            h.str(&seq.name);
            h.i64(seq.start_value);
            h.i64(seq.increment_by);
            h.i64(seq.min_value);
            h.i64(seq.max_value);
            h.bool(seq.cycle);
        }
    }

    let mut type_keys: Vec<&str> = schema.type_registry.keys().map(String::as_str).collect();
    type_keys.sort_unstable();
    h.bytes(b"TY");
    h.usize(type_keys.len());
    for key in type_keys {
        h.str(key);
        if let Some(td) = schema.type_registry.get(key) {
            h.str(&td.name);
            h.bool(td.is_builtin);
            h.bool(td.not_null);
            h.bool(td.is_domain);
            h.str(&td.sql);
            h.usize(td.domain_checks.len());
            for dc in &td.domain_checks {
                h.opt_str(dc.name.as_deref());
                hash_ast_expr(&mut h, &dc.check);
            }
            match &td.kind {
                TypeDefKind::Custom {
                    params,
                    base,
                    encode,
                    decode,
                    operators,
                    default,
                } => {
                    h.tag(1);
                    h.str(base);
                    h.usize(params.len());
                    for p in params {
                        h.str(&p.name);
                        h.opt_str(p.ty.as_deref());
                    }
                    match encode.as_deref() {
                        Some(e) => {
                            h.tag(1);
                            hash_ast_expr(&mut h, e);
                        }
                        None => h.tag(0),
                    }
                    match decode.as_deref() {
                        Some(e) => {
                            h.tag(1);
                            hash_ast_expr(&mut h, e);
                        }
                        None => h.tag(0),
                    }
                    h.usize(operators.len());
                    for op in operators {
                        h.str(&op.op);
                        h.opt_str(op.func_name.as_deref());
                    }
                    match default.as_deref() {
                        Some(e) => {
                            h.tag(1);
                            hash_ast_expr(&mut h, e);
                        }
                        None => h.tag(0),
                    }
                }
                TypeDefKind::Struct(sd) => {
                    h.tag(2);
                    h.usize(sd.fields.len());
                    for f in &sd.fields {
                        h.str(&f.name);
                        h.tag(f.base_affinity as u8);
                        h.str(&f.type_name);
                    }
                }
                TypeDefKind::Union(ud) => {
                    h.tag(3);
                    h.usize(ud.variants.len());
                    for v in &ud.variants {
                        h.str(&v.tag_name);
                        h.tag(v.tag_index);
                        h.tag(v.base_affinity as u8);
                        h.str(&v.type_name);
                    }
                }
            }
        }
    }

    h.bool(schema.generated_columns_enabled);

    let mut incomp_views: Vec<&str> = schema
        .incompatible_views
        .iter()
        .map(String::as_str)
        .collect();
    incomp_views.sort_unstable();
    h.bytes(b"IV");
    h.usize(incomp_views.len());
    for v in incomp_views {
        h.str(v);
    }

    let mut broken_views: Vec<&str> = schema.broken_views.iter().map(String::as_str).collect();
    broken_views.sort_unstable();
    h.bytes(b"BV");
    h.usize(broken_views.len());
    for v in broken_views {
        h.str(v);
    }

    h.finish_u128()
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
#[derive(Debug)]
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
                    if sel.limit.is_none() && sel.offset.is_some() && child_depth > MAX_EXPR_DEPTH {
                        return Err(expression_tree_too_large_error());
                    }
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
                        if u.with.is_some()
                            || !u.union_all.is_empty()
                            || !u.order_by.is_empty()
                            || u.limit.is_some()
                            || u.offset.is_some()
                        {
                            return Err(LimboError::InvalidArgument(
                                "UNION ALL limb in pg_bridge cannot set WITH, nested UNION ALL, ORDER BY, LIMIT, or OFFSET"
                                    .to_owned(),
                            ));
                        }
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

/// Iteratively verifies that `stmt` is a supported DML/SELECT statement and that every expression,
/// subquery, FROM nesting, window, and type-size chain stays within [`MAX_EXPR_DEPTH`] before
/// entering recursive `translate` / `Clone` (`CLAUDE.md §11`).
pub(crate) fn check_ast_expr_depth(stmt: &ast::Stmt) -> Result<()> {
    enum Item<'a> {
        Select(&'a ast::Select, usize),
        OneSelect(&'a ast::OneSelect, usize),
        From(&'a ast::FromClause, usize),
        Table(&'a ast::SelectTable, usize),
        With(&'a ast::With, usize),
        Window(&'a ast::Window, usize),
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
        _ => {
            return Err(LimboError::ParseError(
                "unsupported statement kind for pg_bridge".to_owned(),
            ));
        }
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
            Item::OneSelect(one, depth) => {
                if depth > MAX_EXPR_DEPTH {
                    return Err(expression_tree_too_large_error());
                }
                match one {
                    ast::OneSelect::Select {
                        distinctness: _,
                        columns,
                        from,
                        where_clause,
                        group_by,
                        window_clause,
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
                        for wd in window_clause {
                            stack.push(Item::Window(&wd.window, depth));
                        }
                    }
                    ast::OneSelect::Values(rows) => {
                        for row in rows {
                            for e in row {
                                stack.push(Item::Expr(e, depth));
                            }
                        }
                    }
                }
            }
            Item::From(f, depth) => {
                if depth > MAX_EXPR_DEPTH {
                    return Err(expression_tree_too_large_error());
                }
                stack.push(Item::Table(&f.select, depth));
                for j in &f.joins {
                    stack.push(Item::Table(&j.table, depth));
                    match j.constraint.as_ref() {
                        Some(ast::JoinConstraint::On(on)) => stack.push(Item::Expr(on, depth)),
                        Some(ast::JoinConstraint::Using(_)) | None => {}
                    }
                }
            }
            Item::Table(t, depth) => {
                if depth > MAX_EXPR_DEPTH {
                    return Err(expression_tree_too_large_error());
                }
                match t {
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
                }
            }
            Item::With(w, depth) => {
                if depth > MAX_EXPR_DEPTH {
                    return Err(expression_tree_too_large_error());
                }
                let child = depth.saturating_add(1);
                for cte in &w.ctes {
                    stack.push(Item::Select(&cte.select, child));
                }
            }
            Item::Window(w, depth) => {
                if depth > MAX_EXPR_DEPTH {
                    return Err(expression_tree_too_large_error());
                }
                let child = depth.saturating_add(1);
                for p in &w.partition_by {
                    stack.push(Item::Expr(p, child));
                }
                for o in &w.order_by {
                    stack.push(Item::Expr(&o.expr, child));
                }
                if let Some(fc) = w.frame_clause.as_ref() {
                    match &fc.start {
                        ast::FrameBound::Preceding(e) | ast::FrameBound::Following(e) => {
                            stack.push(Item::Expr(e, child));
                        }
                        ast::FrameBound::CurrentRow
                        | ast::FrameBound::UnboundedPreceding
                        | ast::FrameBound::UnboundedFollowing => {}
                    }
                    if let Some(end) = fc.end.as_ref() {
                        match end {
                            ast::FrameBound::Preceding(e) | ast::FrameBound::Following(e) => {
                                stack.push(Item::Expr(e, child));
                            }
                            ast::FrameBound::CurrentRow
                            | ast::FrameBound::UnboundedPreceding
                            | ast::FrameBound::UnboundedFollowing => {}
                        }
                    }
                }
            }
            Item::ResultCol(rc, depth) => match rc {
                ast::ResultColumn::Expr(e, _) => stack.push(Item::Expr(e, depth)),
                ast::ResultColumn::Star | ast::ResultColumn::TableStar(_) => {}
            },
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
                    ast::Expr::Cast { expr, type_name } => {
                        stack.push(Item::Expr(expr, child));
                        if let Some(size) = type_name.as_ref().and_then(|t| t.size.as_ref()) {
                            match size {
                                ast::TypeSize::MaxSize(sz) => stack.push(Item::Expr(sz, child)),
                                ast::TypeSize::TypeSize(a, b) => {
                                    stack.push(Item::Expr(a, child));
                                    stack.push(Item::Expr(b, child));
                                }
                            }
                        }
                    }
                    ast::Expr::Collate(expr, _)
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
                        if let Some(ast::Over::Window(w)) = filter_over.over_clause.as_deref() {
                            stack.push(Item::Window(w, child));
                        }
                    }
                    ast::Expr::FunctionCallStar { filter_over, .. } => {
                        if let Some(f) = filter_over.filter_clause.as_deref() {
                            stack.push(Item::Expr(f, child));
                        }
                        if let Some(ast::Over::Window(w)) = filter_over.over_clause.as_deref() {
                            stack.push(Item::Window(w, child));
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
///
/// Covers all DML/SELECT statement kinds accepted by [`check_ast_expr_depth`].
pub(crate) fn stmt_heap_bytes(stmt: &ast::Stmt) -> usize {
    enum Item<'a> {
        Select(&'a ast::Select),
        OneSelect(&'a ast::OneSelect),
        From(&'a ast::FromClause),
        Table(&'a ast::SelectTable),
        With(&'a ast::With),
        Window(&'a ast::Window),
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
    let indexed_bytes = |idx: Option<&ast::Indexed>| match idx {
        Some(ast::Indexed::IndexedBy(n)) => name_bytes(n),
        Some(ast::Indexed::NotIndexed) | None => 0,
    };

    let mut total = std::mem::size_of::<ast::Stmt>();
    let mut stack: Vec<Item<'_>> = Vec::new();
    match stmt {
        ast::Stmt::Select(sel) => stack.push(Item::Select(sel)),
        ast::Stmt::Update(u) => {
            total = total
                .saturating_add(qname_bytes(&u.tbl_name))
                .saturating_add(indexed_bytes(u.indexed.as_ref()))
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
            indexed,
            where_clause,
            returning,
        } => {
            total = total
                .saturating_add(qname_bytes(tbl_name))
                .saturating_add(indexed_bytes(indexed.as_ref()))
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
            or_conflict: _,
            tbl_name,
            columns,
            body,
            returning,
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
                    distinctness: _,
                    columns,
                    from,
                    where_clause,
                    group_by,
                    window_clause,
                } => {
                    total = total
                        .saturating_add(vec_buf(columns))
                        .saturating_add(vec_buf(window_clause));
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
                    for wd in window_clause {
                        total = total.saturating_add(name_bytes(&wd.name));
                        stack.push(Item::Window(&wd.window));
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
                    match j.constraint.as_ref() {
                        Some(ast::JoinConstraint::On(on)) => stack.push(Item::Expr(on)),
                        Some(ast::JoinConstraint::Using(cols)) => {
                            total = total.saturating_add(vec_buf(cols));
                            for c in cols {
                                total = total.saturating_add(name_bytes(c));
                            }
                        }
                        None => {}
                    }
                }
            }
            Item::Table(t) => {
                total = total.saturating_add(std::mem::size_of::<ast::SelectTable>());
                match t {
                    ast::SelectTable::Table(qn, alias, indexed) => {
                        total = total
                            .saturating_add(qname_bytes(qn))
                            .saturating_add(alias.as_ref().map_or(0, |a| name_bytes(a.name())))
                            .saturating_add(indexed_bytes(indexed.as_ref()));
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
                        total = total
                            .saturating_add(name_bytes(&c.col_name))
                            .saturating_add(c.collation_name.as_ref().map_or(0, name_bytes));
                    }
                    stack.push(Item::Select(&cte.select));
                }
            }
            Item::Window(w) => {
                total = total
                    .saturating_add(w.base.as_ref().map_or(0, name_bytes))
                    .saturating_add(vec_buf(&w.partition_by))
                    .saturating_add(vec_buf(&w.order_by));
                for p in &w.partition_by {
                    stack.push(Item::Expr(p));
                }
                for o in &w.order_by {
                    stack.push(Item::Expr(&o.expr));
                }
                if let Some(fc) = w.frame_clause.as_ref() {
                    match &fc.start {
                        ast::FrameBound::Preceding(e) | ast::FrameBound::Following(e) => {
                            stack.push(Item::Expr(e));
                        }
                        ast::FrameBound::CurrentRow
                        | ast::FrameBound::UnboundedPreceding
                        | ast::FrameBound::UnboundedFollowing => {}
                    }
                    if let Some(end) = fc.end.as_ref() {
                        match end {
                            ast::FrameBound::Preceding(e) | ast::FrameBound::Following(e) => {
                                stack.push(Item::Expr(e));
                            }
                            ast::FrameBound::CurrentRow
                            | ast::FrameBound::UnboundedPreceding
                            | ast::FrameBound::UnboundedFollowing => {}
                        }
                    }
                }
            }
            Item::ResultCol(rc) => match rc {
                ast::ResultColumn::Expr(e, alias) => {
                    total =
                        total.saturating_add(alias.as_ref().map_or(0, |a| name_bytes(a.name())));
                    stack.push(Item::Expr(e));
                }
                ast::ResultColumn::TableStar(name) => {
                    total = total.saturating_add(name_bytes(name));
                }
                ast::ResultColumn::Star => {}
            },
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
                            total = total.saturating_add(t.name.capacity());
                            if let Some(size) = t.size.as_ref() {
                                match size {
                                    ast::TypeSize::MaxSize(sz) => stack.push(Item::Expr(sz)),
                                    ast::TypeSize::TypeSize(a, b) => {
                                        stack.push(Item::Expr(a));
                                        stack.push(Item::Expr(b));
                                    }
                                }
                            }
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
                        if let Some(over) = filter_over.over_clause.as_deref() {
                            total = total.saturating_add(std::mem::size_of::<ast::Over>());
                            match over {
                                ast::Over::Window(w) => stack.push(Item::Window(w)),
                                ast::Over::Name(n) => total = total.saturating_add(name_bytes(n)),
                            }
                        }
                    }
                    ast::Expr::FunctionCallStar {
                        name, filter_over, ..
                    } => {
                        total = total.saturating_add(name_bytes(name));
                        if let Some(f) = filter_over.filter_clause.as_deref() {
                            stack.push(Item::Expr(f));
                        }
                        if let Some(over) = filter_over.over_clause.as_deref() {
                            total = total.saturating_add(std::mem::size_of::<ast::Over>());
                            match over {
                                ast::Over::Window(w) => stack.push(Item::Window(w)),
                                ast::Over::Name(n) => total = total.saturating_add(name_bytes(n)),
                            }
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

/// Iteratively dismantles a rejected [`ast::Stmt`] before dropping so deep untrusted trees passed
/// to `Connection::prepare_pg_ast` never overflow the call stack on drop (`CLAUDE.md §11`).
pub(crate) fn dismantle_stmt_iteratively(stmt: ast::Stmt) {
    enum DropItem {
        Select(ast::Select),
        OneSelect(ast::OneSelect),
        From(ast::FromClause),
        Table(ast::SelectTable),
        With(ast::With),
        Window(ast::Window),
        Expr(ast::Expr),
        ResultCol(ast::ResultColumn),
        Upsert(ast::Upsert),
    }

    let push_tail = |tail: &mut ast::FunctionTail, stack: &mut Vec<DropItem>| {
        if let Some(mut f) = tail.filter_clause.take() {
            stack.push(DropItem::Expr(std::mem::take(f.as_mut())));
        }
        if let Some(over) = tail.over_clause.take() {
            if let ast::Over::Window(w) = *over {
                stack.push(DropItem::Window(w));
            }
        }
    };

    let push_type_size = |ty: &mut ast::Type, stack: &mut Vec<DropItem>| {
        if let Some(size) = ty.size.take() {
            match size {
                ast::TypeSize::MaxSize(sz) => stack.push(DropItem::Expr(*sz)),
                ast::TypeSize::TypeSize(a, b) => {
                    stack.push(DropItem::Expr(*a));
                    stack.push(DropItem::Expr(*b));
                }
            }
        }
    };

    let push_col_def = |mut col: ast::ColumnDefinition, stack: &mut Vec<DropItem>| {
        if let Some(ty) = col.col_type.as_mut() {
            push_type_size(ty, stack);
        }
        for c in col.constraints {
            match c.constraint {
                ast::ColumnConstraint::Check { expr, .. }
                | ast::ColumnConstraint::Default(expr)
                | ast::ColumnConstraint::Generated { expr, .. } => {
                    stack.push(DropItem::Expr(*expr));
                }
                ast::ColumnConstraint::PrimaryKey { .. }
                | ast::ColumnConstraint::NotNull { .. }
                | ast::ColumnConstraint::Unique(_)
                | ast::ColumnConstraint::Collate { .. }
                | ast::ColumnConstraint::ForeignKey { .. } => {}
            }
        }
    };

    let push_table_constraint =
        |tc: ast::NamedTableConstraint, stack: &mut Vec<DropItem>| match tc.constraint {
            ast::TableConstraint::PrimaryKey { columns, .. }
            | ast::TableConstraint::Unique { columns, .. } => {
                for c in columns {
                    stack.push(DropItem::Expr(*c.expr));
                }
            }
            ast::TableConstraint::Check { expr, .. } => {
                stack.push(DropItem::Expr(*expr));
            }
            ast::TableConstraint::ForeignKey { .. } => {}
        };

    let mut stack: Vec<DropItem> = Vec::new();
    match stmt {
        ast::Stmt::Select(sel) => stack.push(DropItem::Select(sel)),
        ast::Stmt::Update(mut u) => {
            if let Some(w) = u.with.take() {
                stack.push(DropItem::With(w));
            }
            for s in std::mem::take(&mut u.sets) {
                stack.push(DropItem::Expr(*s.expr));
            }
            if let Some(f) = u.from.take() {
                stack.push(DropItem::From(f));
            }
            if let Some(w) = u.where_clause.take() {
                stack.push(DropItem::Expr(*w));
            }
            for r in std::mem::take(&mut u.returning) {
                stack.push(DropItem::ResultCol(r));
            }
        }
        ast::Stmt::Delete {
            with,
            where_clause,
            returning,
            ..
        } => {
            if let Some(w) = with {
                stack.push(DropItem::With(w));
            }
            if let Some(w) = where_clause {
                stack.push(DropItem::Expr(*w));
            }
            for r in returning {
                stack.push(DropItem::ResultCol(r));
            }
        }
        ast::Stmt::Insert {
            with,
            body,
            returning,
            ..
        } => {
            if let Some(w) = with {
                stack.push(DropItem::With(w));
            }
            match body {
                ast::InsertBody::Select(sel, upsert) => {
                    stack.push(DropItem::Select(sel));
                    if let Some(u) = upsert {
                        stack.push(DropItem::Upsert(*u));
                    }
                }
                ast::InsertBody::DefaultValues => {}
            }
            for r in returning {
                stack.push(DropItem::ResultCol(r));
            }
        }
        ast::Stmt::AlterTable(alter) => match alter.body {
            ast::AlterTableBody::AddColumn(col)
            | ast::AlterTableBody::AlterColumn { new: col, .. } => {
                push_col_def(col, &mut stack);
            }
            ast::AlterTableBody::AddConstraint(c) => {
                push_table_constraint(c, &mut stack);
            }
            ast::AlterTableBody::RenameTo(_)
            | ast::AlterTableBody::RenameColumn { .. }
            | ast::AlterTableBody::DropColumn(_) => {}
        },
        ast::Stmt::Attach { expr, db_name, key } => {
            stack.push(DropItem::Expr(*expr));
            stack.push(DropItem::Expr(*db_name));
            if let Some(k) = key {
                stack.push(DropItem::Expr(*k));
            }
        }
        ast::Stmt::CreateIndex {
            columns,
            with_clause,
            where_clause,
            ..
        } => {
            for c in columns {
                stack.push(DropItem::Expr(*c.expr));
            }
            for (_, e) in with_clause {
                stack.push(DropItem::Expr(*e));
            }
            if let Some(w) = where_clause {
                stack.push(DropItem::Expr(*w));
            }
        }
        ast::Stmt::CreateTable { body, .. } => match body {
            ast::CreateTableBody::ColumnsAndConstraints {
                columns,
                constraints,
                ..
            } => {
                for col in columns {
                    push_col_def(col, &mut stack);
                }
                for c in constraints {
                    push_table_constraint(c, &mut stack);
                }
            }
            ast::CreateTableBody::AsSelect(sel) => {
                stack.push(DropItem::Select(sel));
            }
        },
        ast::Stmt::CreateTrigger {
            when_clause,
            commands,
            ..
        } => {
            if let Some(w) = when_clause {
                stack.push(DropItem::Expr(*w));
            }
            for cmd in commands {
                match cmd {
                    ast::TriggerCmd::Update {
                        sets,
                        from,
                        where_clause,
                        ..
                    } => {
                        for s in sets {
                            stack.push(DropItem::Expr(*s.expr));
                        }
                        if let Some(f) = from {
                            stack.push(DropItem::From(f));
                        }
                        if let Some(w) = where_clause {
                            stack.push(DropItem::Expr(*w));
                        }
                    }
                    ast::TriggerCmd::Insert {
                        select,
                        upsert,
                        returning,
                        ..
                    } => {
                        stack.push(DropItem::Select(select));
                        if let Some(u) = upsert {
                            stack.push(DropItem::Upsert(*u));
                        }
                        for r in returning {
                            stack.push(DropItem::ResultCol(r));
                        }
                    }
                    ast::TriggerCmd::Delete { where_clause, .. } => {
                        if let Some(w) = where_clause {
                            stack.push(DropItem::Expr(*w));
                        }
                    }
                    ast::TriggerCmd::Select(sel) => {
                        stack.push(DropItem::Select(sel));
                    }
                }
            }
        }
        ast::Stmt::CreateView { select, .. } | ast::Stmt::CreateMaterializedView { select, .. } => {
            stack.push(DropItem::Select(select));
        }
        ast::Stmt::CreateType { body, .. } => match body {
            ast::CreateTypeBody::CustomType {
                encode,
                decode,
                default,
                ..
            } => {
                if let Some(e) = encode {
                    stack.push(DropItem::Expr(*e));
                }
                if let Some(d) = decode {
                    stack.push(DropItem::Expr(*d));
                }
                if let Some(def) = default {
                    stack.push(DropItem::Expr(*def));
                }
            }
            ast::CreateTypeBody::Struct(fields) | ast::CreateTypeBody::Union(fields) => {
                for mut f in fields {
                    push_type_size(&mut f.field_type, &mut stack);
                }
            }
        },
        ast::Stmt::CreateDomain {
            default,
            constraints,
            ..
        } => {
            if let Some(d) = default {
                stack.push(DropItem::Expr(*d));
            }
            for c in constraints {
                stack.push(DropItem::Expr(*c.check));
            }
        }
        ast::Stmt::Detach { name } => {
            stack.push(DropItem::Expr(*name));
        }
        ast::Stmt::Pragma { body, .. } => {
            if let Some(ast::PragmaBody::Equals(e) | ast::PragmaBody::Call(e)) = body {
                stack.push(DropItem::Expr(*e));
            }
        }
        ast::Stmt::Vacuum { into, .. } => {
            if let Some(e) = into {
                stack.push(DropItem::Expr(*e));
            }
        }
        ast::Stmt::Analyze { .. }
        | ast::Stmt::Begin { .. }
        | ast::Stmt::Commit { .. }
        | ast::Stmt::CreateVirtualTable(_)
        | ast::Stmt::DropIndex { .. }
        | ast::Stmt::DropTable { .. }
        | ast::Stmt::DropTrigger { .. }
        | ast::Stmt::DropView { .. }
        | ast::Stmt::DropType { .. }
        | ast::Stmt::DropDomain { .. }
        | ast::Stmt::Reindex { .. }
        | ast::Stmt::Release { .. }
        | ast::Stmt::Rollback { .. }
        | ast::Stmt::Savepoint { .. }
        | ast::Stmt::Optimize { .. }
        | ast::Stmt::CreateSequence { .. }
        | ast::Stmt::DropSequence { .. } => {}
    }

    while let Some(item) = stack.pop() {
        match item {
            DropItem::Select(mut sel) => {
                if let Some(w) = sel.with.take() {
                    stack.push(DropItem::With(w));
                }
                stack.push(DropItem::OneSelect(std::mem::replace(
                    &mut sel.body.select,
                    ast::OneSelect::Values(Vec::new()),
                )));
                for c in std::mem::take(&mut sel.body.compounds) {
                    stack.push(DropItem::OneSelect(c.select));
                }
                for o in std::mem::take(&mut sel.order_by) {
                    stack.push(DropItem::Expr(*o.expr));
                }
                if let Some(lim) = sel.limit.take() {
                    stack.push(DropItem::Expr(*lim.expr));
                    if let Some(off) = lim.offset {
                        stack.push(DropItem::Expr(*off));
                    }
                }
            }
            DropItem::OneSelect(one) => match one {
                ast::OneSelect::Select {
                    columns,
                    from,
                    where_clause,
                    group_by,
                    window_clause,
                    ..
                } => {
                    for c in columns {
                        stack.push(DropItem::ResultCol(c));
                    }
                    if let Some(f) = from {
                        stack.push(DropItem::From(f));
                    }
                    if let Some(w) = where_clause {
                        stack.push(DropItem::Expr(*w));
                    }
                    if let Some(gb) = group_by {
                        for e in gb.exprs {
                            stack.push(DropItem::Expr(*e));
                        }
                        if let Some(h) = gb.having {
                            stack.push(DropItem::Expr(*h));
                        }
                    }
                    for wd in window_clause {
                        stack.push(DropItem::Window(wd.window));
                    }
                }
                ast::OneSelect::Values(rows) => {
                    for row in rows {
                        for e in row {
                            stack.push(DropItem::Expr(*e));
                        }
                    }
                }
            },
            DropItem::From(f) => {
                stack.push(DropItem::Table(*f.select));
                for j in f.joins {
                    stack.push(DropItem::Table(*j.table));
                    if let Some(ast::JoinConstraint::On(on)) = j.constraint {
                        stack.push(DropItem::Expr(*on));
                    }
                }
            }
            DropItem::Table(t) => match t {
                ast::SelectTable::Table(..) => {}
                ast::SelectTable::Select { select, .. } => stack.push(DropItem::Select(select)),
                ast::SelectTable::Sub(f, _) => stack.push(DropItem::From(f)),
                ast::SelectTable::TableCall(_, args, _) => {
                    for a in args {
                        stack.push(DropItem::Expr(*a));
                    }
                }
            },
            DropItem::With(w) => {
                for cte in w.ctes {
                    stack.push(DropItem::Select(cte.select));
                }
            }
            DropItem::Window(w) => {
                for p in w.partition_by {
                    stack.push(DropItem::Expr(*p));
                }
                for o in w.order_by {
                    stack.push(DropItem::Expr(*o.expr));
                }
                if let Some(fc) = w.frame_clause {
                    if let ast::FrameBound::Preceding(e) | ast::FrameBound::Following(e) = fc.start
                    {
                        stack.push(DropItem::Expr(*e));
                    }
                    if let Some(ast::FrameBound::Preceding(e) | ast::FrameBound::Following(e)) =
                        fc.end
                    {
                        stack.push(DropItem::Expr(*e));
                    }
                }
            }
            DropItem::ResultCol(rc) => {
                if let ast::ResultColumn::Expr(e, _) = rc {
                    stack.push(DropItem::Expr(*e));
                }
            }
            DropItem::Upsert(u) => {
                if let Some(idx) = u.index {
                    for t in idx.targets {
                        stack.push(DropItem::Expr(*t.expr));
                    }
                    if let Some(w) = idx.where_clause {
                        stack.push(DropItem::Expr(*w));
                    }
                }
                if let ast::UpsertDo::Set { sets, where_clause } = u.do_clause {
                    for s in sets {
                        stack.push(DropItem::Expr(*s.expr));
                    }
                    if let Some(w) = where_clause {
                        stack.push(DropItem::Expr(*w));
                    }
                }
                if let Some(next) = u.next {
                    stack.push(DropItem::Upsert(*next));
                }
            }
            DropItem::Expr(mut e) => match &mut e {
                ast::Expr::Between {
                    lhs, start, end, ..
                } => {
                    stack.push(DropItem::Expr(std::mem::take(lhs.as_mut())));
                    stack.push(DropItem::Expr(std::mem::take(start.as_mut())));
                    stack.push(DropItem::Expr(std::mem::take(end.as_mut())));
                }
                ast::Expr::Binary(l, _, r) => {
                    stack.push(DropItem::Expr(std::mem::take(r.as_mut())));
                    stack.push(DropItem::Expr(std::mem::take(l.as_mut())));
                }
                ast::Expr::Case {
                    base,
                    when_then_pairs,
                    else_expr,
                } => {
                    if let Some(mut b) = base.take() {
                        stack.push(DropItem::Expr(std::mem::take(b.as_mut())));
                    }
                    for (mut w, mut t) in std::mem::take(when_then_pairs) {
                        stack.push(DropItem::Expr(std::mem::take(w.as_mut())));
                        stack.push(DropItem::Expr(std::mem::take(t.as_mut())));
                    }
                    if let Some(mut el) = else_expr.take() {
                        stack.push(DropItem::Expr(std::mem::take(el.as_mut())));
                    }
                }
                ast::Expr::Cast { expr, type_name } => {
                    stack.push(DropItem::Expr(std::mem::take(expr.as_mut())));
                    if let Some(ty) = type_name.as_mut() {
                        push_type_size(ty, &mut stack);
                    }
                }
                ast::Expr::Collate(inner, _)
                | ast::Expr::FieldAccess { base: inner, .. }
                | ast::Expr::IsNull(inner)
                | ast::Expr::NotNull(inner)
                | ast::Expr::Unary(_, inner) => {
                    stack.push(DropItem::Expr(std::mem::take(inner.as_mut())));
                }
                ast::Expr::Exists(sel) | ast::Expr::Subquery(sel) => {
                    let empty = ast::Select {
                        with: None,
                        body: ast::SelectBody {
                            select: ast::OneSelect::Values(Vec::new()),
                            compounds: Vec::new(),
                        },
                        order_by: Vec::new(),
                        limit: None,
                    };
                    stack.push(DropItem::Select(std::mem::replace(sel.as_mut(), empty)));
                }
                ast::Expr::FunctionCall {
                    args,
                    order_by,
                    within_group,
                    filter_over,
                    ..
                } => {
                    for mut a in std::mem::take(args) {
                        stack.push(DropItem::Expr(std::mem::take(a.as_mut())));
                    }
                    for mut o in std::mem::take(order_by) {
                        stack.push(DropItem::Expr(std::mem::take(o.expr.as_mut())));
                    }
                    for mut o in std::mem::take(within_group) {
                        stack.push(DropItem::Expr(std::mem::take(o.expr.as_mut())));
                    }
                    push_tail(filter_over, &mut stack);
                }
                ast::Expr::FunctionCallStar { filter_over, .. } => {
                    push_tail(filter_over, &mut stack);
                }
                ast::Expr::MergedColumn(exprs)
                | ast::Expr::Parenthesized(exprs)
                | ast::Expr::Array { elements: exprs } => {
                    for mut ex in std::mem::take(exprs) {
                        stack.push(DropItem::Expr(std::mem::take(ex.as_mut())));
                    }
                }
                ast::Expr::InList { lhs, rhs, .. } => {
                    stack.push(DropItem::Expr(std::mem::take(lhs.as_mut())));
                    for mut r in std::mem::take(rhs) {
                        stack.push(DropItem::Expr(std::mem::take(r.as_mut())));
                    }
                }
                ast::Expr::InSelect { lhs, rhs, .. } => {
                    stack.push(DropItem::Expr(std::mem::take(lhs.as_mut())));
                    let empty = ast::Select {
                        with: None,
                        body: ast::SelectBody {
                            select: ast::OneSelect::Values(Vec::new()),
                            compounds: Vec::new(),
                        },
                        order_by: Vec::new(),
                        limit: None,
                    };
                    stack.push(DropItem::Select(std::mem::replace(rhs.as_mut(), empty)));
                }
                ast::Expr::InTable { lhs, args, .. } => {
                    stack.push(DropItem::Expr(std::mem::take(lhs.as_mut())));
                    for mut a in std::mem::take(args) {
                        stack.push(DropItem::Expr(std::mem::take(a.as_mut())));
                    }
                }
                ast::Expr::Like {
                    lhs, rhs, escape, ..
                } => {
                    stack.push(DropItem::Expr(std::mem::take(lhs.as_mut())));
                    stack.push(DropItem::Expr(std::mem::take(rhs.as_mut())));
                    if let Some(mut esc) = escape.take() {
                        stack.push(DropItem::Expr(std::mem::take(esc.as_mut())));
                    }
                }
                ast::Expr::Raise(_, msg) => {
                    if let Some(mut m) = msg.take() {
                        stack.push(DropItem::Expr(std::mem::take(m.as_mut())));
                    }
                }
                ast::Expr::SubqueryResult { lhs, .. } => {
                    if let Some(mut l) = lhs.take() {
                        stack.push(DropItem::Expr(std::mem::take(l.as_mut())));
                    }
                }
                ast::Expr::Subscript { base, index } => {
                    stack.push(DropItem::Expr(std::mem::take(base.as_mut())));
                    stack.push(DropItem::Expr(std::mem::take(index.as_mut())));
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
            },
        }
    }
}
