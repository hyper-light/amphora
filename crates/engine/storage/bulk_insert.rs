//! Synchronous sorted-batch bulk insert engine for eligible rowid tables.
//!
//! Executes plain multi-row `INSERT ... VALUES` statements and programmatic
//! [`crate::Connection::bulk_insert_rows`] batches in two phases while preserving exact
//! SQLite 3.54.1 and PostgreSQL 19 row-by-row semantics:
//!
//! 1. **Stage 1 (arrival order `0..N`):** materialize values, apply column affinities, assign
//!    rowids, and validate `NOT NULL`, rowid `INTEGER` coercion, and compiled `CHECK`
//!    constraints.
//! 2. **Stage 2 (sorted key order):** check intra-batch PK and secondary-`UNIQUE` duplicates in
//!    memory, apply table rows in ascending `rowid` order, apply each secondary index in its
//!    exact `(collation, sort_order, nulls_order, rowid)` order, and verify non-self-referencing
//!    child foreign keys under [`FkCheckMode::PostBatch`] or [`FkCheckMode::PerRow`].
//!
//! If any constraint fails, read-only conflict discovery locates the exact lowest-row-index
//! violation across all constraint classes (`NOT NULL` < `CHECK` < `UNIQUE` < `FK`) and returns
//! that error so VDBE `Program::abort` rolls back the statement savepoint atomically.

use std::any::Any;
use std::cmp::Ordering;
use std::num::NonZero;
use std::sync::atomic::Ordering as AtomicOrdering;
use std::sync::LazyLock;

use amphora_engine_parser::ast::{self, Expr, Literal, Operator, ResolveType, UnaryOperator};
use rustc_hash::FxHashMap;

use crate::alloc::TursoIteratorExt;
use crate::error::LimboError;
use crate::mvcc::cursor::NextRowidResult;
use crate::numeric::fp::FpDigits;
use crate::schema::{BTreeTable, CheckConstraint, Index, IndexState, ResolvedFkRef, Schema};
use crate::storage::btree::{BTreeKey, CursorTrait};
use crate::storage::versioned::cursor::VersionedCursor;
use crate::sync::{Arc, Mutex};
use crate::translate::collate::CollationSeq;
use crate::translate::expr::{comparison_affinity, sanitize_string};
use crate::translate::planner::ROWID_STRS;
use crate::types::{
    cmp_in_column, compare_immutable_single, AsValueRef, IOResult, ImmutableRecord, IndexInfo,
    SeekKey, SeekOp, SeekResult, Value,
};
use crate::util::{check_source_for_error, normalize_ident, parse_numeric_literal};
use crate::vdbe::affinity::Affinity;
use crate::vdbe::builder::{CursorType, ProgramBuilder};
use crate::vdbe::execute::{apply_affinity_value, coerce_value_to_integer};
use crate::vdbe::insn::{Insn, RegisterOrLiteral};
use crate::vdbe::{CursorID, Program, ProgramState, Register};
use crate::{Connection, MvCursor, Result, MAIN_DB_ID, TEMP_DB_ID};

/// SQLite `vdbe.c` `OP_NewRowid` random probe cap when `max_rowid == i64::MAX`.
const SQLITE_NEW_ROWID_MAX_ATTEMPTS: u32 = 100;

/// Per-connection count of completed `Insn::BulkInsert` fast-path runs; entries are bounded by
/// live connections and removed on [`Connection`] drop.
static FAST_PATH_RUNS: LazyLock<Mutex<FxHashMap<usize, u64>>> =
    LazyLock::new(|| Mutex::new(FxHashMap::default()));

pub(crate) fn record_fast_path_run(conn_id: usize) {
    let mut map = FAST_PATH_RUNS.lock();
    let entry = map.entry(conn_id).or_insert(0);
    *entry = entry.saturating_add(1);
}

pub(crate) fn fast_path_runs(conn_id: usize) -> u64 {
    FAST_PATH_RUNS.lock().get(&conn_id).copied().unwrap_or(0)
}

pub(crate) fn clear_fast_path_runs(conn_id: usize) {
    FAST_PATH_RUNS.lock().remove(&conn_id);
}

/// Foreign-key verification timing for [`Connection::bulk_insert_rows`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum FkCheckMode {
    /// Standard SQLite / PostgreSQL multi-row `INSERT` semantics: PK and secondary `UNIQUE`
    /// violations across the batch take precedence over statement-end immediate FK checks.
    #[default]
    PostBatch,
    /// Per-row boundary semantics for fused multi-statement pipelines (e.g. PostgreSQL v3
    /// pipelined `Execute` fusion): immediate child FK violations participate in
    /// lowest-row-index precedence against later rows' constraints (within the same row,
    /// `NOT NULL` < `CHECK` < `UNIQUE` < `FK`).
    PerRow,
}

/// Options controlling [`Connection::bulk_insert_rows`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct BulkInsertOpts {
    /// When child foreign-key checks run relative to intra-batch uniqueness checks.
    pub fk_check_mode: FkCheckMode,
}

/// Result of a committed or applied [`Connection::bulk_insert_rows`] call.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BulkInsertOutcome {
    /// Number of rows inserted (`changes()`).
    pub rows_inserted: u64,
    /// Rowid of the last row in arrival order (`last_insert_rowid()`), or `None` when zero rows
    /// were inserted or the fallback table is `WITHOUT ROWID`.
    pub last_insert_rowid: Option<i64>,
    /// `true` when the sorted-batch bulk fast path executed; `false` when the batch was empty
    /// (no program executed) or the table failed closed to prepared-statement execution.
    pub used_fast_path: bool,
}

#[derive(Debug, Clone)]
pub(crate) enum BulkValueSource {
    Const(Value),
    Param(NonZero<usize>),
}

#[derive(Debug, Clone)]
pub(crate) struct DirectRows {
    pub row_width: usize,
    pub values: Vec<Value>,
}

#[derive(Debug, Clone)]
pub(crate) enum BulkBatchSource {
    /// Prepared SQL `INSERT ... VALUES` template; reusable across `Statement::reset` + re-bind.
    Template {
        row_width: usize,
        cells: Vec<BulkValueSource>,
    },
    /// Programmatic one-shot flat row buffer moved out on execution without a second clone.
    Direct(Arc<Mutex<Option<DirectRows>>>),
}

#[derive(Debug, Clone)]
pub(crate) struct BulkColumnSpec {
    pub name: String,
    pub affinity: Affinity,
    pub notnull: bool,
    pub is_rowid_alias: bool,
    pub input_idx: Option<usize>,
    pub default_value: Value,
}

#[derive(Debug, Clone)]
pub(crate) enum BulkRowidInput {
    Auto,
    ExplicitRowid {
        input_idx: usize,
    },
    RowidAlias {
        col_name: String,
        input_idx: Option<usize>,
        default_value: Value,
        forbids_null: bool,
    },
}

impl BulkRowidInput {
    fn pk_error_col(&self) -> &str {
        match self {
            BulkRowidInput::RowidAlias { col_name, .. } => col_name.as_str(),
            BulkRowidInput::Auto | BulkRowidInput::ExplicitRowid { .. } => "rowid",
        }
    }

    /// Input column index whose `NULL` values trigger automatic rowid allocation, if any.
    pub(crate) fn nullable_input_idx(&self) -> Option<usize> {
        match self {
            BulkRowidInput::ExplicitRowid { input_idx } => Some(*input_idx),
            BulkRowidInput::RowidAlias {
                input_idx: Some(idx),
                forbids_null: false,
                ..
            } => Some(*idx),
            BulkRowidInput::Auto | BulkRowidInput::RowidAlias { .. } => None,
        }
    }
}

/// Rowid-input kinds observed across one candidate bulk-insert batch.
#[derive(Debug, Clone, Copy, Default)]
pub(crate) struct BatchRowidKinds {
    pub saw_explicit: bool,
    pub saw_auto_or_nullable: bool,
}

impl BatchRowidKinds {
    pub(crate) fn initial_for(rowid_input: &BulkRowidInput) -> Self {
        match rowid_input {
            BulkRowidInput::Auto => Self {
                saw_explicit: false,
                saw_auto_or_nullable: true,
            },
            BulkRowidInput::ExplicitRowid { .. } | BulkRowidInput::RowidAlias { .. } => {
                Self::default()
            }
        }
    }

    pub(crate) fn record_value(&mut self, value: &Value) {
        if matches!(value, Value::Null) {
            self.saw_auto_or_nullable = true;
        } else {
            self.saw_explicit = true;
        }
    }

    pub(crate) fn record_unknown_param(&mut self) {
        self.saw_explicit = true;
        self.saw_auto_or_nullable = true;
    }
}

#[derive(Debug, Clone)]
pub(crate) struct BulkIndexSpec {
    pub cursor_id: CursorID,
    pub unique: bool,
    pub col_positions: Vec<usize>,
    pub index_info: Arc<IndexInfo>,
    pub unique_err_desc: String,
    pub constraint_rank: usize,
}

#[derive(Debug, Clone)]
pub(crate) struct BulkChildFkSpec {
    pub parent_cursor_id: CursorID,
    pub child_col_positions: Vec<usize>,
    pub key_places: Vec<usize>,
    pub parent_uses_rowid: bool,
    pub parent_affinities: Vec<Affinity>,
    pub deferred: bool,
}

#[derive(Debug, Clone)]
pub struct BulkInsertData {
    pub(crate) database_id: usize,
    pub(crate) table_cursor_id: CursorID,
    pub(crate) table_name: String,
    pub(crate) columns: Vec<BulkColumnSpec>,
    pub(crate) rowid_input: BulkRowidInput,
    pub(crate) indices: Vec<BulkIndexSpec>,
    pub(crate) child_fks: Vec<BulkChildFkSpec>,
    pub(crate) checks: Vec<CompiledCheck>,
    pub(crate) fk_check_mode: FkCheckMode,
    pub(crate) source: BulkBatchSource,
}

/// Prepared table/schema metadata before VDBE cursors are allocated.
pub(crate) struct BulkInsertPlan {
    pub table: Arc<BTreeTable>,
    pub database_id: usize,
    pub columns: Vec<BulkColumnSpec>,
    pub rowid_input: BulkRowidInput,
    pub indices: Vec<Arc<Index>>,
    pub child_fks: Vec<PlannedChildFk>,
    pub checks: Vec<CompiledCheck>,
    pub input_width: usize,
}

impl BulkInsertPlan {
    /// Returns `true` when the target database allocates auto-rowids outside the table
    /// transaction's rollback boundary (Pager MVCC atomic allocator or Versioned storage with a
    /// dialect-managed rowid counter such as PostgreSQL).
    pub(crate) fn has_non_transactional_rowid(&self, connection: &Connection) -> bool {
        connection.mv_store_for_db(self.database_id).is_some()
            || (connection.versioned_for(self.database_id).is_some()
                && connection.dialect().name() != "sqlite")
    }

    /// Returns `true` when a batch on a non-transactional rowid backend must fail closed to
    /// row-by-row execution:
    /// - mixed explicit and auto/nullable rowids in one batch (Stage 1 runs before earlier
    ///   explicit rowids are visible to the allocator or `largest_rowid()`), or
    /// - any auto/nullable rowid with a Stage 2 conflict source (a secondary `UNIQUE` index, or an
    ///   immediate child FK under [`FkCheckMode::PerRow`]).
    pub(crate) fn non_transactional_rowid_requires_fallback(
        &self,
        connection: &Connection,
        fk_check_mode: FkCheckMode,
        rowids: BatchRowidKinds,
    ) -> bool {
        if !rowids.saw_auto_or_nullable || !self.has_non_transactional_rowid(connection) {
            return false;
        }
        let has_stage2_conflict = self.indices.iter().any(|idx| idx.unique)
            || (matches!(fk_check_mode, FkCheckMode::PerRow)
                && self.child_fks.iter().any(|fk| !fk.deferred));
        rowids.saw_explicit || has_stage2_conflict
    }
}

pub(crate) struct PlannedChildFk {
    pub parent_table: Arc<BTreeTable>,
    pub parent_index: Option<Arc<Index>>,
    pub child_col_positions: Vec<usize>,
    pub key_places: Vec<usize>,
    pub parent_uses_rowid: bool,
    pub parent_affinities: Vec<Affinity>,
    pub deferred: bool,
}

pub(crate) enum BulkEligibility {
    Ineligible,
    Eligible(BulkInsertPlan),
}

// --- Pure constant expression evaluation (non-recursive) ---

/// Evaluates a bare SQL literal (or a single direct unary `+`/`-` applied to a numeric or null
/// literal, optionally wrapped in outer parentheses) to a `Value` matching
/// `translate/expr/translator.rs` 1:1.
///
/// Nested unary signs (`-(-0x8000000000000000)`, `-(+9223372036854775808)`), parenthesized
/// operands under unary `+/-`, hex overflow literals, volatile keywords, and compound expressions
/// return `None` so callers fail closed to standard VDBE translation.
pub(crate) fn eval_pure_constant_expr(expr: &Expr) -> Option<Value> {
    let mut cur = expr;
    while let Expr::Parenthesized(items) = cur {
        if items.len() != 1 {
            return None;
        }
        cur = items.first()?;
    }

    match cur {
        Expr::Literal(lit) => eval_bare_literal(lit),
        Expr::Unary(UnaryOperator::Positive, inner) => match inner.as_ref() {
            Expr::Literal(lit @ (Literal::Numeric(_) | Literal::Null)) => eval_bare_literal(lit),
            _ => None,
        },
        Expr::Unary(UnaryOperator::Negative, inner) => match inner.as_ref() {
            Expr::Literal(Literal::Numeric(raw)) => {
                // Match translator.rs UnaryOperator::Negative so `-9223372036854775808` becomes
                // exact `i64::MIN` and `-0x8000000000000000` fails closed to standard ParseError.
                let mut prefixed = String::new();
                let needed = raw.len().checked_add(1)?;
                prefixed.try_reserve_exact(needed).ok()?;
                prefixed.push('-');
                prefixed.push_str(raw);
                parse_numeric_literal(&prefixed).ok()
            }
            Expr::Literal(Literal::Null) => Some(Value::Null),
            _ => None,
        },
        _ => None,
    }
}

fn eval_bare_literal(lit: &Literal) -> Option<Value> {
    match lit {
        Literal::Numeric(raw) => parse_numeric_literal(raw).ok(),
        Literal::String(s) => Some(Value::from_text(sanitize_string(s))),
        Literal::Blob(s) => {
            let bytes = ast::blob_literal_bytes(s).try_collect().ok()?;
            Some(Value::Blob(bytes))
        }
        Literal::Null => Some(Value::Null),
        Literal::True => Some(Value::from_i64(1)),
        Literal::False => Some(Value::from_i64(0)),
        // Volatile date/time keywords and non-value keywords must fail closed.
        Literal::CurrentDate
        | Literal::CurrentTime
        | Literal::CurrentTimestamp
        | Literal::Keyword(_) => None,
    }
}

/// Checks whether a SQL `VALUES` cell expression is eligible for `Insn::BulkInsert` without
/// mutating `ProgramBuilder`.
pub(crate) fn is_pure_bulk_value_expr(expr: &Expr) -> bool {
    match expr {
        Expr::Variable(var) => var.trigger_column.is_none(),
        _ => eval_pure_constant_expr(expr).is_some(),
    }
}

// --- Iterative CHECK constraint compiler & evaluator (no runtime recursion) ---

#[derive(Debug, Clone, Copy)]
enum CheckCmpOp {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
    Is,
    IsNot,
}

#[derive(Debug, Clone, Copy)]
enum CheckArithOp {
    Add,
    Sub,
    Mul,
    Div,
    Rem,
    BitAnd,
    BitOr,
    Shl,
    Shr,
}

#[derive(Debug, Clone)]
enum CheckOp {
    PushConst(Value),
    PushCol(usize),
    PushRowId,
    UnaryNeg,
    UnaryNot,
    BitNot,
    IsNull,
    NotNull,
    IsTrue {
        null_value: bool,
        invert: bool,
    },
    Cmp {
        op: CheckCmpOp,
        affinity: Affinity,
        collation: CollationSeq,
    },
    And,
    Or,
    Arith(CheckArithOp),
    Between {
        not: bool,
        affinity_lo: Affinity,
        collation_lo: CollationSeq,
        affinity_hi: Affinity,
        collation_hi: CollationSeq,
    },
    InList {
        not: bool,
        count: usize,
        lhs_affinity: Affinity,
        collation: CollationSeq,
    },
}

#[derive(Debug, Clone)]
pub(crate) struct CompiledCheck {
    pub error_desc: String,
    ops: Vec<CheckOp>,
}

fn check_expr_affinity(expr: &Expr, table: &BTreeTable) -> Affinity {
    let mut cur = expr;
    loop {
        match cur {
            Expr::Parenthesized(items) if items.len() == 1 => match items.first() {
                Some(inner) => cur = inner,
                None => return Affinity::None,
            },
            Expr::Id(name) => {
                let norm = normalize_ident(name.as_str());
                if let Some((_, col)) = table.get_column(&norm) {
                    return col.affinity();
                }
                if ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&norm)) {
                    return Affinity::Integer;
                }
                return Affinity::None;
            }
            Expr::Qualified(tbl, col_name) => {
                let tbl_norm = normalize_ident(tbl.as_str());
                if !tbl_norm.eq_ignore_ascii_case(&table.name) {
                    return Affinity::None;
                }
                let norm = normalize_ident(col_name.as_str());
                if let Some((_, col)) = table.get_column(&norm) {
                    return col.affinity();
                }
                if ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&norm)) {
                    return Affinity::Integer;
                }
                return Affinity::None;
            }
            _ => return Affinity::None,
        }
    }
}

fn check_truth_test_rhs(mut expr: &Expr) -> Option<bool> {
    loop {
        match expr {
            Expr::Literal(Literal::True) => return Some(true),
            Expr::Literal(Literal::False) => return Some(false),
            Expr::Parenthesized(items) if items.len() == 1 => {
                expr = items.first()?;
            }
            Expr::Collate(inner, _) => {
                expr = inner.as_ref();
            }
            _ => return None,
        }
    }
}

fn check_expr_collation(expr: &Expr, table: &BTreeTable) -> Option<CollationSeq> {
    let mut cur = expr;
    loop {
        match cur {
            Expr::Parenthesized(items) if items.len() == 1 => {
                cur = items.first()?;
            }
            Expr::Unary(UnaryOperator::Positive, inner) => {
                cur = inner.as_ref();
            }
            Expr::Id(name) => {
                let norm = normalize_ident(name.as_str());
                if let Some((_, col)) = table.get_column(&norm) {
                    return Some(col.collation());
                }
                if ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&norm)) {
                    let alias = table
                        .get_rowid_alias_column()
                        .map(|(_, col)| col.collation());
                    return Some(alias.unwrap_or(CollationSeq::Binary));
                }
                return None;
            }
            Expr::Qualified(tbl, col_name) => {
                let tbl_norm = normalize_ident(tbl.as_str());
                if !tbl_norm.eq_ignore_ascii_case(&table.name) {
                    return None;
                }
                let norm = normalize_ident(col_name.as_str());
                if let Some((_, col)) = table.get_column(&norm) {
                    return Some(col.collation());
                }
                if ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&norm)) {
                    let alias = table
                        .get_rowid_alias_column()
                        .map(|(_, col)| col.collation());
                    return Some(alias.unwrap_or(CollationSeq::Binary));
                }
                return None;
            }
            _ => return None,
        }
    }
}

fn resolve_check_column_ref(name: &str, table: &BTreeTable) -> Option<CheckOp> {
    let norm = normalize_ident(name);
    if let Some((idx, col)) = table.get_column(&norm) {
        if col.is_rowid_alias() {
            return Some(CheckOp::PushRowId);
        }
        return Some(CheckOp::PushCol(idx));
    }
    if ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&norm)) {
        return Some(CheckOp::PushRowId);
    }
    None
}

enum CompileTask<'a> {
    Visit(&'a Expr),
    Emit(CheckOp),
}

/// Compiles a `CheckConstraint` into flat postfix instructions using an explicit work stack.
/// Returns `None` for any expression outside the proven-exact subset so callers fail closed.
fn compile_check_constraint(check: &CheckConstraint, table: &BTreeTable) -> Option<CompiledCheck> {
    let error_desc = match (&check.name, &check.source) {
        (Some(name), _) => name.clone(),
        (None, Some(source)) => check_source_for_error(source),
        (None, None) => format!("{}", check.expr),
    };

    let mut ops = Vec::new();
    let mut stack = vec![CompileTask::Visit(&check.expr)];

    while let Some(task) = stack.pop() {
        match task {
            CompileTask::Emit(op) => ops.push(op),
            CompileTask::Visit(expr) => {
                if let Some(val) = eval_pure_constant_expr(expr) {
                    ops.push(CheckOp::PushConst(val));
                    continue;
                }
                match expr {
                    Expr::Parenthesized(items) => {
                        if items.len() != 1 {
                            return None;
                        }
                        stack.push(CompileTask::Visit(items.first()?));
                    }
                    Expr::Id(name) => {
                        ops.push(resolve_check_column_ref(name.as_str(), table)?);
                    }
                    Expr::Qualified(tbl, col_name) => {
                        let tbl_norm = normalize_ident(tbl.as_str());
                        if !tbl_norm.eq_ignore_ascii_case(&table.name) {
                            return None;
                        }
                        ops.push(resolve_check_column_ref(col_name.as_str(), table)?);
                    }
                    Expr::IsNull(inner) => {
                        stack.push(CompileTask::Emit(CheckOp::IsNull));
                        stack.push(CompileTask::Visit(inner.as_ref()));
                    }
                    Expr::NotNull(inner) => {
                        stack.push(CompileTask::Emit(CheckOp::NotNull));
                        stack.push(CompileTask::Visit(inner.as_ref()));
                    }
                    Expr::Unary(op, inner) => {
                        if matches!(op, UnaryOperator::Negative)
                            && matches!(inner.as_ref(), Expr::Literal(Literal::Numeric(_)))
                        {
                            return None;
                        }
                        let emit_op = match op {
                            UnaryOperator::Positive => None,
                            UnaryOperator::Negative => Some(CheckOp::UnaryNeg),
                            UnaryOperator::Not => Some(CheckOp::UnaryNot),
                            UnaryOperator::BitwiseNot => Some(CheckOp::BitNot),
                        };
                        if let Some(op) = emit_op {
                            stack.push(CompileTask::Emit(op));
                        }
                        stack.push(CompileTask::Visit(inner.as_ref()));
                    }
                    Expr::Binary(lhs, op, rhs) => {
                        if matches!(op, Operator::Is | Operator::IsNot) {
                            if let Some(is_true_literal) = check_truth_test_rhs(rhs.as_ref()) {
                                let is_not = matches!(op, Operator::IsNot);
                                stack.push(CompileTask::Emit(CheckOp::IsTrue {
                                    null_value: is_not,
                                    invert: is_not == is_true_literal,
                                }));
                                stack.push(CompileTask::Visit(lhs.as_ref()));
                                continue;
                            }
                        }
                        let emit_op = match op {
                            Operator::And => CheckOp::And,
                            Operator::Or => CheckOp::Or,
                            Operator::Add => CheckOp::Arith(CheckArithOp::Add),
                            Operator::Subtract => CheckOp::Arith(CheckArithOp::Sub),
                            Operator::Multiply => CheckOp::Arith(CheckArithOp::Mul),
                            Operator::Divide => CheckOp::Arith(CheckArithOp::Div),
                            Operator::Modulus => CheckOp::Arith(CheckArithOp::Rem),
                            Operator::BitwiseAnd => CheckOp::Arith(CheckArithOp::BitAnd),
                            Operator::BitwiseOr => CheckOp::Arith(CheckArithOp::BitOr),
                            Operator::LeftShift => CheckOp::Arith(CheckArithOp::Shl),
                            Operator::RightShift => CheckOp::Arith(CheckArithOp::Shr),
                            Operator::Equals
                            | Operator::NotEquals
                            | Operator::Less
                            | Operator::LessEquals
                            | Operator::Greater
                            | Operator::GreaterEquals
                            | Operator::Is
                            | Operator::IsNot => {
                                let cmp_op = match op {
                                    Operator::Equals => CheckCmpOp::Eq,
                                    Operator::NotEquals => CheckCmpOp::Ne,
                                    Operator::Less => CheckCmpOp::Lt,
                                    Operator::LessEquals => CheckCmpOp::Le,
                                    Operator::Greater => CheckCmpOp::Gt,
                                    Operator::GreaterEquals => CheckCmpOp::Ge,
                                    Operator::Is => CheckCmpOp::Is,
                                    Operator::IsNot => CheckCmpOp::IsNot,
                                    _ => return None,
                                };
                                let lhs_aff = check_expr_affinity(lhs.as_ref(), table);
                                let rhs_aff = check_expr_affinity(rhs.as_ref(), table);
                                let affinity = comparison_affinity(lhs_aff, rhs_aff, None, None);
                                let collation = check_expr_collation(lhs.as_ref(), table)
                                    .or_else(|| check_expr_collation(rhs.as_ref(), table))
                                    .unwrap_or(CollationSeq::Binary);
                                if matches!(collation, CollationSeq::Custom(_)) {
                                    return None;
                                }
                                CheckOp::Cmp {
                                    op: cmp_op,
                                    affinity,
                                    collation,
                                }
                            }
                            _ => return None,
                        };
                        stack.push(CompileTask::Emit(emit_op));
                        stack.push(CompileTask::Visit(rhs.as_ref()));
                        stack.push(CompileTask::Visit(lhs.as_ref()));
                    }
                    Expr::Between {
                        lhs,
                        not,
                        start,
                        end,
                    } => {
                        let lhs_aff = check_expr_affinity(lhs.as_ref(), table);
                        let start_aff = check_expr_affinity(start.as_ref(), table);
                        let end_aff = check_expr_affinity(end.as_ref(), table);
                        let affinity_lo = comparison_affinity(lhs_aff, start_aff, None, None);
                        let affinity_hi = comparison_affinity(lhs_aff, end_aff, None, None);
                        let lhs_coll = check_expr_collation(lhs.as_ref(), table);
                        let collation_lo = lhs_coll
                            .or_else(|| check_expr_collation(start.as_ref(), table))
                            .unwrap_or(CollationSeq::Binary);
                        let collation_hi = lhs_coll
                            .or_else(|| check_expr_collation(end.as_ref(), table))
                            .unwrap_or(CollationSeq::Binary);
                        if matches!(collation_lo, CollationSeq::Custom(_))
                            || matches!(collation_hi, CollationSeq::Custom(_))
                        {
                            return None;
                        }
                        stack.push(CompileTask::Emit(CheckOp::Between {
                            not: *not,
                            affinity_lo,
                            collation_lo,
                            affinity_hi,
                            collation_hi,
                        }));
                        stack.push(CompileTask::Visit(end.as_ref()));
                        stack.push(CompileTask::Visit(start.as_ref()));
                        stack.push(CompileTask::Visit(lhs.as_ref()));
                    }
                    Expr::InList { lhs, not, rhs } => {
                        let lhs_affinity = check_expr_affinity(lhs.as_ref(), table);
                        let collation = check_expr_collation(lhs.as_ref(), table)
                            .unwrap_or(CollationSeq::Binary);
                        if matches!(collation, CollationSeq::Custom(_)) {
                            return None;
                        }
                        stack.push(CompileTask::Emit(CheckOp::InList {
                            not: *not,
                            count: rhs.len(),
                            lhs_affinity,
                            collation,
                        }));
                        for item in rhs.iter().rev() {
                            stack.push(CompileTask::Visit(item.as_ref()));
                        }
                        stack.push(CompileTask::Visit(lhs.as_ref()));
                    }
                    _ => return None,
                }
            }
        }
    }

    Some(CompiledCheck { error_desc, ops })
}

fn convert_for_check_cmp(val: &Value, affinity: Affinity, digits: FpDigits) -> Value {
    if matches!(affinity, Affinity::None | Affinity::Blob) {
        return val.clone();
    }
    match affinity.convert_for_compare(val, digits) {
        Some(either::Either::Left(vref)) => vref.to_owned().unwrap_or_else(|_| val.clone()),
        Some(either::Either::Right(owned)) => owned,
        None => val.clone(),
    }
}

fn eval_check_cmp(
    lhs: &Value,
    rhs: &Value,
    op: CheckCmpOp,
    affinity: Affinity,
    collation: CollationSeq,
    digits: FpDigits,
) -> Value {
    match op {
        CheckCmpOp::Is | CheckCmpOp::IsNot => {
            let eq = match (lhs, rhs) {
                (Value::Null, Value::Null) => true,
                (Value::Null, _) | (_, Value::Null) => false,
                _ => {
                    let l = convert_for_check_cmp(lhs, affinity, digits);
                    let r = convert_for_check_cmp(rhs, affinity, digits);
                    compare_immutable_single(&l, &r, collation) == Ordering::Equal
                }
            };
            let matched = if matches!(op, CheckCmpOp::Is) {
                eq
            } else {
                !eq
            };
            Value::from_i64(if matched { 1 } else { 0 })
        }
        _ => {
            if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
                return Value::Null;
            }
            let l = convert_for_check_cmp(lhs, affinity, digits);
            let r = convert_for_check_cmp(rhs, affinity, digits);
            let ord = compare_immutable_single(&l, &r, collation);
            let matched = match op {
                CheckCmpOp::Eq => ord == Ordering::Equal,
                CheckCmpOp::Ne => ord != Ordering::Equal,
                CheckCmpOp::Lt => ord == Ordering::Less,
                CheckCmpOp::Le => ord != Ordering::Greater,
                CheckCmpOp::Gt => ord == Ordering::Greater,
                CheckCmpOp::Ge => ord != Ordering::Less,
                CheckCmpOp::Is | CheckCmpOp::IsNot => false,
            };
            Value::from_i64(if matched { 1 } else { 0 })
        }
    }
}

/// Evaluates a compiled `CHECK` constraint against one row. Returns `Ok(true)` if the constraint
/// passes (`NULL` or truthy per SQLite `CHECK` semantics), `Ok(false)` if it fails.
fn eval_compiled_check(
    check: &CompiledCheck,
    rowid: i64,
    row_values: &[Value],
    digits: FpDigits,
    eval_stack: &mut Vec<Value>,
) -> Result<bool> {
    eval_stack.clear();
    let stack_underflow =
        || LimboError::InternalError("bulk insert CHECK evaluator stack underflow".into());

    for op in &check.ops {
        match op {
            CheckOp::PushConst(v) => eval_stack.push(v.clone()),
            CheckOp::PushCol(idx) => {
                let val = row_values.get(*idx).ok_or_else(|| {
                    LimboError::InternalError("bulk insert CHECK column index out of bounds".into())
                })?;
                eval_stack.push(val.clone());
            }
            CheckOp::PushRowId => eval_stack.push(Value::from_i64(rowid)),
            CheckOp::UnaryNeg => {
                let v = eval_stack.pop().ok_or_else(stack_underflow)?;
                eval_stack.push(Value::from_i64(0).exec_subtract(&v));
            }
            CheckOp::UnaryNot => {
                let v = eval_stack.pop().ok_or_else(stack_underflow)?;
                eval_stack.push(v.exec_boolean_not());
            }
            CheckOp::BitNot => {
                let v = eval_stack.pop().ok_or_else(stack_underflow)?;
                eval_stack.push(v.exec_bit_not());
            }
            CheckOp::IsNull => {
                let v = eval_stack.pop().ok_or_else(stack_underflow)?;
                eval_stack.push(Value::from_i64(if matches!(v, Value::Null) {
                    1
                } else {
                    0
                }));
            }
            CheckOp::NotNull => {
                let v = eval_stack.pop().ok_or_else(stack_underflow)?;
                eval_stack.push(Value::from_i64(if matches!(v, Value::Null) {
                    0
                } else {
                    1
                }));
            }
            CheckOp::IsTrue { null_value, invert } => {
                let v = eval_stack.pop().ok_or_else(stack_underflow)?;
                let res = match crate::numeric::Numeric::from_value(&v).map(|n| n.to_bool()) {
                    None => i64::from(*null_value),
                    Some(is_truthy) => i64::from(if *invert { !is_truthy } else { is_truthy }),
                };
                eval_stack.push(Value::from_i64(res));
            }
            CheckOp::Cmp {
                op,
                affinity,
                collation,
            } => {
                let rhs = eval_stack.pop().ok_or_else(stack_underflow)?;
                let lhs = eval_stack.pop().ok_or_else(stack_underflow)?;
                eval_stack.push(eval_check_cmp(
                    &lhs, &rhs, *op, *affinity, *collation, digits,
                ));
            }
            CheckOp::And => {
                let rhs = eval_stack.pop().ok_or_else(stack_underflow)?;
                let lhs = eval_stack.pop().ok_or_else(stack_underflow)?;
                eval_stack.push(lhs.exec_and(&rhs));
            }
            CheckOp::Or => {
                let rhs = eval_stack.pop().ok_or_else(stack_underflow)?;
                let lhs = eval_stack.pop().ok_or_else(stack_underflow)?;
                eval_stack.push(lhs.exec_or(&rhs));
            }
            CheckOp::Arith(arith) => {
                let rhs = eval_stack.pop().ok_or_else(stack_underflow)?;
                let lhs = eval_stack.pop().ok_or_else(stack_underflow)?;
                let res = match arith {
                    CheckArithOp::Add => lhs.exec_add(&rhs),
                    CheckArithOp::Sub => lhs.exec_subtract(&rhs),
                    CheckArithOp::Mul => lhs.exec_multiply(&rhs),
                    CheckArithOp::Div => lhs.exec_divide(&rhs),
                    CheckArithOp::Rem => lhs.exec_remainder(&rhs),
                    CheckArithOp::BitAnd => lhs.exec_bit_and(&rhs),
                    CheckArithOp::BitOr => lhs.exec_bit_or(&rhs),
                    CheckArithOp::Shl => lhs.exec_shift_left(&rhs),
                    CheckArithOp::Shr => lhs.exec_shift_right(&rhs),
                };
                eval_stack.push(res);
            }
            CheckOp::Between {
                not,
                affinity_lo,
                collation_lo,
                affinity_hi,
                collation_hi,
            } => {
                let hi = eval_stack.pop().ok_or_else(stack_underflow)?;
                let lo = eval_stack.pop().ok_or_else(stack_underflow)?;
                let lhs = eval_stack.pop().ok_or_else(stack_underflow)?;
                let ge = eval_check_cmp(
                    &lhs,
                    &lo,
                    CheckCmpOp::Ge,
                    *affinity_lo,
                    *collation_lo,
                    digits,
                );
                let le = eval_check_cmp(
                    &lhs,
                    &hi,
                    CheckCmpOp::Le,
                    *affinity_hi,
                    *collation_hi,
                    digits,
                );
                let inside = ge.exec_and(&le);
                let res = if *not {
                    inside.exec_boolean_not()
                } else {
                    inside
                };
                eval_stack.push(res);
            }
            CheckOp::InList {
                not,
                count,
                lhs_affinity,
                collation,
            } => {
                let split_at = eval_stack
                    .len()
                    .checked_sub(*count)
                    .ok_or_else(stack_underflow)?;
                let items: Vec<Value> = eval_stack.drain(split_at..).collect();
                let lhs = eval_stack.pop().ok_or_else(stack_underflow)?;
                let result = if items.is_empty() {
                    Value::from_i64(if *not { 1 } else { 0 })
                } else if matches!(lhs, Value::Null) {
                    Value::Null
                } else {
                    let mut saw_null = false;
                    let mut matched = false;
                    for item in &items {
                        if matches!(item, Value::Null) {
                            saw_null = true;
                            continue;
                        }
                        let eq = eval_check_cmp(
                            &lhs,
                            item,
                            CheckCmpOp::Eq,
                            *lhs_affinity,
                            *collation,
                            digits,
                        );
                        if eq.exec_if(false, false) {
                            matched = true;
                            break;
                        }
                    }
                    if matched {
                        Value::from_i64(if *not { 0 } else { 1 })
                    } else if saw_null {
                        Value::Null
                    } else {
                        Value::from_i64(if *not { 1 } else { 0 })
                    }
                };
                eval_stack.push(result);
            }
        }
    }

    let final_val = eval_stack.pop().ok_or_else(stack_underflow)?;
    if matches!(final_val, Value::Null) {
        return Ok(true);
    }
    Ok(final_val.exec_if(false, false))
}

// --- Fail-closed eligibility analysis ---

fn conflict_is_default_abort(conflict: Option<ResolveType>) -> bool {
    matches!(conflict, None | Some(ResolveType::Abort))
}

fn fk_key_places(fk: &ResolvedFkRef) -> Option<Vec<usize>> {
    let Some(index) = &fk.parent_unique_index else {
        return Some((0..fk.parent_cols.len()).collect());
    };
    let mut places = Vec::new();
    places.try_reserve_exact(index.columns.len()).ok()?;
    for column in &index.columns {
        let pos = fk
            .parent_cols
            .iter()
            .position(|name| name.eq_ignore_ascii_case(&column.name))?;
        places.push(pos);
    }
    Some(places)
}

/// Inputs for fail-closed bulk-insert eligibility analysis.
pub(crate) struct BulkEligibilityContext<'a> {
    pub table: &'a Arc<BTreeTable>,
    pub schema: &'a Schema,
    pub temp_schema: Option<&'a Schema>,
    pub database_id: usize,
    pub connection: &'a Connection,
    pub on_conflict: Option<ResolveType>,
    pub columns: &'a [&'a str],
    pub cdc_active: bool,
    pub is_subprogram: bool,
}

/// Fail-closed eligibility guard shared by SQL `INSERT ... VALUES` and
/// [`Connection::bulk_insert_rows`].
///
/// `ctx.columns`: empty slice means omitted column list (map all storable columns in declaration
/// order); non-empty slice names target columns (already validated for existence by the caller
/// or validated here).
pub(crate) fn analyze_eligibility(ctx: &BulkEligibilityContext<'_>) -> Result<BulkEligibility> {
    let table = ctx.table;
    let schema = ctx.schema;
    let temp_schema = ctx.temp_schema;
    let database_id = ctx.database_id;
    let connection = ctx.connection;
    let on_conflict = ctx.on_conflict;
    let columns = ctx.columns;
    let cdc_active = ctx.cdc_active;
    let is_subprogram = ctx.is_subprogram;

    if is_subprogram || cdc_active || !conflict_is_default_abort(on_conflict) {
        return Ok(BulkEligibility::Ineligible);
    }
    if !table.has_rowid || table.has_autoincrement || table.is_strict || table.has_virtual_columns {
        return Ok(BulkEligibility::Ineligible);
    }
    if !conflict_is_default_abort(table.rowid_alias_conflict_clause) {
        return Ok(BulkEligibility::Ineligible);
    }
    if table
        .unique_sets
        .iter()
        .any(|u| !conflict_is_default_abort(u.conflict_clause))
    {
        return Ok(BulkEligibility::Ineligible);
    }
    if !schema
        .get_dependent_materialized_views(&table.name)
        .is_empty()
    {
        return Ok(BulkEligibility::Ineligible);
    }
    if schema.get_triggers_for_table(&table.name).next().is_some() {
        return Ok(BulkEligibility::Ineligible);
    }
    if database_id != TEMP_DB_ID {
        if let Some(temp) = temp_schema {
            let has_temp_trigger = temp.get_triggers_for_table(&table.name).any(|trigger| {
                match trigger.target_database_id {
                    Some(target_db) => target_db == database_id,
                    None => temp.get_table(&trigger.table_name).is_none(),
                }
            });
            if has_temp_trigger {
                return Ok(BulkEligibility::Ineligible);
            }
        }
    }
    if database_id == MAIN_DB_ID && connection.db.skipping.column_of(table.root_page).is_some() {
        return Ok(BulkEligibility::Ineligible);
    }

    for col in table.columns() {
        if col.is_generated()
            || col.dropped()
            || col.hidden()
            || col.is_array()
            || !conflict_is_default_abort(col.notnull_conflict_clause)
        {
            return Ok(BulkEligibility::Ineligible);
        }
        if schema.get_type_def(&col.ty_str, false).is_some() {
            return Ok(BulkEligibility::Ineligible);
        }
        if schema
            .resolve_type(&col.ty_str, false)
            .ok()
            .flatten()
            .is_some()
        {
            return Ok(BulkEligibility::Ineligible);
        }
    }

    let indices: Vec<Arc<Index>> = schema.get_indices(&table.name).cloned().collect();
    for idx in &indices {
        if idx.where_clause.is_some()
            || idx.index_method.is_some()
            || idx.state != IndexState::Public
            || !idx.has_rowid
            || !conflict_is_default_abort(idx.on_conflict)
            || idx.columns.is_empty()
        {
            return Ok(BulkEligibility::Ineligible);
        }
        for ic in &idx.columns {
            if ic.expr.is_some() {
                return Ok(BulkEligibility::Ineligible);
            }
            let Some(tcol) = table.columns().get(ic.pos_in_table) else {
                return Ok(BulkEligibility::Ineligible);
            };
            let eff_coll = ic.collation.unwrap_or_else(|| tcol.collation());
            if matches!(eff_coll, CollationSeq::Custom(_)) {
                return Ok(BulkEligibility::Ineligible);
            }
        }
    }

    let mut planned_fks = Vec::new();
    if connection.foreign_keys_enabled() {
        if schema.any_resolved_fks_referencing(&table.name) {
            return Ok(BulkEligibility::Ineligible);
        }
        let child_fks = schema.resolved_fks_for_child(&table.name)?;
        for fk in child_fks {
            if fk.fk.parent_table.eq_ignore_ascii_case(&table.name) {
                return Ok(BulkEligibility::Ineligible);
            }
            if fk.child_pos.len() != fk.parent_cols.len()
                || fk.child_pos.iter().any(|pos| *pos >= table.columns().len())
            {
                return Ok(BulkEligibility::Ineligible);
            }
            let Some(parent_table) = schema.get_btree_table(&fk.fk.parent_table) else {
                return Ok(BulkEligibility::Ineligible);
            };
            let Some(key_places) = fk_key_places(&fk) else {
                return Ok(BulkEligibility::Ineligible);
            };
            if fk.parent_uses_rowid {
                if !parent_table.has_rowid || fk.child_pos.len() != 1 {
                    return Ok(BulkEligibility::Ineligible);
                }
                planned_fks.push(PlannedChildFk {
                    parent_table,
                    parent_index: None,
                    child_col_positions: fk.child_pos.to_vec(),
                    key_places,
                    parent_uses_rowid: true,
                    parent_affinities: Vec::new(),
                    deferred: fk.fk.deferred,
                });
            } else {
                let Some(parent_index) = fk.parent_unique_index.clone() else {
                    return Ok(BulkEligibility::Ineligible);
                };
                if parent_index.where_clause.is_some()
                    || parent_index.index_method.is_some()
                    || parent_index.state != IndexState::Public
                    || parent_index.columns.len() != fk.child_pos.len()
                {
                    return Ok(BulkEligibility::Ineligible);
                }
                let mut parent_affinities = Vec::new();
                parent_affinities
                    .try_reserve_exact(parent_index.columns.len())
                    .map_err(|_| LimboError::OutOfMemory)?;
                for ic in &parent_index.columns {
                    if ic.expr.is_some() {
                        return Ok(BulkEligibility::Ineligible);
                    }
                    let Some(pcol) = parent_table.columns().get(ic.pos_in_table) else {
                        return Ok(BulkEligibility::Ineligible);
                    };
                    parent_affinities.push(pcol.affinity());
                }
                planned_fks.push(PlannedChildFk {
                    parent_table,
                    parent_index: Some(parent_index),
                    child_col_positions: fk.child_pos.to_vec(),
                    key_places,
                    parent_uses_rowid: false,
                    parent_affinities,
                    deferred: fk.fk.deferred,
                });
            }
        }
    }

    let mut checks = Vec::new();
    checks
        .try_reserve_exact(table.check_constraints.len())
        .map_err(|_| LimboError::OutOfMemory)?;
    for check in &table.check_constraints {
        let Some(compiled) = compile_check_constraint(check, table) else {
            return Ok(BulkEligibility::Ineligible);
        };
        checks.push(compiled);
    }

    let forbids_null_rowid_alias = table.pk_layout.forbids_null_rowid_alias();
    let table_cols = table.columns();
    let mut col_specs = Vec::new();
    col_specs
        .try_reserve_exact(table_cols.len())
        .map_err(|_| LimboError::OutOfMemory)?;
    for col in table_cols {
        let Some(name) = col.name.clone() else {
            return Ok(BulkEligibility::Ineligible);
        };
        col_specs.push(BulkColumnSpec {
            name,
            affinity: col.affinity(),
            notnull: col.notnull(),
            is_rowid_alias: col.is_rowid_alias(),
            input_idx: None,
            default_value: Value::Null,
        });
    }

    let mut rowid_input = BulkRowidInput::Auto;
    let input_width: usize;

    if columns.is_empty() {
        input_width = table_cols.len();
        for (i, (col, spec)) in table_cols.iter().zip(col_specs.iter_mut()).enumerate() {
            if col.is_rowid_alias() {
                rowid_input = BulkRowidInput::RowidAlias {
                    col_name: spec.name.clone(),
                    input_idx: Some(i),
                    default_value: Value::Null,
                    forbids_null: forbids_null_rowid_alias && col.notnull(),
                };
            } else {
                spec.input_idx = Some(i);
            }
        }
    } else {
        input_width = columns.len();
        let mut rowid_assigned = false;
        for (input_idx, raw_name) in columns.iter().enumerate() {
            let norm = normalize_ident(raw_name);
            if let Some((col_idx, col)) = table.get_column(&norm) {
                if col.is_rowid_alias() {
                    if rowid_assigned {
                        return Ok(BulkEligibility::Ineligible);
                    }
                    rowid_assigned = true;
                    let col_name = col.name.clone().unwrap_or(norm);
                    rowid_input = BulkRowidInput::RowidAlias {
                        col_name,
                        input_idx: Some(input_idx),
                        default_value: Value::Null,
                        forbids_null: forbids_null_rowid_alias && col.notnull(),
                    };
                } else {
                    let Some(spec) = col_specs.get_mut(col_idx) else {
                        return Ok(BulkEligibility::Ineligible);
                    };
                    if spec.input_idx.is_some() {
                        // Duplicate column name in INSERT column list: fail closed to VDBE.
                        return Ok(BulkEligibility::Ineligible);
                    }
                    spec.input_idx = Some(input_idx);
                }
            } else if ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&norm)) {
                if rowid_assigned {
                    return Ok(BulkEligibility::Ineligible);
                }
                rowid_assigned = true;
                if let Some(alias_col) = table_cols.iter().find(|c| c.is_rowid_alias()) {
                    let col_name = alias_col.name.clone().unwrap_or(norm);
                    rowid_input = BulkRowidInput::RowidAlias {
                        col_name,
                        input_idx: Some(input_idx),
                        default_value: Value::Null,
                        forbids_null: forbids_null_rowid_alias && alias_col.notnull(),
                    };
                } else {
                    rowid_input = BulkRowidInput::ExplicitRowid { input_idx };
                }
            } else {
                // Unknown column name: let caller report parse error cleanly.
                return Ok(BulkEligibility::Ineligible);
            }
        }

        // In SQLite (`!forbids_null_rowid_alias`), an omitted INTEGER PRIMARY KEY rowid alias
        // ignores its DEFAULT clause and uses automatic rowid allocation (`BulkRowidInput::Auto`).
        // In PostgreSQL (`forbids_null_rowid_alias`), an omitted NOT NULL rowid-alias PK evaluates
        // its DEFAULT (failing closed on volatile defaults) and rejects NULL.
        if !rowid_assigned && forbids_null_rowid_alias {
            if let Some(alias_col) = table_cols
                .iter()
                .find(|c| c.is_rowid_alias() && c.notnull())
            {
                let default_value = match alias_col.default.as_deref() {
                    Some(expr) => match eval_pure_constant_expr(expr) {
                        Some(v) => v,
                        None => return Ok(BulkEligibility::Ineligible),
                    },
                    None => Value::Null,
                };
                let col_name = alias_col
                    .name
                    .clone()
                    .unwrap_or_else(|| "rowid".to_string());
                rowid_input = BulkRowidInput::RowidAlias {
                    col_name,
                    input_idx: None,
                    default_value,
                    forbids_null: true,
                };
            }
        }
    }

    // Evaluate constant defaults for omitted regular columns; fail closed on volatile defaults.
    for (col, spec) in table_cols.iter().zip(col_specs.iter_mut()) {
        if spec.input_idx.is_some() || spec.is_rowid_alias {
            continue;
        }
        if let Some(default_expr) = col.default.as_deref() {
            let Some(val) = eval_pure_constant_expr(default_expr) else {
                return Ok(BulkEligibility::Ineligible);
            };
            spec.default_value = val;
        }
    }

    Ok(BulkEligibility::Eligible(BulkInsertPlan {
        table: Arc::clone(table),
        database_id,
        columns: col_specs,
        rowid_input,
        indices,
        child_fks: planned_fks,
        checks,
        input_width,
    }))
}

/// Emits cursor opens (`OpenWrite` for table + secondary indexes, `OpenRead` for child FK
/// parents), `Insn::BulkInsert`, and cursor closes into `program`.
pub(crate) fn emit_bulk_insert_program_body(
    program: &mut ProgramBuilder,
    plan: BulkInsertPlan,
    source: BulkBatchSource,
    fk_check_mode: FkCheckMode,
) -> Result<()> {
    let database_id = plan.database_id;
    let table_cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(Arc::clone(&plan.table)));
    program.emit_insn(Insn::OpenWrite {
        cursor_id: table_cursor_id,
        root_page: RegisterOrLiteral::Literal(plan.table.root_page),
        db: database_id,
    });

    let mut index_specs = Vec::new();
    index_specs
        .try_reserve_exact(plan.indices.len())
        .map_err(|_| LimboError::OutOfMemory)?;
    for (idx_rank, idx) in plan.indices.iter().enumerate() {
        let physical = Arc::new(idx.physical_index(&plan.table)?);
        let idx_cursor_id = program.alloc_cursor_index(None, &physical)?;
        program.emit_insn(Insn::OpenWrite {
            cursor_id: idx_cursor_id,
            root_page: RegisterOrLiteral::Literal(idx.root_page),
            db: database_id,
        });
        let col_positions: Vec<usize> = idx.columns.iter().map(|c| c.pos_in_table).collect();
        let index_info = Arc::new(IndexInfo::new_from_index(&physical)?);
        let unique_err_desc = crate::translate::insert::format_unique_violation_desc(
            plan.table.name.as_str(),
            idx.as_ref(),
        );
        // PrimaryKey is rank 0 (matching translate/insert.rs build_constraints_to_check);
        // secondary indexes follow in schema order at ranks 1..=K.
        let constraint_rank = idx_rank
            .checked_add(1)
            .ok_or_else(|| LimboError::InternalError("index constraint rank overflow".into()))?;
        index_specs.push(BulkIndexSpec {
            cursor_id: idx_cursor_id,
            unique: idx.unique,
            col_positions,
            index_info,
            unique_err_desc,
            constraint_rank,
        });
    }

    let mut child_fk_specs = Vec::new();
    child_fk_specs
        .try_reserve_exact(plan.child_fks.len())
        .map_err(|_| LimboError::OutOfMemory)?;
    for fk in plan.child_fks {
        let parent_cursor_id = if fk.parent_uses_rowid {
            let cid = program.alloc_cursor_id(CursorType::BTreeTable(Arc::clone(&fk.parent_table)));
            program.emit_insn(Insn::OpenRead {
                cursor_id: cid,
                root_page: fk.parent_table.root_page,
                db: database_id,
            });
            cid
        } else {
            let parent_index = fk.parent_index.ok_or_else(|| {
                LimboError::InternalError("FK parent unique index missing".into())
            })?;
            let physical = Arc::new(parent_index.physical_index(&fk.parent_table)?);
            let cid = program.alloc_cursor_index(None, &physical)?;
            program.emit_insn(Insn::OpenRead {
                cursor_id: cid,
                root_page: parent_index.root_page,
                db: database_id,
            });
            cid
        };
        child_fk_specs.push(BulkChildFkSpec {
            parent_cursor_id,
            child_col_positions: fk.child_col_positions,
            key_places: fk.key_places,
            parent_uses_rowid: fk.parent_uses_rowid,
            parent_affinities: fk.parent_affinities,
            deferred: fk.deferred,
        });
    }

    let close_cursors: Vec<CursorID> = std::iter::once(table_cursor_id)
        .chain(index_specs.iter().map(|s| s.cursor_id))
        .chain(child_fk_specs.iter().map(|f| f.parent_cursor_id))
        .collect();

    program.emit_insn(Insn::BulkInsert {
        data: Box::new(BulkInsertData {
            database_id,
            table_cursor_id,
            table_name: plan.table.name.clone(),
            columns: plan.columns,
            rowid_input: plan.rowid_input,
            indices: index_specs,
            child_fks: child_fk_specs,
            checks: plan.checks,
            fk_check_mode,
            source,
        }),
    });

    for cursor_id in close_cursors {
        program.emit_insn(Insn::Close { cursor_id });
    }

    program.set_multi_write(true);
    program.set_may_abort(true);
    Ok(())
}

// --- Lowest-row-index violation tracking ---

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum ViolationPhase {
    /// Explicit rowid `NOT NULL` / `datatype mismatch` or column `NOT NULL`.
    NotNullOrDatatype,
    /// `CHECK` constraint failure.
    Check,
    /// `PRIMARY KEY` (rank 0) or secondary `UNIQUE` index (rank 1..=K).
    Unique(usize),
    /// Immediate child `FOREIGN KEY` violation (participates in `FkCheckMode::PerRow`).
    ForeignKey,
}

#[derive(Debug)]
struct EarliestViolation {
    row_idx: usize,
    phase: ViolationPhase,
    error: LimboError,
}

impl EarliestViolation {
    fn key(&self) -> (usize, ViolationPhase) {
        (self.row_idx, self.phase)
    }

    fn record(slot: &mut Option<Self>, row_idx: usize, phase: ViolationPhase, error: LimboError) {
        let should_replace = match slot {
            None => true,
            Some(existing) => (row_idx, phase) < existing.key(),
        };
        if should_replace {
            *slot = Some(Self {
                row_idx,
                phase,
                error,
            });
        }
    }
}

// --- Resumable VDBE execution state machine ---

#[derive(Debug, Clone, Copy)]
enum MaxRowidStep {
    Start,
    SeekLast { init_mvcc_allocator: bool },
    ReadMax { init_mvcc_allocator: bool },
}

#[derive(Debug, Clone, Copy)]
enum WriteStep {
    Seek,
    Insert,
}

#[derive(Debug, Clone, Copy)]
enum ConflictProbeStage {
    Table { pos: usize },
    Index { idx_pos: usize, entry_pos: usize },
    ForeignKey { fk_pos: usize, row_idx: usize },
    Done,
}

#[derive(Debug, Clone, Copy)]
enum BulkExecPhase {
    Init,
    FetchInitialMaxRowid(MaxRowidStep),
    PrepareAndSort,
    AssignRandomRowid {
        row_idx: usize,
        attempts: u32,
        candidate: Option<i64>,
    },
    ApplyTable {
        pos: usize,
        step: WriteStep,
    },
    ApplyIndex {
        idx_pos: usize,
        entry_pos: usize,
        step: WriteStep,
    },
    CheckFks {
        fk_pos: usize,
        row_idx: usize,
        deferred_delta: isize,
    },
    ProbeConflict(ConflictProbeStage),
    Finalize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AutoRowidSource {
    Unprobed,
    DialectNextRowid,
    MvccAllocator,
    TableMax,
}

enum AutoRowidOutcome {
    Assigned(i64),
    Paused,
}

#[derive(Debug)]
pub(crate) struct OpBulkInsertState {
    table_cursor_id: CursorID,
    phase: BulkExecPhase,
    skip_installs: u64,
    num_rows: usize,
    num_cols: usize,
    /// Flat row-major evaluated column values (`num_rows * num_cols`). Rowid-alias slots stay
    /// `Value::Null` (matching SQLite on-disk table records); actual rowids live in `rowids`.
    values: Vec<Value>,
    /// Raw evaluated rowid inputs before Stage 1 assignment (`None` if `BulkRowidInput::Auto`).
    raw_rowids: Vec<Value>,
    /// Assigned rowids in arrival order `0..active_len`.
    rowids: Vec<i64>,
    /// Running max rowid discovered from the table cursor when auto-generating rowids.
    running_max: Option<i64>,
    /// Auto-rowid allocation backend probed lazily on the first row needing an auto rowid.
    auto_rowid_source: AutoRowidSource,
    /// Prefix length `0..active_len` still eligible to participate in Stage 2 checks.
    active_len: usize,
    /// Sorted row indices (`0..active_len`) for table insertion (ascending `rowid`).
    table_order: Vec<usize>,
    /// Sorted row indices (`0..active_len`) per secondary index.
    index_orders: Vec<Vec<usize>>,
    /// Lowest `(row_idx, phase)` constraint violation observed so far.
    earliest: Option<EarliestViolation>,
    /// Reusable register holding the serialized table or index record across I/O yields.
    record_reg: Register,
    /// Reusable register holding prefix/probe records across I/O yields.
    probe_reg: Register,
    /// Reusable stack for `CHECK` expression evaluation.
    check_stack: Vec<Value>,
    /// Scratch buffer for row values when building table/index/FK records.
    scratch_vals: Vec<Value>,
    /// Row index where Stage 1 paused to probe auto-rowid source or resolve a random rowid.
    stage1_resume_row: usize,
    /// Tracks whether `MvCursor::start_new_rowid()` currently holds the allocator lock.
    holding_mvcc_rowid_lock: bool,
}

impl OpBulkInsertState {
    pub(crate) fn new(table_cursor_id: CursorID) -> Self {
        Self {
            table_cursor_id,
            phase: BulkExecPhase::Init,
            skip_installs: 0,
            num_rows: 0,
            num_cols: 0,
            values: Vec::new(),
            raw_rowids: Vec::new(),
            rowids: Vec::new(),
            running_max: None,
            auto_rowid_source: AutoRowidSource::Unprobed,
            active_len: 0,
            table_order: Vec::new(),
            index_orders: Vec::new(),
            earliest: None,
            record_reg: Register::Value(Value::Null),
            probe_reg: Register::Value(Value::Null),
            check_stack: Vec::new(),
            scratch_vals: Vec::new(),
            stage1_resume_row: 0,
            holding_mvcc_rowid_lock: false,
        }
    }

    pub(crate) fn step(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
    ) -> Result<IOResult<()>> {
        let res = self.step_inner(program, state, data);
        if res.is_err() && self.holding_mvcc_rowid_lock {
            self.release_mvcc_rowid_lock(state, data.table_cursor_id);
        }
        res
    }

    pub(crate) fn release_mvcc_rowid_lock_from_cursors(
        &mut self,
        cursors: &mut [Option<crate::types::Cursor>],
    ) {
        if !self.holding_mvcc_rowid_lock {
            return;
        }
        if let Some(Some(cursor)) = cursors.get_mut(self.table_cursor_id) {
            let btree = cursor.as_btree_mut() as &mut dyn Any;
            if let Some(mvcc_cursor) = btree.downcast_mut::<MvCursor>() {
                mvcc_cursor.end_new_rowid();
            }
        }
        self.holding_mvcc_rowid_lock = false;
    }

    fn release_mvcc_rowid_lock(&mut self, state: &mut ProgramState, _table_cursor_id: CursorID) {
        self.release_mvcc_rowid_lock_from_cursors(&mut state.cursors);
    }

    fn check_interrupted(program: &Program) -> Result<()> {
        if program.connection.is_interrupted() {
            return Err(LimboError::Interrupt);
        }
        Ok(())
    }

    fn row_slice(&self, row_idx: usize) -> Result<&[Value]> {
        let start = row_idx
            .checked_mul(self.num_cols)
            .ok_or_else(|| LimboError::InternalError("bulk insert row offset overflow".into()))?;
        let end = start
            .checked_add(self.num_cols)
            .ok_or_else(|| LimboError::InternalError("bulk insert row end overflow".into()))?;
        self.values
            .get(start..end)
            .ok_or_else(|| LimboError::InternalError("bulk insert row slice out of bounds".into()))
    }

    fn row_slice_mut(&mut self, row_idx: usize) -> Result<&mut [Value]> {
        let start = row_idx
            .checked_mul(self.num_cols)
            .ok_or_else(|| LimboError::InternalError("bulk insert row offset overflow".into()))?;
        let end = start
            .checked_add(self.num_cols)
            .ok_or_else(|| LimboError::InternalError("bulk insert row end overflow".into()))?;
        self.values
            .get_mut(start..end)
            .ok_or_else(|| LimboError::InternalError("bulk insert row slice out of bounds".into()))
    }

    fn index_col_value(&self, row_idx: usize, col_pos: usize, data: &BulkInsertData) -> Value {
        if let Some(col_spec) = data.columns.get(col_pos) {
            if col_spec.is_rowid_alias {
                return self
                    .rowids
                    .get(row_idx)
                    .copied()
                    .map(Value::from_i64)
                    .unwrap_or(Value::Null);
            }
        }
        row_idx
            .checked_mul(self.num_cols)
            .and_then(|base| base.checked_add(col_pos))
            .and_then(|idx| self.values.get(idx))
            .cloned()
            .unwrap_or(Value::Null)
    }

    fn index_key_has_null(
        &self,
        row_idx: usize,
        spec: &BulkIndexSpec,
        data: &BulkInsertData,
    ) -> bool {
        spec.col_positions.iter().any(|&col_pos| {
            if let Some(col_spec) = data.columns.get(col_pos) {
                if col_spec.is_rowid_alias {
                    return false;
                }
            }
            let Some(offset) = row_idx
                .checked_mul(self.num_cols)
                .and_then(|base| base.checked_add(col_pos))
            else {
                return true;
            };
            matches!(self.values.get(offset), Some(Value::Null) | None)
        })
    }

    fn compare_index_keys(
        &self,
        row_a: usize,
        row_b: usize,
        spec: &BulkIndexSpec,
        data: &BulkInsertData,
    ) -> Ordering {
        for (k_idx, &col_pos) in spec.col_positions.iter().enumerate() {
            let Some(key_info) = spec.index_info.key_info.get(k_idx) else {
                break;
            };
            let is_rowid_alias = data.columns.get(col_pos).is_some_and(|c| c.is_rowid_alias);
            let ord = if is_rowid_alias {
                let ra = self.rowids.get(row_a).copied().unwrap_or(0);
                let rb = self.rowids.get(row_b).copied().unwrap_or(0);
                let va = Value::from_i64(ra);
                let vb = Value::from_i64(rb);
                cmp_in_column(&va.as_value_ref(), &vb.as_value_ref(), key_info)
            } else {
                let off_a = row_a
                    .checked_mul(self.num_cols)
                    .and_then(|b| b.checked_add(col_pos));
                let off_b = row_b
                    .checked_mul(self.num_cols)
                    .and_then(|b| b.checked_add(col_pos));
                let va = off_a
                    .and_then(|o| self.values.get(o))
                    .map(|v| v.as_value_ref())
                    .unwrap_or(crate::types::ValueRef::Null);
                let vb = off_b
                    .and_then(|o| self.values.get(o))
                    .map(|v| v.as_value_ref())
                    .unwrap_or(crate::types::ValueRef::Null);
                cmp_in_column(&va, &vb, key_info)
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }

    fn build_table_record(&mut self, row_idx: usize) -> Result<()> {
        let start = row_idx
            .checked_mul(self.num_cols)
            .ok_or_else(|| LimboError::InternalError("bulk insert row offset overflow".into()))?;
        let end = start
            .checked_add(self.num_cols)
            .ok_or_else(|| LimboError::InternalError("bulk insert row end overflow".into()))?;
        let slice = self
            .values
            .get(start..end)
            .ok_or_else(|| LimboError::InternalError("bulk insert row out of bounds".into()))?;
        let buf = self.record_reg.take_buf();
        let rec = ImmutableRecord::build(slice.iter(), buf)?;
        self.record_reg.put_record_into_null_register(rec);
        Ok(())
    }

    fn build_index_record(
        &mut self,
        row_idx: usize,
        spec: &BulkIndexSpec,
        data: &BulkInsertData,
        include_rowid: bool,
        into_probe_reg: bool,
    ) -> Result<()> {
        self.scratch_vals.clear();
        for &col_pos in &spec.col_positions {
            self.scratch_vals
                .push(self.index_col_value(row_idx, col_pos, data));
        }
        if include_rowid {
            let rowid = *self
                .rowids
                .get(row_idx)
                .ok_or_else(|| LimboError::InternalError("bulk insert rowid missing".into()))?;
            self.scratch_vals.push(Value::from_i64(rowid));
        }
        let target_reg = if into_probe_reg {
            &mut self.probe_reg
        } else {
            &mut self.record_reg
        };
        let buf = target_reg.take_buf();
        let rec = ImmutableRecord::build(self.scratch_vals.iter(), buf)?;
        target_reg.put_record_into_null_register(rec);
        Ok(())
    }

    fn step_inner(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
    ) -> Result<IOResult<()>> {
        loop {
            match self.phase {
                BulkExecPhase::Init => {
                    self.run_init(program, state, data)?;
                }
                BulkExecPhase::FetchInitialMaxRowid(step) => {
                    if let IOResult::IO(io) =
                        self.run_fetch_initial_max_rowid(program, state, data, step)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                BulkExecPhase::PrepareAndSort => {
                    self.run_prepare_and_sort(program, state, data)?;
                }
                BulkExecPhase::AssignRandomRowid {
                    row_idx,
                    attempts,
                    candidate,
                } => {
                    if let IOResult::IO(io) = self.run_assign_random_rowid(
                        program, state, data, row_idx, attempts, candidate,
                    )? {
                        return Ok(IOResult::IO(io));
                    }
                }
                BulkExecPhase::ApplyTable { pos, step } => {
                    if let IOResult::IO(io) =
                        self.run_apply_table(program, state, data, pos, step)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                BulkExecPhase::ApplyIndex {
                    idx_pos,
                    entry_pos,
                    step,
                } => {
                    if let IOResult::IO(io) =
                        self.run_apply_index(program, state, data, idx_pos, entry_pos, step)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                BulkExecPhase::CheckFks {
                    fk_pos,
                    row_idx,
                    deferred_delta,
                } => {
                    if let IOResult::IO(io) =
                        self.run_check_fks(program, state, data, fk_pos, row_idx, deferred_delta)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                BulkExecPhase::ProbeConflict(stage) => {
                    if let IOResult::IO(io) =
                        self.run_probe_conflict(program, state, data, stage)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                BulkExecPhase::Finalize => {
                    self.run_finalize(program, state, data)?;
                    return Ok(IOResult::Done(()));
                }
            }
        }
    }

    fn run_init(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
    ) -> Result<()> {
        Self::check_interrupted(program)?;
        self.skip_installs = program.connection.db.skipping.installs();
        self.num_cols = data.columns.len();

        let (row_width, num_rows, direct_values) = match &data.source {
            BulkBatchSource::Template { row_width, cells } => {
                let n = if *row_width == 0 {
                    0
                } else {
                    cells.len().checked_div(*row_width).unwrap_or(0)
                };
                (*row_width, n, None)
            }
            BulkBatchSource::Direct(slot) => {
                let taken = slot.lock().take().ok_or_else(|| {
                    LimboError::InternalError("bulk insert direct batch already consumed".into())
                })?;
                let n = if taken.row_width == 0 {
                    0
                } else {
                    taken.values.len().checked_div(taken.row_width).unwrap_or(0)
                };
                (taken.row_width, n, Some(taken.values))
            }
        };

        self.num_rows = num_rows;
        self.active_len = num_rows;
        if num_rows == 0 {
            self.phase = BulkExecPhase::Finalize;
            return Ok(());
        }

        let total_cells = num_rows
            .checked_mul(self.num_cols)
            .ok_or(LimboError::OutOfMemory)?;
        self.values.clear();
        self.values
            .try_reserve_exact(total_cells)
            .map_err(|_| LimboError::OutOfMemory)?;

        self.raw_rowids.clear();
        let track_raw_rowids = !matches!(data.rowid_input, BulkRowidInput::Auto);
        if track_raw_rowids {
            self.raw_rowids
                .try_reserve_exact(num_rows)
                .map_err(|_| LimboError::OutOfMemory)?;
        }

        match (&data.source, direct_values) {
            (BulkBatchSource::Template { cells, .. }, None) => {
                for row_idx in 0..num_rows {
                    let row_base = row_idx
                        .checked_mul(row_width)
                        .ok_or(LimboError::OutOfMemory)?;
                    for col in &data.columns {
                        if col.is_rowid_alias {
                            self.values.push(Value::Null);
                        } else if let Some(in_idx) = col.input_idx {
                            let src_idx = row_base
                                .checked_add(in_idx)
                                .ok_or(LimboError::OutOfMemory)?;
                            let cell = cells.get(src_idx).ok_or_else(|| {
                                LimboError::InternalError("bulk template cell out of bounds".into())
                            })?;
                            let val = match cell {
                                BulkValueSource::Const(v) => v.clone(),
                                BulkValueSource::Param(p) => state.get_parameter(*p),
                            };
                            self.values.push(val);
                        } else {
                            self.values.push(col.default_value.clone());
                        }
                    }
                    if track_raw_rowids {
                        let raw_rid = match &data.rowid_input {
                            BulkRowidInput::ExplicitRowid { input_idx } => {
                                let src_idx = row_base
                                    .checked_add(*input_idx)
                                    .ok_or(LimboError::OutOfMemory)?;
                                match cells.get(src_idx) {
                                    Some(BulkValueSource::Const(v)) => v.clone(),
                                    Some(BulkValueSource::Param(p)) => state.get_parameter(*p),
                                    None => Value::Null,
                                }
                            }
                            BulkRowidInput::RowidAlias {
                                input_idx,
                                default_value,
                                ..
                            } => {
                                if let Some(in_idx) = input_idx {
                                    let src_idx = row_base
                                        .checked_add(*in_idx)
                                        .ok_or(LimboError::OutOfMemory)?;
                                    match cells.get(src_idx) {
                                        Some(BulkValueSource::Const(v)) => v.clone(),
                                        Some(BulkValueSource::Param(p)) => state.get_parameter(*p),
                                        None => Value::Null,
                                    }
                                } else {
                                    default_value.clone()
                                }
                            }
                            BulkRowidInput::Auto => Value::Null,
                        };
                        self.raw_rowids.push(raw_rid);
                    }
                }
            }
            (BulkBatchSource::Direct(_), Some(mut flat)) => {
                for row_idx in 0..num_rows {
                    let row_base = row_idx
                        .checked_mul(row_width)
                        .ok_or(LimboError::OutOfMemory)?;
                    for col in &data.columns {
                        if col.is_rowid_alias {
                            self.values.push(Value::Null);
                        } else if let Some(in_idx) = col.input_idx {
                            let src_idx = row_base
                                .checked_add(in_idx)
                                .ok_or(LimboError::OutOfMemory)?;
                            let cell = flat.get_mut(src_idx).ok_or_else(|| {
                                LimboError::InternalError("bulk direct cell out of bounds".into())
                            })?;
                            self.values.push(std::mem::replace(cell, Value::Null));
                        } else {
                            self.values.push(col.default_value.clone());
                        }
                    }
                    if track_raw_rowids {
                        let raw_rid = match &data.rowid_input {
                            BulkRowidInput::ExplicitRowid { input_idx } => {
                                let src_idx = row_base
                                    .checked_add(*input_idx)
                                    .ok_or(LimboError::OutOfMemory)?;
                                let cell = flat.get_mut(src_idx).ok_or_else(|| {
                                    LimboError::InternalError(
                                        "bulk direct rowid cell out of bounds".into(),
                                    )
                                })?;
                                std::mem::replace(cell, Value::Null)
                            }
                            BulkRowidInput::RowidAlias {
                                input_idx,
                                default_value,
                                ..
                            } => {
                                if let Some(in_idx) = input_idx {
                                    let src_idx = row_base
                                        .checked_add(*in_idx)
                                        .ok_or(LimboError::OutOfMemory)?;
                                    let cell = flat.get_mut(src_idx).ok_or_else(|| {
                                        LimboError::InternalError(
                                            "bulk direct rowid alias cell out of bounds".into(),
                                        )
                                    })?;
                                    std::mem::replace(cell, Value::Null)
                                } else {
                                    default_value.clone()
                                }
                            }
                            BulkRowidInput::Auto => Value::Null,
                        };
                        self.raw_rowids.push(raw_rid);
                    }
                }
            }
            _ => {
                return Err(LimboError::InternalError(
                    "bulk insert batch source mismatch".into(),
                ));
            }
        }

        self.rowids.clear();
        self.rowids
            .try_reserve_exact(num_rows)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.auto_rowid_source = AutoRowidSource::Unprobed;
        self.stage1_resume_row = 0;
        self.phase = BulkExecPhase::PrepareAndSort;
        Ok(())
    }

    fn run_fetch_initial_max_rowid(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        step: MaxRowidStep,
    ) -> Result<IOResult<()>> {
        let has_mv_store = program
            .connection
            .mv_store_for_db(data.database_id)
            .is_some();
        match step {
            MaxRowidStep::Start => {
                // Probe VersionedCursor + dialect.next_rowid first (matches op_new_rowid).
                let cursor_slot = state
                    .cursors
                    .get_mut(data.table_cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert table cursor missing".into(),
                    ));
                };
                let btree = cursor.as_btree_mut() as &mut dyn Any;
                if let Some(versioned) = btree.downcast_mut::<VersionedCursor>() {
                    let root_page = versioned.root_page();
                    if let Some(first) = program
                        .connection
                        .dialect()
                        .next_rowid(root_page, &mut || versioned.largest_rowid())?
                    {
                        self.auto_rowid_source = AutoRowidSource::DialectNextRowid;
                        self.running_max = Some(first);
                        self.rowids.push(first);
                        self.phase = BulkExecPhase::PrepareAndSort;
                        return Ok(IOResult::Done(()));
                    }
                }
                if has_mv_store {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    let btree = cursor.as_btree_mut() as &mut dyn Any;
                    if let Some(mvcc_cursor) = btree.downcast_mut::<MvCursor>() {
                        match mvcc_cursor.start_new_rowid()? {
                            IOResult::IO(io) => return Ok(IOResult::IO(io)),
                            IOResult::Done(NextRowidResult::Uninitialized) => {
                                self.holding_mvcc_rowid_lock = true;
                                self.phase =
                                    BulkExecPhase::FetchInitialMaxRowid(MaxRowidStep::SeekLast {
                                        init_mvcc_allocator: true,
                                    });
                                return Ok(IOResult::Done(()));
                            }
                            IOResult::Done(NextRowidResult::Next { new_rowid, .. }) => {
                                mvcc_cursor.end_new_rowid();
                                self.auto_rowid_source = AutoRowidSource::MvccAllocator;
                                self.rowids.push(new_rowid);
                                self.phase = BulkExecPhase::PrepareAndSort;
                                return Ok(IOResult::Done(()));
                            }
                            IOResult::Done(NextRowidResult::FindRandom) => {
                                mvcc_cursor.end_new_rowid();
                                self.auto_rowid_source = AutoRowidSource::MvccAllocator;
                                self.running_max = Some(i64::MAX);
                                self.phase = BulkExecPhase::AssignRandomRowid {
                                    row_idx: self.stage1_resume_row,
                                    attempts: 0,
                                    candidate: None,
                                };
                                return Ok(IOResult::Done(()));
                            }
                        }
                    }
                }
                self.phase = BulkExecPhase::FetchInitialMaxRowid(MaxRowidStep::SeekLast {
                    init_mvcc_allocator: false,
                });
                Ok(IOResult::Done(()))
            }
            MaxRowidStep::SeekLast {
                init_mvcc_allocator,
            } => {
                let cursor_slot = state
                    .cursors
                    .get_mut(data.table_cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert table cursor missing".into(),
                    ));
                };
                if let IOResult::IO(io) = cursor.as_btree_mut().seek_to_last()? {
                    return Ok(IOResult::IO(io));
                }
                self.phase = BulkExecPhase::FetchInitialMaxRowid(MaxRowidStep::ReadMax {
                    init_mvcc_allocator,
                });
                Ok(IOResult::Done(()))
            }
            MaxRowidStep::ReadMax {
                init_mvcc_allocator,
            } => {
                let current_max = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    match cursor.as_btree_mut().rowid()? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(m) => m,
                    }
                };
                if init_mvcc_allocator {
                    let first = {
                        let cursor_slot = state
                            .cursors
                            .get_mut(data.table_cursor_id)
                            .and_then(|c| c.as_mut());
                        let Some(cursor) = cursor_slot else {
                            return Err(LimboError::InternalError(
                                "bulk insert table cursor missing".into(),
                            ));
                        };
                        let btree = cursor.as_btree_mut() as &mut dyn Any;
                        let Some(mvcc_cursor) = btree.downcast_mut::<MvCursor>() else {
                            return Err(LimboError::InternalError(
                                "bulk insert expected MvCursor for allocator init".into(),
                            ));
                        };
                        mvcc_cursor.initialize_max_rowid(current_max)?;
                        mvcc_cursor.allocate_next_rowid()
                    };
                    self.release_mvcc_rowid_lock(state, data.table_cursor_id);
                    self.auto_rowid_source = AutoRowidSource::MvccAllocator;
                    match first {
                        Some((rid, _)) => {
                            self.rowids.push(rid);
                            self.phase = BulkExecPhase::PrepareAndSort;
                        }
                        None => {
                            self.running_max = Some(i64::MAX);
                            self.phase = BulkExecPhase::AssignRandomRowid {
                                row_idx: self.stage1_resume_row,
                                attempts: 0,
                                candidate: None,
                            };
                        }
                    }
                    return Ok(IOResult::Done(()));
                }
                self.running_max = match (self.running_max, current_max) {
                    (Some(a), Some(b)) => Some(a.max(b)),
                    (a, b) => a.or(b),
                };
                self.auto_rowid_source = AutoRowidSource::TableMax;
                match self.running_max {
                    None => {
                        self.running_max = Some(1);
                        self.rowids.push(1);
                        self.phase = BulkExecPhase::PrepareAndSort;
                    }
                    Some(max) => match max.checked_add(1) {
                        Some(next) => {
                            self.running_max = Some(next);
                            self.rowids.push(next);
                            self.phase = BulkExecPhase::PrepareAndSort;
                        }
                        None => {
                            self.phase = BulkExecPhase::AssignRandomRowid {
                                row_idx: self.stage1_resume_row,
                                attempts: 0,
                                candidate: None,
                            };
                        }
                    },
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    fn run_prepare_and_sort(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
    ) -> Result<()> {
        let digits = program.connection.fp_digits();
        let ignore_checks = program.connection.check_constraints_ignored();

        // Stage 1: Arrival-order affinity conversion, lazy per-row rowid assignment, NOT NULL, CHECK.
        let start_row = self.stage1_resume_row;
        for row_idx in start_row..self.num_rows {
            Self::check_interrupted(program)?;

            let rowid = if row_idx < self.rowids.len() {
                *self.rowids.get(row_idx).ok_or_else(|| {
                    LimboError::InternalError("bulk insert resumed rowid missing".into())
                })?
            } else {
                // 1. Apply column affinities to stored (non-rowid-alias) columns once per row.
                {
                    let row_vals = self.row_slice_mut(row_idx)?;
                    for (val, col) in row_vals.iter_mut().zip(data.columns.iter()) {
                        if !col.is_rowid_alias {
                            apply_affinity_value(val, col.affinity, digits);
                        }
                    }
                }

                // 2. Assign / validate rowid (matches translate/insert.rs order: before column NOT NULL).
                match &data.rowid_input {
                    BulkRowidInput::Auto => {
                        match self.allocate_auto_rowid_or_pause(program, state, data, row_idx)? {
                            AutoRowidOutcome::Assigned(rid) => rid,
                            AutoRowidOutcome::Paused => return Ok(()),
                        }
                    }
                    BulkRowidInput::ExplicitRowid { .. } => {
                        let raw = self.raw_rowids.get(row_idx).cloned().unwrap_or(Value::Null);
                        if matches!(raw, Value::Null) {
                            match self
                                .allocate_auto_rowid_or_pause(program, state, data, row_idx)?
                            {
                                AutoRowidOutcome::Assigned(rid) => rid,
                                AutoRowidOutcome::Paused => return Ok(()),
                            }
                        } else if let Some(int_rid) = coerce_value_to_integer(&raw) {
                            self.running_max =
                                Some(self.running_max.map_or(int_rid, |m| m.max(int_rid)));
                            self.rowids.push(int_rid);
                            int_rid
                        } else {
                            EarliestViolation::record(
                                &mut self.earliest,
                                row_idx,
                                ViolationPhase::NotNullOrDatatype,
                                LimboError::Constraint("datatype mismatch".to_string()),
                            );
                            self.active_len = row_idx;
                            break;
                        }
                    }
                    BulkRowidInput::RowidAlias {
                        col_name,
                        forbids_null,
                        ..
                    } => {
                        let raw = self.raw_rowids.get(row_idx).cloned().unwrap_or(Value::Null);
                        if matches!(raw, Value::Null) {
                            if *forbids_null {
                                EarliestViolation::record(
                                    &mut self.earliest,
                                    row_idx,
                                    ViolationPhase::NotNullOrDatatype,
                                    LimboError::Constraint(format!(
                                        "NOT NULL constraint failed: {}.{}",
                                        data.table_name, col_name
                                    )),
                                );
                                self.active_len = row_idx;
                                break;
                            }
                            match self
                                .allocate_auto_rowid_or_pause(program, state, data, row_idx)?
                            {
                                AutoRowidOutcome::Assigned(rid) => rid,
                                AutoRowidOutcome::Paused => return Ok(()),
                            }
                        } else if let Some(int_rid) = coerce_value_to_integer(&raw) {
                            self.running_max =
                                Some(self.running_max.map_or(int_rid, |m| m.max(int_rid)));
                            self.rowids.push(int_rid);
                            int_rid
                        } else {
                            EarliestViolation::record(
                                &mut self.earliest,
                                row_idx,
                                ViolationPhase::NotNullOrDatatype,
                                LimboError::Constraint("datatype mismatch".to_string()),
                            );
                            self.active_len = row_idx;
                            break;
                        }
                    }
                }
            };

            // 3. Validate NOT NULL constraints on non-rowid-alias columns in declaration order.
            let mut row_failed = false;
            {
                let row_vals = self.row_slice(row_idx)?;
                for (val, col) in row_vals.iter().zip(data.columns.iter()) {
                    if !col.is_rowid_alias && col.notnull && matches!(val, Value::Null) {
                        EarliestViolation::record(
                            &mut self.earliest,
                            row_idx,
                            ViolationPhase::NotNullOrDatatype,
                            LimboError::Constraint(format!(
                                "NOT NULL constraint failed: {}.{}",
                                data.table_name, col.name
                            )),
                        );
                        self.active_len = row_idx;
                        row_failed = true;
                        break;
                    }
                }
            }
            if row_failed {
                break;
            }

            // 4. Validate CHECK constraints in declaration order.
            if !ignore_checks && !data.checks.is_empty() {
                let start = row_idx.checked_mul(self.num_cols).ok_or_else(|| {
                    LimboError::InternalError("bulk insert row offset overflow".into())
                })?;
                let end = start.checked_add(self.num_cols).ok_or_else(|| {
                    LimboError::InternalError("bulk insert row end overflow".into())
                })?;
                let mut check_stack = std::mem::take(&mut self.check_stack);
                let mut failed_desc = None;
                if let Some(row_vals) = self.values.get(start..end) {
                    for check in &data.checks {
                        if !eval_compiled_check(check, rowid, row_vals, digits, &mut check_stack)? {
                            failed_desc = Some(check.error_desc.clone());
                            break;
                        }
                    }
                }
                self.check_stack = check_stack;
                if let Some(desc) = failed_desc {
                    EarliestViolation::record(
                        &mut self.earliest,
                        row_idx,
                        ViolationPhase::Check,
                        LimboError::Constraint(format!("CHECK constraint failed: {desc}")),
                    );
                    self.active_len = row_idx;
                    break;
                }
            }
        }

        // If row 0 already failed Stage 1, no earlier row exists; fail immediately with zero I/O.
        if let Some(ref earliest) = self.earliest {
            if earliest.row_idx == 0 {
                let err = self
                    .earliest
                    .take()
                    .map(|v| v.error)
                    .unwrap_or_else(|| LimboError::InternalError("missing violation".into()));
                return Err(err);
            }
        }

        // Stage 1.5: Sort table rows by (rowid, row_idx) and check intra-batch duplicate rowids.
        let active_len = self.active_len;
        self.table_order.clear();
        self.table_order
            .try_reserve_exact(active_len)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut already_sorted = true;
        let mut prev_rid: Option<i64> = None;
        for row_idx in 0..active_len {
            self.table_order.push(row_idx);
            let rid = self.rowids.get(row_idx).copied().unwrap_or(0);
            if let Some(prev) = prev_rid {
                if rid <= prev {
                    already_sorted = false;
                }
            }
            prev_rid = Some(rid);
        }
        if !already_sorted {
            let rowids = &self.rowids;
            self.table_order.sort_unstable_by(|&a, &b| {
                let ra = rowids.get(a).copied().unwrap_or(0);
                let rb = rowids.get(b).copied().unwrap_or(0);
                ra.cmp(&rb).then_with(|| a.cmp(&b))
            });
            for pair in self.table_order.windows(2) {
                if let (Some(&a), Some(&b)) = (pair.first(), pair.get(1)) {
                    let ra = self.rowids.get(a).copied().unwrap_or(0);
                    let rb = self.rowids.get(b).copied().unwrap_or(0);
                    if ra == rb {
                        // `a < b` by tie-breaker, so arrival row `b` is the colliding duplicate.
                        EarliestViolation::record(
                            &mut self.earliest,
                            b,
                            ViolationPhase::Unique(0),
                            LimboError::Constraint(format!(
                                "UNIQUE constraint failed: {}.{}",
                                data.table_name,
                                data.rowid_input.pk_error_col()
                            )),
                        );
                    }
                }
            }
        }

        // Sort every secondary index and check intra-batch UNIQUE duplicates in memory.
        self.index_orders.clear();
        self.index_orders
            .try_reserve_exact(data.indices.len())
            .map_err(|_| LimboError::OutOfMemory)?;

        for spec in &data.indices {
            Self::check_interrupted(program)?;
            let mut order = Vec::new();
            order
                .try_reserve_exact(active_len)
                .map_err(|_| LimboError::OutOfMemory)?;
            for row_idx in 0..active_len {
                order.push(row_idx);
            }
            if spec.unique {
                // Sort by (index_key, row_idx) first so equal non-NULL keys preserve arrival
                // order and the second arriving row `b` is reported as the duplicate.
                order.sort_unstable_by(|&a, &b| {
                    self.compare_index_keys(a, b, spec, data)
                        .then_with(|| a.cmp(&b))
                });
                let mut saw_null = false;
                for &r in &order {
                    if self.index_key_has_null(r, spec, data) {
                        saw_null = true;
                        break;
                    }
                }
                for pair in order.windows(2) {
                    if let (Some(&a), Some(&b)) = (pair.first(), pair.get(1)) {
                        if !self.index_key_has_null(a, spec, data)
                            && !self.index_key_has_null(b, spec, data)
                            && self.compare_index_keys(a, b, spec, data) == Ordering::Equal
                        {
                            EarliestViolation::record(
                                &mut self.earliest,
                                b,
                                ViolationPhase::Unique(spec.constraint_rank),
                                LimboError::Constraint(format!(
                                    "UNIQUE constraint failed: {}",
                                    spec.unique_err_desc
                                )),
                            );
                        }
                    }
                }
                // Re-order NULL ties by (key, rowid) so B-tree insertions stay strictly monotonic.
                if saw_null && self.earliest.is_none() {
                    order.sort_unstable_by(|&a, &b| {
                        self.compare_index_keys(a, b, spec, data).then_with(|| {
                            let ra = self.rowids.get(a).copied().unwrap_or(0);
                            let rb = self.rowids.get(b).copied().unwrap_or(0);
                            ra.cmp(&rb)
                        })
                    });
                }
            } else {
                // Non-unique index: sort directly in B-tree storage order (key, rowid ASC).
                order.sort_unstable_by(|&a, &b| {
                    self.compare_index_keys(a, b, spec, data).then_with(|| {
                        let ra = self.rowids.get(a).copied().unwrap_or(0);
                        let rb = self.rowids.get(b).copied().unwrap_or(0);
                        ra.cmp(&rb)
                    })
                });
            }
            self.index_orders.push(order);
        }

        if self.earliest.is_some() {
            // Read-only conflict discovery over existing trees without mutating any page.
            self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::Table { pos: 0 });
        } else {
            self.phase = BulkExecPhase::ApplyTable {
                pos: 0,
                step: WriteStep::Seek,
            };
        }
        Ok(())
    }

    fn allocate_auto_rowid_or_pause(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        row_idx: usize,
    ) -> Result<AutoRowidOutcome> {
        match self.auto_rowid_source {
            AutoRowidSource::Unprobed => {
                self.stage1_resume_row = row_idx;
                self.phase = BulkExecPhase::FetchInitialMaxRowid(MaxRowidStep::Start);
                Ok(AutoRowidOutcome::Paused)
            }
            AutoRowidSource::DialectNextRowid => {
                let cursor_slot = state
                    .cursors
                    .get_mut(data.table_cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert table cursor missing".into(),
                    ));
                };
                let btree = cursor.as_btree_mut() as &mut dyn Any;
                let Some(versioned) = btree.downcast_mut::<VersionedCursor>() else {
                    return Err(LimboError::InternalError(
                        "bulk insert expected VersionedCursor for dialect next_rowid".into(),
                    ));
                };
                let root_page = versioned.root_page();
                let Some(next) = program
                    .connection
                    .dialect()
                    .next_rowid(root_page, &mut || versioned.largest_rowid())?
                else {
                    return Err(LimboError::InternalError(
                        "bulk insert dialect next_rowid returned None unexpectedly".into(),
                    ));
                };
                self.running_max = Some(next);
                self.rowids.push(next);
                Ok(AutoRowidOutcome::Assigned(next))
            }
            AutoRowidSource::MvccAllocator => {
                let cursor_slot = state
                    .cursors
                    .get_mut(data.table_cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert table cursor missing".into(),
                    ));
                };
                let btree = cursor.as_btree_mut() as &mut dyn Any;
                let Some(mvcc_cursor) = btree.downcast_mut::<MvCursor>() else {
                    return Err(LimboError::InternalError(
                        "bulk insert expected MvCursor for MVCC rowid allocation".into(),
                    ));
                };
                match mvcc_cursor.allocate_next_rowid() {
                    Some((next, _)) => {
                        self.rowids.push(next);
                        Ok(AutoRowidOutcome::Assigned(next))
                    }
                    None => {
                        self.stage1_resume_row = row_idx;
                        self.phase = BulkExecPhase::AssignRandomRowid {
                            row_idx,
                            attempts: 0,
                            candidate: None,
                        };
                        Ok(AutoRowidOutcome::Paused)
                    }
                }
            }
            AutoRowidSource::TableMax => {
                let next_opt = match self.running_max {
                    None => Some(1),
                    Some(max) => max.checked_add(1),
                };
                match next_opt {
                    Some(next) => {
                        self.running_max = Some(next);
                        self.rowids.push(next);
                        Ok(AutoRowidOutcome::Assigned(next))
                    }
                    None => {
                        self.stage1_resume_row = row_idx;
                        self.phase = BulkExecPhase::AssignRandomRowid {
                            row_idx,
                            attempts: 0,
                            candidate: None,
                        };
                        Ok(AutoRowidOutcome::Paused)
                    }
                }
            }
        }
    }

    fn run_assign_random_rowid(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        row_idx: usize,
        attempts: u32,
        candidate: Option<i64>,
    ) -> Result<IOResult<()>> {
        match candidate {
            None => {
                if attempts >= SQLITE_NEW_ROWID_MAX_ATTEMPTS {
                    return Err(LimboError::DatabaseFull);
                }
                let pager = program
                    .connection
                    .get_pager_from_database_index(&data.database_id)?;
                let mut cand = pager.io.generate_random_number();
                cand &= i64::MAX >> 1;
                let cand = cand.checked_add(1).ok_or(LimboError::DatabaseFull)?;
                if self.rowids.contains(&cand) {
                    let next_attempt = attempts.checked_add(1).ok_or(LimboError::DatabaseFull)?;
                    self.phase = BulkExecPhase::AssignRandomRowid {
                        row_idx,
                        attempts: next_attempt,
                        candidate: None,
                    };
                    return Ok(IOResult::Done(()));
                }
                self.phase = BulkExecPhase::AssignRandomRowid {
                    row_idx,
                    attempts,
                    candidate: Some(cand),
                };
                Ok(IOResult::Done(()))
            }
            Some(cand) => {
                let cursor_slot = state
                    .cursors
                    .get_mut(data.table_cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert table cursor missing".into(),
                    ));
                };
                let seek_res = match cursor
                    .as_btree_mut()
                    .seek(SeekKey::TableRowId(cand), SeekOp::GE { eq_only: true })?
                {
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                    IOResult::Done(res) => res,
                };
                if matches!(seek_res, SeekResult::Found) {
                    let next_attempt = attempts.checked_add(1).ok_or(LimboError::DatabaseFull)?;
                    self.phase = BulkExecPhase::AssignRandomRowid {
                        row_idx,
                        attempts: next_attempt,
                        candidate: None,
                    };
                } else {
                    self.rowids.push(cand);
                    self.stage1_resume_row = row_idx;
                    self.phase = BulkExecPhase::PrepareAndSort;
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    fn run_apply_table(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        pos: usize,
        step: WriteStep,
    ) -> Result<IOResult<()>> {
        if pos >= self.table_order.len() {
            if data.indices.is_empty() {
                self.phase = BulkExecPhase::CheckFks {
                    fk_pos: 0,
                    row_idx: 0,
                    deferred_delta: 0,
                };
            } else {
                self.phase = BulkExecPhase::ApplyIndex {
                    idx_pos: 0,
                    entry_pos: 0,
                    step: WriteStep::Seek,
                };
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let row_idx = *self.table_order.get(pos).ok_or_else(|| {
            LimboError::InternalError("bulk insert table_order out of bounds".into())
        })?;
        let rowid = *self
            .rowids
            .get(row_idx)
            .ok_or_else(|| LimboError::InternalError("bulk insert rowid out of bounds".into()))?;

        match step {
            WriteStep::Seek => {
                let cursor_slot = state
                    .cursors
                    .get_mut(data.table_cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert table cursor missing".into(),
                    ));
                };
                let seek_res = match cursor
                    .as_btree_mut()
                    .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true })?
                {
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                    IOResult::Done(res) => res,
                };
                if matches!(seek_res, SeekResult::Found) {
                    EarliestViolation::record(
                        &mut self.earliest,
                        row_idx,
                        ViolationPhase::Unique(0),
                        LimboError::Constraint(format!(
                            "UNIQUE constraint failed: {}.{}",
                            data.table_name,
                            data.rowid_input.pk_error_col()
                        )),
                    );
                    let next_pos = pos.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("bulk insert table pos overflow".into())
                    })?;
                    self.phase =
                        BulkExecPhase::ProbeConflict(ConflictProbeStage::Table { pos: next_pos });
                    return Ok(IOResult::Done(()));
                }
                self.build_table_record(row_idx)?;
                self.phase = BulkExecPhase::ApplyTable {
                    pos,
                    step: WriteStep::Insert,
                };
                Ok(IOResult::Done(()))
            }
            WriteStep::Insert => {
                let Register::Record(ref record) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "bulk insert expected serialized table record".into(),
                    ));
                };
                let cursor_slot = state
                    .cursors
                    .get_mut(data.table_cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert table cursor missing".into(),
                    ));
                };
                if let IOResult::IO(io) = cursor
                    .as_btree_mut()
                    .insert(&BTreeKey::new_table_rowid(rowid, Some(record)))?
                {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);
                let next_pos = pos.checked_add(1).ok_or_else(|| {
                    LimboError::InternalError("bulk insert table pos overflow".into())
                })?;
                self.phase = BulkExecPhase::ApplyTable {
                    pos: next_pos,
                    step: WriteStep::Seek,
                };
                Ok(IOResult::Done(()))
            }
        }
    }

    fn run_apply_index(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        idx_pos: usize,
        entry_pos: usize,
        step: WriteStep,
    ) -> Result<IOResult<()>> {
        let Some(spec) = data.indices.get(idx_pos) else {
            self.phase = BulkExecPhase::CheckFks {
                fk_pos: 0,
                row_idx: 0,
                deferred_delta: 0,
            };
            return Ok(IOResult::Done(()));
        };
        let order_len = self.index_orders.get(idx_pos).map(Vec::len).unwrap_or(0);
        if entry_pos >= order_len {
            let next_idx = idx_pos.checked_add(1).ok_or_else(|| {
                LimboError::InternalError("bulk insert index pos overflow".into())
            })?;
            self.phase = BulkExecPhase::ApplyIndex {
                idx_pos: next_idx,
                entry_pos: 0,
                step: WriteStep::Seek,
            };
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let row_idx = self
            .index_orders
            .get(idx_pos)
            .and_then(|v| v.get(entry_pos))
            .copied()
            .ok_or_else(|| {
                LimboError::InternalError("bulk insert index_order out of bounds".into())
            })?;
        let check_unique = spec.unique && !self.index_key_has_null(row_idx, spec, data);

        match step {
            WriteStep::Seek => {
                // Build the seek key: for UNIQUE non-NULL entries seek the prefix [key_cols...] so
                // any existing matching key regardless of rowid reports `Found` AND `NotFound`
                // leaves the cursor positioned at the exact insertion slot for [key_cols..., rowid].
                // For non-unique indexes or NULL unique keys, seek the full [key_cols..., rowid].
                if check_unique {
                    self.build_index_record(row_idx, spec, data, false, true)?;
                } else {
                    self.build_index_record(row_idx, spec, data, true, false)?;
                }
                let seek_record = if check_unique {
                    match &self.probe_reg {
                        Register::Record(r) => r,
                        _ => {
                            return Err(LimboError::InternalError(
                                "bulk insert expected serialized index probe record".into(),
                            ));
                        }
                    }
                } else {
                    match &self.record_reg {
                        Register::Record(r) => r,
                        _ => {
                            return Err(LimboError::InternalError(
                                "bulk insert expected serialized index record".into(),
                            ));
                        }
                    }
                };
                let cursor_slot = state
                    .cursors
                    .get_mut(spec.cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert index cursor missing".into(),
                    ));
                };
                let seek_res = match cursor.as_btree_mut().seek(
                    SeekKey::IndexKey(seek_record.as_record_ref()),
                    SeekOp::GE { eq_only: true },
                )? {
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                    IOResult::Done(res) => res,
                };
                if check_unique && matches!(seek_res, SeekResult::Found) {
                    EarliestViolation::record(
                        &mut self.earliest,
                        row_idx,
                        ViolationPhase::Unique(spec.constraint_rank),
                        LimboError::Constraint(format!(
                            "UNIQUE constraint failed: {}",
                            spec.unique_err_desc
                        )),
                    );
                    let next_entry = entry_pos.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("bulk insert entry pos overflow".into())
                    })?;
                    self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::Index {
                        idx_pos,
                        entry_pos: next_entry,
                    });
                    return Ok(IOResult::Done(()));
                }
                if check_unique {
                    self.build_index_record(row_idx, spec, data, true, false)?;
                }
                self.phase = BulkExecPhase::ApplyIndex {
                    idx_pos,
                    entry_pos,
                    step: WriteStep::Insert,
                };
                Ok(IOResult::Done(()))
            }
            WriteStep::Insert => {
                let Register::Record(ref record) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "bulk insert expected serialized index record".into(),
                    ));
                };
                let cursor_slot = state
                    .cursors
                    .get_mut(spec.cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert index cursor missing".into(),
                    ));
                };
                if let IOResult::IO(io) = cursor
                    .as_btree_mut()
                    .insert(&BTreeKey::new_index_key(record.as_record_ref()))?
                {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);
                let next_entry = entry_pos.checked_add(1).ok_or_else(|| {
                    LimboError::InternalError("bulk insert entry pos overflow".into())
                })?;
                self.phase = BulkExecPhase::ApplyIndex {
                    idx_pos,
                    entry_pos: next_entry,
                    step: WriteStep::Seek,
                };
                Ok(IOResult::Done(()))
            }
        }
    }

    fn probe_child_fk_row(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        fk: &BulkChildFkSpec,
        row_idx: usize,
    ) -> Result<IOResult<bool>> {
        // SQL MATCH SIMPLE: if any child key column is NULL, FK holds vacuously.
        self.scratch_vals.clear();
        for &place in &fk.key_places {
            let Some(&col_pos) = fk.child_col_positions.get(place) else {
                return Err(LimboError::InternalError(
                    "bulk insert FK child column position out of bounds".into(),
                ));
            };
            let val = self.index_col_value(row_idx, col_pos, data);
            if matches!(val, Value::Null) {
                return Ok(IOResult::Done(true));
            }
            self.scratch_vals.push(val);
        }

        if fk.parent_uses_rowid {
            let Some(val) = self.scratch_vals.first() else {
                return Ok(IOResult::Done(true));
            };
            let Some(parent_rowid) = coerce_value_to_integer(val) else {
                return Ok(IOResult::Done(false));
            };
            let cursor_slot = state
                .cursors
                .get_mut(fk.parent_cursor_id)
                .and_then(|c| c.as_mut());
            let Some(cursor) = cursor_slot else {
                return Err(LimboError::InternalError(
                    "bulk insert FK parent cursor missing".into(),
                ));
            };
            return Ok(cursor
                .as_btree_mut()
                .exists(&Value::from_i64(parent_rowid))?);
        }

        let digits = program.connection.fp_digits();
        for (val, &aff) in self
            .scratch_vals
            .iter_mut()
            .zip(fk.parent_affinities.iter())
        {
            apply_affinity_value(val, aff, digits);
        }
        let buf = self.probe_reg.take_buf();
        let rec = ImmutableRecord::build(self.scratch_vals.iter(), buf)?;
        self.probe_reg.put_record_into_null_register(rec);
        let Register::Record(ref probe_record) = self.probe_reg else {
            return Err(LimboError::InternalError(
                "bulk insert expected FK probe record".into(),
            ));
        };
        let cursor_slot = state
            .cursors
            .get_mut(fk.parent_cursor_id)
            .and_then(|c| c.as_mut());
        let Some(cursor) = cursor_slot else {
            return Err(LimboError::InternalError(
                "bulk insert FK parent index cursor missing".into(),
            ));
        };
        match cursor.as_btree_mut().seek(
            SeekKey::IndexKey(probe_record.as_record_ref()),
            SeekOp::GE { eq_only: true },
        )? {
            IOResult::IO(io) => Ok(IOResult::IO(io)),
            IOResult::Done(res) => Ok(IOResult::Done(matches!(res, SeekResult::Found))),
        }
    }

    fn run_check_fks(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        fk_pos: usize,
        row_idx: usize,
        deferred_delta: isize,
    ) -> Result<IOResult<()>> {
        if !program.connection.foreign_keys_enabled() || data.child_fks.is_empty() {
            self.phase = BulkExecPhase::Finalize;
            return Ok(IOResult::Done(()));
        }
        if row_idx >= self.num_rows {
            if deferred_delta > 0 {
                program
                    .connection
                    .fk_deferred_violations
                    .fetch_add(deferred_delta, AtomicOrdering::AcqRel);
            }
            self.phase = BulkExecPhase::Finalize;
            return Ok(IOResult::Done(()));
        }
        let Some(fk) = data.child_fks.get(fk_pos) else {
            let next_row = row_idx.checked_add(1).ok_or_else(|| {
                LimboError::InternalError("bulk insert FK row index overflow".into())
            })?;
            self.phase = BulkExecPhase::CheckFks {
                fk_pos: 0,
                row_idx: next_row,
                deferred_delta,
            };
            return Ok(IOResult::Done(()));
        };

        Self::check_interrupted(program)?;
        let parent_exists = match self.probe_child_fk_row(program, state, data, fk, row_idx)? {
            IOResult::IO(io) => return Ok(IOResult::IO(io)),
            IOResult::Done(found) => found,
        };
        let next_deferred = if !parent_exists {
            if fk.deferred {
                deferred_delta.checked_add(1).ok_or_else(|| {
                    LimboError::InternalError("deferred FK violation counter overflow".into())
                })?
            } else {
                // Under PostBatch, SQLite inserts all batch rows before checking statement-end
                // immediate FKs; under PerRow (iterated row-outer), rows `0..row_idx` succeeded.
                let last_ok_rowid = match data.fk_check_mode {
                    FkCheckMode::PostBatch => self.rowids.last().copied(),
                    FkCheckMode::PerRow => row_idx
                        .checked_sub(1)
                        .and_then(|idx| self.rowids.get(idx).copied()),
                };
                if let Some(rowid) = last_ok_rowid {
                    program.connection.update_last_rowid(rowid);
                }
                return Err(LimboError::ForeignKeyConstraint(
                    "FOREIGN KEY constraint failed".to_string(),
                ));
            }
        } else {
            deferred_delta
        };

        let next_fk = fk_pos
            .checked_add(1)
            .ok_or_else(|| LimboError::InternalError("bulk insert FK pos overflow".into()))?;
        self.phase = BulkExecPhase::CheckFks {
            fk_pos: next_fk,
            row_idx,
            deferred_delta: next_deferred,
        };
        Ok(IOResult::Done(()))
    }

    fn run_probe_conflict(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        stage: ConflictProbeStage,
    ) -> Result<IOResult<()>> {
        let Some(bound_key) = self.earliest.as_ref().map(EarliestViolation::key) else {
            return Err(LimboError::InternalError(
                "bulk insert entered ProbeConflict without an error".into(),
            ));
        };

        match stage {
            ConflictProbeStage::Table { mut pos } => {
                // Skip rows whose PK violation cannot beat the current earliest violation.
                while pos < self.table_order.len() {
                    let row_idx = *self.table_order.get(pos).ok_or_else(|| {
                        LimboError::InternalError("bulk insert table_order out of bounds".into())
                    })?;
                    if (row_idx, ViolationPhase::Unique(0)) < bound_key {
                        break;
                    }
                    pos = pos.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("bulk insert probe pos overflow".into())
                    })?;
                }
                if pos >= self.table_order.len() {
                    self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::Index {
                        idx_pos: 0,
                        entry_pos: 0,
                    });
                    return Ok(IOResult::Done(()));
                }
                Self::check_interrupted(program)?;
                let row_idx = *self.table_order.get(pos).ok_or_else(|| {
                    LimboError::InternalError("bulk insert table_order out of bounds".into())
                })?;
                let rowid = *self.rowids.get(row_idx).ok_or_else(|| {
                    LimboError::InternalError("bulk insert rowid out of bounds".into())
                })?;
                let cursor_slot = state
                    .cursors
                    .get_mut(data.table_cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert table cursor missing".into(),
                    ));
                };
                let exists = match cursor.as_btree_mut().exists(&Value::from_i64(rowid))? {
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                    IOResult::Done(found) => found,
                };
                if exists {
                    EarliestViolation::record(
                        &mut self.earliest,
                        row_idx,
                        ViolationPhase::Unique(0),
                        LimboError::Constraint(format!(
                            "UNIQUE constraint failed: {}.{}",
                            data.table_name,
                            data.rowid_input.pk_error_col()
                        )),
                    );
                }
                let next_pos = pos.checked_add(1).ok_or_else(|| {
                    LimboError::InternalError("bulk insert probe pos overflow".into())
                })?;
                self.phase =
                    BulkExecPhase::ProbeConflict(ConflictProbeStage::Table { pos: next_pos });
                Ok(IOResult::Done(()))
            }
            ConflictProbeStage::Index {
                idx_pos,
                mut entry_pos,
            } => {
                let Some(spec) = data.indices.get(idx_pos) else {
                    let next_stage = if matches!(data.fk_check_mode, FkCheckMode::PerRow)
                        && program.connection.foreign_keys_enabled()
                        && !data.child_fks.is_empty()
                    {
                        ConflictProbeStage::ForeignKey {
                            fk_pos: 0,
                            row_idx: 0,
                        }
                    } else {
                        ConflictProbeStage::Done
                    };
                    self.phase = BulkExecPhase::ProbeConflict(next_stage);
                    return Ok(IOResult::Done(()));
                };
                if !spec.unique {
                    let next_idx = idx_pos.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("bulk insert probe idx overflow".into())
                    })?;
                    self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::Index {
                        idx_pos: next_idx,
                        entry_pos: 0,
                    });
                    return Ok(IOResult::Done(()));
                }
                let order_len = self.index_orders.get(idx_pos).map(Vec::len).unwrap_or(0);
                while entry_pos < order_len {
                    let row_idx = self
                        .index_orders
                        .get(idx_pos)
                        .and_then(|v| v.get(entry_pos))
                        .copied()
                        .ok_or_else(|| {
                            LimboError::InternalError(
                                "bulk insert probe index_order out of bounds".into(),
                            )
                        })?;
                    if (row_idx, ViolationPhase::Unique(spec.constraint_rank)) < bound_key
                        && !self.index_key_has_null(row_idx, spec, data)
                    {
                        break;
                    }
                    entry_pos = entry_pos.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("bulk insert probe entry overflow".into())
                    })?;
                }
                if entry_pos >= order_len {
                    let next_idx = idx_pos.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("bulk insert probe idx overflow".into())
                    })?;
                    self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::Index {
                        idx_pos: next_idx,
                        entry_pos: 0,
                    });
                    return Ok(IOResult::Done(()));
                }
                Self::check_interrupted(program)?;
                let row_idx = self
                    .index_orders
                    .get(idx_pos)
                    .and_then(|v| v.get(entry_pos))
                    .copied()
                    .ok_or_else(|| {
                        LimboError::InternalError(
                            "bulk insert probe index_order out of bounds".into(),
                        )
                    })?;
                self.build_index_record(row_idx, spec, data, false, true)?;
                let Register::Record(ref probe_record) = self.probe_reg else {
                    return Err(LimboError::InternalError(
                        "bulk insert expected serialized probe record".into(),
                    ));
                };
                let cursor_slot = state
                    .cursors
                    .get_mut(spec.cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert probe index cursor missing".into(),
                    ));
                };
                let seek_res = match cursor.as_btree_mut().seek(
                    SeekKey::IndexKey(probe_record.as_record_ref()),
                    SeekOp::GE { eq_only: true },
                )? {
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                    IOResult::Done(res) => res,
                };
                if matches!(seek_res, SeekResult::Found) {
                    EarliestViolation::record(
                        &mut self.earliest,
                        row_idx,
                        ViolationPhase::Unique(spec.constraint_rank),
                        LimboError::Constraint(format!(
                            "UNIQUE constraint failed: {}",
                            spec.unique_err_desc
                        )),
                    );
                }
                let next_entry = entry_pos.checked_add(1).ok_or_else(|| {
                    LimboError::InternalError("bulk insert probe entry overflow".into())
                })?;
                self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::Index {
                    idx_pos,
                    entry_pos: next_entry,
                });
                Ok(IOResult::Done(()))
            }
            ConflictProbeStage::ForeignKey { fk_pos, row_idx } => {
                let Some(fk) = data.child_fks.get(fk_pos) else {
                    self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::Done);
                    return Ok(IOResult::Done(()));
                };
                // Only immediate FKs participate in PerRow error precedence, and only for rows
                // strictly earlier than `bound_key.0` (on the same row, NotNull/Check/Unique beat FK).
                let row_limit = bound_key.0.min(self.active_len);
                if fk.deferred || row_idx >= row_limit {
                    let next_fk = fk_pos.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("bulk insert probe FK pos overflow".into())
                    })?;
                    self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::ForeignKey {
                        fk_pos: next_fk,
                        row_idx: 0,
                    });
                    return Ok(IOResult::Done(()));
                }
                Self::check_interrupted(program)?;
                let parent_exists =
                    match self.probe_child_fk_row(program, state, data, fk, row_idx)? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    };
                if !parent_exists {
                    EarliestViolation::record(
                        &mut self.earliest,
                        row_idx,
                        ViolationPhase::ForeignKey,
                        LimboError::ForeignKeyConstraint(
                            "FOREIGN KEY constraint failed".to_string(),
                        ),
                    );
                    // No later row on this FK can beat `row_idx`; move to next FK.
                    let next_fk = fk_pos.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("bulk insert probe FK pos overflow".into())
                    })?;
                    self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::ForeignKey {
                        fk_pos: next_fk,
                        row_idx: 0,
                    });
                    return Ok(IOResult::Done(()));
                }
                let next_row = row_idx.checked_add(1).ok_or_else(|| {
                    LimboError::InternalError("bulk insert probe FK row overflow".into())
                })?;
                self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::ForeignKey {
                    fk_pos,
                    row_idx: next_row,
                });
                Ok(IOResult::Done(()))
            }
            ConflictProbeStage::Done => {
                let Some(violation) = self.earliest.take() else {
                    return Err(LimboError::InternalError("missing violation".into()));
                };
                if let Some(last_ok_idx) = violation.row_idx.checked_sub(1) {
                    if let Some(&last_ok_rowid) = self.rowids.get(last_ok_idx) {
                        program.connection.update_last_rowid(last_ok_rowid);
                    }
                }
                Err(violation.error)
            }
        }
    }

    fn run_finalize(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
    ) -> Result<()> {
        // If a skipping summary was installed concurrently while this batch ran (or between
        // prepare and execution), mark it stale so it cannot miss the bulk-inserted rows.
        if data.database_id == MAIN_DB_ID {
            let root_page = state
                .cursors
                .get_mut(data.table_cursor_id)
                .and_then(|c| c.as_mut())
                .map(|c| c.as_btree_mut().root_page());
            if let Some(root) = root_page {
                if program.connection.db.skipping.installs() != self.skip_installs
                    || program.connection.db.skipping.column_of(root).is_some()
                {
                    program.connection.db.skipping.mark_stale(root);
                }
            }
        }

        if let Some(&last_rowid) = self.rowids.last() {
            program.connection.update_last_rowid(last_rowid);
        }
        let n_rows = i64::try_from(self.num_rows)
            .map_err(|_| LimboError::InternalError("bulk insert row count exceeds i64".into()))?;
        if n_rows > 0 {
            state.record_statement_changes(n_rows);
        }
        program.connection.record_bulk_insert_fast_path_run();
        Ok(())
    }
}
