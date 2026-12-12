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
use rustc_hash::{FxHashMap, FxHashSet};

use crate::alloc::TursoIteratorExt;
use crate::error::LimboError;
use crate::mvcc::cursor::NextRowidResult;
use crate::numeric::fp::FpDigits;
use crate::schema::{BTreeTable, CheckConstraint, Index, IndexState, ResolvedFkRef, Schema};
use crate::storage::btree::{BTreeKey, CursorTrait, UnpackedKeyBuf};
use crate::storage::versioned::cursor::VersionedCursor;
use crate::sync::{Arc, Mutex, Weak};
use crate::translate::collate::CollationSeq;
use crate::translate::expr::{comparison_affinity, sanitize_string};
use crate::translate::planner::ROWID_STRS;
use crate::translate::upsert::{ResolvedUpsertTarget, UpsertNamespace, UpsertNamespaceMode};
use crate::types::{
    cmp_in_column, compare_immutable_single, AsValueRef, IOResult, ImmutableRecord, IndexInfo,
    SeekKey, SeekOp, SeekResult, TextRef, TextSubtype, Value, ValueRef,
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

/// Per-connection bulk-insert state, keyed by [`Connection::skipping_id`]: one entry per live
/// connection, each holding at most one program, removed on [`Connection`] drop.
static CONNECTION_BULK: LazyLock<Mutex<FxHashMap<usize, ConnectionBulk>>> =
    LazyLock::new(|| Mutex::new(FxHashMap::default()));

/// One connection's bulk-insert counters and the one program it keeps for its next batch.
#[derive(Default)]
struct ConnectionBulk {
    fast_path_runs: u64,
    program_builds: u64,
    program: Option<CachedBulkProgram>,
}

pub(crate) fn record_fast_path_run(conn_id: usize) {
    let mut map = CONNECTION_BULK.lock();
    let entry = map.entry(conn_id).or_default();
    entry.fast_path_runs = entry.fast_path_runs.saturating_add(1);
}

pub(crate) fn fast_path_runs(conn_id: usize) -> u64 {
    CONNECTION_BULK
        .lock()
        .get(&conn_id)
        .map_or(0, |entry| entry.fast_path_runs)
}

pub(crate) fn program_builds(conn_id: usize) -> u64 {
    CONNECTION_BULK
        .lock()
        .get(&conn_id)
        .map_or(0, |entry| entry.program_builds)
}

/// Removes the connection's counters and kept program; the program drops after the map's lock
/// is released.
pub(crate) fn forget_connection(conn_id: usize) {
    let gone = CONNECTION_BULK.lock().remove(&conn_id);
    drop(gone);
}

/// Takes the connection's kept program out of its slot. It is returned only when `matches` accepts
/// its key; a program of another key is dropped, after the map's lock is released.
pub(crate) fn take_program(
    conn_id: usize,
    matches: impl FnOnce(&BulkProgramKey) -> bool,
) -> Option<CachedBulkProgram> {
    let kept = CONNECTION_BULK
        .lock()
        .get_mut(&conn_id)
        .and_then(|entry| entry.program.take())?;
    if matches(&kept.key) {
        Some(kept)
    } else {
        drop(kept);
        None
    }
}

/// Keeps `program` in the connection's one slot for its next batch; a program the slot held is
/// dropped after the map's lock is released.
pub(crate) fn keep_program(conn_id: usize, program: CachedBulkProgram) {
    let replaced = CONNECTION_BULK
        .lock()
        .entry(conn_id)
        .or_default()
        .program
        .replace(program);
    drop(replaced);
}

pub(crate) fn record_program_build(conn_id: usize) {
    let mut map = CONNECTION_BULK.lock();
    let entry = map.entry(conn_id).or_default();
    entry.program_builds = entry.program_builds.saturating_add(1);
}

/// What a programmatic bulk-insert program was compiled from. A batch reuses the program only
/// when each part is unchanged; the schemas and the pager are compared by identity, held weakly
/// so their allocations cannot be reused by another object while the key lives.
pub(crate) struct BulkProgramKey {
    /// The table as the caller named it.
    pub table: String,
    /// The columns as the caller named them; empty for every insertable column.
    pub columns: Vec<String>,
    pub fk_check_mode: FkCheckMode,
    pub main_schema: Weak<Schema>,
    pub temp_schema: Option<Weak<Schema>>,
    pub pager: std::sync::Weak<crate::Pager>,
    /// [`Connection::prepare_context_generation`]: bumped by every setting that changes
    /// compilation (`PRAGMA foreign_keys`, change capture, an adopted schema, MVCC root
    /// publication).
    pub prepare_generation: u64,
    /// `Database::skipping` installs: a summary installed on the table makes it ineligible.
    pub skipping_installs: u64,
    /// Whether the connection could write internal tables (nested statement or MVCC bootstrap).
    pub privileged: bool,
}

/// The table a kept program writes, as its batches check widths and fall back.
pub(crate) struct CachedBulkTarget {
    pub database_id: usize,
    pub table_name: String,
    pub expected_width: usize,
    pub input_width: usize,
    pub has_rowid: bool,
}

/// A compiled programmatic bulk-insert program and the slot its runs read rows from (`L3`,
/// RES-SCALE10 §1.5): compiled once per [`BulkProgramKey`] and bound to the connection per batch.
pub(crate) struct CachedBulkProgram {
    pub key: BulkProgramKey,
    pub program: Arc<crate::vdbe::PreparedProgram>,
    pub rows: DirectBatch,
    pub target: CachedBulkTarget,
    pub rowid_rule: AbortRowidRule,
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

/// The slot a programmatic bulk-insert program reads its batch from: the batch waiting for the
/// program's `BulkInsert` to take it, or nothing. `BulkInsert` frees the batch's buffer once it
/// has moved the values out, so between runs the slot holds no row and no buffer.
pub(crate) type DirectBatch = Arc<Mutex<Option<DirectRows>>>;

/// Metadata for bottom-up direct presorted fresh index construction from a table scan (`L5`).
#[derive(Debug, Clone)]
pub(crate) struct FreshIndexDirectSpec {
    pub index_cursor_id: CursorID,
    pub col_positions: Vec<usize>,
    pub col_is_rowid_alias: Vec<bool>,
    pub index_info: Arc<IndexInfo>,
    pub unique: bool,
    pub unique_err_desc: String,
    pub pc_done: crate::vdbe::BranchOffset,
}

/// Metadata for bottom-up fresh index construction draining an already-sorted Sorter cursor (`L5`).
#[derive(Debug, Clone)]
pub(crate) struct FreshIndexSorterSpec {
    pub sorter_cursor_id: CursorID,
    pub index_cursor_id: CursorID,
    pub unique: bool,
    pub num_key_cols: usize,
    pub unique_err_desc: String,
    pub pc_done: crate::vdbe::BranchOffset,
}

#[derive(Debug, Clone)]
pub(crate) enum BulkBatchSource {
    /// Prepared SQL `INSERT ... VALUES` template; reusable across `Statement::reset` + re-bind.
    Template {
        row_width: usize,
        cells: Vec<BulkValueSource>,
    },
    /// Programmatic flat row buffer, filled before each run and moved out by it without a
    /// second clone.
    Direct(DirectBatch),
    /// Direct presorted table-scan-to-`FreshTreeBuilder` index build, falling back cleanly to
    /// sorter on out-of-order/non-clean inputs (`L5`).
    FreshIndexDirect(Box<FreshIndexDirectSpec>),
    /// Sorted Sorter-to-`FreshTreeBuilder` index build with O(1) adjacent duplicate check (`L5`).
    FreshIndexFromSorter(Box<FreshIndexSorterSpec>),
}

#[derive(Debug, Clone)]
pub(crate) struct BulkColumnSpec {
    pub name: String,
    pub affinity: Affinity,
    pub notnull: bool,
    pub is_rowid_alias: bool,
    pub input_idx: Option<usize>,
    pub default_value: Value,
    pub has_explicit_default: bool,
}

/// Which unique constraint a targeted `ON CONFLICT (<target>)` clause matches.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum BulkConflictTarget {
    /// Rowid-alias `INTEGER PRIMARY KEY`.
    PrimaryKey,
    /// Secondary `UNIQUE` index (or non-rowid-alias `PRIMARY KEY` index) at `idx_pos` in `indices`.
    UniqueIndex(usize),
}

/// Statement-level conflict/upsert shape parsed at the boundary before eligibility analysis.
pub(crate) enum BulkConflictIntent<'a> {
    Abort,
    OrIgnore,
    OrReplace,
    DoNothing {
        target: Option<&'a ResolvedUpsertTarget>,
    },
    DoUpdate {
        target: &'a ResolvedUpsertTarget,
        sets: &'a [ast::Set],
        table_alias: Option<&'a ast::Name>,
    },
}

/// One compiled `DO UPDATE SET col_idx = expr` assignment.
#[derive(Debug, Clone)]
pub(crate) struct CompiledUpsertSet {
    pub col_idx: usize,
    ops: Vec<UpsertExprOp>,
}

/// Conflict-handling policy executed by `Insn::BulkInsert`.
#[derive(Debug, Clone)]
pub(crate) enum BulkConflictPolicy {
    Abort,
    OrIgnore,
    OrReplacePk,
    DoNothing {
        target: Option<BulkConflictTarget>,
    },
    DoUpdate {
        target: BulkConflictTarget,
        sets: Vec<CompiledUpsertSet>,
        affected_notnull_cols: Vec<usize>,
        affected_non_unique_indices: Vec<usize>,
        affected_checks: Vec<usize>,
        affected_immediate_fks: Vec<usize>,
    },
}

/// Pre-validated `DO UPDATE` metadata carried in [`BulkInsertPlan`] before bound variables are
/// registered into [`ProgramBuilder`] during Pass 2.
pub(crate) enum PlannedConflictPolicy<'a> {
    Abort,
    OrIgnore,
    OrReplacePk,
    DoNothing {
        target: Option<BulkConflictTarget>,
    },
    DoUpdate {
        target: BulkConflictTarget,
        set_pairs: Vec<(usize, &'a Expr)>,
        namespaces: Box<UpsertNamespaceMode>,
        affected_notnull_cols: Vec<usize>,
        affected_non_unique_indices: Vec<usize>,
        affected_checks: Vec<usize>,
        affected_immediate_fks: Vec<usize>,
        sets_read_excluded_rowid: bool,
    },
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
    pub(crate) unique_indices: Vec<usize>,
    pub(crate) child_fks: Vec<BulkChildFkSpec>,
    pub(crate) checks: Vec<CompiledCheck>,
    pub(crate) fk_check_mode: FkCheckMode,
    pub(crate) policy: BulkConflictPolicy,
    /// Non-rowid-alias table column indices retained for deferred secondary-index and
    /// immediate-FK maintenance on updated pre-existing disk rows.
    pub(crate) tracked_cols: Vec<usize>,
    /// Direct map from table column index to slot index in `tracked_cols`.
    pub(crate) col_to_tracked_slot: Vec<Option<usize>>,
    pub(crate) source: BulkBatchSource,
}

/// Prepared table/schema metadata before VDBE cursors are allocated.
pub(crate) struct BulkInsertPlan<'a> {
    pub table: Arc<BTreeTable>,
    pub database_id: usize,
    pub columns: Vec<BulkColumnSpec>,
    pub rowid_input: BulkRowidInput,
    pub indices: Vec<Arc<Index>>,
    pub child_fks: Vec<PlannedChildFk>,
    pub checks: Vec<CompiledCheck>,
    pub input_width: usize,
    pub policy: PlannedConflictPolicy<'a>,
}

/// Returns `true` when `database_id` allocates auto-rowids outside the table transaction's
/// rollback boundary (Pager MVCC atomic allocator or Versioned storage with a dialect-managed
/// rowid counter such as PostgreSQL).
fn has_non_transactional_rowid(connection: &Connection, database_id: usize) -> bool {
    connection.mv_store_for_db(database_id).is_some()
        || (connection.versioned_for(database_id).is_some()
            && connection.dialect().name() != "sqlite")
}

/// Under `Abort`, a batch with an auto/nullable rowid on a non-transactional rowid backend fails
/// closed when it mixes explicit rowids or Stage 2 can raise a conflict.
fn abort_requires_fallback(
    non_transactional: bool,
    has_stage2_conflict: bool,
    rowids: BatchRowidKinds,
) -> bool {
    rowids.saw_auto_or_nullable && non_transactional && (rowids.saw_explicit || has_stage2_conflict)
}

/// The plan facts an `Abort` batch's rowid inputs are judged against, kept once the plan is
/// compiled into a program.
#[derive(Debug, Clone)]
pub(crate) struct AbortRowidRule {
    database_id: usize,
    rowid_input: BulkRowidInput,
    has_stage2_conflict: bool,
}

impl AbortRowidRule {
    /// Whether a batch must fail closed to standard VDBE. `scan` records, across the batch's
    /// rows, the nullable rowid input at the index it is given; it runs only on a
    /// non-transactional rowid backend.
    pub(crate) fn requires_fallback(
        &self,
        connection: &Connection,
        scan: impl FnOnce(usize, &mut BatchRowidKinds),
    ) -> bool {
        let non_transactional = has_non_transactional_rowid(connection, self.database_id);
        let mut rowids = BatchRowidKinds::initial_for(&self.rowid_input);
        if non_transactional {
            if let Some(idx) = self.rowid_input.nullable_input_idx() {
                scan(idx, &mut rowids);
            }
        }
        abort_requires_fallback(non_transactional, self.has_stage2_conflict, rowids)
    }

    /// Whether every batch fails closed, whatever its rows: the rowid kinds the plan's input
    /// alone implies already require it, and a batch's rows only add kinds.
    pub(crate) fn always_requires_fallback(&self, connection: &Connection) -> bool {
        abort_requires_fallback(
            has_non_transactional_rowid(connection, self.database_id),
            self.has_stage2_conflict,
            BatchRowidKinds::initial_for(&self.rowid_input),
        )
    }
}

impl<'a> BulkInsertPlan<'a> {
    pub(crate) fn has_non_transactional_rowid(&self, connection: &Connection) -> bool {
        has_non_transactional_rowid(connection, self.database_id)
    }

    fn has_stage2_conflict(&self, fk_check_mode: FkCheckMode) -> bool {
        self.indices.iter().any(|idx| idx.unique)
            || (matches!(fk_check_mode, FkCheckMode::PerRow)
                && self.child_fks.iter().any(|fk| !fk.deferred))
    }

    pub(crate) fn abort_rowid_rule(&self, fk_check_mode: FkCheckMode) -> AbortRowidRule {
        AbortRowidRule {
            database_id: self.database_id,
            rowid_input: self.rowid_input.clone(),
            has_stage2_conflict: self.has_stage2_conflict(fk_check_mode),
        }
    }

    /// Returns `true` when this batch must fail closed to standard VDBE due to auto/nullable
    /// rowid allocation interactions:
    /// - Under `Abort`: non-transactional rowid backend with mixed explicit+auto rowids or Stage 2
    ///   conflict sources.
    /// - Under conflict policies (`OrIgnore`, `OrReplacePk`, `DoNothing`, `DoUpdate`):
    ///   - any auto/nullable rowid on a non-transactional rowid backend (suppressed/updated rows
    ///     would burn rowids differently from row-by-row `OP_NewRowid`),
    ///   - any auto/nullable rowid when a `CHECK` constraint or secondary index references the
    ///     rowid/rowid-alias column (values would depend on tentative rowid before suppression), or
    ///   - `DoUpdate` whose `SET` expressions read `excluded.rowid` / `excluded.<rowid_alias>`
    ///     while auto-generating rowids.
    pub(crate) fn non_transactional_rowid_requires_fallback(
        &self,
        connection: &Connection,
        fk_check_mode: FkCheckMode,
        rowids: BatchRowidKinds,
    ) -> bool {
        if !rowids.saw_auto_or_nullable {
            return false;
        }
        if matches!(self.policy, PlannedConflictPolicy::Abort) {
            return abort_requires_fallback(
                self.has_non_transactional_rowid(connection),
                self.has_stage2_conflict(fk_check_mode),
                rowids,
            );
        }
        if self.has_non_transactional_rowid(connection) {
            return true;
        }
        let check_uses_rowid = self
            .checks
            .iter()
            .any(|c| c.ops.iter().any(|op| matches!(op, CheckOp::PushRowId)));
        let index_uses_rowid_alias = self.indices.iter().any(|idx| {
            idx.columns.iter().any(|ic| {
                self.columns
                    .get(ic.pos_in_table)
                    .is_some_and(|c| c.is_rowid_alias)
            })
        });
        let sets_read_excluded_rowid = matches!(
            self.policy,
            PlannedConflictPolicy::DoUpdate {
                sets_read_excluded_rowid: true,
                ..
            }
        );
        check_uses_rowid || index_uses_rowid_alias || sets_read_excluded_rowid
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

pub(crate) enum BulkEligibility<'a> {
    Ineligible,
    Eligible(Box<BulkInsertPlan<'a>>),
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
    eval_compiled_check_with(
        check,
        rowid,
        |idx| row_values.get(idx).map(Value::as_value_ref),
        digits,
        eval_stack,
    )
}

fn eval_compiled_check_with<'a>(
    check: &CompiledCheck,
    rowid: i64,
    get_col: impl Fn(usize) -> Option<ValueRef<'a>>,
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
                let val_ref = get_col(*idx).ok_or_else(|| {
                    LimboError::InternalError("bulk insert CHECK column index out of bounds".into())
                })?;
                eval_stack.push(val_ref.to_owned().map_err(|_| LimboError::OutOfMemory)?);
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

// --- Iterative DO UPDATE SET expression compiler & evaluator (no runtime recursion) ---

#[derive(Debug, Clone)]
enum UpsertExprOp {
    PushConst(Value),
    PushParam(NonZero<usize>),
    PushCurrentCol(usize),
    PushCurrentRowId,
    PushExcludedCol(usize),
    PushExcludedRowId,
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
    Concat,
}

enum UpsertCompileTask<'a> {
    Visit(&'a Expr),
    Emit(UpsertExprOp),
}

/// Resolves column affinity for `DO UPDATE` comparisons. Per SQLite (`translate/upsert.rs`),
/// target-table column references carry column affinity whereas `excluded.*` carries `None`.
fn upsert_expr_affinity(
    expr: &Expr,
    table: &BTreeTable,
    namespaces: &UpsertNamespaceMode,
) -> Affinity {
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
                    return if col.is_rowid_alias() {
                        Affinity::Integer
                    } else {
                        col.affinity()
                    };
                }
                if ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&norm)) {
                    return Affinity::Integer;
                }
                return Affinity::None;
            }
            Expr::Qualified(_, col_name) | Expr::DoublyQualified(_, _, col_name) => {
                if namespaces.classify_expr(cur, true) != Some(UpsertNamespace::Target) {
                    return Affinity::None;
                }
                let norm = normalize_ident(col_name.as_str());
                if let Some((_, col)) = table.get_column(&norm) {
                    return if col.is_rowid_alias() {
                        Affinity::Integer
                    } else {
                        col.affinity()
                    };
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

/// Resolves implicit collation for `DO UPDATE` comparisons (`CURRENT` refs only; `excluded.*`
/// carries no implicit collation per `translate/upsert.rs`).
fn upsert_expr_collation(
    expr: &Expr,
    table: &BTreeTable,
    namespaces: &UpsertNamespaceMode,
) -> Option<CollationSeq> {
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
                    return if col.is_rowid_alias() {
                        None
                    } else {
                        Some(col.collation())
                    };
                }
                return None;
            }
            Expr::Qualified(_, col_name) | Expr::DoublyQualified(_, _, col_name) => {
                if namespaces.classify_expr(cur, true) != Some(UpsertNamespace::Target) {
                    return None;
                }
                let norm = normalize_ident(col_name.as_str());
                if let Some((_, col)) = table.get_column(&norm) {
                    return if col.is_rowid_alias() {
                        None
                    } else {
                        Some(col.collation())
                    };
                }
                return None;
            }
            _ => return None,
        }
    }
}

fn resolve_upsert_current_ref(name: &str, table: &BTreeTable) -> Option<UpsertExprOp> {
    let norm = normalize_ident(name);
    if let Some((idx, col)) = table.get_column(&norm) {
        if col.is_rowid_alias() {
            return Some(UpsertExprOp::PushCurrentRowId);
        }
        return Some(UpsertExprOp::PushCurrentCol(idx));
    }
    if ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&norm)) {
        return Some(UpsertExprOp::PushCurrentRowId);
    }
    None
}

fn resolve_upsert_excluded_ref(name: &str, table: &BTreeTable) -> Option<UpsertExprOp> {
    let norm = normalize_ident(name);
    if let Some((idx, col)) = table.get_column(&norm) {
        if col.is_rowid_alias() {
            return Some(UpsertExprOp::PushExcludedRowId);
        }
        return Some(UpsertExprOp::PushExcludedCol(idx));
    }
    if ROWID_STRS.iter().any(|s| s.eq_ignore_ascii_case(&norm)) {
        return Some(UpsertExprOp::PushExcludedRowId);
    }
    None
}

type VarRegistrar<'a> = &'a mut dyn FnMut(&ast::Variable) -> NonZero<usize>;

/// Iteratively compiles (or validates when `register_var` is `None`) a `DO UPDATE SET` expression.
/// Returns `Some((ops, reads_excluded_rowid))` on success, or `None` to fail closed.
fn compile_upsert_set_expr(
    expr: &Expr,
    table: &BTreeTable,
    namespaces: &UpsertNamespaceMode,
    mut register_var: Option<VarRegistrar<'_>>,
) -> Option<(Vec<UpsertExprOp>, bool)> {
    let mut ops = Vec::new();
    let mut reads_excluded_rowid = false;
    let mut stack = vec![UpsertCompileTask::Visit(expr)];

    while let Some(task) = stack.pop() {
        match task {
            UpsertCompileTask::Emit(op) => ops.push(op),
            UpsertCompileTask::Visit(cur) => {
                if let Some(val) = eval_pure_constant_expr(cur) {
                    ops.push(UpsertExprOp::PushConst(val));
                    continue;
                }
                match cur {
                    Expr::Parenthesized(items) => {
                        if items.len() != 1 {
                            return None;
                        }
                        stack.push(UpsertCompileTask::Visit(items.first()?));
                    }
                    Expr::Variable(var) => {
                        if var.trigger_column.is_some() {
                            return None;
                        }
                        if let Some(reg_fn) = register_var.as_deref_mut() {
                            ops.push(UpsertExprOp::PushParam(reg_fn(var)));
                        } else {
                            ops.push(UpsertExprOp::PushConst(Value::Null));
                        }
                    }
                    Expr::Id(name) => {
                        ops.push(resolve_upsert_current_ref(name.as_str(), table)?);
                    }
                    Expr::Qualified(_, col_name) | Expr::DoublyQualified(_, _, col_name) => {
                        match namespaces.classify_expr(cur, true)? {
                            UpsertNamespace::Target => {
                                ops.push(resolve_upsert_current_ref(col_name.as_str(), table)?);
                            }
                            UpsertNamespace::Excluded => {
                                let op = resolve_upsert_excluded_ref(col_name.as_str(), table)?;
                                if matches!(op, UpsertExprOp::PushExcludedRowId) {
                                    reads_excluded_rowid = true;
                                }
                                ops.push(op);
                            }
                            // The ambiguous or unknown name is `translate/upsert.rs`'s to refuse.
                            UpsertNamespace::AmbiguousExcluded | UpsertNamespace::Other => {
                                return None;
                            }
                        }
                    }
                    Expr::IsNull(inner) => {
                        stack.push(UpsertCompileTask::Emit(UpsertExprOp::IsNull));
                        stack.push(UpsertCompileTask::Visit(inner.as_ref()));
                    }
                    Expr::NotNull(inner) => {
                        stack.push(UpsertCompileTask::Emit(UpsertExprOp::NotNull));
                        stack.push(UpsertCompileTask::Visit(inner.as_ref()));
                    }
                    Expr::Unary(op, inner) => {
                        if matches!(op, UnaryOperator::Negative)
                            && matches!(inner.as_ref(), Expr::Literal(Literal::Numeric(_)))
                        {
                            return None;
                        }
                        let emit_op = match op {
                            UnaryOperator::Positive => None,
                            UnaryOperator::Negative => Some(UpsertExprOp::UnaryNeg),
                            UnaryOperator::Not => Some(UpsertExprOp::UnaryNot),
                            UnaryOperator::BitwiseNot => Some(UpsertExprOp::BitNot),
                        };
                        if let Some(op) = emit_op {
                            stack.push(UpsertCompileTask::Emit(op));
                        }
                        stack.push(UpsertCompileTask::Visit(inner.as_ref()));
                    }
                    Expr::Binary(lhs, op, rhs) => {
                        if matches!(op, Operator::Is | Operator::IsNot) {
                            if let Some(is_true_literal) = check_truth_test_rhs(rhs.as_ref()) {
                                let is_not = matches!(op, Operator::IsNot);
                                stack.push(UpsertCompileTask::Emit(UpsertExprOp::IsTrue {
                                    null_value: is_not,
                                    invert: is_not == is_true_literal,
                                }));
                                stack.push(UpsertCompileTask::Visit(lhs.as_ref()));
                                continue;
                            }
                        }
                        let emit_op = match op {
                            Operator::And => UpsertExprOp::And,
                            Operator::Or => UpsertExprOp::Or,
                            Operator::Concat => UpsertExprOp::Concat,
                            Operator::Add => UpsertExprOp::Arith(CheckArithOp::Add),
                            Operator::Subtract => UpsertExprOp::Arith(CheckArithOp::Sub),
                            Operator::Multiply => UpsertExprOp::Arith(CheckArithOp::Mul),
                            Operator::Divide => UpsertExprOp::Arith(CheckArithOp::Div),
                            Operator::Modulus => UpsertExprOp::Arith(CheckArithOp::Rem),
                            Operator::BitwiseAnd => UpsertExprOp::Arith(CheckArithOp::BitAnd),
                            Operator::BitwiseOr => UpsertExprOp::Arith(CheckArithOp::BitOr),
                            Operator::LeftShift => UpsertExprOp::Arith(CheckArithOp::Shl),
                            Operator::RightShift => UpsertExprOp::Arith(CheckArithOp::Shr),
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
                                let lhs_aff = upsert_expr_affinity(lhs.as_ref(), table, namespaces);
                                let rhs_aff = upsert_expr_affinity(rhs.as_ref(), table, namespaces);
                                let affinity = comparison_affinity(lhs_aff, rhs_aff, None, None);
                                let collation =
                                    upsert_expr_collation(lhs.as_ref(), table, namespaces)
                                        .or_else(|| {
                                            upsert_expr_collation(rhs.as_ref(), table, namespaces)
                                        })
                                        .unwrap_or(CollationSeq::Binary);
                                if matches!(collation, CollationSeq::Custom(_)) {
                                    return None;
                                }
                                UpsertExprOp::Cmp {
                                    op: cmp_op,
                                    affinity,
                                    collation,
                                }
                            }
                            _ => return None,
                        };
                        stack.push(UpsertCompileTask::Emit(emit_op));
                        stack.push(UpsertCompileTask::Visit(rhs.as_ref()));
                        stack.push(UpsertCompileTask::Visit(lhs.as_ref()));
                    }
                    _ => return None,
                }
            }
        }
    }

    Some((ops, reads_excluded_rowid))
}

struct UpsertEvalCtx<'a> {
    current_rowid: i64,
    current_row: &'a SlabRow,
    excluded_rowid: i64,
    excluded_vals: &'a [Value],
    state: &'a ProgramState,
    digits: FpDigits,
}

#[inline]
fn value_ref_affinity_settled(val: &ValueRef<'_>, affinity: Affinity) -> bool {
    match affinity {
        Affinity::Blob | Affinity::None => true,
        Affinity::Text => matches!(val, ValueRef::Text(_) | ValueRef::Null | ValueRef::Blob(_)),
        Affinity::Integer | Affinity::Numeric => matches!(
            val,
            ValueRef::Numeric(crate::numeric::Numeric::Integer(_))
                | ValueRef::Null
                | ValueRef::Blob(_)
        ),
        Affinity::Real => match val {
            ValueRef::Numeric(crate::numeric::Numeric::Float(f)) => *f != 0.0,
            ValueRef::Null | ValueRef::Blob(_) => true,
            _ => false,
        },
    }
}

fn eval_upsert_set_into_slab(
    set: &CompiledUpsertSet,
    col_affinity: Affinity,
    ctx: &UpsertEvalCtx<'_>,
    eval_stack: &mut Vec<Value>,
    out: &mut SlabRow,
) -> Result<()> {
    if set.ops.len() == 1 {
        let borrowed = match set.ops.first() {
            Some(UpsertExprOp::PushExcludedCol(idx)) => Some(
                ctx.excluded_vals
                    .get(*idx)
                    .ok_or_else(|| {
                        LimboError::InternalError(
                            "bulk upsert excluded column out of bounds".into(),
                        )
                    })?
                    .as_value_ref(),
            ),
            Some(UpsertExprOp::PushCurrentCol(idx)) => {
                Some(ctx.current_row.get_ref(*idx).ok_or_else(|| {
                    LimboError::InternalError("bulk upsert current column out of bounds".into())
                })?)
            }
            Some(UpsertExprOp::PushConst(v)) => Some(v.as_value_ref()),
            Some(UpsertExprOp::PushParam(p)) => Some(
                ctx.state
                    .parameters
                    .get(p.get().saturating_sub(1))
                    .map(Value::as_value_ref)
                    .unwrap_or(ValueRef::Null),
            ),
            Some(UpsertExprOp::PushCurrentRowId) => Some(ValueRef::Numeric(
                crate::numeric::Numeric::Integer(ctx.current_rowid),
            )),
            Some(UpsertExprOp::PushExcludedRowId) => Some(ValueRef::Numeric(
                crate::numeric::Numeric::Integer(ctx.excluded_rowid),
            )),
            _ => None,
        };
        if let Some(val_ref) = borrowed {
            if value_ref_affinity_settled(&val_ref, col_affinity) {
                return out.push_ref(val_ref);
            }
            let mut val = val_ref.to_owned().map_err(|_| LimboError::OutOfMemory)?;
            apply_affinity_value(&mut val, col_affinity, ctx.digits);
            return out.push_ref(val.as_value_ref());
        }
    }
    let mut val = eval_compiled_upsert_set(set, ctx, eval_stack)?;
    apply_affinity_value(&mut val, col_affinity, ctx.digits);
    out.push_ref(val.as_value_ref())
}

fn eval_compiled_upsert_set(
    set: &CompiledUpsertSet,
    ctx: &UpsertEvalCtx<'_>,
    eval_stack: &mut Vec<Value>,
) -> Result<Value> {
    eval_stack.clear();
    let underflow =
        || LimboError::InternalError("bulk upsert SET evaluator stack underflow".into());

    for op in &set.ops {
        match op {
            UpsertExprOp::PushConst(v) => eval_stack.push(v.clone()),
            UpsertExprOp::PushParam(p) => eval_stack.push(ctx.state.get_parameter(*p)),
            UpsertExprOp::PushCurrentCol(idx) => {
                let val_ref = ctx.current_row.get_ref(*idx).ok_or_else(|| {
                    LimboError::InternalError("bulk upsert current column out of bounds".into())
                })?;
                eval_stack.push(val_ref.to_owned().map_err(|_| LimboError::OutOfMemory)?);
            }
            UpsertExprOp::PushCurrentRowId => eval_stack.push(Value::from_i64(ctx.current_rowid)),
            UpsertExprOp::PushExcludedCol(idx) => {
                let val = ctx.excluded_vals.get(*idx).ok_or_else(|| {
                    LimboError::InternalError("bulk upsert excluded column out of bounds".into())
                })?;
                eval_stack.push(val.clone());
            }
            UpsertExprOp::PushExcludedRowId => eval_stack.push(Value::from_i64(ctx.excluded_rowid)),
            UpsertExprOp::UnaryNeg => {
                let v = eval_stack.pop().ok_or_else(underflow)?;
                eval_stack.push(Value::from_i64(0).exec_subtract(&v));
            }
            UpsertExprOp::UnaryNot => {
                let v = eval_stack.pop().ok_or_else(underflow)?;
                eval_stack.push(v.exec_boolean_not());
            }
            UpsertExprOp::BitNot => {
                let v = eval_stack.pop().ok_or_else(underflow)?;
                eval_stack.push(v.exec_bit_not());
            }
            UpsertExprOp::IsNull => {
                let v = eval_stack.pop().ok_or_else(underflow)?;
                eval_stack.push(Value::from_i64(if matches!(v, Value::Null) {
                    1
                } else {
                    0
                }));
            }
            UpsertExprOp::NotNull => {
                let v = eval_stack.pop().ok_or_else(underflow)?;
                eval_stack.push(Value::from_i64(if matches!(v, Value::Null) {
                    0
                } else {
                    1
                }));
            }
            UpsertExprOp::IsTrue { null_value, invert } => {
                let v = eval_stack.pop().ok_or_else(underflow)?;
                let res = match crate::numeric::Numeric::from_value(&v).map(|n| n.to_bool()) {
                    None => i64::from(*null_value),
                    Some(is_truthy) => i64::from(if *invert { !is_truthy } else { is_truthy }),
                };
                eval_stack.push(Value::from_i64(res));
            }
            UpsertExprOp::Cmp {
                op,
                affinity,
                collation,
            } => {
                let rhs = eval_stack.pop().ok_or_else(underflow)?;
                let lhs = eval_stack.pop().ok_or_else(underflow)?;
                eval_stack.push(eval_check_cmp(
                    &lhs, &rhs, *op, *affinity, *collation, ctx.digits,
                ));
            }
            UpsertExprOp::And => {
                let rhs = eval_stack.pop().ok_or_else(underflow)?;
                let lhs = eval_stack.pop().ok_or_else(underflow)?;
                eval_stack.push(lhs.exec_and(&rhs));
            }
            UpsertExprOp::Or => {
                let rhs = eval_stack.pop().ok_or_else(underflow)?;
                let lhs = eval_stack.pop().ok_or_else(underflow)?;
                eval_stack.push(lhs.exec_or(&rhs));
            }
            UpsertExprOp::Arith(arith) => {
                let rhs = eval_stack.pop().ok_or_else(underflow)?;
                let lhs = eval_stack.pop().ok_or_else(underflow)?;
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
            UpsertExprOp::Concat => {
                let rhs = eval_stack.pop().ok_or_else(underflow)?;
                let lhs = eval_stack.pop().ok_or_else(underflow)?;
                eval_stack.push(lhs.exec_concat(&rhs, ctx.digits)?);
            }
        }
    }

    eval_stack.pop().ok_or_else(underflow)
}

fn value_refs_bit_identical(a: ValueRef<'_>, b: ValueRef<'_>) -> bool {
    match (a, b) {
        (ValueRef::Null, ValueRef::Null) => true,
        (
            ValueRef::Numeric(crate::numeric::Numeric::Integer(x)),
            ValueRef::Numeric(crate::numeric::Numeric::Integer(y)),
        ) => x == y,
        (
            ValueRef::Numeric(crate::numeric::Numeric::Float(x)),
            ValueRef::Numeric(crate::numeric::Numeric::Float(y)),
        ) => f64::from(x).to_bits() == f64::from(y).to_bits(),
        (ValueRef::Text(x), ValueRef::Text(y)) => x.as_str() == y.as_str(),
        (ValueRef::Blob(x), ValueRef::Blob(y)) => x == y,
        _ => false,
    }
}

fn resolve_bulk_conflict_target(
    target: &ResolvedUpsertTarget,
    table: &BTreeTable,
    indices: &[Arc<Index>],
) -> Option<BulkConflictTarget> {
    match target {
        ResolvedUpsertTarget::PrimaryKey => {
            table.get_rowid_alias_column()?;
            Some(BulkConflictTarget::PrimaryKey)
        }
        ResolvedUpsertTarget::Index(idx) => {
            let pos = indices
                .iter()
                .position(|cand| cand.unique && Arc::ptr_eq(cand, idx))?;
            Some(BulkConflictTarget::UniqueIndex(pos))
        }
        ResolvedUpsertTarget::CatchAll => None,
    }
}

/// Normalizes `DO UPDATE SET` items into `(col_idx, &Expr)` pairs with last-assignment-wins
/// semantics without mutating the AST; returns `None` on arity mismatch or invalid column.
fn collect_bulk_set_pairs<'a>(
    table: &BTreeTable,
    set_items: &'a [ast::Set],
) -> Option<Vec<(usize, &'a Expr)>> {
    let mut out: Vec<(usize, &'a Expr)> = Vec::new();
    for set in set_items {
        let rhs_exprs: Vec<&'a Expr> = match set.expr.as_ref() {
            Expr::Parenthesized(items) if set.col_names.len() > 1 => {
                items.iter().map(Box::as_ref).collect()
            }
            other => vec![other],
        };
        if set.col_names.len() != rhs_exprs.len() {
            return None;
        }
        for (col_name, expr) in set.col_names.iter().zip(rhs_exprs) {
            let norm = normalize_ident(col_name.as_str());
            let (idx, col) = table.get_column(&norm)?;
            if col.is_generated() {
                return None;
            }
            if let Some(existing) = out.iter_mut().find(|(c, _)| *c == idx) {
                existing.1 = expr;
            } else {
                out.push((idx, expr));
            }
        }
    }
    if out.is_empty() {
        return None;
    }
    Some(out)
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
pub(crate) struct BulkEligibilityContext<'a, 'u> {
    pub table: &'a Arc<BTreeTable>,
    pub schema: &'a Schema,
    pub temp_schema: Option<&'a Schema>,
    pub database_id: usize,
    pub connection: &'a Connection,
    pub conflict: BulkConflictIntent<'u>,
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
pub(crate) fn analyze_eligibility<'u>(
    ctx: &BulkEligibilityContext<'_, 'u>,
) -> Result<BulkEligibility<'u>> {
    let table = ctx.table;
    let schema = ctx.schema;
    let temp_schema = ctx.temp_schema;
    let database_id = ctx.database_id;
    let connection = ctx.connection;
    let columns = ctx.columns;
    let cdc_active = ctx.cdc_active;
    let is_subprogram = ctx.is_subprogram;

    if is_subprogram || cdc_active {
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
            has_explicit_default: col.default.is_some(),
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

    let planned_policy = match &ctx.conflict {
        BulkConflictIntent::Abort => PlannedConflictPolicy::Abort,
        BulkConflictIntent::OrIgnore => PlannedConflictPolicy::OrIgnore,
        BulkConflictIntent::OrReplace => {
            if forbids_null_rowid_alias
                || table.get_rowid_alias_column().is_none()
                || indices.iter().any(|idx| idx.unique)
                || !planned_fks.is_empty()
            {
                return Ok(BulkEligibility::Ineligible);
            }
            PlannedConflictPolicy::OrReplacePk
        }
        BulkConflictIntent::DoNothing { target } => {
            let resolved = match target {
                None => None,
                Some(t) => match resolve_bulk_conflict_target(t, table, &indices) {
                    Some(bt) => Some(bt),
                    None => return Ok(BulkEligibility::Ineligible),
                },
            };
            PlannedConflictPolicy::DoNothing { target: resolved }
        }
        BulkConflictIntent::DoUpdate {
            target,
            sets,
            table_alias,
        } => {
            let Some(database) = connection.get_declared_database_name_by_index(database_id) else {
                return Ok(BulkEligibility::Ineligible);
            };
            let namespaces = UpsertNamespaceMode::new(
                connection.dialect().name() == "postgres",
                table,
                *table_alias,
                database,
            );
            if namespaces.target_may_collide_excluded() {
                return Ok(BulkEligibility::Ineligible);
            }
            let Some(resolved_target) = resolve_bulk_conflict_target(target, table, &indices)
            else {
                return Ok(BulkEligibility::Ineligible);
            };
            let Some(set_pairs) = collect_bulk_set_pairs(table, sets) else {
                return Ok(BulkEligibility::Ineligible);
            };
            let mut updated_cols = FxHashSet::default();
            let mut sets_read_excluded_rowid = false;
            for &(col_idx, expr) in &set_pairs {
                let Some(spec) = col_specs.get(col_idx) else {
                    return Ok(BulkEligibility::Ineligible);
                };
                if spec.is_rowid_alias {
                    return Ok(BulkEligibility::Ineligible);
                }
                if indices.iter().any(|idx| {
                    idx.unique && idx.columns.iter().any(|ic| ic.pos_in_table == col_idx)
                }) {
                    return Ok(BulkEligibility::Ineligible);
                }
                if planned_fks
                    .iter()
                    .any(|fk| fk.deferred && fk.child_col_positions.contains(&col_idx))
                {
                    return Ok(BulkEligibility::Ineligible);
                }
                let Some((_, reads_excl_rid)) =
                    compile_upsert_set_expr(expr, table, &namespaces, None)
                else {
                    return Ok(BulkEligibility::Ineligible);
                };
                if reads_excl_rid {
                    sets_read_excluded_rowid = true;
                }
                updated_cols.insert(col_idx);
            }
            let affected_notnull_cols: Vec<usize> = col_specs
                .iter()
                .enumerate()
                .filter(|(col_idx, spec)| {
                    spec.notnull && !spec.is_rowid_alias && updated_cols.contains(col_idx)
                })
                .map(|(col_idx, _)| col_idx)
                .collect();
            let affected_non_unique_indices: Vec<usize> = indices
                .iter()
                .enumerate()
                .filter(|(_, idx)| {
                    !idx.unique
                        && idx
                            .columns
                            .iter()
                            .any(|ic| updated_cols.contains(&ic.pos_in_table))
                })
                .map(|(pos, _)| pos)
                .collect();
            let affected_checks: Vec<usize> = checks
                .iter()
                .enumerate()
                .filter(|(_, chk)| {
                    let mut has_col_or_rowid = false;
                    for op in &chk.ops {
                        match op {
                            CheckOp::PushCol(c) => {
                                has_col_or_rowid = true;
                                if updated_cols.contains(c) {
                                    return true;
                                }
                            }
                            CheckOp::PushRowId => {
                                has_col_or_rowid = true;
                            }
                            _ => {}
                        }
                    }
                    !has_col_or_rowid
                })
                .map(|(pos, _)| pos)
                .collect();
            let affected_immediate_fks: Vec<usize> = planned_fks
                .iter()
                .enumerate()
                .filter(|(_, fk)| {
                    !fk.deferred
                        && fk
                            .child_col_positions
                            .iter()
                            .any(|c| updated_cols.contains(c))
                })
                .map(|(pos, _)| pos)
                .collect();
            PlannedConflictPolicy::DoUpdate {
                target: resolved_target,
                set_pairs,
                namespaces: Box::new(namespaces),
                affected_notnull_cols,
                affected_non_unique_indices,
                affected_checks,
                affected_immediate_fks,
                sets_read_excluded_rowid,
            }
        }
    };

    let needs_all_defaults = matches!(
        planned_policy,
        PlannedConflictPolicy::OrReplacePk | PlannedConflictPolicy::DoUpdate { .. }
    );
    // Evaluate constant defaults for omitted regular columns (and all regular columns when
    // OR REPLACE or DO UPDATE may read defaults for NOT NULL substitution or short disk rows).
    for (col, spec) in table_cols.iter().zip(col_specs.iter_mut()) {
        if spec.is_rowid_alias || (!needs_all_defaults && spec.input_idx.is_some()) {
            continue;
        }
        if let Some(default_expr) = col.default.as_deref() {
            let Some(val) = eval_pure_constant_expr(default_expr) else {
                return Ok(BulkEligibility::Ineligible);
            };
            spec.default_value = val;
        }
    }

    Ok(BulkEligibility::Eligible(Box::new(BulkInsertPlan {
        table: Arc::clone(table),
        database_id,
        columns: col_specs,
        rowid_input,
        indices,
        child_fks: planned_fks,
        checks,
        input_width,
        policy: planned_policy,
    })))
}

/// Emits cursor opens (`OpenWrite` for table + secondary indexes, `OpenRead` for child FK
/// parents), `Insn::BulkInsert`, and cursor closes into `program`.
pub(crate) fn emit_bulk_insert_program_body(
    program: &mut ProgramBuilder,
    plan: BulkInsertPlan<'_>,
    source: BulkBatchSource,
    fk_check_mode: FkCheckMode,
) -> Result<()> {
    let policy = match plan.policy {
        PlannedConflictPolicy::Abort => BulkConflictPolicy::Abort,
        PlannedConflictPolicy::OrIgnore => BulkConflictPolicy::OrIgnore,
        PlannedConflictPolicy::OrReplacePk => BulkConflictPolicy::OrReplacePk,
        PlannedConflictPolicy::DoNothing { target } => BulkConflictPolicy::DoNothing { target },
        PlannedConflictPolicy::DoUpdate {
            target,
            set_pairs,
            namespaces,
            affected_notnull_cols,
            affected_non_unique_indices,
            affected_checks,
            affected_immediate_fks,
            ..
        } => {
            let mut compiled_sets = Vec::new();
            compiled_sets
                .try_reserve_exact(set_pairs.len())
                .map_err(|_| LimboError::OutOfMemory)?;
            let mut reg_var = |var: &ast::Variable| program.register_variable(var);
            for (col_idx, expr) in set_pairs {
                let Some((ops, _)) =
                    compile_upsert_set_expr(expr, &plan.table, &namespaces, Some(&mut reg_var))
                else {
                    return Err(LimboError::InternalError(
                        "pre-validated DO UPDATE SET expression failed compilation".into(),
                    ));
                };
                compiled_sets.push(CompiledUpsertSet { col_idx, ops });
            }
            BulkConflictPolicy::DoUpdate {
                target,
                sets: compiled_sets,
                affected_notnull_cols,
                affected_non_unique_indices,
                affected_checks,
                affected_immediate_fks,
            }
        }
    };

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

    let unique_indices: Vec<usize> = index_specs
        .iter()
        .enumerate()
        .filter_map(|(pos, spec)| if spec.unique { Some(pos) } else { None })
        .collect();

    let mut col_to_tracked_slot = Vec::new();
    col_to_tracked_slot
        .try_reserve_exact(plan.columns.len())
        .map_err(|_| LimboError::OutOfMemory)?;
    col_to_tracked_slot.resize(plan.columns.len(), None);
    let mut tracked_cols = Vec::new();
    let mut mark_tracked = |col_pos: usize| -> Result<()> {
        if plan.columns.get(col_pos).is_some_and(|c| c.is_rowid_alias) {
            return Ok(());
        }
        if let Some(slot_ref) = col_to_tracked_slot.get_mut(col_pos) {
            if slot_ref.is_none() {
                let slot = tracked_cols.len();
                tracked_cols
                    .try_reserve(1)
                    .map_err(|_| LimboError::OutOfMemory)?;
                tracked_cols.push(col_pos);
                *slot_ref = Some(slot);
            }
        }
        Ok(())
    };
    match &policy {
        BulkConflictPolicy::OrReplacePk => {
            for spec in &index_specs {
                if !spec.unique {
                    for &col_pos in &spec.col_positions {
                        mark_tracked(col_pos)?;
                    }
                }
            }
        }
        BulkConflictPolicy::DoUpdate {
            affected_non_unique_indices,
            affected_immediate_fks,
            ..
        } => {
            for &idx_pos in affected_non_unique_indices {
                if let Some(spec) = index_specs.get(idx_pos) {
                    for &col_pos in &spec.col_positions {
                        mark_tracked(col_pos)?;
                    }
                }
            }
            for &fk_pos in affected_immediate_fks {
                if let Some(fk) = child_fk_specs.get(fk_pos) {
                    for &col_pos in &fk.child_col_positions {
                        mark_tracked(col_pos)?;
                    }
                }
            }
        }
        BulkConflictPolicy::Abort
        | BulkConflictPolicy::OrIgnore
        | BulkConflictPolicy::DoNothing { .. } => {}
    }

    program.emit_insn(Insn::BulkInsert {
        data: Box::new(BulkInsertData {
            database_id,
            table_cursor_id,
            table_name: plan.table.name.clone(),
            columns: plan.columns,
            rowid_input: plan.rowid_input,
            indices: index_specs,
            unique_indices,
            child_fks: child_fk_specs,
            checks: plan.checks,
            fk_check_mode,
            policy,
            tracked_cols,
            col_to_tracked_slot,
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
enum DeleteStep {
    Seek,
    Delete,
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
    /// Dispatches all non-`Abort` policies into `#[inline(never)] step_conflict_inner` with state
    /// stored inside `Box<ConflictBatchState>` so plain `Abort` `step_inner` stays lean.
    Conflict,
    Finalize,
}

#[derive(Debug, Clone, Copy)]
enum PkRunStep {
    Seek,
    ReadExisting,
    Insert,
}

#[derive(Debug, Clone, Copy)]
enum UniqueTargetStep {
    Seek,
    ReadRowid,
    Insert,
}

#[derive(Debug, Clone, Copy)]
enum TableMergeStep {
    Seek,
    ReadExisting,
    Insert,
}

#[derive(Debug, Clone, Copy)]
enum TableMergeOp {
    DiskUpdateRun {
        rowid: i64,
        run_start: usize,
        run_end: usize,
        first_row_idx: usize,
    },
    Fresh {
        rowid: i64,
        row_idx: usize,
    },
}

impl TableMergeOp {
    fn sort_key(&self) -> (i64, u8, usize) {
        match *self {
            TableMergeOp::DiskUpdateRun {
                rowid,
                first_row_idx,
                ..
            } => (rowid, 0, first_row_idx),
            TableMergeOp::Fresh { rowid, row_idx } => (rowid, 1, row_idx),
        }
    }
}

#[derive(Debug, Clone, Copy)]
enum RowByRowStep {
    Start,
    ProbeTargetUnique { target_idx: usize },
    ReadTargetRowid { target_idx: usize },
    ProbeTable,
    ProbeUnique { u_pos: usize },
    SeekExistingTable,
    ReadExistingTable,
    WriteExistingTable,
    SeekAutoTable,
    InsertTable,
    InsertUnique { u_pos: usize },
}

#[derive(Debug, Clone, Copy)]
struct SortedUniqueTargetPhase {
    target_idx: usize,
    run_start: usize,
    run_end: usize,
    step: UniqueTargetStep,
}

#[derive(Debug, Clone, Copy)]
struct SortedMergedTablePhase {
    op_pos: usize,
    step: TableMergeStep,
    skip_pk_conflict_check: bool,
    skip_target_idx: Option<usize>,
}

#[derive(Debug, Clone, Copy)]
struct UntargetedUniquePhase {
    u_pos: usize,
    entry_pos: usize,
    prepared: bool,
    step: WriteStep,
    skip_target_idx: Option<usize>,
}

#[derive(Debug, Clone, Copy)]
struct ConflictFkPhase {
    fk_pos: usize,
    item_pos: usize,
    checking_updated: bool,
    deferred_delta: isize,
}

struct DoUpdateSpecRef<'a> {
    sets: &'a [CompiledUpsertSet],
    affected_notnull_cols: &'a [usize],
    affected_checks: &'a [usize],
    ignore_checks: bool,
}

struct DoUpdateApplyCtx<'a> {
    current_rowid: i64,
    excluded_rowid: i64,
    excluded_vals: &'a [Value],
    state: &'a ProgramState,
    digits: FpDigits,
    data: &'a BulkInsertData,
}

struct DoUpdateFoldEnv<'a> {
    values: &'a [Value],
    num_cols: usize,
    explicit_rowids: &'a [Option<i64>],
    current_rowid: i64,
    is_fresh_base: bool,
    is_postgres: bool,
    digits: FpDigits,
    spec: DoUpdateSpecRef<'a>,
    state: &'a ProgramState,
    data: &'a BulkInsertData,
}

struct IndexRowRefCmpCtx<'a> {
    values: &'a [Value],
    rowids: &'a [i64],
    num_cols: usize,
    tracked: &'a ConflictTrackedSlab,
    spec: &'a BulkIndexSpec,
    data: &'a BulkInsertData,
}

#[derive(Debug, Clone, Copy)]
enum ConflictExecPhase {
    PrepareStage1,
    /// Path 1: Explicit-PK sorted single-pass over contiguous same-rowid runs in `table_order`.
    SortedPkTable {
        run_start: usize,
        run_end: usize,
        step: PkRunStep,
    },
    /// Path 2a (K0 fast path): auto-rowid + single unique index optimistic single-pass.
    K0FetchMaxRowid {
        target_idx: usize,
        seek_done: bool,
    },
    K0ProbeOrInsertTarget {
        target_idx: usize,
        pos: usize,
        step: UniqueTargetStep,
    },
    K0FixupTargetDelete {
        target_idx: usize,
        pos: usize,
        step: DeleteStep,
    },
    K0FixupTargetInsert {
        target_idx: usize,
        pos: usize,
        step: WriteStep,
    },
    K0ApplyTableZeroConflict {
        row_idx: usize,
        step: WriteStep,
    },
    /// Path 2b: Explicit-PK + targeted `UniqueIndex(target_idx)` sorted single-pass.
    SortedUniqueTargetIndex(SortedUniqueTargetPhase),
    /// Merged sorted Table pass shared by Path 2a (when conflicts occurred) and Path 2b.
    SortedMergedTable(SortedMergedTablePhase),
    /// Untargeted secondary `UNIQUE` index single-pass (fresh rows only), shared by Paths 1 & 2b.
    ApplyUntargetedUnique(UntargetedUniquePhase),
    /// Path 3: Fused single-pass row-by-row probe+insert (PK-sorted when safe, arrival otherwise).
    RowByRowFetchMaxRowid {
        seek_done: bool,
    },
    RowByRow {
        order_pos: usize,
        step: RowByRowStep,
    },
    AssignRandomRowid {
        order_pos: usize,
        attempts: u32,
        candidate: Option<i64>,
    },
    /// Shared tail: check earliest error, apply deferred NULL unique & non-unique indexes, FKs.
    PrepareSecondaryTail,
    ApplySecondaryDelete {
        idx_pos: usize,
        entry_pos: usize,
        step: DeleteStep,
    },
    ApplySecondaryInsert {
        idx_pos: usize,
        entry_pos: usize,
        step: WriteStep,
    },
    CheckFks(ConflictFkPhase),
}

/// Copy-only value slot referencing variable-length text/blob bytes stored in a companion
/// statement-owned contiguous [`SlabBytes`] arena.
#[derive(Debug, Clone, Copy)]
enum SlabValue {
    Null,
    Numeric(crate::numeric::Numeric),
    Text {
        start: usize,
        len: usize,
        subtype: TextSubtype,
    },
    Blob {
        start: usize,
        len: usize,
    },
}

#[inline]
fn scratch_retain_limit_bytes() -> usize {
    // OS virtual-memory page size: release oversized multi-page scratch across resets while
    // keeping small hot-path buffers warm with zero picked constants.
    crate::storage::versioned::memory::os_page_size().unwrap_or(0)
}

/// Scratch bytes one chunk of a leaf-batched table insert holds: one versioned leaf page, the
/// most one descent of the leaf batch fills (`Tree::insert_sorted_fresh_leaf_batch`).
const LEAF_BATCH_BYTES: usize = crate::storage::versioned::page::PAGE_SIZE;

/// Scratch bytes a chunk holds per row beside its record: its key and span, and its pair.
const LEAF_BATCH_ROW_BYTES: usize = std::mem::size_of::<([u8; 8], usize, usize)>()
    .saturating_add(std::mem::size_of::<(&[u8], &[u8])>());

/// The most rows one chunk holds: each costs at least [`LEAF_BATCH_ROW_BYTES`] of
/// [`LEAF_BATCH_BYTES`].
const LEAF_BATCH_ROWS: usize = match LEAF_BATCH_BYTES.checked_div(LEAF_BATCH_ROW_BYTES) {
    Some(rows) => rows,
    None => 0,
};

/// The versioned table cursor of a bulk insert's table.
fn versioned_table_cursor<'a>(
    state: &'a mut ProgramState,
    data: &BulkInsertData,
) -> Result<&'a mut VersionedCursor> {
    let cursor = state
        .cursors
        .get_mut(data.table_cursor_id)
        .and_then(|c| c.as_mut())
        .ok_or_else(|| LimboError::InternalError("bulk insert table cursor missing".into()))?;
    let btree = cursor.as_btree_mut() as &mut dyn Any;
    btree
        .downcast_mut::<VersionedCursor>()
        .ok_or_else(|| LimboError::InternalError("bulk insert table cursor not versioned".into()))
}

/// The first `rows` spans of a chunk's fixed span array.
fn held_spans(
    spans: &[([u8; 8], usize, usize); LEAF_BATCH_ROWS],
    rows: usize,
) -> Result<&[([u8; 8], usize, usize)]> {
    spans.get(..rows).ok_or_else(|| {
        LimboError::InternalError("bulk insert chunk holds more rows than a leaf page".into())
    })
}

/// Inserts one chunk of sorted fresh rows, `spans` keying record ranges of `bytes`.
fn insert_leaf_chunk(
    cursor: &mut VersionedCursor,
    bytes: &[u8],
    spans: &[([u8; 8], usize, usize)],
    max_rowid: Option<i64>,
) -> Result<crate::storage::versioned::version::BatchInsertOutcome> {
    let mut pairs: [(&[u8], &[u8]); LEAF_BATCH_ROWS] = [(&[], &[]); LEAF_BATCH_ROWS];
    let rows = pairs.get_mut(..spans.len()).ok_or_else(|| {
        LimboError::InternalError("bulk insert chunk holds more rows than a leaf page".into())
    })?;
    for ((key, start, end), pair) in spans.iter().zip(rows.iter_mut()) {
        let value = bytes.get(*start..*end).ok_or_else(|| {
            LimboError::InternalError("bulk insert batch record slice out of range".into())
        })?;
        *pair = (key.as_slice(), value);
    }
    cursor.insert_sorted_fresh_rowid_batch(rows, max_rowid)
}

/// A chunk's conflict, if any, as `(position, rows inserted)` in the whole batch's `table_order`,
/// the chunk beginning at `chunk_first` after every earlier row went in.
fn chunk_conflict(
    chunk_first: usize,
    outcome: crate::storage::versioned::version::BatchInsertOutcome,
) -> Result<Option<(usize, usize)>> {
    match outcome {
        crate::storage::versioned::version::BatchInsertOutcome::AllInserted => Ok(None),
        crate::storage::versioned::version::BatchInsertOutcome::ConflictAt { pos, inserted } => {
            let at = chunk_first
                .checked_add(pos)
                .ok_or(LimboError::IntegerOverflow)?;
            let went_in = chunk_first
                .checked_add(inserted)
                .ok_or(LimboError::IntegerOverflow)?;
            Ok(Some((at, went_in)))
        }
    }
}

#[inline]
fn clear_vec_bounded<T>(v: &mut Vec<T>, limit_bytes: usize) {
    v.clear();
    if v.capacity().saturating_mul(std::mem::size_of::<T>()) > limit_bytes {
        v.shrink_to_fit();
    }
}

/// Reusable contiguous byte arena backing [`SlabValue`] text and blob slices whose capacity
/// survives `clear_for_reuse()` up to one OS VM page across prepared-statement runs, and compacts
/// when dead overwritten bytes exceed live referenced bytes (`2x` amortized bound).
#[derive(Debug, Default)]
struct SlabBytes {
    text: String,
    blobs: Vec<u8>,
    live_text_bytes: usize,
    live_blob_bytes: usize,
}

impl SlabBytes {
    #[inline]
    fn clear(&mut self) {
        self.text.clear();
        self.blobs.clear();
        self.live_text_bytes = 0;
        self.live_blob_bytes = 0;
    }

    #[inline]
    fn clear_and_shrink(&mut self, limit_bytes: usize) {
        self.clear();
        if self.text.capacity() > limit_bytes {
            self.text.shrink_to_fit();
        }
        if self.blobs.capacity() > limit_bytes {
            self.blobs.shrink_to_fit();
        }
    }

    #[inline]
    fn retire(&mut self, old: SlabValue) {
        match old {
            SlabValue::Text { len, .. } => {
                self.live_text_bytes = self.live_text_bytes.saturating_sub(len);
            }
            SlabValue::Blob { len, .. } => {
                self.live_blob_bytes = self.live_blob_bytes.saturating_sub(len);
            }
            SlabValue::Null | SlabValue::Numeric(_) => {}
        }
    }

    #[inline]
    fn equals_ref(&self, slot: SlabValue, val: ValueRef<'_>) -> bool {
        match (self.resolve(slot), val) {
            (ValueRef::Null, ValueRef::Null) => true,
            (
                ValueRef::Numeric(crate::numeric::Numeric::Integer(a)),
                ValueRef::Numeric(crate::numeric::Numeric::Integer(b)),
            ) => a == b,
            (
                ValueRef::Numeric(crate::numeric::Numeric::Float(a)),
                ValueRef::Numeric(crate::numeric::Numeric::Float(b)),
            ) => f64::from(a).to_bits() == f64::from(b).to_bits(),
            (ValueRef::Text(a), ValueRef::Text(b)) => {
                a.subtype == b.subtype && a.as_str() == b.as_str()
            }
            (ValueRef::Blob(a), ValueRef::Blob(b)) => a == b,
            _ => false,
        }
    }

    fn maybe_compact_before_intern(
        &mut self,
        val: ValueRef<'_>,
        groups: &mut [&mut [SlabValue]],
    ) -> Result<()> {
        match val {
            ValueRef::Text(t) => {
                let incoming = t.as_str().len();
                if incoming == 0 {
                    return Ok(());
                }
                if self.live_text_bytes == 0 && !self.text.is_empty() {
                    self.compact_text(groups, incoming)?;
                    return Ok(());
                }
                let next_live = self.live_text_bytes.saturating_add(incoming);
                if self.text.len().saturating_add(incoming) > next_live.saturating_mul(2) {
                    self.compact_text(groups, incoming)?;
                }
            }
            ValueRef::Blob(b) => {
                let incoming = b.len();
                if incoming == 0 {
                    return Ok(());
                }
                if self.live_blob_bytes == 0 && !self.blobs.is_empty() {
                    self.compact_blobs(groups, incoming)?;
                    return Ok(());
                }
                let next_live = self.live_blob_bytes.saturating_add(incoming);
                if self.blobs.len().saturating_add(incoming) > next_live.saturating_mul(2) {
                    self.compact_blobs(groups, incoming)?;
                }
            }
            ValueRef::Null | ValueRef::Numeric(_) => {}
        }
        Ok(())
    }

    #[inline(never)]
    fn compact_text(
        &mut self,
        groups: &mut [&mut [SlabValue]],
        extra_reserve: usize,
    ) -> Result<()> {
        if self.live_text_bytes == 0 {
            for group in groups.iter_mut() {
                for slot in group.iter_mut() {
                    if let SlabValue::Text { start, len: 0, .. } = slot {
                        *start = 0;
                    }
                }
            }
            self.text.clear();
            return Ok(());
        }
        let target_cap = self
            .live_text_bytes
            .checked_add(extra_reserve)
            .ok_or(LimboError::OutOfMemory)?;
        let mut compacted = String::new();
        compacted
            .try_reserve_exact(target_cap)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut new_live = 0usize;
        for group in groups.iter_mut() {
            for slot in group.iter_mut() {
                if let SlabValue::Text {
                    start,
                    len,
                    subtype,
                } = *slot
                {
                    if len == 0 {
                        *slot = SlabValue::Text {
                            start: 0,
                            len: 0,
                            subtype,
                        };
                        continue;
                    }
                    let slice = start
                        .checked_add(len)
                        .and_then(|end| self.text.get(start..end))
                        .unwrap_or("");
                    let new_start = compacted.len();
                    compacted.push_str(slice);
                    let new_len = slice.len();
                    new_live = new_live.saturating_add(new_len);
                    *slot = SlabValue::Text {
                        start: new_start,
                        len: new_len,
                        subtype,
                    };
                }
            }
        }
        self.text = compacted;
        self.live_text_bytes = new_live;
        Ok(())
    }

    #[inline(never)]
    fn compact_blobs(
        &mut self,
        groups: &mut [&mut [SlabValue]],
        extra_reserve: usize,
    ) -> Result<()> {
        if self.live_blob_bytes == 0 {
            for group in groups.iter_mut() {
                for slot in group.iter_mut() {
                    if let SlabValue::Blob { start, len: 0 } = slot {
                        *start = 0;
                    }
                }
            }
            self.blobs.clear();
            return Ok(());
        }
        let target_cap = self
            .live_blob_bytes
            .checked_add(extra_reserve)
            .ok_or(LimboError::OutOfMemory)?;
        let mut compacted = Vec::new();
        compacted
            .try_reserve_exact(target_cap)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut new_live = 0usize;
        for group in groups.iter_mut() {
            for slot in group.iter_mut() {
                if let SlabValue::Blob { start, len } = *slot {
                    if len == 0 {
                        *slot = SlabValue::Blob { start: 0, len: 0 };
                        continue;
                    }
                    let slice = start
                        .checked_add(len)
                        .and_then(|end| self.blobs.get(start..end))
                        .unwrap_or(&[]);
                    let new_start = compacted.len();
                    compacted.extend_from_slice(slice);
                    let new_len = slice.len();
                    new_live = new_live.saturating_add(new_len);
                    *slot = SlabValue::Blob {
                        start: new_start,
                        len: new_len,
                    };
                }
            }
        }
        self.blobs = compacted;
        self.live_blob_bytes = new_live;
        Ok(())
    }

    fn intern(&mut self, val: ValueRef<'_>) -> Result<SlabValue> {
        match val {
            ValueRef::Null => Ok(SlabValue::Null),
            ValueRef::Numeric(n) => Ok(SlabValue::Numeric(n)),
            ValueRef::Text(t) => {
                let s = t.as_str();
                if s.is_empty() {
                    return Ok(SlabValue::Text {
                        start: 0,
                        len: 0,
                        subtype: t.subtype,
                    });
                }
                let start = self.text.len();
                self.text
                    .try_reserve(s.len())
                    .map_err(|_| LimboError::OutOfMemory)?;
                self.text.push_str(s);
                self.live_text_bytes = self.live_text_bytes.saturating_add(s.len());
                Ok(SlabValue::Text {
                    start,
                    len: s.len(),
                    subtype: t.subtype,
                })
            }
            ValueRef::Blob(b) => {
                if b.is_empty() {
                    return Ok(SlabValue::Blob { start: 0, len: 0 });
                }
                let start = self.blobs.len();
                self.blobs
                    .try_reserve(b.len())
                    .map_err(|_| LimboError::OutOfMemory)?;
                self.blobs.extend_from_slice(b);
                self.live_blob_bytes = self.live_blob_bytes.saturating_add(b.len());
                Ok(SlabValue::Blob {
                    start,
                    len: b.len(),
                })
            }
        }
    }

    #[inline]
    fn resolve(&self, val: SlabValue) -> ValueRef<'_> {
        match val {
            SlabValue::Null => ValueRef::Null,
            SlabValue::Numeric(n) => ValueRef::Numeric(n),
            SlabValue::Text {
                start,
                len,
                subtype,
            } => {
                if len == 0 {
                    return ValueRef::Text(TextRef::new("", subtype));
                }
                start
                    .checked_add(len)
                    .and_then(|end| self.text.get(start..end))
                    .map(|s| ValueRef::Text(TextRef::new(s, subtype)))
                    .unwrap_or(ValueRef::Null)
            }
            SlabValue::Blob { start, len } => {
                if len == 0 {
                    return ValueRef::Blob(&[]);
                }
                start
                    .checked_add(len)
                    .and_then(|end| self.blobs.get(start..end))
                    .map(ValueRef::Blob)
                    .unwrap_or(ValueRef::Null)
            }
        }
    }
}

/// Reusable contiguous row buffer for active disk-row materialization and `SET` evaluation.
#[derive(Debug, Default)]
struct SlabRow {
    vals: Vec<SlabValue>,
    bytes: SlabBytes,
}

impl SlabRow {
    #[inline]
    fn clear(&mut self) {
        self.vals.clear();
        self.bytes.clear();
    }

    #[inline]
    fn clear_and_shrink(&mut self, limit_bytes: usize) {
        clear_vec_bounded(&mut self.vals, limit_bytes);
        self.bytes.clear_and_shrink(limit_bytes);
    }

    #[inline]
    fn len(&self) -> usize {
        self.vals.len()
    }

    fn reserve_vals(&mut self, count: usize) -> Result<()> {
        if self.vals.capacity() < count {
            let add = count.saturating_sub(self.vals.capacity());
            self.vals
                .try_reserve(add)
                .map_err(|_| LimboError::OutOfMemory)?;
        }
        Ok(())
    }

    fn push_ref(&mut self, val: ValueRef<'_>) -> Result<()> {
        self.vals
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        let sv = self.bytes.intern(val)?;
        self.vals.push(sv);
        Ok(())
    }

    fn set_ref(&mut self, idx: usize, val: ValueRef<'_>) -> Result<()> {
        let Some(&existing) = self.vals.get(idx) else {
            return Ok(());
        };
        if self.bytes.equals_ref(existing, val) {
            return Ok(());
        }
        if let Some(slot) = self.vals.get_mut(idx) {
            let old = std::mem::replace(slot, SlabValue::Null);
            self.bytes.retire(old);
        }
        self.bytes
            .maybe_compact_before_intern(val, &mut [&mut self.vals])?;
        let sv = self.bytes.intern(val)?;
        if let Some(slot) = self.vals.get_mut(idx) {
            *slot = sv;
        }
        Ok(())
    }

    #[inline]
    fn get_ref(&self, idx: usize) -> Option<ValueRef<'_>> {
        self.vals.get(idx).map(|&v| self.bytes.resolve(v))
    }

    #[inline]
    fn iter_refs(&self) -> impl ExactSizeIterator<Item = ValueRef<'_>> + Clone + '_ {
        self.vals.iter().map(|&v| self.bytes.resolve(v))
    }

    fn load_from_slice(&mut self, slice: &[Value]) -> Result<()> {
        self.clear();
        self.reserve_vals(slice.len())?;
        for v in slice {
            let sv = self.bytes.intern(v.as_value_ref())?;
            self.vals.push(sv);
        }
        Ok(())
    }

    fn load_projected_from_slab(&mut self, src: &SlabRow, tracked_cols: &[usize]) -> Result<()> {
        self.clear();
        self.reserve_vals(tracked_cols.len())?;
        for &col_pos in tracked_cols {
            let vref = src.get_ref(col_pos).unwrap_or(ValueRef::Null);
            let sv = self.bytes.intern(vref)?;
            self.vals.push(sv);
        }
        Ok(())
    }
}

/// Contiguous statement-owned slab holding only the plan-projected columns (`data.tracked_cols`)
/// for pre-existing disk rows updated by `DO UPDATE` or `OR REPLACE`.
#[derive(Debug, Default)]
struct ConflictTrackedSlab {
    rowids: Vec<i64>,
    old_vals: Vec<SlabValue>,
    live_vals: Vec<SlabValue>,
    bytes: SlabBytes,
}

impl ConflictTrackedSlab {
    #[inline]
    fn clear_and_shrink(&mut self, limit_bytes: usize) {
        clear_vec_bounded(&mut self.rowids, limit_bytes);
        clear_vec_bounded(&mut self.old_vals, limit_bytes);
        clear_vec_bounded(&mut self.live_vals, limit_bytes);
        self.bytes.clear_and_shrink(limit_bytes);
    }

    fn update_live_slot(&mut self, pos: usize, val: ValueRef<'_>) -> Result<()> {
        let Some(&existing) = self.live_vals.get(pos) else {
            return Ok(());
        };
        if self.bytes.equals_ref(existing, val) {
            return Ok(());
        }
        if let Some(dst) = self.live_vals.get_mut(pos) {
            let old = std::mem::replace(dst, SlabValue::Null);
            self.bytes.retire(old);
        }
        self.bytes
            .maybe_compact_before_intern(val, &mut [&mut self.old_vals, &mut self.live_vals])?;
        let sv = self.bytes.intern(val)?;
        if let Some(dst) = self.live_vals.get_mut(pos) {
            *dst = sv;
        }
        Ok(())
    }

    #[inline]
    fn len(&self) -> usize {
        self.rowids.len()
    }

    #[inline]
    fn is_empty(&self) -> bool {
        self.rowids.is_empty()
    }

    #[inline]
    fn rowid(&self, idx: usize) -> Option<i64> {
        self.rowids.get(idx).copied()
    }

    fn push_from_slabs(
        &mut self,
        rowid: i64,
        old_projected: &SlabRow,
        live_row: &SlabRow,
        tracked_cols: &[usize],
    ) -> Result<usize> {
        let width = tracked_cols.len();
        let idx = self.rowids.len();
        self.rowids
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.old_vals
            .try_reserve(width)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.live_vals
            .try_reserve(width)
            .map_err(|_| LimboError::OutOfMemory)?;
        for (slot, &col_pos) in tracked_cols.iter().enumerate() {
            let old_ref = old_projected.get_ref(slot).unwrap_or(ValueRef::Null);
            self.bytes.maybe_compact_before_intern(
                old_ref,
                &mut [&mut self.old_vals, &mut self.live_vals],
            )?;
            let old_sv = self.bytes.intern(old_ref)?;
            self.old_vals.push(old_sv);
            let live_ref = live_row.get_ref(col_pos).unwrap_or(ValueRef::Null);
            self.bytes.maybe_compact_before_intern(
                live_ref,
                &mut [&mut self.old_vals, &mut self.live_vals],
            )?;
            let live_sv = self.bytes.intern(live_ref)?;
            self.live_vals.push(live_sv);
        }
        self.rowids.push(rowid);
        Ok(idx)
    }

    fn push_from_slab_old_and_slice_live(
        &mut self,
        rowid: i64,
        old_row: &SlabRow,
        live_slice: &[Value],
        tracked_cols: &[usize],
    ) -> Result<usize> {
        let width = tracked_cols.len();
        let idx = self.rowids.len();
        self.rowids
            .try_reserve(1)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.old_vals
            .try_reserve(width)
            .map_err(|_| LimboError::OutOfMemory)?;
        self.live_vals
            .try_reserve(width)
            .map_err(|_| LimboError::OutOfMemory)?;
        for &col_pos in tracked_cols {
            let old_ref = old_row.get_ref(col_pos).unwrap_or(ValueRef::Null);
            self.bytes.maybe_compact_before_intern(
                old_ref,
                &mut [&mut self.old_vals, &mut self.live_vals],
            )?;
            let old_sv = self.bytes.intern(old_ref)?;
            self.old_vals.push(old_sv);
            let live_ref = live_slice
                .get(col_pos)
                .map(Value::as_value_ref)
                .unwrap_or(ValueRef::Null);
            self.bytes.maybe_compact_before_intern(
                live_ref,
                &mut [&mut self.old_vals, &mut self.live_vals],
            )?;
            let live_sv = self.bytes.intern(live_ref)?;
            self.live_vals.push(live_sv);
        }
        self.rowids.push(rowid);
        Ok(idx)
    }

    fn update_live_from_slab(
        &mut self,
        idx: usize,
        live_row: &SlabRow,
        tracked_cols: &[usize],
    ) -> Result<()> {
        let width = tracked_cols.len();
        let base = idx
            .checked_mul(width)
            .ok_or_else(|| LimboError::InternalError("tracked slab offset overflow".into()))?;
        for (slot, &col_pos) in tracked_cols.iter().enumerate() {
            let live_ref = live_row.get_ref(col_pos).unwrap_or(ValueRef::Null);
            if let Some(pos) = base.checked_add(slot) {
                self.update_live_slot(pos, live_ref)?;
            }
        }
        Ok(())
    }

    fn update_live_from_slice(
        &mut self,
        idx: usize,
        live_slice: &[Value],
        tracked_cols: &[usize],
    ) -> Result<()> {
        let width = tracked_cols.len();
        let base = idx
            .checked_mul(width)
            .ok_or_else(|| LimboError::InternalError("tracked slab offset overflow".into()))?;
        for (slot, &col_pos) in tracked_cols.iter().enumerate() {
            let live_ref = live_slice
                .get(col_pos)
                .map(Value::as_value_ref)
                .unwrap_or(ValueRef::Null);
            if let Some(pos) = base.checked_add(slot) {
                self.update_live_slot(pos, live_ref)?;
            }
        }
        Ok(())
    }

    #[inline]
    fn col_ref(
        &self,
        idx: usize,
        col_pos: usize,
        use_old: bool,
        data: &BulkInsertData,
    ) -> ValueRef<'_> {
        if data.columns.get(col_pos).is_some_and(|c| c.is_rowid_alias) {
            return self
                .rowids
                .get(idx)
                .copied()
                .map(|r| ValueRef::Numeric(crate::numeric::Numeric::Integer(r)))
                .unwrap_or(ValueRef::Null);
        }
        let Some(slot) = data.col_to_tracked_slot.get(col_pos).and_then(|s| *s) else {
            return ValueRef::Null;
        };
        let width = data.tracked_cols.len();
        let vals = if use_old {
            &self.old_vals
        } else {
            &self.live_vals
        };
        idx.checked_mul(width)
            .and_then(|base| base.checked_add(slot))
            .and_then(|pos| vals.get(pos))
            .map(|&sv| self.bytes.resolve(sv))
            .unwrap_or(ValueRef::Null)
    }

    fn index_key_changed(&self, idx: usize, spec: &BulkIndexSpec, data: &BulkInsertData) -> bool {
        for &col_pos in &spec.col_positions {
            if data.columns.get(col_pos).is_some_and(|c| c.is_rowid_alias) {
                continue;
            }
            let old_v = self.col_ref(idx, col_pos, true, data);
            let live_v = self.col_ref(idx, col_pos, false, data);
            if !value_refs_bit_identical(old_v, live_v) {
                return true;
            }
        }
        false
    }
}

/// Handle to a row contributing an entry to a secondary index insert pass without cloning values.
#[derive(Debug, Clone, Copy)]
enum IndexRowRef {
    Fresh(usize),
    UpdatedDisk(usize),
}

#[derive(Debug)]
struct ConflictBatchState {
    phase: ConflictExecPhase,
    explicit_rowids: Vec<Option<i64>>,
    stage1_suppressed: Vec<bool>,
    any_auto_rowid: bool,
    /// Sorted indices for Path 1 (`(rowid, row_idx)`) or Path 3 (`row_order`).
    table_order: Vec<usize>,
    /// Sorted non-NULL row indices on the targeted `UNIQUE` index (Paths 2a & 2b).
    target_order: Vec<usize>,
    /// Reusable per-unique-index sort scratch for Path 1/2b untargeted checks & Path 3 dup checks.
    unique_work_order: Vec<usize>,
    /// Freshly inserted arrival row indices (values live in `OpBulkInsertState::values`).
    fresh_rows: Vec<usize>,
    /// Updated pre-existing disk rows' projected columns for deferred index / FK maintenance.
    tracked: ConflictTrackedSlab,
    /// Path 2a (K0) optimistic single-pass tracking.
    k0_base_max: i64,
    k0_hit_count: usize,
    k0_optimistic_prefix: usize,
    k0_row_disk_hit: Vec<Option<i64>>,
    k0_fixup_deletes: Vec<(usize, i64)>,
    k0_fixup_inserts: Vec<usize>,
    /// Path 2a/2b merged sorted table operations.
    table_ops: Vec<TableMergeOp>,
    prev_fresh_table_rowid: Option<i64>,
    /// Path 3 (`RowByRow`) current-row registers and intra-batch tracking (`DoUpdate`/`OrReplacePk`).
    rbr_explicit_rid: Option<i64>,
    rbr_final_rid: i64,
    rbr_hit_rid: Option<i64>,
    rbr_target_idx_positioned: Option<usize>,
    rbr_is_disk_replace: bool,
    affected_rowids: FxHashSet<i64>,
    fresh_rowid_to_row_idx: FxHashMap<i64, usize>,
    disk_updated_map: FxHashMap<i64, usize>,
    /// Reusable contiguous scratch for active disk-row materialization & `DO UPDATE` evaluation.
    cur_row: SlabRow,
    set_results: SlabRow,
    scratch_orig_tracked: SlabRow,
    /// Deferred NULL-key entries per secondary `UNIQUE` index (sought & inserted in secondary tail).
    deferred_unique_null_inserts: Vec<Vec<usize>>,
    /// Sorted secondary index deletes (`tracked` row index) and inserts per index.
    write_index_deletes: Vec<Vec<usize>>,
    write_index_inserts: Vec<Vec<IndexRowRef>>,
    /// Running `changes()` count and highest-arrival-index fresh insert `(row_idx, rowid)`.
    total_changes: i64,
    last_fresh_arrival: Option<(usize, i64)>,
}

impl Default for ConflictBatchState {
    fn default() -> Self {
        Self {
            phase: ConflictExecPhase::PrepareStage1,
            explicit_rowids: Vec::new(),
            stage1_suppressed: Vec::new(),
            any_auto_rowid: false,
            table_order: Vec::new(),
            target_order: Vec::new(),
            unique_work_order: Vec::new(),
            fresh_rows: Vec::new(),
            tracked: ConflictTrackedSlab::default(),
            k0_base_max: 0,
            k0_hit_count: 0,
            k0_optimistic_prefix: 0,
            k0_row_disk_hit: Vec::new(),
            k0_fixup_deletes: Vec::new(),
            k0_fixup_inserts: Vec::new(),
            table_ops: Vec::new(),
            prev_fresh_table_rowid: None,
            rbr_explicit_rid: None,
            rbr_final_rid: 0,
            rbr_hit_rid: None,
            rbr_target_idx_positioned: None,
            rbr_is_disk_replace: false,
            affected_rowids: FxHashSet::default(),
            fresh_rowid_to_row_idx: FxHashMap::default(),
            disk_updated_map: FxHashMap::default(),
            cur_row: SlabRow::default(),
            set_results: SlabRow::default(),
            scratch_orig_tracked: SlabRow::default(),
            deferred_unique_null_inserts: Vec::new(),
            write_index_deletes: Vec::new(),
            write_index_inserts: Vec::new(),
            total_changes: 0,
            last_fresh_arrival: None,
        }
    }
}

impl ConflictBatchState {
    #[inline(never)]
    fn clear_for_reuse(&mut self) {
        let limit = scratch_retain_limit_bytes();
        self.phase = ConflictExecPhase::PrepareStage1;
        clear_vec_bounded(&mut self.explicit_rowids, limit);
        clear_vec_bounded(&mut self.stage1_suppressed, limit);
        self.any_auto_rowid = false;
        clear_vec_bounded(&mut self.table_order, limit);
        clear_vec_bounded(&mut self.target_order, limit);
        clear_vec_bounded(&mut self.unique_work_order, limit);
        clear_vec_bounded(&mut self.fresh_rows, limit);
        self.tracked.clear_and_shrink(limit);
        self.k0_base_max = 0;
        self.k0_hit_count = 0;
        self.k0_optimistic_prefix = 0;
        clear_vec_bounded(&mut self.k0_row_disk_hit, limit);
        clear_vec_bounded(&mut self.k0_fixup_deletes, limit);
        clear_vec_bounded(&mut self.k0_fixup_inserts, limit);
        clear_vec_bounded(&mut self.table_ops, limit);
        self.prev_fresh_table_rowid = None;
        self.rbr_explicit_rid = None;
        self.rbr_final_rid = 0;
        self.rbr_hit_rid = None;
        self.rbr_target_idx_positioned = None;
        self.rbr_is_disk_replace = false;
        self.affected_rowids.clear();
        if self
            .affected_rowids
            .capacity()
            .saturating_mul(std::mem::size_of::<i64>())
            > limit
        {
            self.affected_rowids.shrink_to_fit();
        }
        self.fresh_rowid_to_row_idx.clear();
        if self
            .fresh_rowid_to_row_idx
            .capacity()
            .saturating_mul(std::mem::size_of::<(i64, usize)>())
            > limit
        {
            self.fresh_rowid_to_row_idx.shrink_to_fit();
        }
        self.disk_updated_map.clear();
        if self
            .disk_updated_map
            .capacity()
            .saturating_mul(std::mem::size_of::<(i64, usize)>())
            > limit
        {
            self.disk_updated_map.shrink_to_fit();
        }
        self.cur_row.clear_and_shrink(limit);
        self.set_results.clear_and_shrink(limit);
        self.scratch_orig_tracked.clear_and_shrink(limit);
        for v in &mut self.deferred_unique_null_inserts {
            clear_vec_bounded(v, limit);
        }
        for v in &mut self.write_index_deletes {
            clear_vec_bounded(v, limit);
        }
        for v in &mut self.write_index_inserts {
            clear_vec_bounded(v, limit);
        }
        self.total_changes = 0;
        self.last_fresh_arrival = None;
    }

    #[inline]
    fn record_fresh_arrival(&mut self, row_idx: usize, rowid: i64) {
        let replace = match self.last_fresh_arrival {
            None => true,
            Some((prev_idx, _)) => row_idx >= prev_idx,
        };
        if replace {
            self.last_fresh_arrival = Some((row_idx, rowid));
        }
    }

    fn ensure_index_vecs(&mut self, num_indices: usize) -> Result<()> {
        if self.deferred_unique_null_inserts.len() != num_indices {
            self.deferred_unique_null_inserts.clear();
            self.deferred_unique_null_inserts
                .try_reserve_exact(num_indices)
                .map_err(|_| LimboError::OutOfMemory)?;
            self.deferred_unique_null_inserts
                .resize_with(num_indices, Vec::new);
        }
        if self.write_index_deletes.len() != num_indices {
            self.write_index_deletes.clear();
            self.write_index_deletes
                .try_reserve_exact(num_indices)
                .map_err(|_| LimboError::OutOfMemory)?;
            self.write_index_deletes.resize_with(num_indices, Vec::new);
        }
        if self.write_index_inserts.len() != num_indices {
            self.write_index_inserts.clear();
            self.write_index_inserts
                .try_reserve_exact(num_indices)
                .map_err(|_| LimboError::OutOfMemory)?;
            self.write_index_inserts.resize_with(num_indices, Vec::new);
        }
        Ok(())
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AutoRowidSource {
    Unprobed,
    DialectNextRowid,
    VersionedPartitionedAllocator,
    VersionedAllocator,
    MvccAllocator,
    TableMax,
}

enum AutoRowidOutcome {
    Assigned(i64),
    Paused,
}

#[derive(Debug, Clone, Copy)]
enum UnpackedRowidMode {
    Prefix(Option<i64>),
    Full(i64),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum IndexSeekStep {
    Seek,
    Advance,
}

#[derive(Debug)]
pub(crate) struct OpBulkInsertState {
    table_cursor_id: CursorID,
    phase: BulkExecPhase,
    index_seek_step: IndexSeekStep,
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
    /// Reusable stack for `CHECK` expression evaluation.
    check_stack: Vec<Value>,
    /// Scratch buffer for row values when building table/index/FK records.
    scratch_vals: Vec<Value>,
    /// Row index where Stage 1 paused to probe auto-rowid source or resolve a random rowid.
    stage1_resume_row: usize,
    /// Tracks whether `MvCursor::start_new_rowid()` currently holds the allocator lock.
    holding_mvcc_rowid_lock: bool,
    /// Reusable flat payload buffer for leaf-batched versioned table inserts.
    batch_rec_bytes: Vec<u8>,
    /// Boxed state allocated only for conflict-handling policies (`!= Abort`).
    conflict: Option<Box<ConflictBatchState>>,
}

impl OpBulkInsertState {
    pub(crate) fn new(table_cursor_id: CursorID) -> Self {
        Self {
            table_cursor_id,
            phase: BulkExecPhase::Init,
            index_seek_step: IndexSeekStep::Seek,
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
            check_stack: Vec::new(),
            scratch_vals: Vec::new(),
            stage1_resume_row: 0,
            holding_mvcc_rowid_lock: false,
            batch_rec_bytes: Vec::new(),
            conflict: None,
        }
    }

    /// Re-arms a previously cached `OpBulkInsertState` for a fresh execution of the same statement.
    pub(crate) fn reset_for_run(&mut self, table_cursor_id: CursorID) {
        self.table_cursor_id = table_cursor_id;
        self.phase = BulkExecPhase::Init;
        self.index_seek_step = IndexSeekStep::Seek;
        self.skip_installs = 0;
        self.num_rows = 0;
        self.num_cols = 0;
        self.running_max = None;
        self.auto_rowid_source = AutoRowidSource::Unprobed;
        self.active_len = 0;
        self.earliest = None;
        self.stage1_resume_row = 0;
        self.holding_mvcc_rowid_lock = false;
    }

    /// Drops all per-run row values, serialized record bytes, and error states while keeping
    /// the statement-owned spine warm and releasing oversized (`> os_page_size()`) scratch buffers.
    #[inline(never)]
    pub(crate) fn clear_for_reuse(&mut self) {
        let limit = scratch_retain_limit_bytes();
        self.phase = BulkExecPhase::Init;
        self.index_seek_step = IndexSeekStep::Seek;
        self.num_rows = 0;
        self.num_cols = 0;
        clear_vec_bounded(&mut self.values, limit);
        clear_vec_bounded(&mut self.raw_rowids, limit);
        clear_vec_bounded(&mut self.rowids, limit);
        self.running_max = None;
        self.auto_rowid_source = AutoRowidSource::Unprobed;
        self.active_len = 0;
        clear_vec_bounded(&mut self.table_order, limit);
        for v in &mut self.index_orders {
            clear_vec_bounded(v, limit);
        }
        self.earliest = None;
        if let Register::Record(ref rec) = self.record_reg {
            if rec.as_blob().capacity() > limit {
                self.record_reg.set_null();
            } else {
                let buf = self.record_reg.take_buf();
                self.record_reg
                    .put_record_into_null_register(ImmutableRecord::from_buf(buf));
            }
        } else {
            self.record_reg.set_null();
        }
        clear_vec_bounded(&mut self.check_stack, limit);
        clear_vec_bounded(&mut self.scratch_vals, limit);
        clear_vec_bounded(&mut self.batch_rec_bytes, limit);
        self.stage1_resume_row = 0;
        self.holding_mvcc_rowid_lock = false;
        if let Some(c) = self.conflict.as_deref_mut() {
            c.clear_for_reuse();
        }
    }

    #[inline]
    fn record_table_seek(state: &mut ProgramState) {
        state.metrics.btree_seeks = state.metrics.btree_seeks.wrapping_add(1);
        state.metrics.btree_table_seeks = state.metrics.btree_table_seeks.wrapping_add(1);
    }

    #[inline]
    fn record_index_seek(state: &mut ProgramState) {
        state.metrics.btree_seeks = state.metrics.btree_seeks.wrapping_add(1);
        state.metrics.btree_index_seeks = state.metrics.btree_index_seeks.wrapping_add(1);
    }

    pub(crate) fn step(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
    ) -> Result<IOResult<()>> {
        let res = self.step_inner(program, state, data);
        if res.is_err() {
            self.index_seek_step = IndexSeekStep::Seek;
            if self.holding_mvcc_rowid_lock {
                self.release_mvcc_rowid_lock(state, data.table_cursor_id);
            }
        }
        res
    }

    /// Seeks `cursor_id` with `SeekOp::GE { eq_only: true }` against borrowed unpacked key
    /// `ValueRef`s without building or decoding an `ImmutableRecord`, following
    /// `SeekResult::TryAdvance` with `cursor.next()` so `0x02` interior keys resolve identically.
    #[inline(never)]
    fn seek_index_eq_unpacked(
        index_seek_step: &mut IndexSeekStep,
        state: &mut ProgramState,
        cursor_id: CursorID,
        key_values: &[ValueRef<'_>],
    ) -> Result<IOResult<bool>> {
        loop {
            match *index_seek_step {
                IndexSeekStep::Seek => {
                    let seek_res = {
                        let cursor_slot = state.cursors.get_mut(cursor_id).and_then(|c| c.as_mut());
                        let Some(cursor) = cursor_slot else {
                            return Err(LimboError::InternalError(
                                "bulk insert index cursor missing".into(),
                            ));
                        };
                        match cursor
                            .as_btree_mut()
                            .seek_unpacked_values(key_values, SeekOp::GE { eq_only: true })?
                        {
                            IOResult::IO(io) => return Ok(IOResult::IO(io)),
                            IOResult::Done(res) => res,
                        }
                    };
                    Self::record_index_seek(state);
                    match seek_res {
                        SeekResult::Found => return Ok(IOResult::Done(true)),
                        SeekResult::NotFound => return Ok(IOResult::Done(false)),
                        SeekResult::TryAdvance => {
                            *index_seek_step = IndexSeekStep::Advance;
                        }
                    }
                }
                IndexSeekStep::Advance => {
                    let cursor_slot = state.cursors.get_mut(cursor_id).and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert index cursor missing".into(),
                        ));
                    };
                    let btree = cursor.as_btree_mut();
                    if let IOResult::IO(io) = btree.next()? {
                        return Ok(IOResult::IO(io));
                    }
                    *index_seek_step = IndexSeekStep::Seek;
                    return Ok(IOResult::Done(btree.has_record()));
                }
            }
        }
    }

    /// Positions `cursor_id` for inserting a unique full `[key_cols..., rowid]` entry via borrowed
    /// unpacked `ValueRef`s (no `TryAdvance` needed because the full key cannot match an interior
    /// cell).
    #[inline(never)]
    fn seek_index_insert_unpacked(
        state: &mut ProgramState,
        cursor_id: CursorID,
        key_values: &[ValueRef<'_>],
    ) -> Result<IOResult<()>> {
        {
            let cursor_slot = state.cursors.get_mut(cursor_id).and_then(|c| c.as_mut());
            let Some(cursor) = cursor_slot else {
                return Err(LimboError::InternalError(
                    "bulk insert index cursor missing".into(),
                ));
            };
            if let IOResult::IO(io) = cursor
                .as_btree_mut()
                .seek_unpacked_values(key_values, SeekOp::GE { eq_only: true })?
            {
                return Ok(IOResult::IO(io));
            }
        }
        Self::record_index_seek(state);
        Ok(IOResult::Done(()))
    }

    fn fill_row_unpacked_key<'a>(
        values: &'a [Value],
        num_cols: usize,
        row_idx: usize,
        rowid_mode: UnpackedRowidMode,
        spec: &BulkIndexSpec,
        data: &BulkInsertData,
        out: &mut UnpackedKeyBuf<'a>,
    ) -> Result<()> {
        out.clear();
        let row_base = row_idx
            .checked_mul(num_cols)
            .ok_or_else(|| LimboError::InternalError("bulk insert row offset overflow".into()))?;
        let rid_opt = match rowid_mode {
            UnpackedRowidMode::Prefix(r) => r,
            UnpackedRowidMode::Full(r) => Some(r),
        };
        let rid_ref = rid_opt
            .map(|r| ValueRef::Numeric(crate::numeric::Numeric::Integer(r)))
            .unwrap_or(ValueRef::Null);
        for &col_pos in &spec.col_positions {
            let vref = if data.columns.get(col_pos).is_some_and(|c| c.is_rowid_alias) {
                rid_ref
            } else {
                row_base
                    .checked_add(col_pos)
                    .and_then(|idx| values.get(idx))
                    .map(Value::as_value_ref)
                    .unwrap_or(ValueRef::Null)
            };
            out.push(vref);
        }
        if let UnpackedRowidMode::Full(rid) = rowid_mode {
            out.push(ValueRef::Numeric(crate::numeric::Numeric::Integer(rid)));
        }
        Ok(())
    }

    fn fill_tracked_unpacked_key<'a>(
        tracked: &'a ConflictTrackedSlab,
        updated_idx: usize,
        use_old: bool,
        spec: &BulkIndexSpec,
        data: &BulkInsertData,
        out: &mut UnpackedKeyBuf<'a>,
    ) -> Result<()> {
        out.clear();
        let rowid = tracked.rowid(updated_idx).ok_or_else(|| {
            LimboError::InternalError("conflict updated disk row out of bounds".into())
        })?;
        for &col_pos in &spec.col_positions {
            out.push(tracked.col_ref(updated_idx, col_pos, use_old, data));
        }
        out.push(ValueRef::Numeric(crate::numeric::Numeric::Integer(rowid)));
        Ok(())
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
    ) -> Result<()> {
        let rowid = *self
            .rowids
            .get(row_idx)
            .ok_or_else(|| LimboError::InternalError("bulk insert rowid missing".into()))?;
        self.build_index_record_with_rowid(row_idx, rowid, spec, data)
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
                BulkExecPhase::Conflict => {
                    if let IOResult::IO(io) = self.step_conflict_inner(program, state, data)? {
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

    #[inline(never)]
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
            BulkBatchSource::FreshIndexDirect(_) | BulkBatchSource::FreshIndexFromSorter(_) => {
                return Err(LimboError::InternalError(
                    "fresh index build dispatched through table bulk insert".into(),
                ));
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
                drop(flat);
            }
            _ => {
                return Err(LimboError::InternalError(
                    "bulk insert batch source mismatch".into(),
                ));
            }
        }

        self.rowids.clear();
        self.auto_rowid_source = AutoRowidSource::Unprobed;
        self.stage1_resume_row = 0;
        if matches!(data.policy, BulkConflictPolicy::Abort) {
            if self.rowids.capacity() < num_rows {
                self.rowids
                    .try_reserve_exact(num_rows)
                    .map_err(|_| LimboError::OutOfMemory)?;
            }
            self.phase = BulkExecPhase::PrepareAndSort;
        } else {
            let c = self
                .conflict
                .get_or_insert_with(|| Box::new(ConflictBatchState::default()));
            c.clear_for_reuse();
            self.phase = BulkExecPhase::Conflict;
        }
        Ok(())
    }

    #[inline(never)]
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
                    if data.fk_check_mode == FkCheckMode::PerRow
                        && matches!(data.rowid_input, BulkRowidInput::Auto)
                        && program.connection.dialect().name() == "postgres"
                    {
                        if let Some(first) = versioned.next_partitioned_rowid()? {
                            self.auto_rowid_source = AutoRowidSource::VersionedPartitionedAllocator;
                            self.running_max = Some(first);
                            self.rowids.push(first);
                            self.phase = BulkExecPhase::PrepareAndSort;
                            return Ok(IOResult::Done(()));
                        }
                    }
                    self.auto_rowid_source = AutoRowidSource::VersionedAllocator;
                    match versioned.next_rowid_after(self.running_max)? {
                        Some((first, _)) => {
                            self.running_max = Some(first);
                            self.rowids.push(first);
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

    #[inline(never)]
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

        // Sort every secondary index and check intra-batch UNIQUE duplicates in memory,
        // reusing `self.index_orders` inner Vec capacities across repeated executions.
        if self.index_orders.len() != data.indices.len() {
            self.index_orders.clear();
            self.index_orders
                .try_reserve_exact(data.indices.len())
                .map_err(|_| LimboError::OutOfMemory)?;
            self.index_orders.resize_with(data.indices.len(), Vec::new);
        }

        let mut index_orders = std::mem::take(&mut self.index_orders);
        let sort_res: Result<()> = (|| {
            for (idx_pos, spec) in data.indices.iter().enumerate() {
                Self::check_interrupted(program)?;
                let Some(order) = index_orders.get_mut(idx_pos) else {
                    return Err(LimboError::InternalError(
                        "bulk insert index_orders slot missing".into(),
                    ));
                };
                order.clear();
                if order.capacity() < active_len {
                    order
                        .try_reserve_exact(active_len)
                        .map_err(|_| LimboError::OutOfMemory)?;
                }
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
                    for &r in order.iter() {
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
            }
            Ok(())
        })();
        self.index_orders = index_orders;
        sort_res?;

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
            AutoRowidSource::VersionedPartitionedAllocator => {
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
                        "bulk insert expected VersionedCursor for versioned rowid allocation"
                            .into(),
                    ));
                };
                if let Some(next) = versioned.next_partitioned_rowid()? {
                    self.running_max = Some(next);
                    self.rowids.push(next);
                    return Ok(AutoRowidOutcome::Assigned(next));
                }
                self.auto_rowid_source = AutoRowidSource::VersionedAllocator;
                match versioned.next_rowid_after(self.running_max)? {
                    Some((next, _)) => {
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
            AutoRowidSource::VersionedAllocator => {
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
                        "bulk insert expected VersionedCursor for versioned rowid allocation"
                            .into(),
                    ));
                };
                match versioned.next_rowid_after(self.running_max)? {
                    Some((next, _)) => {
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

    #[inline(never)]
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
                let seek_res = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    match cursor
                        .as_btree_mut()
                        .seek(SeekKey::TableRowId(cand), SeekOp::GE { eq_only: true })?
                    {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(res) => res,
                    }
                };
                Self::record_table_seek(state);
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

    /// Inserts the batch's table rows, in `table_order`, through the versioned cursor's
    /// leaf-batched sorted insert a chunk at a time: a chunk's records stay within
    /// [`LEAF_BATCH_BYTES`], reserved once, its keys, spans and pairs sit in fixed arrays of
    /// [`LEAF_BATCH_ROWS`], and a row wider than that goes in alone straight from its record, so
    /// the scratch never grows with the batch or its rows. An interrupt is honoured before each
    /// chunk.
    fn run_apply_table_leaf_batches(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
    ) -> Result<IOResult<()>> {
        let mut max_rowid = i64::MIN;
        for &row_idx in &self.table_order {
            let rid = *self.rowids.get(row_idx).ok_or_else(|| {
                LimboError::InternalError("bulk insert rowid out of bounds".into())
            })?;
            max_rowid = max_rowid.max(rid);
        }
        let mut observe = Some(max_rowid);
        self.batch_rec_bytes.clear();
        self.batch_rec_bytes
            .try_reserve_exact(LEAF_BATCH_BYTES)
            .map_err(|_| LimboError::OutOfMemory)?;
        let mut spans = [([0u8; 8], 0usize, 0usize); LEAF_BATCH_ROWS];
        let mut rows_held = 0usize;
        let mut held = 0usize;
        let mut chunk_first = 0usize;
        let mut conflict: Option<(usize, usize)> = None;
        for order_pos in 0..self.table_order.len() {
            let row_idx = *self.table_order.get(order_pos).ok_or_else(|| {
                LimboError::InternalError("bulk insert table_order out of bounds".into())
            })?;
            let rid = *self.rowids.get(row_idx).ok_or_else(|| {
                LimboError::InternalError("bulk insert rowid out of bounds".into())
            })?;
            self.build_table_record(row_idx)?;
            let Register::Record(ref record) = self.record_reg else {
                return Err(LimboError::InternalError(
                    "bulk insert expected serialized table record".into(),
                ));
            };
            let payload = record.get_payload();
            let row_bytes = payload.len().saturating_add(LEAF_BATCH_ROW_BYTES);
            if rows_held > 0 && held.saturating_add(row_bytes) > LEAF_BATCH_BYTES {
                Self::check_interrupted(program)?;
                let cursor = versioned_table_cursor(state, data)?;
                let outcome = insert_leaf_chunk(
                    cursor,
                    &self.batch_rec_bytes,
                    held_spans(&spans, rows_held)?,
                    observe.take(),
                )?;
                if let Some(at) = chunk_conflict(chunk_first, outcome)? {
                    conflict = Some(at);
                    break;
                }
                chunk_first = order_pos;
                held = 0;
                rows_held = 0;
                self.batch_rec_bytes.clear();
            }
            if row_bytes > LEAF_BATCH_BYTES {
                Self::check_interrupted(program)?;
                let cursor = versioned_table_cursor(state, data)?;
                let key = crate::storage::versioned::cursor::rowid_key(rid);
                let outcome = cursor.insert_sorted_fresh_rowid_batch(
                    &[(key.as_slice(), payload)],
                    observe.take(),
                )?;
                if let Some(at) = chunk_conflict(order_pos, outcome)? {
                    conflict = Some(at);
                    break;
                }
                chunk_first = order_pos
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                continue;
            }
            let start = self.batch_rec_bytes.len();
            let end = start
                .checked_add(payload.len())
                .ok_or(LimboError::IntegerOverflow)?;
            let span = spans
                .get_mut(rows_held)
                .filter(|_| end <= self.batch_rec_bytes.capacity());
            let Some(span) = span else {
                return Err(LimboError::InternalError(
                    "bulk insert chunk outgrew its reserved leaf page".into(),
                ));
            };
            *span = (
                crate::storage::versioned::cursor::rowid_key(rid),
                start,
                end,
            );
            rows_held = rows_held
                .checked_add(1)
                .ok_or(LimboError::IntegerOverflow)?;
            held = held.saturating_add(row_bytes);
            self.batch_rec_bytes.extend_from_slice(payload);
        }
        if conflict.is_none() && rows_held > 0 {
            Self::check_interrupted(program)?;
            let cursor = versioned_table_cursor(state, data)?;
            let outcome = insert_leaf_chunk(
                cursor,
                &self.batch_rec_bytes,
                held_spans(&spans, rows_held)?,
                observe.take(),
            )?;
            conflict = chunk_conflict(chunk_first, outcome)?;
        }
        self.batch_rec_bytes.clear();
        let Some((conflict_pos, inserted)) = conflict else {
            let n = u64::try_from(self.table_order.len()).unwrap_or(u64::MAX);
            state.metrics.btree_seeks = state.metrics.btree_seeks.wrapping_add(n);
            state.metrics.btree_table_seeks = state.metrics.btree_table_seeks.wrapping_add(n);
            state.record_rows_written(n);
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
        };
        let seeks = u64::try_from(inserted.saturating_add(1)).unwrap_or(u64::MAX);
        state.metrics.btree_seeks = state.metrics.btree_seeks.wrapping_add(seeks);
        state.metrics.btree_table_seeks = state.metrics.btree_table_seeks.wrapping_add(seeks);
        if inserted > 0 {
            state.record_rows_written(u64::try_from(inserted).unwrap_or(u64::MAX));
        }
        let conflict_row_idx = *self.table_order.get(conflict_pos).ok_or_else(|| {
            LimboError::InternalError("bulk insert table_order conflict pos out of bounds".into())
        })?;
        EarliestViolation::record(
            &mut self.earliest,
            conflict_row_idx,
            ViolationPhase::Unique(0),
            LimboError::Constraint(format!(
                "UNIQUE constraint failed: {}.{}",
                data.table_name,
                data.rowid_input.pk_error_col()
            )),
        );
        let next_pos = conflict_pos
            .checked_add(1)
            .ok_or_else(|| LimboError::InternalError("bulk insert table pos overflow".into()))?;
        self.phase = BulkExecPhase::ProbeConflict(ConflictProbeStage::Table { pos: next_pos });
        Ok(IOResult::Done(()))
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

        // Leaf-batched sorted fast path for versioned table cursors: collapses `N` seek + `N`
        // insert descents/latches/seqlock publishes into one descent and one leaf latch per leaf,
        // while preserving exact `UNIQUE` conflict precedence via `ConflictAt`.
        if pos == 0 && matches!(step, WriteStep::Seek) {
            let is_versioned = state
                .cursors
                .get_mut(data.table_cursor_id)
                .and_then(|c| c.as_mut())
                .is_some_and(|c| {
                    let btree = c.as_btree_mut() as &mut dyn Any;
                    btree.is::<VersionedCursor>()
                });
            if is_versioned {
                return self.run_apply_table_leaf_batches(program, state, data);
            }
        }

        let row_idx = *self.table_order.get(pos).ok_or_else(|| {
            LimboError::InternalError("bulk insert table_order out of bounds".into())
        })?;
        let rowid = *self
            .rowids
            .get(row_idx)
            .ok_or_else(|| LimboError::InternalError("bulk insert rowid out of bounds".into()))?;

        match step {
            WriteStep::Seek => {
                let seek_res = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    match cursor
                        .as_btree_mut()
                        .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true })?
                    {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(res) => res,
                    }
                };
                Self::record_table_seek(state);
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

    #[inline(never)]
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
                let rowid = self.rowids.get(row_idx).copied();
                if !check_unique {
                    // Non-unique index or NULL unique key on a brand-new rowid: `[key_cols..., rowid]`
                    // cannot match any existing interior cell. On `VersionedCursor`, insert directly
                    // by key without a redundant pre-insert seek or spurious SSI gap span.
                    let rid = rowid.ok_or_else(|| {
                        LimboError::InternalError("bulk insert rowid missing".into())
                    })?;
                    let mut key_buf = UnpackedKeyBuf::new();
                    Self::fill_row_unpacked_key(
                        &self.values,
                        self.num_cols,
                        row_idx,
                        UnpackedRowidMode::Full(rid),
                        spec,
                        data,
                        &mut key_buf,
                    )?;
                    let is_versioned = state
                        .cursors
                        .get_mut(spec.cursor_id)
                        .and_then(|c| c.as_mut())
                        .is_some_and(|c| c.as_btree_mut().is_versioned());
                    if is_versioned {
                        let buf = self.record_reg.take_buf();
                        let rec = ImmutableRecord::build(key_buf.iter().copied(), buf)?;
                        let cursor_slot = state
                            .cursors
                            .get_mut(spec.cursor_id)
                            .and_then(|c| c.as_mut());
                        let Some(cursor) = cursor_slot else {
                            self.record_reg.put_record_into_null_register(rec);
                            return Err(LimboError::InternalError(
                                "bulk insert index cursor missing".into(),
                            ));
                        };
                        let btree = cursor.as_btree_mut() as &mut dyn Any;
                        let inserted =
                            if let Some(vcursor) = btree.downcast_mut::<VersionedCursor>() {
                                vcursor.insert_index_direct(rec.as_record_ref())?;
                                true
                            } else {
                                false
                            };
                        self.record_reg.put_record_into_null_register(rec);
                        if inserted {
                            // The direct insert positions the index by its key itself, its one
                            // seek (as `seek_index_insert_unpacked` counts).
                            Self::record_index_seek(state);
                            state.record_rows_written(1);
                            let next_entry = entry_pos.checked_add(1).ok_or_else(|| {
                                LimboError::InternalError("bulk insert entry pos overflow".into())
                            })?;
                            self.phase = BulkExecPhase::ApplyIndex {
                                idx_pos,
                                entry_pos: next_entry,
                                step: WriteStep::Seek,
                            };
                            return Ok(IOResult::Done(()));
                        }
                    }
                    if let IOResult::IO(io) =
                        Self::seek_index_insert_unpacked(state, spec.cursor_id, &key_buf)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                    let buf = self.record_reg.take_buf();
                    let rec = ImmutableRecord::build(key_buf.iter().copied(), buf)?;
                    self.record_reg.put_record_into_null_register(rec);
                } else {
                    // UNIQUE non-NULL entry: seek prefix `[key_cols...]` via unpacked key view
                    // so `0x02` interior keys resolve identically to leaf cells and `NotFound` leaves
                    // the cursor positioned at the exact insertion slot for `[key_cols..., rowid]`.
                    let found = if self.index_seek_step == IndexSeekStep::Advance {
                        match Self::seek_index_eq_unpacked(
                            &mut self.index_seek_step,
                            state,
                            spec.cursor_id,
                            &[],
                        )? {
                            IOResult::IO(io) => return Ok(IOResult::IO(io)),
                            IOResult::Done(found) => found,
                        }
                    } else {
                        let mut key_buf = UnpackedKeyBuf::new();
                        Self::fill_row_unpacked_key(
                            &self.values,
                            self.num_cols,
                            row_idx,
                            UnpackedRowidMode::Prefix(rowid),
                            spec,
                            data,
                            &mut key_buf,
                        )?;
                        match Self::seek_index_eq_unpacked(
                            &mut self.index_seek_step,
                            state,
                            spec.cursor_id,
                            &key_buf,
                        )? {
                            IOResult::IO(io) => return Ok(IOResult::IO(io)),
                            IOResult::Done(found) => found,
                        }
                    };
                    if found {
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
                    self.build_index_record(row_idx, spec, data)?;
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
        if self.index_seek_step == IndexSeekStep::Advance {
            return Self::seek_index_eq_unpacked(
                &mut self.index_seek_step,
                state,
                fk.parent_cursor_id,
                &[],
            );
        }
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

        self.probe_child_fk_scratch_loaded(program, state, fk)
    }

    #[inline(never)]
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

    #[inline(never)]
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
                let exists = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    match cursor.as_btree_mut().exists(&Value::from_i64(rowid))? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                };
                Self::record_table_seek(state);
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
                let found = if self.index_seek_step == IndexSeekStep::Advance {
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &[],
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                } else {
                    let rowid = self.rowids.get(row_idx).copied();
                    let mut key_buf = UnpackedKeyBuf::new();
                    Self::fill_row_unpacked_key(
                        &self.values,
                        self.num_cols,
                        row_idx,
                        UnpackedRowidMode::Prefix(rowid),
                        spec,
                        data,
                        &mut key_buf,
                    )?;
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &key_buf,
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                };
                if found {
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

    #[inline]
    fn pg_21000_err() -> LimboError {
        LimboError::Postgres {
            sqlstate: "21000",
            message: "ON CONFLICT DO UPDATE command cannot affect row a second time".to_string(),
        }
    }

    #[inline]
    fn pk_unique_err(data: &BulkInsertData) -> LimboError {
        LimboError::Constraint(format!(
            "UNIQUE constraint failed: {}.{}",
            data.table_name,
            data.rowid_input.pk_error_col()
        ))
    }

    fn materialize_disk_row_into_slab(
        record: &ImmutableRecord,
        data: &BulkInsertData,
        digits: FpDigits,
        out: &mut SlabRow,
    ) -> Result<()> {
        out.clear();
        let col_count = data.columns.len();
        out.reserve_vals(col_count)?;
        for val_res in record.iter()? {
            out.push_ref(val_res?)?;
        }
        if out.len() < col_count {
            for col in data.columns.iter().skip(out.len()) {
                if col.is_rowid_alias {
                    out.push_ref(ValueRef::Null)?;
                } else {
                    let def_ref = col.default_value.as_value_ref();
                    if value_ref_affinity_settled(&def_ref, col.affinity) {
                        out.push_ref(def_ref)?;
                    } else {
                        let mut def = col.default_value.clone();
                        apply_affinity_value(&mut def, col.affinity, digits);
                        out.push_ref(def.as_value_ref())?;
                    }
                }
            }
        }
        Ok(())
    }

    fn write_slab_row_into_values(
        values: &mut [Value],
        num_cols: usize,
        row_idx: usize,
        src: &SlabRow,
    ) -> Result<()> {
        let start = row_idx
            .checked_mul(num_cols)
            .ok_or_else(|| LimboError::InternalError("bulk upsert row offset overflow".into()))?;
        let end = start
            .checked_add(num_cols)
            .ok_or_else(|| LimboError::InternalError("bulk upsert row end overflow".into()))?;
        let dst = values.get_mut(start..end).ok_or_else(|| {
            LimboError::InternalError("bulk upsert row slice out of bounds".into())
        })?;
        for (col_idx, d) in dst.iter_mut().enumerate() {
            let vref = src.get_ref(col_idx).unwrap_or(ValueRef::Null);
            *d = vref.to_owned().map_err(|_| LimboError::OutOfMemory)?;
        }
        Ok(())
    }

    fn compare_conflict_index_keys(
        values: &[Value],
        num_cols: usize,
        explicit_rowids: &[Option<i64>],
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
                let ra = explicit_rowids.get(row_a).and_then(|o| *o).unwrap_or(0);
                let rb = explicit_rowids.get(row_b).and_then(|o| *o).unwrap_or(0);
                let va = Value::from_i64(ra);
                let vb = Value::from_i64(rb);
                cmp_in_column(&va.as_value_ref(), &vb.as_value_ref(), key_info)
            } else {
                let off_a = row_a
                    .checked_mul(num_cols)
                    .and_then(|b| b.checked_add(col_pos));
                let off_b = row_b
                    .checked_mul(num_cols)
                    .and_then(|b| b.checked_add(col_pos));
                let va = off_a
                    .and_then(|o| values.get(o))
                    .map(Value::as_value_ref)
                    .unwrap_or(ValueRef::Null);
                let vb = off_b
                    .and_then(|o| values.get(o))
                    .map(Value::as_value_ref)
                    .unwrap_or(ValueRef::Null);
                cmp_in_column(&va, &vb, key_info)
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        Ordering::Equal
    }

    fn compare_tracked_old_keys(
        tracked: &ConflictTrackedSlab,
        a_idx: usize,
        b_idx: usize,
        spec: &BulkIndexSpec,
        data: &BulkInsertData,
    ) -> Ordering {
        let ra = tracked.rowid(a_idx).unwrap_or(0);
        let rb = tracked.rowid(b_idx).unwrap_or(0);
        for (k_idx, &col_pos) in spec.col_positions.iter().enumerate() {
            let Some(key_info) = spec.index_info.key_info.get(k_idx) else {
                break;
            };
            let va = tracked.col_ref(a_idx, col_pos, true, data);
            let vb = tracked.col_ref(b_idx, col_pos, true, data);
            let ord = cmp_in_column(&va, &vb, key_info);
            if ord != Ordering::Equal {
                return ord;
            }
        }
        ra.cmp(&rb)
    }

    fn compare_index_row_refs(
        ctx: &IndexRowRefCmpCtx<'_>,
        a: IndexRowRef,
        b: IndexRowRef,
    ) -> Ordering {
        let rowid_of = |r: IndexRowRef| match r {
            IndexRowRef::Fresh(idx) => ctx.rowids.get(idx).copied().unwrap_or(0),
            IndexRowRef::UpdatedDisk(ti) => ctx.tracked.rowid(ti).unwrap_or(0),
        };
        let col_ref_of = |r: IndexRowRef, col_pos: usize| -> ValueRef<'_> {
            match r {
                IndexRowRef::Fresh(idx) => idx
                    .checked_mul(ctx.num_cols)
                    .and_then(|base| base.checked_add(col_pos))
                    .and_then(|o| ctx.values.get(o))
                    .map(Value::as_value_ref)
                    .unwrap_or(ValueRef::Null),
                IndexRowRef::UpdatedDisk(ti) => ctx.tracked.col_ref(ti, col_pos, false, ctx.data),
            }
        };
        let ra = rowid_of(a);
        let rb = rowid_of(b);
        for (k_idx, &col_pos) in ctx.spec.col_positions.iter().enumerate() {
            let Some(key_info) = ctx.spec.index_info.key_info.get(k_idx) else {
                break;
            };
            let is_rowid_alias = ctx
                .data
                .columns
                .get(col_pos)
                .is_some_and(|c| c.is_rowid_alias);
            let ord = if is_rowid_alias {
                let va = Value::from_i64(ra);
                let vb = Value::from_i64(rb);
                cmp_in_column(&va.as_value_ref(), &vb.as_value_ref(), key_info)
            } else {
                let va = col_ref_of(a, col_pos);
                let vb = col_ref_of(b, col_pos);
                cmp_in_column(&va, &vb, key_info)
            };
            if ord != Ordering::Equal {
                return ord;
            }
        }
        ra.cmp(&rb)
    }

    fn build_slab_table_record(&mut self, row: &SlabRow) -> Result<()> {
        let buf = self.record_reg.take_buf();
        let rec = ImmutableRecord::build(row.iter_refs(), buf)?;
        self.record_reg.put_record_into_null_register(rec);
        Ok(())
    }

    fn build_index_record_with_rowid(
        &mut self,
        row_idx: usize,
        rowid: i64,
        spec: &BulkIndexSpec,
        data: &BulkInsertData,
    ) -> Result<()> {
        let row_base = row_idx
            .checked_mul(self.num_cols)
            .ok_or_else(|| LimboError::InternalError("bulk insert row offset overflow".into()))?;
        let buf = self.record_reg.take_buf();
        let values = &self.values;
        let rid_ref = ValueRef::Numeric(crate::numeric::Numeric::Integer(rowid));
        let col_refs = spec.col_positions.iter().map(|&col_pos| {
            if data.columns.get(col_pos).is_some_and(|c| c.is_rowid_alias) {
                rid_ref
            } else {
                row_base
                    .checked_add(col_pos)
                    .and_then(|idx| values.get(idx))
                    .map(Value::as_value_ref)
                    .unwrap_or(ValueRef::Null)
            }
        });
        let rec = ImmutableRecord::build(col_refs.chain(std::iter::once(rid_ref)), buf)?;
        self.record_reg.put_record_into_null_register(rec);
        Ok(())
    }

    fn apply_do_update_in_place(
        spec: &DoUpdateSpecRef<'_>,
        ctx: &DoUpdateApplyCtx<'_>,
        eval_stack: &mut Vec<Value>,
        cur_row: &mut SlabRow,
        set_results: &mut SlabRow,
    ) -> Result<std::result::Result<(), (ViolationPhase, LimboError)>> {
        // Evaluate all SET RHS expressions against the pre-update row before applying any
        // assignment so self-referencing swaps (e.g. `SET a = b, b = a`) observe original values.
        set_results.clear();
        set_results.reserve_vals(spec.sets.len())?;
        {
            let eval_ctx = UpsertEvalCtx {
                current_rowid: ctx.current_rowid,
                current_row: cur_row,
                excluded_rowid: ctx.excluded_rowid,
                excluded_vals: ctx.excluded_vals,
                state: ctx.state,
                digits: ctx.digits,
            };
            for set in spec.sets {
                let col = ctx.data.columns.get(set.col_idx).ok_or_else(|| {
                    LimboError::InternalError("bulk upsert SET column out of bounds".into())
                })?;
                eval_upsert_set_into_slab(set, col.affinity, &eval_ctx, eval_stack, set_results)?;
            }
        }
        for (i, set) in spec.sets.iter().enumerate() {
            let val_ref = set_results.get_ref(i).unwrap_or(ValueRef::Null);
            cur_row.set_ref(set.col_idx, val_ref)?;
        }
        // Post-update NOT NULL checks in table declaration order (precomputed at compile time).
        for &col_idx in spec.affected_notnull_cols {
            if matches!(cur_row.get_ref(col_idx), Some(ValueRef::Null) | None) {
                if let Some(col) = ctx.data.columns.get(col_idx) {
                    return Ok(Err((
                        ViolationPhase::NotNullOrDatatype,
                        LimboError::Constraint(format!(
                            "NOT NULL constraint failed: {}.{}",
                            ctx.data.table_name, col.name
                        )),
                    )));
                }
            }
        }
        // Post-update CHECK constraints on affected columns in declaration order.
        if !spec.ignore_checks {
            for &chk_idx in spec.affected_checks {
                if let Some(check) = ctx.data.checks.get(chk_idx) {
                    if !eval_compiled_check_with(
                        check,
                        ctx.current_rowid,
                        |idx| cur_row.get_ref(idx),
                        ctx.digits,
                        eval_stack,
                    )? {
                        return Ok(Err((
                            ViolationPhase::Check,
                            LimboError::Constraint(format!(
                                "CHECK constraint failed: {}",
                                check.error_desc
                            )),
                        )));
                    }
                }
            }
        }
        Ok(Ok(()))
    }

    /// Folds `DO UPDATE SET` across `run_rows` in place on `cur_row` (evaluating RHS values into
    /// `set_results`), checking PostgreSQL `21000` on second modification of the same row.
    /// Returns `Ok(true)` if all updates succeeded with zero errors, `Ok(false)` if an error was
    /// recorded into `earliest`.
    fn fold_do_update_run(
        env: &DoUpdateFoldEnv<'_>,
        run_rows: &[usize],
        eval_stack: &mut Vec<Value>,
        cur_row: &mut SlabRow,
        set_results: &mut SlabRow,
        earliest: &mut Option<EarliestViolation>,
    ) -> Result<bool> {
        for (offset, &r) in run_rows.iter().enumerate() {
            if env.is_postgres && (env.is_fresh_base || offset > 0) {
                EarliestViolation::record(
                    earliest,
                    r,
                    ViolationPhase::Unique(0),
                    Self::pg_21000_err(),
                );
                return Ok(false);
            }
            let row_start = r.checked_mul(env.num_cols).ok_or_else(|| {
                LimboError::InternalError("bulk upsert row offset overflow".into())
            })?;
            let row_end = row_start
                .checked_add(env.num_cols)
                .ok_or_else(|| LimboError::InternalError("bulk upsert row end overflow".into()))?;
            let excluded_vals = env.values.get(row_start..row_end).ok_or_else(|| {
                LimboError::InternalError("bulk upsert row slice out of bounds".into())
            })?;
            let excluded_rid = env.explicit_rowids.get(r).and_then(|o| *o).unwrap_or(0);
            let apply_ctx = DoUpdateApplyCtx {
                current_rowid: env.current_rowid,
                excluded_rowid: excluded_rid,
                excluded_vals,
                state: env.state,
                digits: env.digits,
                data: env.data,
            };
            match Self::apply_do_update_in_place(
                &env.spec,
                &apply_ctx,
                eval_stack,
                cur_row,
                set_results,
            )? {
                Ok(()) => {}
                Err((phase, err)) => {
                    EarliestViolation::record(earliest, r, phase, err);
                    return Ok(false);
                }
            }
        }
        Ok(true)
    }

    fn probe_child_fk_scratch_loaded(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        fk: &BulkChildFkSpec,
    ) -> Result<IOResult<bool>> {
        if fk.parent_uses_rowid {
            let Some(val) = self.scratch_vals.first() else {
                return Ok(IOResult::Done(true));
            };
            let Some(parent_rowid) = coerce_value_to_integer(val) else {
                return Ok(IOResult::Done(false));
            };
            let exists = {
                let cursor_slot = state
                    .cursors
                    .get_mut(fk.parent_cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert FK parent cursor missing".into(),
                    ));
                };
                match cursor
                    .as_btree_mut()
                    .exists(&Value::from_i64(parent_rowid))?
                {
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                    IOResult::Done(found) => found,
                }
            };
            Self::record_table_seek(state);
            return Ok(IOResult::Done(exists));
        }

        let digits = program.connection.fp_digits();
        for (val, &aff) in self
            .scratch_vals
            .iter_mut()
            .zip(fk.parent_affinities.iter())
        {
            apply_affinity_value(val, aff, digits);
        }
        let key_buf: UnpackedKeyBuf<'_> =
            self.scratch_vals.iter().map(Value::as_value_ref).collect();
        Self::seek_index_eq_unpacked(
            &mut self.index_seek_step,
            state,
            fk.parent_cursor_id,
            &key_buf,
        )
    }

    #[inline(never)]
    fn step_conflict_inner(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
    ) -> Result<IOResult<()>> {
        loop {
            let phase = self
                .conflict
                .as_ref()
                .ok_or_else(|| LimboError::InternalError("conflict batch state missing".into()))?
                .phase;
            match phase {
                ConflictExecPhase::PrepareStage1 => {
                    self.run_conflict_prepare_stage1(program, data)?;
                    if matches!(self.phase, BulkExecPhase::Finalize) {
                        return Ok(IOResult::Done(()));
                    }
                }
                ConflictExecPhase::SortedPkTable {
                    run_start,
                    run_end,
                    step,
                } => {
                    if let IOResult::IO(io) =
                        self.run_sorted_pk_table(program, state, data, run_start, run_end, step)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::K0FetchMaxRowid {
                    target_idx,
                    seek_done,
                } => {
                    if let IOResult::IO(io) =
                        self.run_k0_fetch_max_rowid(program, state, data, target_idx, seek_done)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::K0ProbeOrInsertTarget {
                    target_idx,
                    pos,
                    step,
                } => {
                    if let IOResult::IO(io) = self.run_k0_probe_or_insert_target(
                        program, state, data, target_idx, pos, step,
                    )? {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::K0FixupTargetDelete {
                    target_idx,
                    pos,
                    step,
                } => {
                    if let IOResult::IO(io) = self
                        .run_k0_fixup_target_delete(program, state, data, target_idx, pos, step)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::K0FixupTargetInsert {
                    target_idx,
                    pos,
                    step,
                } => {
                    if let IOResult::IO(io) = self
                        .run_k0_fixup_target_insert(program, state, data, target_idx, pos, step)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::K0ApplyTableZeroConflict { row_idx, step } => {
                    if let IOResult::IO(io) =
                        self.run_k0_apply_table_zero_conflict(program, state, data, row_idx, step)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::SortedUniqueTargetIndex(p) => {
                    if let IOResult::IO(io) =
                        self.run_sorted_unique_target_index(program, state, data, p)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::SortedMergedTable(p) => {
                    if let IOResult::IO(io) =
                        self.run_sorted_merged_table(program, state, data, p)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::ApplyUntargetedUnique(p) => {
                    if let IOResult::IO(io) =
                        self.run_apply_untargeted_unique(program, state, data, p)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::RowByRowFetchMaxRowid { seek_done } => {
                    if let IOResult::IO(io) =
                        self.run_rbr_fetch_max_rowid(program, state, data, seek_done)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::RowByRow { order_pos, step } => {
                    if let IOResult::IO(io) =
                        self.run_row_by_row(program, state, data, order_pos, step)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::AssignRandomRowid {
                    order_pos,
                    attempts,
                    candidate,
                } => {
                    if let IOResult::IO(io) = self.run_conflict_assign_random_rowid(
                        program, state, data, order_pos, attempts, candidate,
                    )? {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::PrepareSecondaryTail => {
                    self.run_prepare_secondary_tail(program, data)?;
                    if matches!(self.phase, BulkExecPhase::Finalize) {
                        return Ok(IOResult::Done(()));
                    }
                }
                ConflictExecPhase::ApplySecondaryDelete {
                    idx_pos,
                    entry_pos,
                    step,
                } => {
                    if let IOResult::IO(io) = self.run_apply_secondary_delete(
                        program, state, data, idx_pos, entry_pos, step,
                    )? {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::ApplySecondaryInsert {
                    idx_pos,
                    entry_pos,
                    step,
                } => {
                    if let IOResult::IO(io) = self.run_apply_secondary_insert(
                        program, state, data, idx_pos, entry_pos, step,
                    )? {
                        return Ok(IOResult::IO(io));
                    }
                }
                ConflictExecPhase::CheckFks(p) => {
                    if let IOResult::IO(io) =
                        self.run_check_conflict_fks(program, state, data, p)?
                    {
                        return Ok(IOResult::IO(io));
                    }
                    if matches!(self.phase, BulkExecPhase::Finalize) {
                        return Ok(IOResult::Done(()));
                    }
                }
            }
        }
    }

    #[inline(never)]
    fn run_conflict_prepare_stage1(
        &mut self,
        program: &Program,
        data: &BulkInsertData,
    ) -> Result<()> {
        let digits = program.connection.fp_digits();
        let ignore_checks = program.connection.check_constraints_ignored();
        let is_or_ignore = matches!(data.policy, BulkConflictPolicy::OrIgnore);
        let is_or_replace = matches!(data.policy, BulkConflictPolicy::OrReplacePk);

        let mut c = self
            .conflict
            .take()
            .ok_or_else(|| LimboError::InternalError("conflict batch state missing".into()))?;
        let res: Result<()> = (|| {
            c.ensure_index_vecs(data.indices.len())?;
            if c.explicit_rowids.capacity() < self.num_rows {
                c.explicit_rowids
                    .try_reserve_exact(self.num_rows)
                    .map_err(|_| LimboError::OutOfMemory)?;
            }
            if c.stage1_suppressed.capacity() < self.num_rows {
                c.stage1_suppressed
                    .try_reserve_exact(self.num_rows)
                    .map_err(|_| LimboError::OutOfMemory)?;
            }
            let mut any_auto_rowid = false;
            let mut any_stage1_suppressed = false;

            for row_idx in 0..self.num_rows {
                Self::check_interrupted(program)?;

                // 1. Apply column affinities to stored (non-rowid-alias) columns.
                {
                    let row_vals = self.row_slice_mut(row_idx)?;
                    for (val, col) in row_vals.iter_mut().zip(data.columns.iter()) {
                        if !col.is_rowid_alias {
                            apply_affinity_value(val, col.affinity, digits);
                        }
                    }
                }

                // 2. Validate explicit rowid (datatype mismatch ALWAYS aborts; forbids_null
                // suppresses under OR IGNORE and aborts otherwise; NULL defers auto-rowid).
                let mut row_explicit_rid: Option<i64> = None;
                let mut suppressed_now = false;
                match &data.rowid_input {
                    BulkRowidInput::Auto => {
                        any_auto_rowid = true;
                    }
                    BulkRowidInput::ExplicitRowid { .. } => {
                        let raw = self.raw_rowids.get(row_idx).cloned().unwrap_or(Value::Null);
                        if matches!(raw, Value::Null) {
                            any_auto_rowid = true;
                        } else if let Some(int_rid) = coerce_value_to_integer(&raw) {
                            row_explicit_rid = Some(int_rid);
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
                                if is_or_ignore {
                                    suppressed_now = true;
                                } else {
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
                            } else {
                                any_auto_rowid = true;
                            }
                        } else if let Some(int_rid) = coerce_value_to_integer(&raw) {
                            row_explicit_rid = Some(int_rid);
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

                if suppressed_now {
                    any_stage1_suppressed = true;
                    c.explicit_rowids.push(None);
                    c.stage1_suppressed.push(true);
                    continue;
                }

                // 3. Validate column NOT NULL constraints (with OR REPLACE default substitution).
                let mut notnull_abort = false;
                {
                    let row_vals = self.row_slice_mut(row_idx)?;
                    for (val, col) in row_vals.iter_mut().zip(data.columns.iter()) {
                        if col.is_rowid_alias || !col.notnull || !matches!(val, Value::Null) {
                            continue;
                        }
                        if is_or_replace && col.has_explicit_default {
                            *val = col.default_value.clone();
                            apply_affinity_value(val, col.affinity, digits);
                            if !matches!(val, Value::Null) {
                                continue;
                            }
                        }
                        if is_or_ignore {
                            suppressed_now = true;
                            break;
                        }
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
                        notnull_abort = true;
                        break;
                    }
                }
                if notnull_abort {
                    break;
                }
                if suppressed_now {
                    any_stage1_suppressed = true;
                    c.explicit_rowids.push(None);
                    c.stage1_suppressed.push(true);
                    continue;
                }

                // 4. Validate CHECK constraints in declaration order.
                if !ignore_checks && !data.checks.is_empty() {
                    let check_rid = row_explicit_rid.unwrap_or(0);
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
                            if !eval_compiled_check(
                                check,
                                check_rid,
                                row_vals,
                                digits,
                                &mut check_stack,
                            )? {
                                failed_desc = Some(check.error_desc.clone());
                                break;
                            }
                        }
                    }
                    self.check_stack = check_stack;
                    if let Some(desc) = failed_desc {
                        if is_or_ignore {
                            any_stage1_suppressed = true;
                            c.explicit_rowids.push(None);
                            c.stage1_suppressed.push(true);
                            continue;
                        }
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

                c.explicit_rowids.push(row_explicit_rid);
                c.stage1_suppressed.push(false);
            }

            if let Some(ref earliest) = self.earliest {
                if earliest.row_idx == 0 {
                    let err =
                        self.earliest.take().map(|v| v.error).unwrap_or_else(|| {
                            LimboError::InternalError("missing violation".into())
                        });
                    return Err(err);
                }
            }

            let active_len = self.active_len;
            c.any_auto_rowid = any_auto_rowid;
            self.rowids.clear();
            if self.rowids.capacity() < active_len {
                self.rowids
                    .try_reserve_exact(active_len)
                    .map_err(|_| LimboError::OutOfMemory)?;
            }
            self.rowids.resize(active_len, 0);

            if c.table_order.capacity() < active_len {
                c.table_order
                    .try_reserve_exact(active_len)
                    .map_err(|_| LimboError::OutOfMemory)?;
            }
            for row_idx in 0..active_len {
                if !c.stage1_suppressed.get(row_idx).copied().unwrap_or(false) {
                    c.table_order.push(row_idx);
                }
            }

            if c.table_order.is_empty() {
                if let Some(violation) = self.earliest.take() {
                    return Err(violation.error);
                }
                self.phase = BulkExecPhase::Finalize;
                return Ok(());
            }

            // Path 1: Explicit PK (`!any_auto_rowid`) targeting PK (or PK-only suppress/replace).
            let use_sorted_pk = !any_auto_rowid
                && match &data.policy {
                    BulkConflictPolicy::OrReplacePk
                    | BulkConflictPolicy::DoNothing {
                        target: Some(BulkConflictTarget::PrimaryKey),
                    }
                    | BulkConflictPolicy::DoUpdate {
                        target: BulkConflictTarget::PrimaryKey,
                        ..
                    } => true,
                    BulkConflictPolicy::OrIgnore
                    | BulkConflictPolicy::DoNothing { target: None } => {
                        data.unique_indices.is_empty()
                    }
                    _ => false,
                };
            if use_sorted_pk {
                let explicit = &c.explicit_rowids;
                let mut pk_strictly_increasing = true;
                let mut prev_rid: Option<i64> = None;
                for &r in &c.table_order {
                    let rid = explicit.get(r).and_then(|o| *o).unwrap_or(0);
                    if let Some(prev) = prev_rid {
                        if rid <= prev {
                            pk_strictly_increasing = false;
                            break;
                        }
                    }
                    prev_rid = Some(rid);
                }
                if !pk_strictly_increasing {
                    c.table_order.sort_unstable_by(|&a, &b| {
                        let ra = explicit.get(a).and_then(|o| *o).unwrap_or(0);
                        let rb = explicit.get(b).and_then(|o| *o).unwrap_or(0);
                        ra.cmp(&rb).then_with(|| a.cmp(&b))
                    });
                }
                let run_end = Self::pk_run_end(&c.table_order, &c.explicit_rowids, 0);
                c.phase = ConflictExecPhase::SortedPkTable {
                    run_start: 0,
                    run_end,
                    step: PkRunStep::Seek,
                };
                return Ok(());
            }

            // Path 2a (K0 fast path): Auto rowid + single secondary UNIQUE index matching policy,
            // zero Stage-1 errors/suppressions, zero NULL target keys, zero intra-batch duplicates.
            let k0_target_idx = if matches!(data.rowid_input, BulkRowidInput::Auto)
                && data.unique_indices.len() == 1
                && self.earliest.is_none()
                && !any_stage1_suppressed
            {
                let only_u = data.unique_indices.first().copied();
                match (&data.policy, only_u) {
                    (BulkConflictPolicy::OrIgnore, Some(u))
                    | (BulkConflictPolicy::DoNothing { target: None }, Some(u)) => Some(u),
                    (
                        BulkConflictPolicy::DoNothing {
                            target: Some(BulkConflictTarget::UniqueIndex(t)),
                        },
                        Some(u),
                    )
                    | (
                        BulkConflictPolicy::DoUpdate {
                            target: BulkConflictTarget::UniqueIndex(t),
                            ..
                        },
                        Some(u),
                    ) if *t == u => Some(u),
                    _ => None,
                }
            } else {
                None
            };

            if let Some(target_idx) = k0_target_idx {
                if let Some(spec) = data.indices.get(target_idx) {
                    let mut any_null = false;
                    let mut strictly_increasing = true;
                    let mut has_dup = false;
                    let mut prev_r: Option<usize> = None;
                    let values = &self.values;
                    let num_cols = self.num_cols;
                    let explicit = &c.explicit_rowids;
                    if c.target_order.capacity() < active_len {
                        c.target_order
                            .try_reserve_exact(active_len)
                            .map_err(|_| LimboError::OutOfMemory)?;
                    }
                    for r in 0..active_len {
                        if self.index_key_has_null(r, spec, data) {
                            any_null = true;
                            break;
                        }
                        if strictly_increasing {
                            if let Some(prev) = prev_r {
                                match Self::compare_conflict_index_keys(
                                    values, num_cols, explicit, prev, r, spec, data,
                                ) {
                                    Ordering::Less => {}
                                    Ordering::Equal => {
                                        has_dup = true;
                                        break;
                                    }
                                    Ordering::Greater => {
                                        strictly_increasing = false;
                                    }
                                }
                            }
                            prev_r = Some(r);
                        }
                        c.target_order.push(r);
                    }
                    if !any_null && !has_dup {
                        if !strictly_increasing {
                            c.target_order.sort_unstable_by(|&a, &b| {
                                Self::compare_conflict_index_keys(
                                    values, num_cols, explicit, a, b, spec, data,
                                )
                                .then_with(|| a.cmp(&b))
                            });
                            for pair in c.target_order.windows(2) {
                                if let (Some(&a), Some(&b)) = (pair.first(), pair.get(1)) {
                                    if Self::compare_conflict_index_keys(
                                        values, num_cols, explicit, a, b, spec, data,
                                    ) == Ordering::Equal
                                    {
                                        has_dup = true;
                                        break;
                                    }
                                }
                            }
                        }
                        if !has_dup {
                            c.phase = ConflictExecPhase::K0FetchMaxRowid {
                                target_idx,
                                seek_done: false,
                            };
                            return Ok(());
                        }
                    }
                    c.target_order.clear();
                }
            }

            // Path 2b: Explicit PK (`!any_auto_rowid`) targeting a secondary `UniqueIndex(target_idx)`.
            let sorted_unique_target = if !any_auto_rowid {
                match &data.policy {
                    BulkConflictPolicy::DoNothing {
                        target: Some(BulkConflictTarget::UniqueIndex(t)),
                    }
                    | BulkConflictPolicy::DoUpdate {
                        target: BulkConflictTarget::UniqueIndex(t),
                        ..
                    } => Some(*t),
                    _ => None,
                }
            } else {
                None
            };

            if let Some(target_idx) = sorted_unique_target {
                let spec = data.indices.get(target_idx).ok_or_else(|| {
                    LimboError::InternalError("conflict target index out of bounds".into())
                })?;
                if c.target_order.capacity() < c.table_order.len() {
                    c.target_order
                        .try_reserve_exact(c.table_order.len())
                        .map_err(|_| LimboError::OutOfMemory)?;
                }
                for i in 0..c.table_order.len() {
                    let Some(&r) = c.table_order.get(i) else {
                        continue;
                    };
                    if self.index_key_has_null(r, spec, data) {
                        let rid = c.explicit_rowids.get(r).and_then(|o| *o).unwrap_or(0);
                        if let Some(slot) = self.rowids.get_mut(r) {
                            *slot = rid;
                        }
                        c.fresh_rows.push(r);
                        c.record_fresh_arrival(r, rid);
                        c.total_changes = c.total_changes.checked_add(1).ok_or_else(|| {
                            LimboError::InternalError("bulk upsert changes overflow".into())
                        })?;
                        c.table_ops.push(TableMergeOp::Fresh {
                            rowid: rid,
                            row_idx: r,
                        });
                        if let Some(null_vec) = c.deferred_unique_null_inserts.get_mut(target_idx) {
                            null_vec.push(r);
                        }
                    } else {
                        c.target_order.push(r);
                    }
                }
                let values = &self.values;
                let num_cols = self.num_cols;
                let explicit = &c.explicit_rowids;
                c.target_order.sort_unstable_by(|&a, &b| {
                    Self::compare_conflict_index_keys(values, num_cols, explicit, a, b, spec, data)
                        .then_with(|| a.cmp(&b))
                });
                let run_end =
                    Self::index_run_end(&c.target_order, values, num_cols, explicit, 0, spec, data);
                c.phase = ConflictExecPhase::SortedUniqueTargetIndex(SortedUniqueTargetPhase {
                    target_idx,
                    run_start: 0,
                    run_end,
                    step: UniqueTargetStep::Seek,
                });
                return Ok(());
            }

            // Path 3: Fused single-pass row-by-row (`OrIgnore` / catch-all `DoNothing` with
            // secondary UNIQUE indexes, or any auto-rowid conflict batch).
            // When `!any_auto_rowid` and catch-all suppress has zero intra-batch collisions across
            // PK and all UNIQUE indexes, rows are mutually independent so sort by PK ASC for
            // sequential table B-tree locality while still eliminating double-seeks.
            if !any_auto_rowid
                && matches!(
                    data.policy,
                    BulkConflictPolicy::OrIgnore | BulkConflictPolicy::DoNothing { target: None }
                )
            {
                let explicit = &c.explicit_rowids;
                let mut pk_strictly_increasing = true;
                let mut has_any_dup = false;
                let mut prev_rid: Option<i64> = None;
                for &r in &c.table_order {
                    let rid = explicit.get(r).and_then(|o| *o).unwrap_or(0);
                    if let Some(prev) = prev_rid {
                        match prev.cmp(&rid) {
                            Ordering::Less => {}
                            Ordering::Equal => {
                                has_any_dup = true;
                                break;
                            }
                            Ordering::Greater => {
                                pk_strictly_increasing = false;
                                break;
                            }
                        }
                    }
                    prev_rid = Some(rid);
                }
                if !has_any_dup && !pk_strictly_increasing {
                    c.table_order.sort_unstable_by(|&a, &b| {
                        let ra = explicit.get(a).and_then(|o| *o).unwrap_or(0);
                        let rb = explicit.get(b).and_then(|o| *o).unwrap_or(0);
                        ra.cmp(&rb).then_with(|| a.cmp(&b))
                    });
                    for pair in c.table_order.windows(2) {
                        if let (Some(&a), Some(&b)) = (pair.first(), pair.get(1)) {
                            if explicit.get(a) == explicit.get(b) {
                                has_any_dup = true;
                                break;
                            }
                        }
                    }
                }
                if !has_any_dup {
                    let values = &self.values;
                    let num_cols = self.num_cols;
                    for &u_idx in &data.unique_indices {
                        let Some(spec) = data.indices.get(u_idx) else {
                            continue;
                        };
                        c.unique_work_order.clear();
                        let mut strictly_increasing = true;
                        let mut prev_r: Option<usize> = None;
                        for &r in &c.table_order {
                            if !self.index_key_has_null(r, spec, data) {
                                if strictly_increasing {
                                    if let Some(prev) = prev_r {
                                        match Self::compare_conflict_index_keys(
                                            values, num_cols, explicit, prev, r, spec, data,
                                        ) {
                                            Ordering::Less => {}
                                            Ordering::Equal => {
                                                has_any_dup = true;
                                                break;
                                            }
                                            Ordering::Greater => {
                                                strictly_increasing = false;
                                            }
                                        }
                                    }
                                    prev_r = Some(r);
                                }
                                c.unique_work_order.push(r);
                            }
                        }
                        if has_any_dup {
                            break;
                        }
                        if !strictly_increasing {
                            c.unique_work_order.sort_unstable_by(|&a, &b| {
                                Self::compare_conflict_index_keys(
                                    values, num_cols, explicit, a, b, spec, data,
                                )
                                .then_with(|| a.cmp(&b))
                            });
                            for pair in c.unique_work_order.windows(2) {
                                if let (Some(&a), Some(&b)) = (pair.first(), pair.get(1)) {
                                    if Self::compare_conflict_index_keys(
                                        values, num_cols, explicit, a, b, spec, data,
                                    ) == Ordering::Equal
                                    {
                                        has_any_dup = true;
                                        break;
                                    }
                                }
                            }
                            if has_any_dup {
                                break;
                            }
                        }
                    }
                }
                if has_any_dup {
                    // Restore arrival order when cross-constraint intra-batch collisions exist.
                    c.table_order.sort_unstable();
                }
            }

            c.phase = if any_auto_rowid {
                ConflictExecPhase::RowByRowFetchMaxRowid { seek_done: false }
            } else {
                ConflictExecPhase::RowByRow {
                    order_pos: 0,
                    step: RowByRowStep::Start,
                }
            };
            Ok(())
        })();
        self.conflict = Some(c);
        res
    }

    fn pk_run_end(order: &[usize], explicit_rowids: &[Option<i64>], start: usize) -> usize {
        if start >= order.len() {
            return order.len();
        }
        let target_rid = order
            .get(start)
            .and_then(|&r| explicit_rowids.get(r))
            .and_then(|o| *o);
        let mut end = start.saturating_add(1);
        while let Some(&r) = order.get(end) {
            if explicit_rowids.get(r).and_then(|o| *o) != target_rid {
                break;
            }
            end = end.saturating_add(1);
        }
        end
    }

    fn index_run_end(
        order: &[usize],
        values: &[Value],
        num_cols: usize,
        explicit_rowids: &[Option<i64>],
        start: usize,
        spec: &BulkIndexSpec,
        data: &BulkInsertData,
    ) -> usize {
        let Some(&first) = order.get(start) else {
            return order.len();
        };
        let mut end = start.saturating_add(1);
        while let Some(&r) = order.get(end) {
            if Self::compare_conflict_index_keys(
                values,
                num_cols,
                explicit_rowids,
                first,
                r,
                spec,
                data,
            ) != Ordering::Equal
            {
                break;
            }
            end = end.saturating_add(1);
        }
        end
    }

    #[inline(never)]
    fn run_sorted_pk_table(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        run_start: usize,
        run_end: usize,
        step: PkRunStep,
    ) -> Result<IOResult<()>> {
        let order_len = self
            .conflict
            .as_ref()
            .map(|c| c.table_order.len())
            .unwrap_or(0);
        if run_start >= order_len {
            if let Some(c) = self.conflict.as_mut() {
                c.phase = if !data.unique_indices.is_empty() {
                    ConflictExecPhase::ApplyUntargetedUnique(UntargetedUniquePhase {
                        u_pos: 0,
                        entry_pos: 0,
                        prepared: false,
                        step: WriteStep::Seek,
                        skip_target_idx: None,
                    })
                } else {
                    ConflictExecPhase::PrepareSecondaryTail
                };
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let (first_row, last_row, rowid, run_len) = {
            let Some(c) = self.conflict.as_ref() else {
                return Err(LimboError::InternalError(
                    "conflict batch state missing".into(),
                ));
            };
            let first = c.table_order.get(run_start).copied().ok_or_else(|| {
                LimboError::InternalError("conflict table_order start out of bounds".into())
            })?;
            let last_idx = run_end.checked_sub(1).ok_or_else(|| {
                LimboError::InternalError("conflict empty run_end underflow".into())
            })?;
            let last = c.table_order.get(last_idx).copied().ok_or_else(|| {
                LimboError::InternalError("conflict table_order end out of bounds".into())
            })?;
            let rid = c
                .explicit_rowids
                .get(first)
                .and_then(|o| *o)
                .ok_or_else(|| {
                    LimboError::InternalError("sorted PK path missing explicit rowid".into())
                })?;
            let len = run_end.saturating_sub(run_start);
            (first, last, rid, len)
        };

        let advance_run = |this: &mut Self| {
            if let Some(c) = this.conflict.as_mut() {
                let next_end = Self::pk_run_end(&c.table_order, &c.explicit_rowids, run_end);
                c.phase = ConflictExecPhase::SortedPkTable {
                    run_start: run_end,
                    run_end: next_end,
                    step: PkRunStep::Seek,
                };
            }
        };

        // If an earlier error is already known and every row in this run arrives at or after it,
        // skip the entire run without touching the B-tree.
        if let Some(ref e) = self.earliest {
            if first_row >= e.row_idx {
                advance_run(self);
                return Ok(IOResult::Done(()));
            }
        }

        match step {
            PkRunStep::Seek => {
                let seek_res = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    match cursor
                        .as_btree_mut()
                        .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true })?
                    {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(res) => res,
                    }
                };
                Self::record_table_seek(state);

                if matches!(seek_res, SeekResult::Found) {
                    match &data.policy {
                        BulkConflictPolicy::OrIgnore | BulkConflictPolicy::DoNothing { .. } => {
                            advance_run(self);
                        }
                        BulkConflictPolicy::OrReplacePk => {
                            if let Some(c) = self.conflict.as_mut() {
                                c.record_fresh_arrival(last_row, rowid);
                            }
                            if self.earliest.is_some() {
                                advance_run(self);
                            } else if !data.indices.is_empty() {
                                if let Some(c) = self.conflict.as_mut() {
                                    c.phase = ConflictExecPhase::SortedPkTable {
                                        run_start,
                                        run_end,
                                        step: PkRunStep::ReadExisting,
                                    };
                                }
                            } else {
                                self.build_table_record(last_row)?;
                                if let Some(c) = self.conflict.as_mut() {
                                    let delta = i64::try_from(run_len).map_err(|_| {
                                        LimboError::InternalError(
                                            "bulk replace changes overflow".into(),
                                        )
                                    })?;
                                    c.total_changes =
                                        c.total_changes.checked_add(delta).ok_or_else(|| {
                                            LimboError::InternalError(
                                                "bulk replace changes overflow".into(),
                                            )
                                        })?;
                                    c.phase = ConflictExecPhase::SortedPkTable {
                                        run_start,
                                        run_end,
                                        step: PkRunStep::Insert,
                                    };
                                }
                            }
                        }
                        BulkConflictPolicy::DoUpdate { .. } => {
                            if let Some(c) = self.conflict.as_mut() {
                                c.phase = ConflictExecPhase::SortedPkTable {
                                    run_start,
                                    run_end,
                                    step: PkRunStep::ReadExisting,
                                };
                            }
                        }
                        BulkConflictPolicy::Abort => {
                            return Err(LimboError::InternalError(
                                "Abort policy entered sorted PK conflict path".into(),
                            ));
                        }
                    }
                    return Ok(IOResult::Done(()));
                }

                // NotFound: fresh rowid!
                match &data.policy {
                    BulkConflictPolicy::OrIgnore | BulkConflictPolicy::DoNothing { .. } => {
                        if let Some(slot) = self.rowids.get_mut(first_row) {
                            *slot = rowid;
                        }
                        if let Some(c) = self.conflict.as_mut() {
                            c.fresh_rows.push(first_row);
                            c.record_fresh_arrival(first_row, rowid);
                            c.total_changes = c.total_changes.checked_add(1).ok_or_else(|| {
                                LimboError::InternalError("bulk insert changes overflow".into())
                            })?;
                        }
                        if self.earliest.is_none() {
                            self.build_table_record(first_row)?;
                            if let Some(c) = self.conflict.as_mut() {
                                c.phase = ConflictExecPhase::SortedPkTable {
                                    run_start,
                                    run_end,
                                    step: PkRunStep::Insert,
                                };
                            }
                        } else {
                            advance_run(self);
                        }
                    }
                    BulkConflictPolicy::OrReplacePk => {
                        if let Some(slot) = self.rowids.get_mut(last_row) {
                            *slot = rowid;
                        }
                        if let Some(c) = self.conflict.as_mut() {
                            c.fresh_rows.push(last_row);
                            c.record_fresh_arrival(last_row, rowid);
                            let delta = i64::try_from(run_len).map_err(|_| {
                                LimboError::InternalError("bulk replace changes overflow".into())
                            })?;
                            c.total_changes =
                                c.total_changes.checked_add(delta).ok_or_else(|| {
                                    LimboError::InternalError(
                                        "bulk replace changes overflow".into(),
                                    )
                                })?;
                        }
                        if self.earliest.is_none() {
                            self.build_table_record(last_row)?;
                            if let Some(c) = self.conflict.as_mut() {
                                c.phase = ConflictExecPhase::SortedPkTable {
                                    run_start,
                                    run_end,
                                    step: PkRunStep::Insert,
                                };
                            }
                        } else {
                            advance_run(self);
                        }
                    }
                    BulkConflictPolicy::DoUpdate {
                        sets,
                        affected_notnull_cols,
                        affected_checks,
                        ..
                    } => {
                        if let Some(slot) = self.rowids.get_mut(first_row) {
                            *slot = rowid;
                        }
                        if let Some(c) = self.conflict.as_mut() {
                            c.fresh_rows.push(first_row);
                            c.record_fresh_arrival(first_row, rowid);
                        }
                        if run_len == 1 {
                            if let Some(c) = self.conflict.as_mut() {
                                c.total_changes =
                                    c.total_changes.checked_add(1).ok_or_else(|| {
                                        LimboError::InternalError(
                                            "bulk upsert changes overflow".into(),
                                        )
                                    })?;
                            }
                            if self.earliest.is_none() {
                                self.build_table_record(first_row)?;
                                if let Some(c) = self.conflict.as_mut() {
                                    c.phase = ConflictExecPhase::SortedPkTable {
                                        run_start,
                                        run_end,
                                        step: PkRunStep::Insert,
                                    };
                                }
                            } else {
                                advance_run(self);
                            }
                        } else {
                            let is_postgres = program.connection.dialect().name() == "postgres";
                            let ignore_checks = program.connection.check_constraints_ignored();
                            let digits = program.connection.fp_digits();
                            let mut c = self.conflict.take().ok_or_else(|| {
                                LimboError::InternalError("conflict batch state missing".into())
                            })?;
                            let mut eval_stack = std::mem::take(&mut self.check_stack);
                            let fold_res = (|| -> Result<bool> {
                                let base_slice = self.row_slice(first_row)?;
                                c.cur_row.load_from_slice(base_slice)?;
                                let follow_start = run_start.checked_add(1).ok_or_else(|| {
                                    LimboError::InternalError("conflict run_start overflow".into())
                                })?;
                                let follow_rows =
                                    c.table_order.get(follow_start..run_end).ok_or_else(|| {
                                        LimboError::InternalError(
                                            "conflict follow_rows out of bounds".into(),
                                        )
                                    })?;
                                let env = DoUpdateFoldEnv {
                                    values: &self.values,
                                    num_cols: self.num_cols,
                                    explicit_rowids: &c.explicit_rowids,
                                    current_rowid: rowid,
                                    is_fresh_base: true,
                                    is_postgres,
                                    digits,
                                    spec: DoUpdateSpecRef {
                                        sets,
                                        affected_notnull_cols,
                                        affected_checks,
                                        ignore_checks,
                                    },
                                    state,
                                    data,
                                };
                                Self::fold_do_update_run(
                                    &env,
                                    follow_rows,
                                    &mut eval_stack,
                                    &mut c.cur_row,
                                    &mut c.set_results,
                                    &mut self.earliest,
                                )
                            })();
                            self.check_stack = eval_stack;
                            self.conflict = Some(c);
                            let ok = fold_res?;
                            if ok && self.earliest.is_none() {
                                // Write folded values back into `self.values[first_row]` in place
                                // so secondary indexes & FKs read directly without cloning.
                                if let Some(c) = self.conflict.as_mut() {
                                    Self::write_slab_row_into_values(
                                        &mut self.values,
                                        self.num_cols,
                                        first_row,
                                        &c.cur_row,
                                    )?;
                                    let delta = i64::try_from(run_len).map_err(|_| {
                                        LimboError::InternalError(
                                            "bulk upsert changes overflow".into(),
                                        )
                                    })?;
                                    c.total_changes =
                                        c.total_changes.checked_add(delta).ok_or_else(|| {
                                            LimboError::InternalError(
                                                "bulk upsert changes overflow".into(),
                                            )
                                        })?;
                                    c.phase = ConflictExecPhase::SortedPkTable {
                                        run_start,
                                        run_end,
                                        step: PkRunStep::Insert,
                                    };
                                }
                                self.build_table_record(first_row)?;
                            } else {
                                advance_run(self);
                            }
                        }
                    }
                    BulkConflictPolicy::Abort => {
                        return Err(LimboError::InternalError(
                            "Abort policy entered sorted PK conflict path".into(),
                        ));
                    }
                }
                Ok(IOResult::Done(()))
            }
            PkRunStep::ReadExisting => {
                let digits = program.connection.fp_digits();
                let mut c = self.conflict.take().ok_or_else(|| {
                    LimboError::InternalError("conflict batch state missing".into())
                })?;
                let read_res: Result<IOResult<()>> = (|| {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|cur| cur.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    let maybe_rec = match cursor.as_btree_mut().record()? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(r) => r,
                    };
                    let Some(rec) = maybe_rec else {
                        return Err(LimboError::Corrupt(
                            "bulk upsert found table rowid without payload record".into(),
                        ));
                    };
                    Self::materialize_disk_row_into_slab(rec, data, digits, &mut c.cur_row)?;
                    Ok(IOResult::Done(()))
                })();
                match read_res {
                    Ok(IOResult::IO(io)) => {
                        self.conflict = Some(c);
                        return Ok(IOResult::IO(io));
                    }
                    Err(e) => {
                        self.conflict = Some(c);
                        return Err(e);
                    }
                    Ok(IOResult::Done(())) => {}
                }

                match &data.policy {
                    BulkConflictPolicy::OrReplacePk => {
                        let push_res = (|| -> Result<()> {
                            let live_slice = self.row_slice(last_row)?;
                            c.tracked.push_from_slab_old_and_slice_live(
                                rowid,
                                &c.cur_row,
                                live_slice,
                                &data.tracked_cols,
                            )?;
                            Ok(())
                        })();
                        if let Err(e) = push_res {
                            self.conflict = Some(c);
                            return Err(e);
                        }
                        let delta = i64::try_from(run_len).map_err(|_| {
                            LimboError::InternalError("bulk replace changes overflow".into())
                        })?;
                        c.total_changes = c.total_changes.checked_add(delta).ok_or_else(|| {
                            LimboError::InternalError("bulk replace changes overflow".into())
                        })?;
                        c.phase = ConflictExecPhase::SortedPkTable {
                            run_start,
                            run_end,
                            step: PkRunStep::Insert,
                        };
                        self.conflict = Some(c);
                        self.build_table_record(last_row)?;
                    }
                    BulkConflictPolicy::DoUpdate {
                        sets,
                        affected_notnull_cols,
                        affected_non_unique_indices,
                        affected_checks,
                        affected_immediate_fks,
                        ..
                    } => {
                        let is_postgres = program.connection.dialect().name() == "postgres";
                        let ignore_checks = program.connection.check_constraints_ignored();
                        let needs_tracking = !affected_non_unique_indices.is_empty()
                            || (program.connection.foreign_keys_enabled()
                                && !affected_immediate_fks.is_empty());
                        if needs_tracking {
                            if let Err(e) = c
                                .scratch_orig_tracked
                                .load_projected_from_slab(&c.cur_row, &data.tracked_cols)
                            {
                                self.conflict = Some(c);
                                return Err(e);
                            }
                        }
                        let mut eval_stack = std::mem::take(&mut self.check_stack);
                        let fold_res = (|| -> Result<bool> {
                            let run_rows =
                                c.table_order.get(run_start..run_end).ok_or_else(|| {
                                    LimboError::InternalError(
                                        "conflict run_rows out of bounds".into(),
                                    )
                                })?;
                            let env = DoUpdateFoldEnv {
                                values: &self.values,
                                num_cols: self.num_cols,
                                explicit_rowids: &c.explicit_rowids,
                                current_rowid: rowid,
                                is_fresh_base: false,
                                is_postgres,
                                digits,
                                spec: DoUpdateSpecRef {
                                    sets,
                                    affected_notnull_cols,
                                    affected_checks,
                                    ignore_checks,
                                },
                                state,
                                data,
                            };
                            Self::fold_do_update_run(
                                &env,
                                run_rows,
                                &mut eval_stack,
                                &mut c.cur_row,
                                &mut c.set_results,
                                &mut self.earliest,
                            )
                        })();
                        self.check_stack = eval_stack;
                        let ok = match fold_res {
                            Ok(v) => v,
                            Err(e) => {
                                self.conflict = Some(c);
                                return Err(e);
                            }
                        };
                        if ok && self.earliest.is_none() {
                            if let Err(e) = self.build_slab_table_record(&c.cur_row) {
                                self.conflict = Some(c);
                                return Err(e);
                            }
                            if needs_tracking {
                                if let Err(e) = c.tracked.push_from_slabs(
                                    rowid,
                                    &c.scratch_orig_tracked,
                                    &c.cur_row,
                                    &data.tracked_cols,
                                ) {
                                    self.conflict = Some(c);
                                    return Err(e);
                                }
                            }
                            let delta = i64::try_from(run_len).map_err(|_| {
                                LimboError::InternalError("bulk upsert changes overflow".into())
                            })?;
                            c.total_changes =
                                c.total_changes.checked_add(delta).ok_or_else(|| {
                                    LimboError::InternalError("bulk upsert changes overflow".into())
                                })?;
                            c.phase = ConflictExecPhase::SortedPkTable {
                                run_start,
                                run_end,
                                step: PkRunStep::Insert,
                            };
                            self.conflict = Some(c);
                        } else {
                            self.conflict = Some(c);
                            advance_run(self);
                        }
                    }
                    _ => {
                        self.conflict = Some(c);
                        advance_run(self);
                    }
                }
                Ok(IOResult::Done(()))
            }
            PkRunStep::Insert => {
                let Register::Record(ref record) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "bulk upsert expected serialized table record".into(),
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
                advance_run(self);
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_k0_fetch_max_rowid(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        target_idx: usize,
        seek_done: bool,
    ) -> Result<IOResult<()>> {
        let cursor_slot = state
            .cursors
            .get_mut(data.table_cursor_id)
            .and_then(|c| c.as_mut());
        let Some(cursor) = cursor_slot else {
            return Err(LimboError::InternalError(
                "bulk insert table cursor missing".into(),
            ));
        };
        if !seek_done {
            // On versioned storage (non-Postgres dialect), reserve a strictly disjoint contiguous
            // rowid block atomically from the table tree's `RowidAllocator` instead of calling
            // `seek_to_last()`, eliminating tail-of-table SSI range conflicts and concurrent rowid
            // collisions across multi-writer `ON CONFLICT` batches (`AC-NS.2.1`).
            if !program.connection.dialect().allocates_own_rowids() {
                let btree = cursor.as_btree_mut() as &mut dyn Any;
                if let Some(versioned) = btree.downcast_mut::<VersionedCursor>() {
                    match versioned.next_rowid_block(self.active_len)? {
                        Some(base_max) => {
                            self.running_max = Some(base_max);
                            if let Some(c) = self.conflict.as_mut() {
                                c.k0_base_max = base_max;
                                c.k0_hit_count = 0;
                                c.k0_optimistic_prefix = 0;
                                c.phase = ConflictExecPhase::K0ProbeOrInsertTarget {
                                    target_idx,
                                    pos: 0,
                                    step: UniqueTargetStep::Seek,
                                };
                            }
                        }
                        None => {
                            // `i64::MAX` boundary: seed `running_max = Some(i64::MAX)` so
                            // `RowByRow` routes to `AssignRandomRowid` rather than assigning `1..`.
                            self.running_max = Some(i64::MAX);
                            if let Some(c) = self.conflict.as_mut() {
                                c.phase = ConflictExecPhase::RowByRow {
                                    order_pos: 0,
                                    step: RowByRowStep::Start,
                                };
                            }
                        }
                    }
                    return Ok(IOResult::Done(()));
                }
            }
            if let IOResult::IO(io) = cursor.as_btree_mut().seek_to_last()? {
                return Ok(IOResult::IO(io));
            }
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::K0FetchMaxRowid {
                    target_idx,
                    seek_done: true,
                };
            }
            return Ok(IOResult::Done(()));
        }
        let current_max = match cursor.as_btree_mut().rowid()? {
            IOResult::IO(io) => return Ok(IOResult::IO(io)),
            IOResult::Done(m) => m,
        };
        self.running_max = current_max;
        let base_max = current_max.unwrap_or(0);
        let active_i64 = i64::try_from(self.active_len).ok();
        let fits_sequential = active_i64.and_then(|n| base_max.checked_add(n)).is_some();
        if let Some(c) = self.conflict.as_mut() {
            if fits_sequential {
                c.k0_base_max = base_max;
                c.k0_hit_count = 0;
                c.k0_optimistic_prefix = 0;
                c.phase = ConflictExecPhase::K0ProbeOrInsertTarget {
                    target_idx,
                    pos: 0,
                    step: UniqueTargetStep::Seek,
                };
            } else {
                // `i64::MAX` boundary: fall back to arrival-order random rowid allocation.
                c.phase = ConflictExecPhase::RowByRow {
                    order_pos: 0,
                    step: RowByRowStep::Start,
                };
            }
        }
        Ok(IOResult::Done(()))
    }

    #[inline(never)]
    fn run_k0_probe_or_insert_target(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        target_idx: usize,
        pos: usize,
        step: UniqueTargetStep,
    ) -> Result<IOResult<()>> {
        let Some(spec) = data.indices.get(target_idx) else {
            return Err(LimboError::InternalError(
                "K0 target index out of bounds".into(),
            ));
        };
        let target_len = self
            .conflict
            .as_ref()
            .map(|c| c.target_order.len())
            .unwrap_or(0);
        if pos >= target_len {
            let active_len = self.active_len;
            let Some(c) = self.conflict.as_mut() else {
                return Err(LimboError::InternalError(
                    "conflict batch state missing".into(),
                ));
            };
            if c.k0_hit_count == 0 {
                // 0%-conflict steady state: every row is already inserted into `target_idx` with
                // exact arrival-order rowid `base_max + 1 + row_idx`!
                for r in 0..active_len {
                    let delta = i64::try_from(r)
                        .ok()
                        .and_then(|d| d.checked_add(1))
                        .and_then(|d| c.k0_base_max.checked_add(d))
                        .ok_or_else(|| LimboError::InternalError("K0 rowid overflow".into()))?;
                    if let Some(slot) = self.rowids.get_mut(r) {
                        *slot = delta;
                    }
                    c.fresh_rows.push(r);
                }
                if let Some(last_idx) = active_len.checked_sub(1) {
                    if let Some(&last_rid) = self.rowids.get(last_idx) {
                        c.record_fresh_arrival(last_idx, last_rid);
                        self.running_max = Some(last_rid);
                    }
                }
                c.total_changes = i64::try_from(active_len).map_err(|_| {
                    LimboError::InternalError("bulk upsert changes overflow".into())
                })?;
                c.phase = ConflictExecPhase::K0ApplyTableZeroConflict {
                    row_idx: 0,
                    step: WriteStep::Seek,
                };
                return Ok(IOResult::Done(()));
            }

            // At least one disk conflict occurred: compute exact arrival-order rowids for fresh
            // rows, schedule minimal fixups for shifted optimistic prefix entries, and build the
            // merged sorted table plan.
            let is_do_update = matches!(data.policy, BulkConflictPolicy::DoUpdate { .. });
            let mut running = c.k0_base_max;
            for r in 0..active_len {
                if c.k0_row_disk_hit.get(r).and_then(|o| *o).is_none() {
                    running = running.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("K0 final rowid overflow".into())
                    })?;
                    if let Some(slot) = self.rowids.get_mut(r) {
                        *slot = running;
                    }
                    c.fresh_rows.push(r);
                    c.record_fresh_arrival(r, running);
                    c.total_changes = c.total_changes.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("bulk upsert changes overflow".into())
                    })?;
                    c.table_ops.push(TableMergeOp::Fresh {
                        rowid: running,
                        row_idx: r,
                    });
                }
            }
            self.running_max = Some(running);

            if is_do_update {
                for (t_pos, &r) in c.target_order.iter().enumerate() {
                    if let Some(existing_rid) = c.k0_row_disk_hit.get(r).and_then(|o| *o) {
                        let next_t = t_pos.checked_add(1).ok_or_else(|| {
                            LimboError::InternalError("K0 target pos overflow".into())
                        })?;
                        c.table_ops.push(TableMergeOp::DiskUpdateRun {
                            rowid: existing_rid,
                            run_start: t_pos,
                            run_end: next_t,
                            first_row_idx: r,
                        });
                    }
                }
            }
            c.table_ops.sort_unstable_by_key(TableMergeOp::sort_key);

            let prefix = c.k0_optimistic_prefix;
            for &r in c.target_order.iter().take(prefix) {
                let tentative = i64::try_from(r)
                    .ok()
                    .and_then(|d| d.checked_add(1))
                    .and_then(|d| c.k0_base_max.checked_add(d))
                    .ok_or_else(|| {
                        LimboError::InternalError("K0 tentative rowid overflow".into())
                    })?;
                let final_rid = self.rowids.get(r).copied().unwrap_or(0);
                if final_rid != tentative {
                    c.k0_fixup_deletes.push((r, tentative));
                    c.k0_fixup_inserts.push(r);
                }
            }
            for &r in c.target_order.iter().skip(prefix) {
                if c.k0_row_disk_hit.get(r).and_then(|o| *o).is_none() {
                    c.k0_fixup_inserts.push(r);
                }
            }

            c.phase = if !c.k0_fixup_deletes.is_empty() {
                ConflictExecPhase::K0FixupTargetDelete {
                    target_idx,
                    pos: 0,
                    step: DeleteStep::Seek,
                }
            } else if !c.k0_fixup_inserts.is_empty() {
                ConflictExecPhase::K0FixupTargetInsert {
                    target_idx,
                    pos: 0,
                    step: WriteStep::Seek,
                }
            } else {
                ConflictExecPhase::SortedMergedTable(SortedMergedTablePhase {
                    op_pos: 0,
                    step: TableMergeStep::Seek,
                    skip_pk_conflict_check: true,
                    skip_target_idx: Some(target_idx),
                })
            };
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let (row_idx, hit_count, base_max) = {
            let Some(c) = self.conflict.as_ref() else {
                return Err(LimboError::InternalError(
                    "conflict batch state missing".into(),
                ));
            };
            let r =
                c.target_order.get(pos).copied().ok_or_else(|| {
                    LimboError::InternalError("K0 target_order out of bounds".into())
                })?;
            (r, c.k0_hit_count, c.k0_base_max)
        };

        match step {
            UniqueTargetStep::Seek => {
                let found = if self.index_seek_step == IndexSeekStep::Advance {
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &[],
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                } else {
                    let mut key_buf = UnpackedKeyBuf::new();
                    Self::fill_row_unpacked_key(
                        &self.values,
                        self.num_cols,
                        row_idx,
                        UnpackedRowidMode::Prefix(None),
                        spec,
                        data,
                        &mut key_buf,
                    )?;
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &key_buf,
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                };
                if found {
                    if let Some(c) = self.conflict.as_mut() {
                        if c.k0_hit_count == 0 {
                            c.k0_optimistic_prefix = pos;
                            c.k0_row_disk_hit.clear();
                            c.k0_row_disk_hit
                                .try_reserve(self.active_len)
                                .map_err(|_| LimboError::OutOfMemory)?;
                            c.k0_row_disk_hit.resize(self.active_len, None);
                        }
                        c.k0_hit_count = c.k0_hit_count.saturating_add(1);
                        if matches!(data.policy, BulkConflictPolicy::DoUpdate { .. }) {
                            c.phase = ConflictExecPhase::K0ProbeOrInsertTarget {
                                target_idx,
                                pos,
                                step: UniqueTargetStep::ReadRowid,
                            };
                            return Ok(IOResult::Done(()));
                        }
                        if let Some(slot) = c.k0_row_disk_hit.get_mut(row_idx) {
                            *slot = Some(0);
                        }
                        let next_pos = pos
                            .checked_add(1)
                            .ok_or_else(|| LimboError::InternalError("K0 pos overflow".into()))?;
                        c.phase = ConflictExecPhase::K0ProbeOrInsertTarget {
                            target_idx,
                            pos: next_pos,
                            step: UniqueTargetStep::Seek,
                        };
                    }
                    return Ok(IOResult::Done(()));
                }

                // NotFound: if zero conflicts so far, insert directly at the positioned cursor!
                if hit_count == 0 {
                    let tentative_rid = i64::try_from(row_idx)
                        .ok()
                        .and_then(|d| d.checked_add(1))
                        .and_then(|d| base_max.checked_add(d))
                        .ok_or_else(|| LimboError::InternalError("K0 rowid overflow".into()))?;
                    self.build_index_record_with_rowid(row_idx, tentative_rid, spec, data)?;
                    if let Some(c) = self.conflict.as_mut() {
                        c.phase = ConflictExecPhase::K0ProbeOrInsertTarget {
                            target_idx,
                            pos,
                            step: UniqueTargetStep::Insert,
                        };
                    }
                } else if let Some(c) = self.conflict.as_mut() {
                    let next_pos = pos
                        .checked_add(1)
                        .ok_or_else(|| LimboError::InternalError("K0 pos overflow".into()))?;
                    c.phase = ConflictExecPhase::K0ProbeOrInsertTarget {
                        target_idx,
                        pos: next_pos,
                        step: UniqueTargetStep::Seek,
                    };
                }
                Ok(IOResult::Done(()))
            }
            UniqueTargetStep::ReadRowid => {
                let existing_rid = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(spec.cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert index cursor missing".into(),
                        ));
                    };
                    let maybe_rid = match cursor.as_btree_mut().rowid()? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(r) => r,
                    };
                    maybe_rid.ok_or_else(|| {
                        LimboError::Corrupt("bulk upsert matched index entry without rowid".into())
                    })?
                };
                if let Some(c) = self.conflict.as_mut() {
                    if let Some(slot) = c.k0_row_disk_hit.get_mut(row_idx) {
                        *slot = Some(existing_rid);
                    }
                    let next_pos = pos
                        .checked_add(1)
                        .ok_or_else(|| LimboError::InternalError("K0 pos overflow".into()))?;
                    c.phase = ConflictExecPhase::K0ProbeOrInsertTarget {
                        target_idx,
                        pos: next_pos,
                        step: UniqueTargetStep::Seek,
                    };
                }
                Ok(IOResult::Done(()))
            }
            UniqueTargetStep::Insert => {
                let Register::Record(ref rec) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "K0 expected serialized index record".into(),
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
                    .insert(&BTreeKey::new_index_key(rec.as_record_ref()))?
                {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);
                let next_pos = pos
                    .checked_add(1)
                    .ok_or_else(|| LimboError::InternalError("K0 pos overflow".into()))?;
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::K0ProbeOrInsertTarget {
                        target_idx,
                        pos: next_pos,
                        step: UniqueTargetStep::Seek,
                    };
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_k0_fixup_target_delete(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        target_idx: usize,
        pos: usize,
        step: DeleteStep,
    ) -> Result<IOResult<()>> {
        let Some(spec) = data.indices.get(target_idx) else {
            return Err(LimboError::InternalError(
                "K0 fixup index out of bounds".into(),
            ));
        };
        let del_len = self
            .conflict
            .as_ref()
            .map(|c| c.k0_fixup_deletes.len())
            .unwrap_or(0);
        if pos >= del_len {
            if let Some(c) = self.conflict.as_mut() {
                c.phase = if !c.k0_fixup_inserts.is_empty() {
                    ConflictExecPhase::K0FixupTargetInsert {
                        target_idx,
                        pos: 0,
                        step: WriteStep::Seek,
                    }
                } else {
                    ConflictExecPhase::SortedMergedTable(SortedMergedTablePhase {
                        op_pos: 0,
                        step: TableMergeStep::Seek,
                        skip_pk_conflict_check: true,
                        skip_target_idx: Some(target_idx),
                    })
                };
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let (row_idx, old_rid) = self
            .conflict
            .as_ref()
            .and_then(|c| c.k0_fixup_deletes.get(pos).copied())
            .ok_or_else(|| LimboError::InternalError("K0 fixup_deletes out of bounds".into()))?;

        match step {
            DeleteStep::Seek => {
                let found = if self.index_seek_step == IndexSeekStep::Advance {
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &[],
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                } else {
                    let mut key_buf = UnpackedKeyBuf::new();
                    Self::fill_row_unpacked_key(
                        &self.values,
                        self.num_cols,
                        row_idx,
                        UnpackedRowidMode::Full(old_rid),
                        spec,
                        data,
                        &mut key_buf,
                    )?;
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &key_buf,
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                };
                if !found {
                    return Err(LimboError::Corrupt(
                        "K0 fixup delete: optimistic index entry missing".into(),
                    ));
                }
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::K0FixupTargetDelete {
                        target_idx,
                        pos,
                        step: DeleteStep::Delete,
                    };
                }
                Ok(IOResult::Done(()))
            }
            DeleteStep::Delete => {
                let cursor_slot = state
                    .cursors
                    .get_mut(spec.cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert index cursor missing".into(),
                    ));
                };
                if let IOResult::IO(io) = cursor.as_btree_mut().delete()? {
                    return Ok(IOResult::IO(io));
                }
                let next_pos = pos
                    .checked_add(1)
                    .ok_or_else(|| LimboError::InternalError("K0 fixup pos overflow".into()))?;
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::K0FixupTargetDelete {
                        target_idx,
                        pos: next_pos,
                        step: DeleteStep::Seek,
                    };
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_k0_fixup_target_insert(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        target_idx: usize,
        pos: usize,
        step: WriteStep,
    ) -> Result<IOResult<()>> {
        let Some(spec) = data.indices.get(target_idx) else {
            return Err(LimboError::InternalError(
                "K0 fixup index out of bounds".into(),
            ));
        };
        let ins_len = self
            .conflict
            .as_ref()
            .map(|c| c.k0_fixup_inserts.len())
            .unwrap_or(0);
        if pos >= ins_len {
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::SortedMergedTable(SortedMergedTablePhase {
                    op_pos: 0,
                    step: TableMergeStep::Seek,
                    skip_pk_conflict_check: true,
                    skip_target_idx: Some(target_idx),
                });
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let row_idx = self
            .conflict
            .as_ref()
            .and_then(|c| c.k0_fixup_inserts.get(pos).copied())
            .ok_or_else(|| LimboError::InternalError("K0 fixup_inserts out of bounds".into()))?;
        let rowid = self
            .rowids
            .get(row_idx)
            .copied()
            .ok_or_else(|| LimboError::InternalError("K0 rowid missing".into()))?;

        match step {
            WriteStep::Seek => {
                let mut key_buf = UnpackedKeyBuf::new();
                Self::fill_row_unpacked_key(
                    &self.values,
                    self.num_cols,
                    row_idx,
                    UnpackedRowidMode::Full(rowid),
                    spec,
                    data,
                    &mut key_buf,
                )?;
                if let IOResult::IO(io) =
                    Self::seek_index_insert_unpacked(state, spec.cursor_id, &key_buf)?
                {
                    return Ok(IOResult::IO(io));
                }
                let buf = self.record_reg.take_buf();
                let rec = ImmutableRecord::build(key_buf.iter().copied(), buf)?;
                self.record_reg.put_record_into_null_register(rec);
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::K0FixupTargetInsert {
                        target_idx,
                        pos,
                        step: WriteStep::Insert,
                    };
                }
                Ok(IOResult::Done(()))
            }
            WriteStep::Insert => {
                let Register::Record(ref rec) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "K0 expected index record for fixup insert".into(),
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
                    .insert(&BTreeKey::new_index_key(rec.as_record_ref()))?
                {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);
                let next_pos = pos
                    .checked_add(1)
                    .ok_or_else(|| LimboError::InternalError("K0 fixup pos overflow".into()))?;
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::K0FixupTargetInsert {
                        target_idx,
                        pos: next_pos,
                        step: WriteStep::Seek,
                    };
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_k0_apply_table_zero_conflict(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        row_idx: usize,
        step: WriteStep,
    ) -> Result<IOResult<()>> {
        if row_idx >= self.active_len {
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::PrepareSecondaryTail;
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let rowid = self
            .rowids
            .get(row_idx)
            .copied()
            .ok_or_else(|| LimboError::InternalError("K0 table rowid missing".into()))?;

        match step {
            WriteStep::Seek => {
                let is_versioned = state
                    .cursors
                    .get_mut(data.table_cursor_id)
                    .and_then(|c| c.as_mut())
                    .is_some_and(|c| c.as_btree_mut().is_versioned());
                if !is_versioned {
                    {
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
                            .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true })?
                        {
                            return Ok(IOResult::IO(io));
                        }
                    }
                }
                self.build_table_record(row_idx)?;
                // A versioned insert positions the table by its key itself, its one seek
                // (as `run_apply_table_leaf_batches` counts).
                Self::record_table_seek(state);
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::K0ApplyTableZeroConflict {
                        row_idx,
                        step: WriteStep::Insert,
                    };
                }
                Ok(IOResult::Done(()))
            }
            WriteStep::Insert => {
                let Register::Record(ref record) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "K0 expected serialized table record".into(),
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
                let next_row = row_idx
                    .checked_add(1)
                    .ok_or_else(|| LimboError::InternalError("K0 row_idx overflow".into()))?;
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::K0ApplyTableZeroConflict {
                        row_idx: next_row,
                        step: WriteStep::Seek,
                    };
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_sorted_unique_target_index(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        p: SortedUniqueTargetPhase,
    ) -> Result<IOResult<()>> {
        let SortedUniqueTargetPhase {
            target_idx,
            run_start,
            run_end,
            step,
        } = p;
        let Some(spec) = data.indices.get(target_idx) else {
            return Err(LimboError::InternalError(
                "conflict target index out of bounds".into(),
            ));
        };
        let target_len = self
            .conflict
            .as_ref()
            .map(|c| c.target_order.len())
            .unwrap_or(0);
        if run_start >= target_len {
            if let Some(c) = self.conflict.as_mut() {
                c.table_ops.sort_unstable_by_key(TableMergeOp::sort_key);
                c.prev_fresh_table_rowid = None;
                c.phase = ConflictExecPhase::SortedMergedTable(SortedMergedTablePhase {
                    op_pos: 0,
                    step: TableMergeStep::Seek,
                    skip_pk_conflict_check: false,
                    skip_target_idx: Some(target_idx),
                });
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let (first_row, first_rid, run_len) = {
            let Some(c) = self.conflict.as_ref() else {
                return Err(LimboError::InternalError(
                    "conflict batch state missing".into(),
                ));
            };
            let first = c.target_order.get(run_start).copied().ok_or_else(|| {
                LimboError::InternalError("conflict target_order start out of bounds".into())
            })?;
            let rid = c
                .explicit_rowids
                .get(first)
                .and_then(|o| *o)
                .ok_or_else(|| {
                    LimboError::InternalError("sorted unique target missing explicit rowid".into())
                })?;
            let len = run_end.saturating_sub(run_start);
            (first, rid, len)
        };

        let advance_run = |this: &mut Self| {
            let values = &this.values;
            let num_cols = this.num_cols;
            if let Some(c) = this.conflict.as_mut() {
                let next_end = Self::index_run_end(
                    &c.target_order,
                    values,
                    num_cols,
                    &c.explicit_rowids,
                    run_end,
                    spec,
                    data,
                );
                c.phase = ConflictExecPhase::SortedUniqueTargetIndex(SortedUniqueTargetPhase {
                    target_idx,
                    run_start: run_end,
                    run_end: next_end,
                    step: UniqueTargetStep::Seek,
                });
            }
        };

        if let Some(ref e) = self.earliest {
            if first_row >= e.row_idx {
                advance_run(self);
                return Ok(IOResult::Done(()));
            }
        }

        match step {
            UniqueTargetStep::Seek => {
                let found = if self.index_seek_step == IndexSeekStep::Advance {
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &[],
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                } else {
                    let mut key_buf = UnpackedKeyBuf::new();
                    Self::fill_row_unpacked_key(
                        &self.values,
                        self.num_cols,
                        first_row,
                        UnpackedRowidMode::Prefix(Some(first_rid)),
                        spec,
                        data,
                        &mut key_buf,
                    )?;
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &key_buf,
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                };
                if found {
                    if matches!(data.policy, BulkConflictPolicy::DoUpdate { .. }) {
                        if let Some(c) = self.conflict.as_mut() {
                            c.phase = ConflictExecPhase::SortedUniqueTargetIndex(
                                SortedUniqueTargetPhase {
                                    target_idx,
                                    run_start,
                                    run_end,
                                    step: UniqueTargetStep::ReadRowid,
                                },
                            );
                        }
                    } else {
                        advance_run(self);
                    }
                    return Ok(IOResult::Done(()));
                }

                // NotFound: `first_row` is fresh on `target_idx`.
                if let Some(slot) = self.rowids.get_mut(first_row) {
                    *slot = first_rid;
                }
                if let Some(c) = self.conflict.as_mut() {
                    c.fresh_rows.push(first_row);
                    c.record_fresh_arrival(first_row, first_rid);
                    c.table_ops.push(TableMergeOp::Fresh {
                        rowid: first_rid,
                        row_idx: first_row,
                    });
                }

                match &data.policy {
                    BulkConflictPolicy::DoNothing { .. } => {
                        if let Some(c) = self.conflict.as_mut() {
                            c.total_changes = c.total_changes.checked_add(1).ok_or_else(|| {
                                LimboError::InternalError("bulk insert changes overflow".into())
                            })?;
                        }
                        if self.earliest.is_none() {
                            self.build_index_record_with_rowid(first_row, first_rid, spec, data)?;
                            if let Some(c) = self.conflict.as_mut() {
                                c.phase = ConflictExecPhase::SortedUniqueTargetIndex(
                                    SortedUniqueTargetPhase {
                                        target_idx,
                                        run_start,
                                        run_end,
                                        step: UniqueTargetStep::Insert,
                                    },
                                );
                            }
                        } else {
                            advance_run(self);
                        }
                    }
                    BulkConflictPolicy::DoUpdate {
                        sets,
                        affected_notnull_cols,
                        affected_checks,
                        ..
                    } => {
                        if run_len == 1 {
                            if let Some(c) = self.conflict.as_mut() {
                                c.total_changes =
                                    c.total_changes.checked_add(1).ok_or_else(|| {
                                        LimboError::InternalError(
                                            "bulk upsert changes overflow".into(),
                                        )
                                    })?;
                            }
                            if self.earliest.is_none() {
                                self.build_index_record_with_rowid(
                                    first_row, first_rid, spec, data,
                                )?;
                                if let Some(c) = self.conflict.as_mut() {
                                    c.phase = ConflictExecPhase::SortedUniqueTargetIndex(
                                        SortedUniqueTargetPhase {
                                            target_idx,
                                            run_start,
                                            run_end,
                                            step: UniqueTargetStep::Insert,
                                        },
                                    );
                                }
                            } else {
                                advance_run(self);
                            }
                        } else {
                            let is_postgres = program.connection.dialect().name() == "postgres";
                            let ignore_checks = program.connection.check_constraints_ignored();
                            let digits = program.connection.fp_digits();
                            let mut c = self.conflict.take().ok_or_else(|| {
                                LimboError::InternalError("conflict batch state missing".into())
                            })?;
                            let mut eval_stack = std::mem::take(&mut self.check_stack);
                            let fold_res = (|| -> Result<bool> {
                                let base_slice = self.row_slice(first_row)?;
                                c.cur_row.load_from_slice(base_slice)?;
                                let follow_start = run_start.checked_add(1).ok_or_else(|| {
                                    LimboError::InternalError("conflict run_start overflow".into())
                                })?;
                                let follow_rows =
                                    c.target_order.get(follow_start..run_end).ok_or_else(|| {
                                        LimboError::InternalError(
                                            "conflict target follow_rows out of bounds".into(),
                                        )
                                    })?;
                                let env = DoUpdateFoldEnv {
                                    values: &self.values,
                                    num_cols: self.num_cols,
                                    explicit_rowids: &c.explicit_rowids,
                                    current_rowid: first_rid,
                                    is_fresh_base: true,
                                    is_postgres,
                                    digits,
                                    spec: DoUpdateSpecRef {
                                        sets,
                                        affected_notnull_cols,
                                        affected_checks,
                                        ignore_checks,
                                    },
                                    state,
                                    data,
                                };
                                Self::fold_do_update_run(
                                    &env,
                                    follow_rows,
                                    &mut eval_stack,
                                    &mut c.cur_row,
                                    &mut c.set_results,
                                    &mut self.earliest,
                                )
                            })();
                            self.check_stack = eval_stack;
                            self.conflict = Some(c);
                            let ok = fold_res?;
                            if ok && self.earliest.is_none() {
                                if let Some(c) = self.conflict.as_mut() {
                                    Self::write_slab_row_into_values(
                                        &mut self.values,
                                        self.num_cols,
                                        first_row,
                                        &c.cur_row,
                                    )?;
                                    let delta = i64::try_from(run_len).map_err(|_| {
                                        LimboError::InternalError(
                                            "bulk upsert changes overflow".into(),
                                        )
                                    })?;
                                    c.total_changes =
                                        c.total_changes.checked_add(delta).ok_or_else(|| {
                                            LimboError::InternalError(
                                                "bulk upsert changes overflow".into(),
                                            )
                                        })?;
                                    c.phase = ConflictExecPhase::SortedUniqueTargetIndex(
                                        SortedUniqueTargetPhase {
                                            target_idx,
                                            run_start,
                                            run_end,
                                            step: UniqueTargetStep::Insert,
                                        },
                                    );
                                }
                                self.build_index_record_with_rowid(
                                    first_row, first_rid, spec, data,
                                )?;
                            } else {
                                advance_run(self);
                            }
                        }
                    }
                    _ => advance_run(self),
                }
                Ok(IOResult::Done(()))
            }
            UniqueTargetStep::ReadRowid => {
                let existing_rid = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(spec.cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert index cursor missing".into(),
                        ));
                    };
                    let maybe_rid = match cursor.as_btree_mut().rowid()? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(r) => r,
                    };
                    maybe_rid.ok_or_else(|| {
                        LimboError::Corrupt("bulk upsert matched index entry without rowid".into())
                    })?
                };
                if let Some(c) = self.conflict.as_mut() {
                    c.table_ops.push(TableMergeOp::DiskUpdateRun {
                        rowid: existing_rid,
                        run_start,
                        run_end,
                        first_row_idx: first_row,
                    });
                }
                advance_run(self);
                Ok(IOResult::Done(()))
            }
            UniqueTargetStep::Insert => {
                let Register::Record(ref rec) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "bulk upsert expected index record for target insert".into(),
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
                    .insert(&BTreeKey::new_index_key(rec.as_record_ref()))?
                {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);
                advance_run(self);
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_sorted_merged_table(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        p: SortedMergedTablePhase,
    ) -> Result<IOResult<()>> {
        let SortedMergedTablePhase {
            op_pos,
            step,
            skip_pk_conflict_check,
            skip_target_idx,
        } = p;
        let ops_len = self
            .conflict
            .as_ref()
            .map(|c| c.table_ops.len())
            .unwrap_or(0);
        if op_pos >= ops_len {
            let has_other_unique = data
                .unique_indices
                .iter()
                .any(|&u| Some(u) != skip_target_idx);
            if let Some(c) = self.conflict.as_mut() {
                c.phase = if has_other_unique {
                    ConflictExecPhase::ApplyUntargetedUnique(UntargetedUniquePhase {
                        u_pos: 0,
                        entry_pos: 0,
                        prepared: false,
                        step: WriteStep::Seek,
                        skip_target_idx,
                    })
                } else {
                    ConflictExecPhase::PrepareSecondaryTail
                };
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let op = self
            .conflict
            .as_ref()
            .and_then(|c| c.table_ops.get(op_pos).copied())
            .ok_or_else(|| LimboError::InternalError("conflict table_ops out of bounds".into()))?;
        let next_pos = op_pos
            .checked_add(1)
            .ok_or_else(|| LimboError::InternalError("conflict table_ops pos overflow".into()))?;
        let advance_op = |this: &mut Self| {
            if let Some(c) = this.conflict.as_mut() {
                c.phase = ConflictExecPhase::SortedMergedTable(SortedMergedTablePhase {
                    op_pos: next_pos,
                    step: TableMergeStep::Seek,
                    skip_pk_conflict_check,
                    skip_target_idx,
                });
            }
        };

        match op {
            TableMergeOp::Fresh { rowid, row_idx } => match step {
                TableMergeStep::Seek => {
                    if !skip_pk_conflict_check {
                        let dup_in_batch = self
                            .conflict
                            .as_ref()
                            .is_some_and(|c| c.prev_fresh_table_rowid == Some(rowid));
                        if dup_in_batch {
                            EarliestViolation::record(
                                &mut self.earliest,
                                row_idx,
                                ViolationPhase::Unique(0),
                                Self::pk_unique_err(data),
                            );
                            advance_op(self);
                            return Ok(IOResult::Done(()));
                        }
                        if let Some(ref e) = self.earliest {
                            if (row_idx, ViolationPhase::Unique(0)) >= e.key() {
                                if let Some(c) = self.conflict.as_mut() {
                                    c.prev_fresh_table_rowid = Some(rowid);
                                }
                                advance_op(self);
                                return Ok(IOResult::Done(()));
                            }
                        }
                    } else if self.earliest.is_some() {
                        advance_op(self);
                        return Ok(IOResult::Done(()));
                    }

                    let seek_res = {
                        let cursor_slot = state
                            .cursors
                            .get_mut(data.table_cursor_id)
                            .and_then(|c| c.as_mut());
                        let Some(cursor) = cursor_slot else {
                            return Err(LimboError::InternalError(
                                "bulk insert table cursor missing".into(),
                            ));
                        };
                        match cursor
                            .as_btree_mut()
                            .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true })?
                        {
                            IOResult::IO(io) => return Ok(IOResult::IO(io)),
                            IOResult::Done(res) => res,
                        }
                    };
                    Self::record_table_seek(state);

                    if !skip_pk_conflict_check {
                        if let Some(c) = self.conflict.as_mut() {
                            c.prev_fresh_table_rowid = Some(rowid);
                        }
                        if matches!(seek_res, SeekResult::Found) {
                            EarliestViolation::record(
                                &mut self.earliest,
                                row_idx,
                                ViolationPhase::Unique(0),
                                Self::pk_unique_err(data),
                            );
                            advance_op(self);
                            return Ok(IOResult::Done(()));
                        }
                    }
                    if self.earliest.is_none() {
                        self.build_table_record(row_idx)?;
                        if let Some(c) = self.conflict.as_mut() {
                            c.phase =
                                ConflictExecPhase::SortedMergedTable(SortedMergedTablePhase {
                                    op_pos,
                                    step: TableMergeStep::Insert,
                                    skip_pk_conflict_check,
                                    skip_target_idx,
                                });
                        }
                    } else {
                        advance_op(self);
                    }
                    Ok(IOResult::Done(()))
                }
                TableMergeStep::ReadExisting => {
                    advance_op(self);
                    Ok(IOResult::Done(()))
                }
                TableMergeStep::Insert => {
                    let Register::Record(ref record) = self.record_reg else {
                        return Err(LimboError::InternalError(
                            "bulk upsert expected serialized fresh table record".into(),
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
                    advance_op(self);
                    Ok(IOResult::Done(()))
                }
            },
            TableMergeOp::DiskUpdateRun {
                rowid,
                run_start,
                run_end,
                first_row_idx,
            } => {
                if let Some(ref e) = self.earliest {
                    if first_row_idx >= e.row_idx {
                        advance_op(self);
                        return Ok(IOResult::Done(()));
                    }
                }
                match step {
                    TableMergeStep::Seek => {
                        let seek_res = {
                            let cursor_slot = state
                                .cursors
                                .get_mut(data.table_cursor_id)
                                .and_then(|c| c.as_mut());
                            let Some(cursor) = cursor_slot else {
                                return Err(LimboError::InternalError(
                                    "bulk insert table cursor missing".into(),
                                ));
                            };
                            match cursor
                                .as_btree_mut()
                                .seek(SeekKey::TableRowId(rowid), SeekOp::GE { eq_only: true })?
                            {
                                IOResult::IO(io) => return Ok(IOResult::IO(io)),
                                IOResult::Done(res) => res,
                            }
                        };
                        Self::record_table_seek(state);
                        if !matches!(seek_res, SeekResult::Found) {
                            return Err(LimboError::Corrupt(
                                "bulk upsert index rowid missing from table B-tree".into(),
                            ));
                        }
                        if let Some(c) = self.conflict.as_mut() {
                            c.phase =
                                ConflictExecPhase::SortedMergedTable(SortedMergedTablePhase {
                                    op_pos,
                                    step: TableMergeStep::ReadExisting,
                                    skip_pk_conflict_check,
                                    skip_target_idx,
                                });
                        }
                        Ok(IOResult::Done(()))
                    }
                    TableMergeStep::ReadExisting => {
                        let BulkConflictPolicy::DoUpdate {
                            sets,
                            affected_notnull_cols,
                            affected_non_unique_indices,
                            affected_checks,
                            affected_immediate_fks,
                            ..
                        } = &data.policy
                        else {
                            advance_op(self);
                            return Ok(IOResult::Done(()));
                        };
                        let digits = program.connection.fp_digits();
                        let mut c = self.conflict.take().ok_or_else(|| {
                            LimboError::InternalError("conflict batch state missing".into())
                        })?;
                        let read_res: Result<IOResult<()>> = (|| {
                            let cursor_slot = state
                                .cursors
                                .get_mut(data.table_cursor_id)
                                .and_then(|cur| cur.as_mut());
                            let Some(cursor) = cursor_slot else {
                                return Err(LimboError::InternalError(
                                    "bulk insert table cursor missing".into(),
                                ));
                            };
                            let maybe_rec = match cursor.as_btree_mut().record()? {
                                IOResult::IO(io) => return Ok(IOResult::IO(io)),
                                IOResult::Done(r) => r,
                            };
                            let Some(rec) = maybe_rec else {
                                return Err(LimboError::Corrupt(
                                    "bulk upsert missing table record for disk update".into(),
                                ));
                            };
                            Self::materialize_disk_row_into_slab(
                                rec,
                                data,
                                digits,
                                &mut c.cur_row,
                            )?;
                            Ok(IOResult::Done(()))
                        })();
                        match read_res {
                            Ok(IOResult::IO(io)) => {
                                self.conflict = Some(c);
                                return Ok(IOResult::IO(io));
                            }
                            Err(e) => {
                                self.conflict = Some(c);
                                return Err(e);
                            }
                            Ok(IOResult::Done(())) => {}
                        }

                        let is_postgres = program.connection.dialect().name() == "postgres";
                        let ignore_checks = program.connection.check_constraints_ignored();
                        let needs_tracking = !affected_non_unique_indices.is_empty()
                            || (program.connection.foreign_keys_enabled()
                                && !affected_immediate_fks.is_empty());
                        if needs_tracking {
                            if let Err(e) = c
                                .scratch_orig_tracked
                                .load_projected_from_slab(&c.cur_row, &data.tracked_cols)
                            {
                                self.conflict = Some(c);
                                return Err(e);
                            }
                        }
                        let mut eval_stack = std::mem::take(&mut self.check_stack);
                        let fold_res = (|| -> Result<bool> {
                            let run_rows =
                                c.target_order.get(run_start..run_end).ok_or_else(|| {
                                    LimboError::InternalError(
                                        "conflict target run_rows out of bounds".into(),
                                    )
                                })?;
                            let env = DoUpdateFoldEnv {
                                values: &self.values,
                                num_cols: self.num_cols,
                                explicit_rowids: &c.explicit_rowids,
                                current_rowid: rowid,
                                is_fresh_base: false,
                                is_postgres,
                                digits,
                                spec: DoUpdateSpecRef {
                                    sets,
                                    affected_notnull_cols,
                                    affected_checks,
                                    ignore_checks,
                                },
                                state,
                                data,
                            };
                            Self::fold_do_update_run(
                                &env,
                                run_rows,
                                &mut eval_stack,
                                &mut c.cur_row,
                                &mut c.set_results,
                                &mut self.earliest,
                            )
                        })();
                        self.check_stack = eval_stack;
                        let ok = match fold_res {
                            Ok(v) => v,
                            Err(e) => {
                                self.conflict = Some(c);
                                return Err(e);
                            }
                        };
                        if ok && self.earliest.is_none() {
                            if let Err(e) = self.build_slab_table_record(&c.cur_row) {
                                self.conflict = Some(c);
                                return Err(e);
                            }
                            if needs_tracking {
                                if let Err(e) = c.tracked.push_from_slabs(
                                    rowid,
                                    &c.scratch_orig_tracked,
                                    &c.cur_row,
                                    &data.tracked_cols,
                                ) {
                                    self.conflict = Some(c);
                                    return Err(e);
                                }
                            }
                            let run_len = run_end.saturating_sub(run_start);
                            let delta = i64::try_from(run_len).map_err(|_| {
                                LimboError::InternalError("bulk upsert changes overflow".into())
                            })?;
                            c.total_changes =
                                c.total_changes.checked_add(delta).ok_or_else(|| {
                                    LimboError::InternalError("bulk upsert changes overflow".into())
                                })?;
                            c.phase =
                                ConflictExecPhase::SortedMergedTable(SortedMergedTablePhase {
                                    op_pos,
                                    step: TableMergeStep::Insert,
                                    skip_pk_conflict_check,
                                    skip_target_idx,
                                });
                            self.conflict = Some(c);
                        } else {
                            self.conflict = Some(c);
                            advance_op(self);
                        }
                        Ok(IOResult::Done(()))
                    }
                    TableMergeStep::Insert => {
                        let Register::Record(ref record) = self.record_reg else {
                            return Err(LimboError::InternalError(
                                "bulk upsert expected serialized updated table record".into(),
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
                        advance_op(self);
                        Ok(IOResult::Done(()))
                    }
                }
            }
        }
    }

    #[inline(never)]
    fn run_apply_untargeted_unique(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        p: UntargetedUniquePhase,
    ) -> Result<IOResult<()>> {
        let UntargetedUniquePhase {
            u_pos,
            entry_pos,
            prepared,
            step,
            skip_target_idx,
        } = p;
        let Some(&idx_pos) = data.unique_indices.get(u_pos) else {
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::PrepareSecondaryTail;
            }
            return Ok(IOResult::Done(()));
        };
        if Some(idx_pos) == skip_target_idx {
            let next_u = u_pos
                .checked_add(1)
                .ok_or_else(|| LimboError::InternalError("unique index pos overflow".into()))?;
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::ApplyUntargetedUnique(UntargetedUniquePhase {
                    u_pos: next_u,
                    entry_pos: 0,
                    prepared: false,
                    step: WriteStep::Seek,
                    skip_target_idx,
                });
            }
            return Ok(IOResult::Done(()));
        }

        let Some(spec) = data.indices.get(idx_pos) else {
            return Err(LimboError::InternalError(
                "untargeted unique index out of bounds".into(),
            ));
        };

        if !prepared {
            let mut c = self
                .conflict
                .take()
                .ok_or_else(|| LimboError::InternalError("conflict batch state missing".into()))?;
            c.unique_work_order.clear();
            let values = &self.values;
            let num_cols = self.num_cols;
            let explicit = &c.explicit_rowids;
            let mut strictly_increasing = true;
            let mut prev_r: Option<usize> = None;
            for &r in &c.fresh_rows {
                if self.index_key_has_null(r, spec, data) {
                    if let Some(null_vec) = c.deferred_unique_null_inserts.get_mut(idx_pos) {
                        null_vec.push(r);
                    }
                } else {
                    if strictly_increasing {
                        if let Some(prev) = prev_r {
                            if Self::compare_conflict_index_keys(
                                values, num_cols, explicit, prev, r, spec, data,
                            ) != Ordering::Less
                            {
                                strictly_increasing = false;
                            }
                        }
                        prev_r = Some(r);
                    }
                    c.unique_work_order.push(r);
                }
            }
            if !strictly_increasing {
                c.unique_work_order.sort_unstable_by(|&a, &b| {
                    Self::compare_conflict_index_keys(values, num_cols, explicit, a, b, spec, data)
                        .then_with(|| a.cmp(&b))
                });
                for pair in c.unique_work_order.windows(2) {
                    if let (Some(&a), Some(&b)) = (pair.first(), pair.get(1)) {
                        if Self::compare_conflict_index_keys(
                            values, num_cols, explicit, a, b, spec, data,
                        ) == Ordering::Equal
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
            }
            c.phase = ConflictExecPhase::ApplyUntargetedUnique(UntargetedUniquePhase {
                u_pos,
                entry_pos: 0,
                prepared: true,
                step: WriteStep::Seek,
                skip_target_idx,
            });
            self.conflict = Some(c);
            return Ok(IOResult::Done(()));
        }

        let work_len = self
            .conflict
            .as_ref()
            .map(|c| c.unique_work_order.len())
            .unwrap_or(0);
        if entry_pos >= work_len {
            let next_u = u_pos
                .checked_add(1)
                .ok_or_else(|| LimboError::InternalError("unique index pos overflow".into()))?;
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::ApplyUntargetedUnique(UntargetedUniquePhase {
                    u_pos: next_u,
                    entry_pos: 0,
                    prepared: false,
                    step: WriteStep::Seek,
                    skip_target_idx,
                });
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let row_idx = self
            .conflict
            .as_ref()
            .and_then(|c| c.unique_work_order.get(entry_pos).copied())
            .ok_or_else(|| {
                LimboError::InternalError("untargeted unique_work_order out of bounds".into())
            })?;
        let rowid =
            self.rowids.get(row_idx).copied().ok_or_else(|| {
                LimboError::InternalError("untargeted unique rowid missing".into())
            })?;
        let next_entry = entry_pos
            .checked_add(1)
            .ok_or_else(|| LimboError::InternalError("unique entry pos overflow".into()))?;

        if let Some(ref e) = self.earliest {
            if (row_idx, ViolationPhase::Unique(spec.constraint_rank)) >= e.key() {
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::ApplyUntargetedUnique(UntargetedUniquePhase {
                        u_pos,
                        entry_pos: next_entry,
                        prepared: true,
                        step: WriteStep::Seek,
                        skip_target_idx,
                    });
                }
                return Ok(IOResult::Done(()));
            }
        }

        match step {
            WriteStep::Seek => {
                let found = if self.index_seek_step == IndexSeekStep::Advance {
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &[],
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                } else {
                    let mut key_buf = UnpackedKeyBuf::new();
                    Self::fill_row_unpacked_key(
                        &self.values,
                        self.num_cols,
                        row_idx,
                        UnpackedRowidMode::Prefix(Some(rowid)),
                        spec,
                        data,
                        &mut key_buf,
                    )?;
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &key_buf,
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                };
                if found {
                    EarliestViolation::record(
                        &mut self.earliest,
                        row_idx,
                        ViolationPhase::Unique(spec.constraint_rank),
                        LimboError::Constraint(format!(
                            "UNIQUE constraint failed: {}",
                            spec.unique_err_desc
                        )),
                    );
                    if let Some(c) = self.conflict.as_mut() {
                        c.phase = ConflictExecPhase::ApplyUntargetedUnique(UntargetedUniquePhase {
                            u_pos,
                            entry_pos: next_entry,
                            prepared: true,
                            step: WriteStep::Seek,
                            skip_target_idx,
                        });
                    }
                    return Ok(IOResult::Done(()));
                }
                if self.earliest.is_none() {
                    self.build_index_record_with_rowid(row_idx, rowid, spec, data)?;
                    if let Some(c) = self.conflict.as_mut() {
                        c.phase = ConflictExecPhase::ApplyUntargetedUnique(UntargetedUniquePhase {
                            u_pos,
                            entry_pos,
                            prepared: true,
                            step: WriteStep::Insert,
                            skip_target_idx,
                        });
                    }
                } else if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::ApplyUntargetedUnique(UntargetedUniquePhase {
                        u_pos,
                        entry_pos: next_entry,
                        prepared: true,
                        step: WriteStep::Seek,
                        skip_target_idx,
                    });
                }
                Ok(IOResult::Done(()))
            }
            WriteStep::Insert => {
                let Register::Record(ref rec) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "untargeted unique expected serialized index record".into(),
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
                    .insert(&BTreeKey::new_index_key(rec.as_record_ref()))?
                {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::ApplyUntargetedUnique(UntargetedUniquePhase {
                        u_pos,
                        entry_pos: next_entry,
                        prepared: true,
                        step: WriteStep::Seek,
                        skip_target_idx,
                    });
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_rbr_fetch_max_rowid(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        seek_done: bool,
    ) -> Result<IOResult<()>> {
        let cursor_slot = state
            .cursors
            .get_mut(data.table_cursor_id)
            .and_then(|c| c.as_mut());
        let Some(cursor) = cursor_slot else {
            return Err(LimboError::InternalError(
                "bulk insert table cursor missing".into(),
            ));
        };
        if !seek_done {
            let all_auto = self
                .conflict
                .as_ref()
                .is_some_and(|c| !c.explicit_rowids.iter().any(Option::is_some));
            if all_auto && !program.connection.dialect().allocates_own_rowids() {
                let btree = cursor.as_btree_mut() as &mut dyn Any;
                if let Some(versioned) = btree.downcast_mut::<VersionedCursor>() {
                    match versioned.next_rowid_block(self.active_len)? {
                        Some(base_max) => {
                            self.running_max = Some(base_max);
                        }
                        None => {
                            // `i64::MAX` boundary: seed `running_max = Some(i64::MAX)` so
                            // `RowByRow` routes to random rowid probing instead of `1..`.
                            self.running_max = Some(i64::MAX);
                        }
                    }
                    if let Some(c) = self.conflict.as_mut() {
                        c.phase = ConflictExecPhase::RowByRow {
                            order_pos: 0,
                            step: RowByRowStep::Start,
                        };
                    }
                    return Ok(IOResult::Done(()));
                }
            }
            if let IOResult::IO(io) = cursor.as_btree_mut().seek_to_last()? {
                return Ok(IOResult::IO(io));
            }
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::RowByRowFetchMaxRowid { seek_done: true };
            }
            return Ok(IOResult::Done(()));
        }
        let current_max = match cursor.as_btree_mut().rowid()? {
            IOResult::IO(io) => return Ok(IOResult::IO(io)),
            IOResult::Done(m) => m,
        };
        self.running_max = current_max;
        if let Some(c) = self.conflict.as_mut() {
            c.phase = ConflictExecPhase::RowByRow {
                order_pos: 0,
                step: RowByRowStep::Start,
            };
        }
        Ok(IOResult::Done(()))
    }

    #[inline(never)]
    fn run_row_by_row(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        order_pos: usize,
        step: RowByRowStep,
    ) -> Result<IOResult<()>> {
        let order_len = self
            .conflict
            .as_ref()
            .map(|c| c.table_order.len())
            .unwrap_or(0);
        if order_pos >= order_len {
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::PrepareSecondaryTail;
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let row_idx = self
            .conflict
            .as_ref()
            .and_then(|c| c.table_order.get(order_pos).copied())
            .ok_or_else(|| {
                LimboError::InternalError("row-by-row table_order out of bounds".into())
            })?;
        let next_pos = order_pos
            .checked_add(1)
            .ok_or_else(|| LimboError::InternalError("row-by-row order_pos overflow".into()))?;
        let advance_row = |this: &mut Self| {
            if let Some(c) = this.conflict.as_mut() {
                c.phase = ConflictExecPhase::RowByRow {
                    order_pos: next_pos,
                    step: RowByRowStep::Start,
                };
            }
        };
        let abort_row_err = |this: &mut Self, err: LimboError| -> Result<IOResult<()>> {
            if let Some((_, last_rid)) = this.conflict.as_ref().and_then(|c| c.last_fresh_arrival) {
                program.connection.update_last_rowid(last_rid);
            }
            Err(err)
        };

        match step {
            RowByRowStep::Start => {
                let explicit_opt = self
                    .conflict
                    .as_ref()
                    .and_then(|c| c.explicit_rowids.get(row_idx).and_then(|o| *o));
                if let Some(c) = self.conflict.as_mut() {
                    c.rbr_explicit_rid = explicit_opt;
                    c.rbr_hit_rid = None;
                    c.rbr_target_idx_positioned = None;
                    c.rbr_is_disk_replace = false;
                }
                match &data.policy {
                    BulkConflictPolicy::OrIgnore
                    | BulkConflictPolicy::DoNothing { target: None }
                    | BulkConflictPolicy::DoNothing {
                        target: Some(BulkConflictTarget::PrimaryKey),
                    }
                    | BulkConflictPolicy::DoUpdate {
                        target: BulkConflictTarget::PrimaryKey,
                        ..
                    } => {
                        let next_step = if explicit_opt.is_some() {
                            RowByRowStep::ProbeTable
                        } else {
                            RowByRowStep::ProbeUnique { u_pos: 0 }
                        };
                        if let Some(c) = self.conflict.as_mut() {
                            c.phase = ConflictExecPhase::RowByRow {
                                order_pos,
                                step: next_step,
                            };
                        }
                    }
                    BulkConflictPolicy::OrReplacePk => match explicit_opt {
                        Some(rid) => {
                            if let Some(c) = self.conflict.as_mut() {
                                c.rbr_final_rid = rid;
                                c.phase = ConflictExecPhase::RowByRow {
                                    order_pos,
                                    step: RowByRowStep::ProbeTable,
                                };
                            }
                        }
                        None => match self.running_max {
                            None => {
                                if let Some(c) = self.conflict.as_mut() {
                                    c.rbr_final_rid = 1;
                                    c.phase = ConflictExecPhase::RowByRow {
                                        order_pos,
                                        step: RowByRowStep::SeekAutoTable,
                                    };
                                }
                            }
                            Some(m) => match m.checked_add(1) {
                                Some(next_rid) => {
                                    if let Some(c) = self.conflict.as_mut() {
                                        c.rbr_final_rid = next_rid;
                                        c.phase = ConflictExecPhase::RowByRow {
                                            order_pos,
                                            step: RowByRowStep::SeekAutoTable,
                                        };
                                    }
                                }
                                None => {
                                    if let Some(c) = self.conflict.as_mut() {
                                        c.phase = ConflictExecPhase::AssignRandomRowid {
                                            order_pos,
                                            attempts: 0,
                                            candidate: None,
                                        };
                                    }
                                }
                            },
                        },
                    },
                    BulkConflictPolicy::DoNothing {
                        target: Some(BulkConflictTarget::UniqueIndex(t_idx)),
                    }
                    | BulkConflictPolicy::DoUpdate {
                        target: BulkConflictTarget::UniqueIndex(t_idx),
                        ..
                    } => {
                        let target_idx = *t_idx;
                        let target_has_null = data
                            .indices
                            .get(target_idx)
                            .is_some_and(|spec| self.index_key_has_null(row_idx, spec, data));
                        let next_step = if !target_has_null {
                            RowByRowStep::ProbeTargetUnique { target_idx }
                        } else if explicit_opt.is_some() {
                            RowByRowStep::ProbeTable
                        } else {
                            RowByRowStep::ProbeUnique { u_pos: 0 }
                        };
                        if let Some(c) = self.conflict.as_mut() {
                            c.phase = ConflictExecPhase::RowByRow {
                                order_pos,
                                step: next_step,
                            };
                        }
                    }
                    BulkConflictPolicy::Abort => {
                        return Err(LimboError::InternalError(
                            "Abort policy entered row-by-row conflict path".into(),
                        ));
                    }
                }
                Ok(IOResult::Done(()))
            }
            RowByRowStep::ProbeTargetUnique { target_idx } => {
                let Some(spec) = data.indices.get(target_idx) else {
                    return Err(LimboError::InternalError(
                        "row-by-row target index out of bounds".into(),
                    ));
                };
                let found = if self.index_seek_step == IndexSeekStep::Advance {
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &[],
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                } else {
                    let explicit_opt = self.conflict.as_ref().and_then(|c| c.rbr_explicit_rid);
                    let mut key_buf = UnpackedKeyBuf::new();
                    Self::fill_row_unpacked_key(
                        &self.values,
                        self.num_cols,
                        row_idx,
                        UnpackedRowidMode::Prefix(explicit_opt),
                        spec,
                        data,
                        &mut key_buf,
                    )?;
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &key_buf,
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                };
                if found {
                    if matches!(data.policy, BulkConflictPolicy::DoUpdate { .. }) {
                        if let Some(c) = self.conflict.as_mut() {
                            c.phase = ConflictExecPhase::RowByRow {
                                order_pos,
                                step: RowByRowStep::ReadTargetRowid { target_idx },
                            };
                        }
                    } else {
                        advance_row(self);
                    }
                    return Ok(IOResult::Done(()));
                }
                if let Some(c) = self.conflict.as_mut() {
                    c.rbr_target_idx_positioned = Some(target_idx);
                    let next_step = if c.rbr_explicit_rid.is_some() {
                        RowByRowStep::ProbeTable
                    } else {
                        RowByRowStep::ProbeUnique { u_pos: 0 }
                    };
                    c.phase = ConflictExecPhase::RowByRow {
                        order_pos,
                        step: next_step,
                    };
                }
                Ok(IOResult::Done(()))
            }
            RowByRowStep::ReadTargetRowid { target_idx } => {
                let Some(spec) = data.indices.get(target_idx) else {
                    return Err(LimboError::InternalError(
                        "row-by-row target index out of bounds".into(),
                    ));
                };
                let existing_rid = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(spec.cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert index cursor missing".into(),
                        ));
                    };
                    let maybe_rid = match cursor.as_btree_mut().rowid()? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(r) => r,
                    };
                    maybe_rid.ok_or_else(|| {
                        LimboError::Corrupt("bulk upsert matched index entry without rowid".into())
                    })?
                };
                let is_postgres = program.connection.dialect().name() == "postgres";
                if is_postgres
                    && self
                        .conflict
                        .as_ref()
                        .is_some_and(|c| c.affected_rowids.contains(&existing_rid))
                {
                    return abort_row_err(self, Self::pg_21000_err());
                }
                if let Some(c) = self.conflict.as_mut() {
                    c.rbr_hit_rid = Some(existing_rid);
                    c.phase = ConflictExecPhase::RowByRow {
                        order_pos,
                        step: RowByRowStep::SeekExistingTable,
                    };
                }
                Ok(IOResult::Done(()))
            }
            RowByRowStep::ProbeTable => {
                let rid = self
                    .conflict
                    .as_ref()
                    .and_then(|c| {
                        if matches!(data.policy, BulkConflictPolicy::OrReplacePk) {
                            Some(c.rbr_final_rid)
                        } else {
                            c.rbr_explicit_rid
                        }
                    })
                    .ok_or_else(|| {
                        LimboError::InternalError("row-by-row ProbeTable missing rowid".into())
                    })?;
                let seek_res = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    match cursor
                        .as_btree_mut()
                        .seek(SeekKey::TableRowId(rid), SeekOp::GE { eq_only: true })?
                    {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(res) => res,
                    }
                };
                Self::record_table_seek(state);

                if matches!(seek_res, SeekResult::Found) {
                    match &data.policy {
                        BulkConflictPolicy::OrIgnore
                        | BulkConflictPolicy::DoNothing {
                            target: None | Some(BulkConflictTarget::PrimaryKey),
                        } => {
                            advance_row(self);
                        }
                        BulkConflictPolicy::DoNothing {
                            target: Some(BulkConflictTarget::UniqueIndex(_)),
                        }
                        | BulkConflictPolicy::DoUpdate {
                            target: BulkConflictTarget::UniqueIndex(_),
                            ..
                        } => {
                            return abort_row_err(self, Self::pk_unique_err(data));
                        }
                        BulkConflictPolicy::OrReplacePk => {
                            let need_old_disk = !data.indices.is_empty()
                                && self.conflict.as_ref().is_some_and(|c| {
                                    !c.fresh_rowid_to_row_idx.contains_key(&rid)
                                        && !c.disk_updated_map.contains_key(&rid)
                                });
                            if let Some(c) = self.conflict.as_mut() {
                                c.rbr_hit_rid = Some(rid);
                                c.rbr_is_disk_replace = need_old_disk;
                            }
                            if need_old_disk {
                                if let Some(c) = self.conflict.as_mut() {
                                    c.phase = ConflictExecPhase::RowByRow {
                                        order_pos,
                                        step: RowByRowStep::ReadExistingTable,
                                    };
                                }
                            } else {
                                self.build_table_record(row_idx)?;
                                if let Some(c) = self.conflict.as_mut() {
                                    c.phase = ConflictExecPhase::RowByRow {
                                        order_pos,
                                        step: RowByRowStep::WriteExistingTable,
                                    };
                                }
                            }
                        }
                        BulkConflictPolicy::DoUpdate {
                            target: BulkConflictTarget::PrimaryKey,
                            ..
                        } => {
                            let is_postgres = program.connection.dialect().name() == "postgres";
                            if is_postgres
                                && self
                                    .conflict
                                    .as_ref()
                                    .is_some_and(|c| c.affected_rowids.contains(&rid))
                            {
                                return abort_row_err(self, Self::pg_21000_err());
                            }
                            if let Some(c) = self.conflict.as_mut() {
                                c.rbr_hit_rid = Some(rid);
                                c.phase = ConflictExecPhase::RowByRow {
                                    order_pos,
                                    step: RowByRowStep::ReadExistingTable,
                                };
                            }
                        }
                        BulkConflictPolicy::Abort => {
                            return Err(LimboError::InternalError(
                                "Abort policy entered row-by-row ProbeTable".into(),
                            ));
                        }
                    }
                    return Ok(IOResult::Done(()));
                }

                // NotFound: table cursor stays positioned at exact insertion leaf slot!
                if matches!(data.policy, BulkConflictPolicy::OrReplacePk) {
                    self.build_table_record(row_idx)?;
                    if let Some(c) = self.conflict.as_mut() {
                        c.phase = ConflictExecPhase::RowByRow {
                            order_pos,
                            step: RowByRowStep::InsertTable,
                        };
                    }
                } else if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::RowByRow {
                        order_pos,
                        step: RowByRowStep::ProbeUnique { u_pos: 0 },
                    };
                }
                Ok(IOResult::Done(()))
            }
            RowByRowStep::ProbeUnique { mut u_pos } => {
                let start_u_pos = u_pos;
                let positioned_target = self
                    .conflict
                    .as_ref()
                    .and_then(|c| c.rbr_target_idx_positioned);
                while let Some(&idx_pos) = data.unique_indices.get(u_pos) {
                    if Some(idx_pos) == positioned_target {
                        u_pos = u_pos.saturating_add(1);
                        continue;
                    }
                    if data
                        .indices
                        .get(idx_pos)
                        .is_some_and(|spec| self.index_key_has_null(row_idx, spec, data))
                    {
                        u_pos = u_pos.saturating_add(1);
                        continue;
                    }
                    break;
                }

                let Some(&idx_pos) = data.unique_indices.get(u_pos) else {
                    // All unique constraints passed!
                    let explicit_opt = self.conflict.as_ref().and_then(|c| c.rbr_explicit_rid);
                    match explicit_opt {
                        Some(rid) => {
                            self.build_table_record(row_idx)?;
                            if let Some(c) = self.conflict.as_mut() {
                                c.rbr_final_rid = rid;
                                c.phase = ConflictExecPhase::RowByRow {
                                    order_pos,
                                    step: RowByRowStep::InsertTable,
                                };
                            }
                        }
                        None => match self.running_max {
                            None => {
                                if let Some(c) = self.conflict.as_mut() {
                                    c.rbr_final_rid = 1;
                                    c.phase = ConflictExecPhase::RowByRow {
                                        order_pos,
                                        step: RowByRowStep::SeekAutoTable,
                                    };
                                }
                            }
                            Some(m) => match m.checked_add(1) {
                                Some(next_rid) => {
                                    if let Some(c) = self.conflict.as_mut() {
                                        c.rbr_final_rid = next_rid;
                                        c.phase = ConflictExecPhase::RowByRow {
                                            order_pos,
                                            step: RowByRowStep::SeekAutoTable,
                                        };
                                    }
                                }
                                None => {
                                    if let Some(c) = self.conflict.as_mut() {
                                        c.phase = ConflictExecPhase::AssignRandomRowid {
                                            order_pos,
                                            attempts: 0,
                                            candidate: None,
                                        };
                                    }
                                }
                            },
                        },
                    }
                    return Ok(IOResult::Done(()));
                };

                if u_pos != start_u_pos {
                    if let Some(c) = self.conflict.as_mut() {
                        c.phase = ConflictExecPhase::RowByRow {
                            order_pos,
                            step: RowByRowStep::ProbeUnique { u_pos },
                        };
                    }
                }

                let Some(spec) = data.indices.get(idx_pos) else {
                    return Err(LimboError::InternalError(
                        "row-by-row unique index out of bounds".into(),
                    ));
                };
                let found = if self.index_seek_step == IndexSeekStep::Advance {
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &[],
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                } else {
                    let explicit_opt = self.conflict.as_ref().and_then(|c| c.rbr_explicit_rid);
                    let mut key_buf = UnpackedKeyBuf::new();
                    Self::fill_row_unpacked_key(
                        &self.values,
                        self.num_cols,
                        row_idx,
                        UnpackedRowidMode::Prefix(explicit_opt),
                        spec,
                        data,
                        &mut key_buf,
                    )?;
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &key_buf,
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                };
                if found {
                    if matches!(
                        data.policy,
                        BulkConflictPolicy::OrIgnore
                            | BulkConflictPolicy::DoNothing { target: None }
                    ) {
                        advance_row(self);
                        return Ok(IOResult::Done(()));
                    }
                    return abort_row_err(
                        self,
                        LimboError::Constraint(format!(
                            "UNIQUE constraint failed: {}",
                            spec.unique_err_desc
                        )),
                    );
                }
                let next_u = u_pos
                    .checked_add(1)
                    .ok_or_else(|| LimboError::InternalError("unique u_pos overflow".into()))?;
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::RowByRow {
                        order_pos,
                        step: RowByRowStep::ProbeUnique { u_pos: next_u },
                    };
                }
                Ok(IOResult::Done(()))
            }
            RowByRowStep::SeekAutoTable => {
                let rid = self.conflict.as_ref().map(|c| c.rbr_final_rid).unwrap_or(0);
                {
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
                        .seek(SeekKey::TableRowId(rid), SeekOp::GE { eq_only: true })?
                    {
                        return Ok(IOResult::IO(io));
                    }
                }
                Self::record_table_seek(state);
                self.build_table_record(row_idx)?;
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::RowByRow {
                        order_pos,
                        step: RowByRowStep::InsertTable,
                    };
                }
                Ok(IOResult::Done(()))
            }
            RowByRowStep::InsertTable => {
                let rid = self.conflict.as_ref().map(|c| c.rbr_final_rid).unwrap_or(0);
                let Register::Record(ref record) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "row-by-row expected serialized table record".into(),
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
                    .insert(&BTreeKey::new_table_rowid(rid, Some(record)))?
                {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);
                if let Some(slot) = self.rowids.get_mut(row_idx) {
                    *slot = rid;
                }
                self.running_max = Some(self.running_max.map_or(rid, |m| m.max(rid)));
                let track_intra_batch = matches!(
                    data.policy,
                    BulkConflictPolicy::DoUpdate { .. } | BulkConflictPolicy::OrReplacePk
                );
                if let Some(c) = self.conflict.as_mut() {
                    c.fresh_rows.push(row_idx);
                    c.record_fresh_arrival(row_idx, rid);
                    c.total_changes = c.total_changes.checked_add(1).ok_or_else(|| {
                        LimboError::InternalError("bulk insert changes overflow".into())
                    })?;
                    if track_intra_batch {
                        c.affected_rowids
                            .try_reserve(1)
                            .map_err(|_| LimboError::OutOfMemory)?;
                        c.affected_rowids.insert(rid);
                        c.fresh_rowid_to_row_idx
                            .try_reserve(1)
                            .map_err(|_| LimboError::OutOfMemory)?;
                        c.fresh_rowid_to_row_idx.insert(rid, row_idx);
                    }
                    if data.unique_indices.is_empty() {
                        c.phase = ConflictExecPhase::RowByRow {
                            order_pos: next_pos,
                            step: RowByRowStep::Start,
                        };
                    } else {
                        c.phase = ConflictExecPhase::RowByRow {
                            order_pos,
                            step: RowByRowStep::InsertUnique { u_pos: 0 },
                        };
                    }
                }
                Ok(IOResult::Done(()))
            }
            RowByRowStep::InsertUnique { mut u_pos } => {
                let start_u_pos = u_pos;
                while let Some(&idx_pos) = data.unique_indices.get(u_pos) {
                    let Some(spec) = data.indices.get(idx_pos) else {
                        return Err(LimboError::InternalError(
                            "row-by-row insert unique out of bounds".into(),
                        ));
                    };
                    if self.index_key_has_null(row_idx, spec, data) {
                        if let Some(null_vec) = self
                            .conflict
                            .as_mut()
                            .and_then(|c| c.deferred_unique_null_inserts.get_mut(idx_pos))
                        {
                            null_vec.push(row_idx);
                        }
                        u_pos = u_pos.saturating_add(1);
                        continue;
                    }
                    break;
                }

                let Some(&idx_pos) = data.unique_indices.get(u_pos) else {
                    advance_row(self);
                    return Ok(IOResult::Done(()));
                };
                if u_pos != start_u_pos {
                    if let Some(c) = self.conflict.as_mut() {
                        c.phase = ConflictExecPhase::RowByRow {
                            order_pos,
                            step: RowByRowStep::InsertUnique { u_pos },
                        };
                    }
                }
                let Some(spec) = data.indices.get(idx_pos) else {
                    return Err(LimboError::InternalError(
                        "row-by-row insert unique out of bounds".into(),
                    ));
                };
                let rid = self.conflict.as_ref().map(|c| c.rbr_final_rid).unwrap_or(0);
                // Build full record only if not resuming mid-insert I/O (safe to rebuild: cheap).
                self.build_index_record_with_rowid(row_idx, rid, spec, data)?;
                let Register::Record(ref rec) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "row-by-row expected index record for unique insert".into(),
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
                    .insert(&BTreeKey::new_index_key(rec.as_record_ref()))?
                {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);
                let next_u = u_pos
                    .checked_add(1)
                    .ok_or_else(|| LimboError::InternalError("unique u_pos overflow".into()))?;
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::RowByRow {
                        order_pos,
                        step: RowByRowStep::InsertUnique { u_pos: next_u },
                    };
                }
                Ok(IOResult::Done(()))
            }
            RowByRowStep::SeekExistingTable => {
                let target_rid = self
                    .conflict
                    .as_ref()
                    .and_then(|c| c.rbr_hit_rid)
                    .ok_or_else(|| {
                        LimboError::InternalError("row-by-row missing rbr_hit_rid".into())
                    })?;
                let seek_res = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    match cursor.as_btree_mut().seek(
                        SeekKey::TableRowId(target_rid),
                        SeekOp::GE { eq_only: true },
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(res) => res,
                    }
                };
                Self::record_table_seek(state);
                if !matches!(seek_res, SeekResult::Found) {
                    return Err(LimboError::Corrupt(
                        "bulk upsert matched rowid missing from table B-tree".into(),
                    ));
                }
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::RowByRow {
                        order_pos,
                        step: RowByRowStep::ReadExistingTable,
                    };
                }
                Ok(IOResult::Done(()))
            }
            RowByRowStep::ReadExistingTable => {
                let digits = program.connection.fp_digits();
                let mut c = self.conflict.take().ok_or_else(|| {
                    LimboError::InternalError("conflict batch state missing".into())
                })?;
                let read_res: Result<IOResult<()>> = (|| {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|cur| cur.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    let maybe_rec = match cursor.as_btree_mut().record()? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(r) => r,
                    };
                    let Some(rec) = maybe_rec else {
                        return Err(LimboError::Corrupt(
                            "bulk upsert found row without payload record".into(),
                        ));
                    };
                    Self::materialize_disk_row_into_slab(rec, data, digits, &mut c.cur_row)?;
                    Ok(IOResult::Done(()))
                })();
                match read_res {
                    Ok(IOResult::IO(io)) => {
                        self.conflict = Some(c);
                        return Ok(IOResult::IO(io));
                    }
                    Err(e) => {
                        self.conflict = Some(c);
                        return Err(e);
                    }
                    Ok(IOResult::Done(())) => {}
                }

                match &data.policy {
                    BulkConflictPolicy::OrReplacePk => {
                        c.phase = ConflictExecPhase::RowByRow {
                            order_pos,
                            step: RowByRowStep::WriteExistingTable,
                        };
                        self.conflict = Some(c);
                        self.build_table_record(row_idx)?;
                    }
                    BulkConflictPolicy::DoUpdate {
                        sets,
                        affected_notnull_cols,
                        affected_non_unique_indices,
                        affected_checks,
                        affected_immediate_fks,
                        ..
                    } => {
                        let target_rid = c.rbr_hit_rid.ok_or_else(|| {
                            LimboError::InternalError("row-by-row missing rbr_hit_rid".into())
                        })?;
                        let excluded_rid = c.rbr_explicit_rid.unwrap_or_else(|| {
                            self.running_max.and_then(|m| m.checked_add(1)).unwrap_or(1)
                        });
                        let ignore_checks = program.connection.check_constraints_ignored();
                        let needs_tracking = !affected_non_unique_indices.is_empty()
                            || (program.connection.foreign_keys_enabled()
                                && !affected_immediate_fks.is_empty());
                        if needs_tracking
                            && !c.fresh_rowid_to_row_idx.contains_key(&target_rid)
                            && !c.disk_updated_map.contains_key(&target_rid)
                        {
                            if let Err(e) = c
                                .scratch_orig_tracked
                                .load_projected_from_slab(&c.cur_row, &data.tracked_cols)
                            {
                                self.conflict = Some(c);
                                return Err(e);
                            }
                        }
                        let mut eval_stack = std::mem::take(&mut self.check_stack);
                        let eval_res = (|| -> Result<std::result::Result<(), (ViolationPhase, LimboError)>> {
                            let excluded_vals = self.row_slice(row_idx)?;
                            let apply_ctx = DoUpdateApplyCtx {
                                current_rowid: target_rid,
                                excluded_rowid: excluded_rid,
                                excluded_vals,
                                state,
                                digits,
                                data,
                            };
                            let spec_ref = DoUpdateSpecRef {
                                sets,
                                affected_notnull_cols,
                                affected_checks,
                                ignore_checks,
                            };
                            Self::apply_do_update_in_place(
                                &spec_ref,
                                &apply_ctx,
                                &mut eval_stack,
                                &mut c.cur_row,
                                &mut c.set_results,
                            )
                        })();
                        self.check_stack = eval_stack;
                        match eval_res {
                            Ok(Ok(())) => {
                                if let Err(e) = self.build_slab_table_record(&c.cur_row) {
                                    self.conflict = Some(c);
                                    return Err(e);
                                }
                                c.phase = ConflictExecPhase::RowByRow {
                                    order_pos,
                                    step: RowByRowStep::WriteExistingTable,
                                };
                                self.conflict = Some(c);
                            }
                            Ok(Err((_, err))) => {
                                self.conflict = Some(c);
                                return abort_row_err(self, err);
                            }
                            Err(e) => {
                                self.conflict = Some(c);
                                return Err(e);
                            }
                        }
                    }
                    _ => {
                        self.conflict = Some(c);
                        advance_row(self);
                    }
                }
                Ok(IOResult::Done(()))
            }
            RowByRowStep::WriteExistingTable => {
                let target_rid = self
                    .conflict
                    .as_ref()
                    .and_then(|c| c.rbr_hit_rid)
                    .ok_or_else(|| {
                        LimboError::InternalError("row-by-row missing rbr_hit_rid".into())
                    })?;
                let Register::Record(ref record) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "row-by-row expected serialized updated record".into(),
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
                    .insert(&BTreeKey::new_table_rowid(target_rid, Some(record)))?
                {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);

                match &data.policy {
                    BulkConflictPolicy::OrReplacePk => {
                        let mut c = self.conflict.take().ok_or_else(|| {
                            LimboError::InternalError("conflict batch state missing".into())
                        })?;
                        let res: Result<()> = (|| {
                            if let Some(&orig_idx) = c.fresh_rowid_to_row_idx.get(&target_rid) {
                                // Replacing a fresh row from earlier in this batch: copy new values
                                // into `self.values[orig_idx]`.
                                c.set_results.load_from_slice(self.row_slice(row_idx)?)?;
                                Self::write_slab_row_into_values(
                                    &mut self.values,
                                    self.num_cols,
                                    orig_idx,
                                    &c.set_results,
                                )?;
                            } else if !data.indices.is_empty() {
                                let live_slice = self.row_slice(row_idx)?;
                                if let Some(&ti) = c.disk_updated_map.get(&target_rid) {
                                    c.tracked.update_live_from_slice(
                                        ti,
                                        live_slice,
                                        &data.tracked_cols,
                                    )?;
                                } else if c.rbr_is_disk_replace {
                                    c.disk_updated_map
                                        .try_reserve(1)
                                        .map_err(|_| LimboError::OutOfMemory)?;
                                    let ti = c.tracked.push_from_slab_old_and_slice_live(
                                        target_rid,
                                        &c.cur_row,
                                        live_slice,
                                        &data.tracked_cols,
                                    )?;
                                    c.disk_updated_map.insert(target_rid, ti);
                                }
                            }
                            self.running_max =
                                Some(self.running_max.map_or(target_rid, |m| m.max(target_rid)));
                            c.record_fresh_arrival(row_idx, target_rid);
                            c.total_changes = c.total_changes.checked_add(1).ok_or_else(|| {
                                LimboError::InternalError("bulk replace changes overflow".into())
                            })?;
                            c.phase = ConflictExecPhase::RowByRow {
                                order_pos: next_pos,
                                step: RowByRowStep::Start,
                            };
                            Ok(())
                        })();
                        self.conflict = Some(c);
                        res?;
                    }
                    BulkConflictPolicy::DoUpdate {
                        affected_non_unique_indices,
                        affected_immediate_fks,
                        ..
                    } => {
                        let needs_tracking = !affected_non_unique_indices.is_empty()
                            || (program.connection.foreign_keys_enabled()
                                && !affected_immediate_fks.is_empty());
                        let mut c = self.conflict.take().ok_or_else(|| {
                            LimboError::InternalError("conflict batch state missing".into())
                        })?;
                        let res: Result<()> = (|| {
                            c.affected_rowids
                                .try_reserve(1)
                                .map_err(|_| LimboError::OutOfMemory)?;
                            c.affected_rowids.insert(target_rid);
                            if let Some(&orig_idx) = c.fresh_rowid_to_row_idx.get(&target_rid) {
                                Self::write_slab_row_into_values(
                                    &mut self.values,
                                    self.num_cols,
                                    orig_idx,
                                    &c.cur_row,
                                )?;
                            } else if needs_tracking {
                                if let Some(&ti) = c.disk_updated_map.get(&target_rid) {
                                    c.tracked.update_live_from_slab(
                                        ti,
                                        &c.cur_row,
                                        &data.tracked_cols,
                                    )?;
                                } else {
                                    c.disk_updated_map
                                        .try_reserve(1)
                                        .map_err(|_| LimboError::OutOfMemory)?;
                                    let ti = c.tracked.push_from_slabs(
                                        target_rid,
                                        &c.scratch_orig_tracked,
                                        &c.cur_row,
                                        &data.tracked_cols,
                                    )?;
                                    c.disk_updated_map.insert(target_rid, ti);
                                }
                            }
                            c.total_changes = c.total_changes.checked_add(1).ok_or_else(|| {
                                LimboError::InternalError("bulk upsert changes overflow".into())
                            })?;
                            c.phase = ConflictExecPhase::RowByRow {
                                order_pos: next_pos,
                                step: RowByRowStep::Start,
                            };
                            Ok(())
                        })();
                        self.conflict = Some(c);
                        res?;
                    }
                    _ => advance_row(self),
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_conflict_assign_random_rowid(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        order_pos: usize,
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
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::AssignRandomRowid {
                        order_pos,
                        attempts,
                        candidate: Some(cand),
                    };
                }
                Ok(IOResult::Done(()))
            }
            Some(cand) => {
                let seek_res = {
                    let cursor_slot = state
                        .cursors
                        .get_mut(data.table_cursor_id)
                        .and_then(|c| c.as_mut());
                    let Some(cursor) = cursor_slot else {
                        return Err(LimboError::InternalError(
                            "bulk insert table cursor missing".into(),
                        ));
                    };
                    match cursor
                        .as_btree_mut()
                        .seek(SeekKey::TableRowId(cand), SeekOp::GE { eq_only: true })?
                    {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(res) => res,
                    }
                };
                Self::record_table_seek(state);
                if matches!(seek_res, SeekResult::Found) {
                    let next_attempt = attempts.checked_add(1).ok_or(LimboError::DatabaseFull)?;
                    if let Some(c) = self.conflict.as_mut() {
                        c.phase = ConflictExecPhase::AssignRandomRowid {
                            order_pos,
                            attempts: next_attempt,
                            candidate: None,
                        };
                    }
                } else {
                    let row_idx = self
                        .conflict
                        .as_ref()
                        .and_then(|c| c.table_order.get(order_pos).copied())
                        .ok_or_else(|| {
                            LimboError::InternalError("random rowid order_pos out of bounds".into())
                        })?;
                    self.build_table_record(row_idx)?;
                    if let Some(c) = self.conflict.as_mut() {
                        c.rbr_final_rid = cand;
                        // Table cursor is already positioned at `cand` from the `NotFound` seek!
                        c.phase = ConflictExecPhase::RowByRow {
                            order_pos,
                            step: RowByRowStep::InsertTable,
                        };
                    }
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_prepare_secondary_tail(
        &mut self,
        program: &Program,
        data: &BulkInsertData,
    ) -> Result<()> {
        if let Some(violation) = self.earliest.take() {
            let mut last_ok: Option<(usize, i64)> = None;
            if let Some(c) = self.conflict.as_ref() {
                for &r in &c.fresh_rows {
                    if r < violation.row_idx {
                        if let Some(&rid) = self.rowids.get(r) {
                            let replace = match last_ok {
                                None => true,
                                Some((prev_r, _)) => r > prev_r,
                            };
                            if replace {
                                last_ok = Some((r, rid));
                            }
                        }
                    }
                }
                if let Some((r, rid)) = c.last_fresh_arrival {
                    if r < violation.row_idx && last_ok.is_none_or(|(prev_r, _)| r > prev_r) {
                        last_ok = Some((r, rid));
                    }
                }
            }
            if let Some((_, last_rid)) = last_ok {
                program.connection.update_last_rowid(last_rid);
            }
            return Err(violation.error);
        }

        let Some(c) = self.conflict.as_mut() else {
            return Err(LimboError::InternalError(
                "conflict batch state missing".into(),
            ));
        };

        if c.fresh_rows.is_empty() && c.tracked.is_empty() {
            self.phase = BulkExecPhase::Finalize;
            return Ok(());
        }

        if data.indices.is_empty() {
            c.phase = ConflictExecPhase::CheckFks(ConflictFkPhase {
                fk_pos: 0,
                item_pos: 0,
                checking_updated: false,
                deferred_delta: 0,
            });
            return Ok(());
        }

        let values = &self.values;
        let rowids = &self.rowids;
        let num_cols = self.num_cols;
        let mut any_secondary_work = false;

        for (idx_pos, spec) in data.indices.iter().enumerate() {
            let (Some(deletes), Some(inserts)) = (
                c.write_index_deletes.get_mut(idx_pos),
                c.write_index_inserts.get_mut(idx_pos),
            ) else {
                return Err(LimboError::InternalError(
                    "conflict secondary index vecs missing".into(),
                ));
            };
            deletes.clear();
            inserts.clear();

            if spec.unique {
                // Non-NULL entries for every UNIQUE index were already inserted in place.
                // Only NULL-key entries (which skipped prefix conflict probes) remain.
                if let Some(null_rows) = c.deferred_unique_null_inserts.get(idx_pos) {
                    for &r in null_rows {
                        inserts.push(IndexRowRef::Fresh(r));
                    }
                }
            } else {
                let index_may_update_existing = match &data.policy {
                    BulkConflictPolicy::OrReplacePk => true,
                    BulkConflictPolicy::DoUpdate {
                        affected_non_unique_indices,
                        ..
                    } => affected_non_unique_indices.contains(&idx_pos),
                    _ => false,
                };
                for &r in &c.fresh_rows {
                    inserts.push(IndexRowRef::Fresh(r));
                }
                if index_may_update_existing {
                    for ti in 0..c.tracked.len() {
                        if c.tracked.index_key_changed(ti, spec, data) {
                            deletes.push(ti);
                            inserts.push(IndexRowRef::UpdatedDisk(ti));
                        }
                    }
                }
            }

            let tracked = &c.tracked;
            if deletes.len() > 1 {
                deletes.sort_unstable_by(|&a, &b| {
                    Self::compare_tracked_old_keys(tracked, a, b, spec, data)
                });
            }
            if inserts.len() > 1 {
                let cmp_ctx = IndexRowRefCmpCtx {
                    values,
                    rowids,
                    num_cols,
                    tracked,
                    spec,
                    data,
                };
                inserts.sort_unstable_by(|&a, &b| Self::compare_index_row_refs(&cmp_ctx, a, b));
            }
            if !deletes.is_empty() || !inserts.is_empty() {
                any_secondary_work = true;
            }
        }

        c.phase = if any_secondary_work {
            ConflictExecPhase::ApplySecondaryDelete {
                idx_pos: 0,
                entry_pos: 0,
                step: DeleteStep::Seek,
            }
        } else {
            ConflictExecPhase::CheckFks(ConflictFkPhase {
                fk_pos: 0,
                item_pos: 0,
                checking_updated: false,
                deferred_delta: 0,
            })
        };
        Ok(())
    }

    #[inline(never)]
    fn run_apply_secondary_delete(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        idx_pos: usize,
        entry_pos: usize,
        step: DeleteStep,
    ) -> Result<IOResult<()>> {
        let Some(spec) = data.indices.get(idx_pos) else {
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::CheckFks(ConflictFkPhase {
                    fk_pos: 0,
                    item_pos: 0,
                    checking_updated: false,
                    deferred_delta: 0,
                });
            }
            return Ok(IOResult::Done(()));
        };
        let del_len = self
            .conflict
            .as_ref()
            .and_then(|c| c.write_index_deletes.get(idx_pos))
            .map(Vec::len)
            .unwrap_or(0);
        if entry_pos >= del_len {
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::ApplySecondaryInsert {
                    idx_pos,
                    entry_pos: 0,
                    step: WriteStep::Seek,
                };
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let updated_idx = self
            .conflict
            .as_ref()
            .and_then(|c| c.write_index_deletes.get(idx_pos))
            .and_then(|v| v.get(entry_pos).copied())
            .ok_or_else(|| {
                LimboError::InternalError("conflict write_index_deletes out of bounds".into())
            })?;

        match step {
            DeleteStep::Seek => {
                let found = if self.index_seek_step == IndexSeekStep::Advance {
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &[],
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                } else {
                    let Some(c) = self.conflict.as_ref() else {
                        return Err(LimboError::InternalError(
                            "conflict batch state missing".into(),
                        ));
                    };
                    let mut key_buf = UnpackedKeyBuf::new();
                    Self::fill_tracked_unpacked_key(
                        &c.tracked,
                        updated_idx,
                        true,
                        spec,
                        data,
                        &mut key_buf,
                    )?;
                    match Self::seek_index_eq_unpacked(
                        &mut self.index_seek_step,
                        state,
                        spec.cursor_id,
                        &key_buf,
                    )? {
                        IOResult::IO(io) => return Ok(IOResult::IO(io)),
                        IOResult::Done(found) => found,
                    }
                };
                if !found {
                    if program.connection.mvcc_tx_should_abort() {
                        return Err(LimboError::CommitDependencyAborted);
                    }
                    return Err(LimboError::Corrupt(
                        "bulk upsert IdxDelete: matching old index entry not found".into(),
                    ));
                }
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::ApplySecondaryDelete {
                        idx_pos,
                        entry_pos,
                        step: DeleteStep::Delete,
                    };
                }
                Ok(IOResult::Done(()))
            }
            DeleteStep::Delete => {
                let cursor_slot = state
                    .cursors
                    .get_mut(spec.cursor_id)
                    .and_then(|c| c.as_mut());
                let Some(cursor) = cursor_slot else {
                    return Err(LimboError::InternalError(
                        "bulk insert index cursor missing".into(),
                    ));
                };
                if let IOResult::IO(io) = cursor.as_btree_mut().delete()? {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);
                let next_entry = entry_pos.checked_add(1).ok_or_else(|| {
                    LimboError::InternalError("conflict index delete pos overflow".into())
                })?;
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::ApplySecondaryDelete {
                        idx_pos,
                        entry_pos: next_entry,
                        step: DeleteStep::Seek,
                    };
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_apply_secondary_insert(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        idx_pos: usize,
        entry_pos: usize,
        step: WriteStep,
    ) -> Result<IOResult<()>> {
        let Some(spec) = data.indices.get(idx_pos) else {
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::CheckFks(ConflictFkPhase {
                    fk_pos: 0,
                    item_pos: 0,
                    checking_updated: false,
                    deferred_delta: 0,
                });
            }
            return Ok(IOResult::Done(()));
        };
        let ins_len = self
            .conflict
            .as_ref()
            .and_then(|c| c.write_index_inserts.get(idx_pos))
            .map(Vec::len)
            .unwrap_or(0);
        if entry_pos >= ins_len {
            let next_idx = idx_pos.checked_add(1).ok_or_else(|| {
                LimboError::InternalError("conflict index insert idx overflow".into())
            })?;
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::ApplySecondaryDelete {
                    idx_pos: next_idx,
                    entry_pos: 0,
                    step: DeleteStep::Seek,
                };
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let row_ref = self
            .conflict
            .as_ref()
            .and_then(|c| c.write_index_inserts.get(idx_pos))
            .and_then(|v| v.get(entry_pos).copied())
            .ok_or_else(|| {
                LimboError::InternalError("conflict write_index_inserts out of bounds".into())
            })?;

        match step {
            WriteStep::Seek => {
                // Full `[key_cols..., rowid]` for a fresh rowid or already-deleted updated key
                // cannot match any existing interior cell. On `VersionedCursor`, insert directly
                // by key without a redundant pre-insert seek or spurious SSI gap span.
                let is_versioned = state
                    .cursors
                    .get_mut(spec.cursor_id)
                    .and_then(|c| c.as_mut())
                    .is_some_and(|c| c.as_btree_mut().is_versioned());
                match row_ref {
                    IndexRowRef::Fresh(row_idx) => {
                        let rowid = self.rowids.get(row_idx).copied().ok_or_else(|| {
                            LimboError::InternalError("conflict fresh index rowid missing".into())
                        })?;
                        let mut key_buf = UnpackedKeyBuf::new();
                        Self::fill_row_unpacked_key(
                            &self.values,
                            self.num_cols,
                            row_idx,
                            UnpackedRowidMode::Full(rowid),
                            spec,
                            data,
                            &mut key_buf,
                        )?;
                        if is_versioned {
                            let buf = self.record_reg.take_buf();
                            let rec = ImmutableRecord::build(key_buf.iter().copied(), buf)?;
                            drop(key_buf);
                            let cursor_slot = state
                                .cursors
                                .get_mut(spec.cursor_id)
                                .and_then(|c| c.as_mut());
                            let Some(cursor) = cursor_slot else {
                                self.record_reg.put_record_into_null_register(rec);
                                return Err(LimboError::InternalError(
                                    "bulk insert index cursor missing".into(),
                                ));
                            };
                            let btree = cursor.as_btree_mut() as &mut dyn Any;
                            let Some(vcursor) = btree.downcast_mut::<VersionedCursor>() else {
                                self.record_reg.put_record_into_null_register(rec);
                                return Err(LimboError::InternalError(
                                    "bulk insert expected VersionedCursor for versioned index"
                                        .into(),
                                ));
                            };
                            let insert_res = vcursor.insert_index_direct(rec.as_record_ref());
                            self.record_reg.put_record_into_null_register(rec);
                            insert_res?;
                            // The direct insert positions the index by its key itself, its one
                            // seek (as `seek_index_insert_unpacked` counts).
                            Self::record_index_seek(state);
                            state.record_rows_written(1);
                            let next_entry = entry_pos.checked_add(1).ok_or_else(|| {
                                LimboError::InternalError(
                                    "conflict index insert pos overflow".into(),
                                )
                            })?;
                            if let Some(c) = self.conflict.as_mut() {
                                c.phase = ConflictExecPhase::ApplySecondaryInsert {
                                    idx_pos,
                                    entry_pos: next_entry,
                                    step: WriteStep::Seek,
                                };
                            }
                            return Ok(IOResult::Done(()));
                        }
                        if let IOResult::IO(io) =
                            Self::seek_index_insert_unpacked(state, spec.cursor_id, &key_buf)?
                        {
                            return Ok(IOResult::IO(io));
                        }
                        let buf = self.record_reg.take_buf();
                        let rec = ImmutableRecord::build(key_buf.iter().copied(), buf)?;
                        self.record_reg.put_record_into_null_register(rec);
                    }
                    IndexRowRef::UpdatedDisk(updated_idx) => {
                        let Some(c) = self.conflict.as_ref() else {
                            return Err(LimboError::InternalError(
                                "conflict batch state missing".into(),
                            ));
                        };
                        let mut key_buf = UnpackedKeyBuf::new();
                        Self::fill_tracked_unpacked_key(
                            &c.tracked,
                            updated_idx,
                            false,
                            spec,
                            data,
                            &mut key_buf,
                        )?;
                        if is_versioned {
                            let buf = self.record_reg.take_buf();
                            let rec = ImmutableRecord::build(key_buf.iter().copied(), buf)?;
                            drop(key_buf);
                            let cursor_slot = state
                                .cursors
                                .get_mut(spec.cursor_id)
                                .and_then(|c| c.as_mut());
                            let Some(cursor) = cursor_slot else {
                                self.record_reg.put_record_into_null_register(rec);
                                return Err(LimboError::InternalError(
                                    "bulk insert index cursor missing".into(),
                                ));
                            };
                            let btree = cursor.as_btree_mut() as &mut dyn Any;
                            let Some(vcursor) = btree.downcast_mut::<VersionedCursor>() else {
                                self.record_reg.put_record_into_null_register(rec);
                                return Err(LimboError::InternalError(
                                    "bulk insert expected VersionedCursor for versioned index"
                                        .into(),
                                ));
                            };
                            let insert_res = vcursor.insert_index_direct(rec.as_record_ref());
                            self.record_reg.put_record_into_null_register(rec);
                            insert_res?;
                            // The direct insert positions the index by its key itself, its one
                            // seek (as `seek_index_insert_unpacked` counts).
                            Self::record_index_seek(state);
                            state.record_rows_written(1);
                            let next_entry = entry_pos.checked_add(1).ok_or_else(|| {
                                LimboError::InternalError(
                                    "conflict index insert pos overflow".into(),
                                )
                            })?;
                            if let Some(c) = self.conflict.as_mut() {
                                c.phase = ConflictExecPhase::ApplySecondaryInsert {
                                    idx_pos,
                                    entry_pos: next_entry,
                                    step: WriteStep::Seek,
                                };
                            }
                            return Ok(IOResult::Done(()));
                        }
                        if let IOResult::IO(io) =
                            Self::seek_index_insert_unpacked(state, spec.cursor_id, &key_buf)?
                        {
                            return Ok(IOResult::IO(io));
                        }
                        let buf = self.record_reg.take_buf();
                        let rec = ImmutableRecord::build(key_buf.iter().copied(), buf)?;
                        self.record_reg.put_record_into_null_register(rec);
                    }
                }
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::ApplySecondaryInsert {
                        idx_pos,
                        entry_pos,
                        step: WriteStep::Insert,
                    };
                }
                Ok(IOResult::Done(()))
            }
            WriteStep::Insert => {
                let Register::Record(ref rec) = self.record_reg else {
                    return Err(LimboError::InternalError(
                        "bulk upsert expected index record for insert".into(),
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
                    .insert(&BTreeKey::new_index_key(rec.as_record_ref()))?
                {
                    return Ok(IOResult::IO(io));
                }
                state.record_rows_written(1);
                let next_entry = entry_pos.checked_add(1).ok_or_else(|| {
                    LimboError::InternalError("conflict index insert pos overflow".into())
                })?;
                if let Some(c) = self.conflict.as_mut() {
                    c.phase = ConflictExecPhase::ApplySecondaryInsert {
                        idx_pos,
                        entry_pos: next_entry,
                        step: WriteStep::Seek,
                    };
                }
                Ok(IOResult::Done(()))
            }
        }
    }

    #[inline(never)]
    fn run_check_conflict_fks(
        &mut self,
        program: &Program,
        state: &mut ProgramState,
        data: &BulkInsertData,
        p: ConflictFkPhase,
    ) -> Result<IOResult<()>> {
        let ConflictFkPhase {
            fk_pos,
            item_pos,
            checking_updated,
            deferred_delta,
        } = p;
        if !program.connection.foreign_keys_enabled() || data.child_fks.is_empty() {
            self.phase = BulkExecPhase::Finalize;
            return Ok(IOResult::Done(()));
        }

        let list_len = self
            .conflict
            .as_ref()
            .map(|c| {
                if checking_updated {
                    c.tracked.len()
                } else {
                    c.fresh_rows.len()
                }
            })
            .unwrap_or(0);

        if item_pos >= list_len {
            if !checking_updated {
                let has_updated_fks = matches!(
                    &data.policy,
                    BulkConflictPolicy::DoUpdate {
                        affected_immediate_fks,
                        ..
                    } if !affected_immediate_fks.is_empty()
                ) && self
                    .conflict
                    .as_ref()
                    .is_some_and(|c| !c.tracked.is_empty());
                if has_updated_fks {
                    if let Some(c) = self.conflict.as_mut() {
                        c.phase = ConflictExecPhase::CheckFks(ConflictFkPhase {
                            fk_pos: 0,
                            item_pos: 0,
                            checking_updated: true,
                            deferred_delta,
                        });
                    }
                    return Ok(IOResult::Done(()));
                }
            }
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
            let next_item = item_pos
                .checked_add(1)
                .ok_or_else(|| LimboError::InternalError("conflict FK item overflow".into()))?;
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::CheckFks(ConflictFkPhase {
                    fk_pos: 0,
                    item_pos: next_item,
                    checking_updated,
                    deferred_delta,
                });
            }
            return Ok(IOResult::Done(()));
        };

        let should_check = if !checking_updated {
            true
        } else {
            match &data.policy {
                BulkConflictPolicy::DoUpdate {
                    affected_immediate_fks,
                    ..
                } => !fk.deferred && affected_immediate_fks.contains(&fk_pos),
                _ => false,
            }
        };
        if !should_check {
            let next_fk = fk_pos
                .checked_add(1)
                .ok_or_else(|| LimboError::InternalError("conflict FK pos overflow".into()))?;
            if let Some(c) = self.conflict.as_mut() {
                c.phase = ConflictExecPhase::CheckFks(ConflictFkPhase {
                    fk_pos: next_fk,
                    item_pos,
                    checking_updated,
                    deferred_delta,
                });
            }
            return Ok(IOResult::Done(()));
        }

        Self::check_interrupted(program)?;
        let parent_exists = if self.index_seek_step == IndexSeekStep::Advance {
            match Self::seek_index_eq_unpacked(
                &mut self.index_seek_step,
                state,
                fk.parent_cursor_id,
                &[],
            )? {
                IOResult::IO(io) => return Ok(IOResult::IO(io)),
                IOResult::Done(found) => found,
            }
        } else {
            // Copy only the FK key columns into `self.scratch_vals` (zero full-row clone).
            self.scratch_vals.clear();
            let mut any_null = false;
            for &place in &fk.key_places {
                let Some(&col_pos) = fk.child_col_positions.get(place) else {
                    return Err(LimboError::InternalError(
                        "bulk insert FK child column position out of bounds".into(),
                    ));
                };
                let val = if checking_updated {
                    let Some(c) = self.conflict.as_ref() else {
                        return Err(LimboError::InternalError(
                            "conflict batch state missing".into(),
                        ));
                    };
                    if item_pos >= c.tracked.len() {
                        return Err(LimboError::InternalError(
                            "conflict FK updated row out of bounds".into(),
                        ));
                    }
                    c.tracked
                        .col_ref(item_pos, col_pos, false, data)
                        .to_owned()
                        .map_err(|_| LimboError::OutOfMemory)?
                } else {
                    let row_idx = self
                        .conflict
                        .as_ref()
                        .and_then(|c| c.fresh_rows.get(item_pos).copied())
                        .ok_or_else(|| {
                            LimboError::InternalError("conflict FK fresh row out of bounds".into())
                        })?;
                    self.index_col_value(row_idx, col_pos, data)
                };
                if matches!(val, Value::Null) {
                    any_null = true;
                    break;
                }
                self.scratch_vals.push(val);
            }
            if any_null {
                true
            } else {
                match self.probe_child_fk_scratch_loaded(program, state, fk)? {
                    IOResult::IO(io) => return Ok(IOResult::IO(io)),
                    IOResult::Done(found) => found,
                }
            }
        };

        let next_deferred = if !parent_exists {
            if fk.deferred {
                deferred_delta.checked_add(1).ok_or_else(|| {
                    LimboError::InternalError("deferred FK violation counter overflow".into())
                })?
            } else {
                if let Some((_, last_rid)) =
                    self.conflict.as_ref().and_then(|c| c.last_fresh_arrival)
                {
                    program.connection.update_last_rowid(last_rid);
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
            .ok_or_else(|| LimboError::InternalError("conflict FK pos overflow".into()))?;
        if let Some(c) = self.conflict.as_mut() {
            c.phase = ConflictExecPhase::CheckFks(ConflictFkPhase {
                fk_pos: next_fk,
                item_pos,
                checking_updated,
                deferred_delta: next_deferred,
            });
        }
        Ok(IOResult::Done(()))
    }

    #[inline(never)]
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

        if !matches!(data.policy, BulkConflictPolicy::Abort) {
            if let Some(c) = self.conflict.as_ref() {
                if let Some((_, last_rowid)) = c.last_fresh_arrival {
                    program.connection.update_last_rowid(last_rowid);
                }
                if c.total_changes > 0 {
                    state.record_statement_changes(c.total_changes);
                }
            }
        } else {
            if let Some(&last_rowid) = self.rowids.last() {
                program.connection.update_last_rowid(last_rowid);
            }
            let n_rows = i64::try_from(self.num_rows).map_err(|_| {
                LimboError::InternalError("bulk insert row count exceeds i64".into())
            })?;
            if n_rows > 0 {
                state.record_statement_changes(n_rows);
            }
        }
        program.connection.record_bulk_insert_fast_path_run();
        Ok(())
    }
}

/// Decodes a single integer column at `target_col` directly from a SQLite 3 binary record without
/// allocating. Returns `Ok(Some(v))` for SQLite integer serial types (`1..=6`, `8`, `9`), or
/// `Ok(None)` for NULL, floats, text, blobs, or short records (signaling caller to fall back).
#[inline]
fn decode_record_int_col(record: &[u8], target_col: usize) -> Result<Option<i64>> {
    use crate::storage::sqlite3_ondisk::read_varint;

    let (hdr_len_u64, mut hdr_pos) = read_varint(record)?;
    let hdr_len = usize::try_from(hdr_len_u64).map_err(|_| LimboError::IntegerOverflow)?;
    if hdr_len > record.len() || hdr_pos > hdr_len {
        return Ok(None);
    }
    let mut body_offset = hdr_len;
    let mut col = 0usize;
    while hdr_pos < hdr_len {
        let slice = record
            .get(hdr_pos..hdr_len)
            .ok_or_else(|| LimboError::Corrupt("record header slice out of bounds".into()))?;
        let (st, n) = read_varint(slice)?;
        hdr_pos = hdr_pos.checked_add(n).ok_or(LimboError::IntegerOverflow)?;
        let val_len = match st {
            0 | 8 | 9 => 0usize,
            1 => 1,
            2 => 2,
            3 => 3,
            4 => 4,
            5 => 6,
            6 | 7 => 8,
            10 | 11 => return Ok(None),
            s if s >= 12 => {
                let len_u64 = s
                    .checked_sub(12)
                    .ok_or(LimboError::IntegerOverflow)?
                    .wrapping_shr(1);
                usize::try_from(len_u64).map_err(|_| LimboError::IntegerOverflow)?
            }
            _ => return Ok(None),
        };
        if col == target_col {
            let end = body_offset
                .checked_add(val_len)
                .ok_or(LimboError::IntegerOverflow)?;
            let bytes = match record.get(body_offset..end) {
                Some(b) => b,
                None => return Ok(None),
            };
            let decoded = match st {
                8 => 0i64,
                9 => 1i64,
                1 => {
                    let b0 = bytes.first().copied().ok_or(LimboError::IntegerOverflow)?;
                    i64::from(i8::from_be_bytes([b0]))
                }
                2 => {
                    let arr: [u8; 2] = bytes
                        .try_into()
                        .map_err(|_| LimboError::Corrupt("int16 length".into()))?;
                    i64::from(i16::from_be_bytes(arr))
                }
                3 => {
                    let b0 = bytes.first().copied().ok_or(LimboError::IntegerOverflow)?;
                    let b1 = bytes.get(1).copied().ok_or(LimboError::IntegerOverflow)?;
                    let b2 = bytes.get(2).copied().ok_or(LimboError::IntegerOverflow)?;
                    let sign = if (b0 & 0x80) != 0 { 0xffu8 } else { 0u8 };
                    i64::from(i32::from_be_bytes([sign, b0, b1, b2]))
                }
                4 => {
                    let arr: [u8; 4] = bytes
                        .try_into()
                        .map_err(|_| LimboError::Corrupt("int32 length".into()))?;
                    i64::from(i32::from_be_bytes(arr))
                }
                5 => {
                    let b0 = bytes.first().copied().ok_or(LimboError::IntegerOverflow)?;
                    let sign = if (b0 & 0x80) != 0 { 0xffu8 } else { 0u8 };
                    let mut arr = [sign; 8];
                    if let Some(dst) = arr.get_mut(2..8) {
                        dst.copy_from_slice(bytes);
                    }
                    i64::from_be_bytes(arr)
                }
                6 => {
                    let arr: [u8; 8] = bytes
                        .try_into()
                        .map_err(|_| LimboError::Corrupt("int64 length".into()))?;
                    i64::from_be_bytes(arr)
                }
                _ => return Ok(None),
            };
            return Ok(Some(decoded));
        }
        body_offset = body_offset
            .checked_add(val_len)
            .ok_or(LimboError::IntegerOverflow)?;
        col = col.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
    }
    Ok(None)
}

/// Checks whether two serialized index records share equal non-NULL unique-key prefix columns
/// (`0..num_key_cols`), matching `op_sorter_compare` semantics (`NULL != NULL`).
fn records_duplicate_unique_prefix(
    prev: &[u8],
    cur: &[u8],
    num_key_cols: usize,
    key_info: &[crate::types::KeyInfo],
) -> Result<bool> {
    use crate::types::{compare_immutable, ImmutableRecordRef};

    let prefix_info = key_info.get(..num_key_cols).ok_or_else(|| {
        LimboError::InternalError("index key_info shorter than unique prefix".into())
    })?;
    let prev_rec = ImmutableRecordRef::from_bin_record(prev);
    let cur_rec = ImmutableRecordRef::from_bin_record(cur);
    let mut prev_vals: smallvec::SmallVec<[ValueRef<'_>; 4]> = smallvec::SmallVec::new();
    let mut cur_vals: smallvec::SmallVec<[ValueRef<'_>; 4]> = smallvec::SmallVec::new();
    let mut pi = prev_rec.iter()?;
    let mut ci = cur_rec.iter()?;
    for _ in 0..num_key_cols {
        let pv = match pi.next() {
            Some(v) => v?,
            None => return Ok(false),
        };
        let cv = match ci.next() {
            Some(v) => v?,
            None => return Ok(false),
        };
        if matches!(cv, ValueRef::Null) || matches!(pv, ValueRef::Null) {
            return Ok(false);
        }
        prev_vals.push(pv);
        cur_vals.push(cv);
    }
    Ok(compare_immutable(&prev_vals, &cur_vals, prefix_info).is_eq())
}

/// Extracts `(key_i64, rowid_i64)` from an index record `[integer, rowid]` for `UniqueIntBe8`.
fn extract_unique_int_be8_pair(payload: &[u8]) -> Result<Option<(i64, i64)>> {
    use crate::numeric::Numeric;
    use crate::types::ImmutableRecordRef;

    let rec = ImmutableRecordRef::from_bin_record(payload);
    let mut iter = rec.iter()?;
    let k = match iter.next() {
        Some(Ok(ValueRef::Numeric(Numeric::Integer(v)))) => v,
        Some(Err(e)) => return Err(e),
        _ => return Ok(None),
    };
    let r = match iter.next() {
        Some(Ok(ValueRef::Numeric(Numeric::Integer(v)))) => v,
        Some(Err(e)) => return Err(e),
        _ => return Ok(None),
    };
    if iter.next().is_some() {
        return Ok(None);
    }
    Ok(Some((k, r)))
}

/// Attempts direct presorted bottom-up fresh index construction directly from the table's clean
/// committed leaves (`L5`), avoiding sorter spills and per-row MVCC inserts. Returns `Ok(true)` if
/// the fresh index was completely built and staged, or `Ok(false)` to fall through cleanly to the
/// sorter path.
pub(crate) fn exec_fresh_index_direct(
    program: &Program,
    state: &mut ProgramState,
    data: &BulkInsertData,
    spec: &FreshIndexDirectSpec,
) -> Result<bool> {
    use crate::storage::versioned::{
        blink::Descender,
        cursor::{key_rowid, rowid_key},
        switch::Reading,
    };
    use crate::types::{compare_immutable_iter, ImmutableRecordRef, RecordBuf};
    use std::ops::ControlFlow;

    let Some(switch) = program.connection.versioned_for(data.database_id) else {
        return Ok(false);
    };
    if switch.is_speculative() {
        return Ok(false);
    }
    let table_root = {
        let Some(cursor) = state
            .cursors
            .get_mut(data.table_cursor_id)
            .and_then(|c| c.as_mut())
        else {
            return Ok(false);
        };
        let btree = cursor.as_btree_mut() as &mut dyn Any;
        let Some(vc) = btree.downcast_mut::<VersionedCursor>() else {
            return Ok(false);
        };
        vc.root_page()
    };
    let index_root = {
        let Some(cursor) = state
            .cursors
            .get_mut(spec.index_cursor_id)
            .and_then(|c| c.as_mut())
        else {
            return Ok(false);
        };
        let btree = cursor.as_btree_mut() as &mut dyn Any;
        let Some(vc) = btree.downcast_mut::<VersionedCursor>() else {
            return Ok(false);
        };
        vc.root_page()
    };
    let Ok(table_tree) = u64::try_from(table_root) else {
        return Ok(false);
    };
    let Ok(index_tree) = u64::try_from(index_root) else {
        return Ok(false);
    };

    let gen = switch.pinned_generation();
    let db = &gen.db;
    let shared_txn = match switch.reading(false)? {
        Reading::Txn(t) => t,
        Reading::Own(own) => {
            switch.close_reading(own)?;
            return Ok(false);
        }
    };

    let mut guard = shared_txn.lock();
    let Some(txn) = guard.as_mut() else {
        return Ok(false);
    };
    let snap = txn.snapshot();
    let is_byte_order =
        db.v.with_tree_for_txn(index_tree, txn.id, |t| Ok(t.is_byte_order()))?;
    let mut session = match db.begin_fresh_tree_build(txn, index_tree) {
        Ok(s) => s,
        Err(_) => return Ok(false),
    };
    let mut d = Descender::new();
    let mut dup_found = false;

    let visited_all = if is_byte_order && spec.col_positions.len() == 1 {
        let col_pos = spec.col_positions.first().copied().unwrap_or(0);
        let is_rowid_alias = spec.col_is_rowid_alias.first().copied().unwrap_or(false);
        let mut prev_key: Option<i64> = None;
        db.v.try_visit_clean_committed_leaves(
            &snap,
            table_tree,
            || program.connection.is_interrupted(),
            |key, val| {
                let rowid = key_rowid(key)?;
                let key_int = if is_rowid_alias {
                    rowid
                } else {
                    match decode_record_int_col(val, col_pos)? {
                        Some(v) => v,
                        None => return Ok(ControlFlow::Break(())),
                    }
                };
                if let Some(prev) = prev_key {
                    match key_int.cmp(&prev) {
                        Ordering::Equal => {
                            dup_found = true;
                            return Ok(ControlFlow::Break(()));
                        }
                        Ordering::Less => return Ok(ControlFlow::Break(())),
                        Ordering::Greater => {}
                    }
                }
                prev_key = Some(key_int);
                let k_bytes = rowid_key(key_int);
                let v_bytes = rowid.to_be_bytes();
                session.push(&mut d, txn, &k_bytes, &v_bytes)?;
                Ok(ControlFlow::Continue(()))
            },
        )?
    } else if !is_byte_order {
        let num_key_cols = spec.col_positions.len();
        let mut prev_rec: Vec<u8> = Vec::new();
        let mut has_prev = false;
        let mut rec_buf = Some(RecordBuf::alloc());
        let mut key_vals: smallvec::SmallVec<[Value; 8]> = smallvec::SmallVec::new();
        db.v.try_visit_clean_committed_leaves(
            &snap,
            table_tree,
            || program.connection.is_interrupted(),
            |key, val| {
                let rowid = key_rowid(key)?;
                let val_rec = ImmutableRecordRef::from_bin_record(val);
                let mut decoded_cols: smallvec::SmallVec<[ValueRef<'_>; 16]> =
                    smallvec::SmallVec::new();
                for v in val_rec.iter()? {
                    decoded_cols.push(v?);
                }
                key_vals.clear();
                for (&col_pos, &is_alias) in spec
                    .col_positions
                    .iter()
                    .zip(spec.col_is_rowid_alias.iter())
                {
                    if is_alias {
                        key_vals.push(Value::from_i64(rowid));
                    } else if let Some(vr) = decoded_cols.get(col_pos) {
                        key_vals.push(vr.to_owned().map_err(|_| LimboError::OutOfMemory)?);
                    } else {
                        return Ok(ControlFlow::Break(()));
                    }
                }
                key_vals.push(Value::from_i64(rowid));
                let buf = rec_buf.take().unwrap_or_else(RecordBuf::alloc);
                let rec = ImmutableRecord::build(key_vals.iter(), buf)?;
                let payload = rec.get_payload();
                if has_prev {
                    if spec.unique
                        && records_duplicate_unique_prefix(
                            &prev_rec,
                            payload,
                            num_key_cols,
                            &spec.index_info.key_info,
                        )?
                    {
                        dup_found = true;
                        rec_buf = Some(rec.retire());
                        return Ok(ControlFlow::Break(()));
                    }
                    let prev_ref = ImmutableRecordRef::from_bin_record(&prev_rec);
                    let cur_ref = ImmutableRecordRef::from_bin_record(payload);
                    let cmp = compare_immutable_iter(
                        prev_ref.iter()?,
                        cur_ref.iter()?,
                        &spec.index_info.key_info,
                    )?
                    .then_with(|| prev_rec.as_slice().cmp(payload));
                    if cmp != Ordering::Less {
                        rec_buf = Some(rec.retire());
                        return Ok(ControlFlow::Break(()));
                    }
                }
                session.push(&mut d, txn, payload, &[])?;
                prev_rec.clear();
                prev_rec.extend_from_slice(payload);
                has_prev = true;
                rec_buf = Some(rec.retire());
                Ok(ControlFlow::Continue(()))
            },
        )?
    } else {
        false
    };

    if dup_found {
        let _ = session.abort(&mut d, txn);
        return Err(LimboError::Constraint(format!(
            "UNIQUE constraint failed: {}",
            spec.unique_err_desc
        )));
    }
    if !visited_all {
        let _ = session.abort(&mut d, txn);
        return Ok(false);
    }

    // Enforce precision validation before recording the full-table scan so `keep_read` is never
    // skipped under Snapshot isolation and any concurrent table write refuses the build (`40001`).
    txn.validate_fully();
    db.v.keep_read(txn, table_tree, None, None)?;
    let _summary = session.finish_and_stage(txn)?;
    Ok(true)
}

/// Drains an already-sorted Sorter cursor directly into bottom-up `FreshTreeBuilder` (`L5`),
/// checking adjacent-key uniqueness (`NULL != NULL`) in O(1) without per-key `SeekEnd` or
/// `IdxInsert`. Returns `Ok(true)` if built cleanly, or `Ok(false)` to fall through to VDBE loop.
pub(crate) fn exec_fresh_index_from_sorter(
    program: &Program,
    state: &mut ProgramState,
    data: &BulkInsertData,
    spec: &FreshIndexSorterSpec,
) -> Result<bool> {
    use crate::storage::versioned::{blink::Descender, cursor::rowid_key, switch::Reading};

    let Some(switch) = program.connection.versioned_for(data.database_id) else {
        return Ok(false);
    };
    if switch.is_speculative() {
        return Ok(false);
    }
    let index_root = {
        let Some(cursor) = state
            .cursors
            .get_mut(spec.index_cursor_id)
            .and_then(|c| c.as_mut())
        else {
            return Ok(false);
        };
        let btree = cursor.as_btree_mut() as &mut dyn Any;
        let Some(vc) = btree.downcast_mut::<VersionedCursor>() else {
            return Ok(false);
        };
        vc.root_page()
    };
    let Ok(index_tree) = u64::try_from(index_root) else {
        return Ok(false);
    };

    let gen = switch.pinned_generation();
    let db = &gen.db;
    let shared_txn = match switch.reading(false)? {
        Reading::Txn(t) => t,
        Reading::Own(own) => {
            switch.close_reading(own)?;
            return Ok(false);
        }
    };

    let mut guard = shared_txn.lock();
    let Some(txn) = guard.as_mut() else {
        return Ok(false);
    };
    let is_byte_order =
        db.v.with_tree_for_txn(index_tree, txn.id, |t| Ok(t.is_byte_order()))?;
    let mut session = match db.begin_fresh_tree_build(txn, index_tree) {
        Ok(s) => s,
        Err(_) => return Ok(false),
    };
    let mut d = Descender::new();

    let Some(sorter_slot) = state
        .cursors
        .get_mut(spec.sorter_cursor_id)
        .and_then(|c| c.as_mut())
    else {
        let _ = session.abort(&mut d, txn);
        return Ok(false);
    };
    let sorter = sorter_slot.as_sorter_mut();
    let mut prev_buf: Vec<u8> = Vec::new();
    let mut has_prev = false;
    let mut last_pages = 0usize;

    while sorter.has_more() {
        let cur_pages = session.allocated_page_count();
        if cur_pages != last_pages {
            last_pages = cur_pages;
            if program.connection.is_interrupted() {
                let _ = session.abort(&mut d, txn);
                return Err(LimboError::Interrupt);
            }
        }
        let Some(rec) = sorter.record() else {
            break;
        };
        let payload = rec.get_payload();
        if spec.unique
            && has_prev
            && records_duplicate_unique_prefix(
                &prev_buf,
                payload,
                spec.num_key_cols,
                &sorter.index_key_info,
            )?
        {
            let _ = session.abort(&mut d, txn);
            return Err(LimboError::Constraint(format!(
                "UNIQUE constraint failed: {}",
                spec.unique_err_desc
            )));
        }
        if is_byte_order {
            let Some((k_int, rowid_int)) = extract_unique_int_be8_pair(payload)? else {
                let _ = session.abort(&mut d, txn);
                return Ok(false);
            };
            let k_bytes = rowid_key(k_int);
            let v_bytes = rowid_int.to_be_bytes();
            session.push(&mut d, txn, &k_bytes, &v_bytes)?;
        } else {
            session.push(&mut d, txn, payload, &[])?;
        }
        if spec.unique {
            prev_buf.clear();
            prev_buf.extend_from_slice(payload);
            has_prev = true;
        }
        loop {
            match sorter.next()? {
                IOResult::Done(()) => break,
                IOResult::IO(io) => {
                    io.wait(program.connection.db.io.as_ref())?;
                }
            }
        }
    }

    let _summary = session.finish_and_stage(txn)?;
    Ok(true)
}

/// Streaming fresh-table `COPY` session packing validated SQLite 3 records into a budget-bounded
/// contiguous wave buffer (`<= wave_cap`) and streaming each wave bottom-up directly into an owned
/// [`FreshTreeState`] (or single-shot `Database::build_fresh_tree` for small streams, including
/// overflow payloads), falling back cleanly to leaf-batched `insert_sorted_fresh_rowid_batch` if a
/// concurrent writer conflicts or a multi-wave stream encounters an overflow row (`L4`/`PG-BIG-1`).
pub struct FreshCopySession {
    conn: Arc<Connection>,
    table_name: String,
    root_page: i64,
    tree: u64,
    columns: Vec<BulkColumnSpec>,
    input_width: usize,
    packed: Vec<u8>,
    row_count: u64,
    total_rows: u64,
    next_rowid: i64,
    spilled_to_live: bool,
    /// Catalog timestamp observed when `try_begin_fresh_copy` inspected the table's schema and
    /// index list: any concurrent DDL advancing `catalog.changed_at > schema_seen` refuses COPY.
    schema_seen: u64,
    /// Storage generation pinned when `try_begin_fresh_copy` validated the table's schema.
    schema_gen: u64,
    owned_fresh: Option<(
        Arc<crate::storage::versioned::switch::Generation>,
        crate::storage::versioned::version::OwnedFreshTreeSession,
    )>,
    scratch_owned: Vec<Value>,
}

impl Drop for FreshCopySession {
    fn drop(&mut self) {
        if let Some((gen, mut session)) = self.owned_fresh.take() {
            session.abort(&gen.db.v);
        }
    }
}

/// Initial schema and target metadata captured when `Connection::try_begin_fresh_copy` opens a
/// [`FreshCopySession`].
pub(crate) struct FreshCopyInit {
    pub(crate) table_name: String,
    pub(crate) root_page: i64,
    pub(crate) tree: u64,
    pub(crate) columns: Vec<BulkColumnSpec>,
    pub(crate) input_width: usize,
    pub(crate) initially_empty: bool,
    pub(crate) schema_seen: u64,
    pub(crate) schema_gen: u64,
}

impl FreshCopySession {
    pub(crate) fn new(conn: Arc<Connection>, init: FreshCopyInit) -> Self {
        Self {
            conn,
            table_name: init.table_name,
            root_page: init.root_page,
            tree: init.tree,
            columns: init.columns,
            input_width: init.input_width,
            packed: Vec::new(),
            row_count: 0,
            total_rows: 0,
            next_rowid: 1,
            spilled_to_live: !init.initially_empty,
            schema_seen: init.schema_seen,
            schema_gen: init.schema_gen,
            owned_fresh: None,
            scratch_owned: Vec::new(),
        }
    }

    #[inline]
    fn check_schema_current(
        &self,
        gen: &crate::storage::versioned::switch::Generation,
    ) -> Result<()> {
        if gen.gen_id != self.schema_gen || gen.db.v.catalog_changed_at() > self.schema_seen {
            return Err(LimboError::SchemaConflict);
        }
        Ok(())
    }

    #[inline]
    #[must_use]
    pub fn packed_len(&self) -> usize {
        self.packed.len()
    }

    #[inline]
    #[must_use]
    pub fn packed_capacity(&self) -> usize {
        self.packed.capacity()
    }

    #[inline]
    #[must_use]
    pub fn buffered_rows(&self) -> u64 {
        self.row_count
    }

    /// Reserves exact capacity `target_cap` on the wave staging buffer (called strictly after
    /// `Memory::Budget` has granted `target_cap`).
    pub fn reserve_packed_exact(&mut self, target_cap: usize) -> Result<usize> {
        if target_cap > self.packed.capacity() {
            let additional = target_cap.saturating_sub(self.packed.len());
            self.packed
                .try_reserve_exact(additional)
                .map_err(|_| LimboError::OutOfMemory)?;
        }
        Ok(self.packed.capacity())
    }

    /// Zero-allocation exact/upper-bound encoded byte length (`4 + record_len`) for `fields` so
    /// callers can charge `Memory::Budget` strictly before growing `self.packed`.
    pub fn estimate_row_entry_bytes(&self, fields: &[ValueRef<'_>]) -> Result<usize> {
        use crate::storage::sqlite3_ondisk::varint_len;
        use crate::types::{Record, SerialType};

        if fields.len() != self.input_width {
            return Err(LimboError::InvalidArgument(format!(
                "COPY column count mismatch: expected {}, got {}",
                self.input_width,
                fields.len()
            )));
        }
        let mut size_header = 0usize;
        let mut size_values = 0usize;
        for col in &self.columns {
            if col.is_rowid_alias {
                let st = SerialType::null();
                size_header = size_header
                    .checked_add(varint_len(st.into()))
                    .ok_or(LimboError::TooBig)?;
                continue;
            }
            let raw_ref = match col.input_idx {
                Some(idx) => *fields.get(idx).ok_or_else(|| {
                    LimboError::InternalError("fresh copy input field out of range".into())
                })?,
                None => col.default_value.as_value_ref(),
            };
            let (st_varint, val_bytes) = match (col.affinity, raw_ref) {
                (_, ValueRef::Null) => (varint_len(SerialType::null().into()), 0usize),
                (Affinity::Blob, v)
                | (
                    Affinity::Integer | Affinity::Numeric,
                    v @ ValueRef::Numeric(crate::numeric::Numeric::Integer(_)),
                )
                | (Affinity::Real, v @ ValueRef::Numeric(crate::numeric::Numeric::Float(_)))
                | (Affinity::Text, v @ ValueRef::Text(_)) => {
                    let st = SerialType::from(v);
                    (varint_len(st.into()), st.size())
                }
                (Affinity::Text, ValueRef::Numeric(_)) => {
                    // Formatted int/float text serial type fits in <= 2 B varint and <= 32 B body.
                    (2usize, 32usize)
                }
                (_, v) => {
                    let st = SerialType::from(v);
                    (varint_len(st.into()).max(2), st.size().max(8))
                }
            };
            size_header = size_header
                .checked_add(st_varint)
                .ok_or(LimboError::TooBig)?;
            size_values = size_values
                .checked_add(val_bytes)
                .ok_or(LimboError::TooBig)?;
        }
        let header_size = Record::calc_header_size(size_header);
        4usize
            .checked_add(header_size)
            .and_then(|n| n.checked_add(size_values))
            .ok_or(LimboError::TooBig)
    }

    #[inline]
    fn mark_conn_write_tx(&self) {
        if matches!(
            self.conn.get_tx_state(),
            crate::TransactionState::None | crate::TransactionState::Read
        ) {
            self.conn.set_tx_state(crate::TransactionState::Write {
                schema_did_change: false,
            });
        }
    }

    /// Validates `NOT NULL`, applies column affinities, and appends one SQLite 3 record directly
    /// into `self.packed` as `[u32 len][record bytes]` with zero per-row heap allocations on the
    /// common type-matched path.
    pub fn push_borrowed_refs(&mut self, fields: &[ValueRef<'_>]) -> Result<usize> {
        use crate::storage::sqlite3_ondisk::{varint_len, write_varint};
        use crate::types::{Record, SerialType};

        if fields.len() != self.input_width {
            return Err(LimboError::InvalidArgument(format!(
                "COPY column count mismatch: expected {}, got {}",
                self.input_width,
                fields.len()
            )));
        }

        // Track whether each table column comes directly from `fields`/`default_value` or from an
        // affinity-converted entry in `self.scratch_owned`.
        self.scratch_owned.clear();
        let mut sources: smallvec::SmallVec<[i32; 16]> = smallvec::SmallVec::new();
        // Encoding: >= 0 => index into `fields`, -1 => omitted `default_value`, <= -2 => index `(-s - 2)` into `scratch_owned`.
        for col in &self.columns {
            if col.is_rowid_alias {
                sources.push(-1);
                continue;
            }
            let (raw_ref, base_tag): (ValueRef<'_>, i32) = match col.input_idx {
                Some(idx) => {
                    let v = *fields.get(idx).ok_or_else(|| {
                        LimboError::InternalError("fresh copy input field out of range".into())
                    })?;
                    let tag = i32::try_from(idx).map_err(|_| LimboError::IntegerOverflow)?;
                    (v, tag)
                }
                None => (col.default_value.as_value_ref(), -1),
            };
            if matches!(raw_ref, ValueRef::Null) {
                if col.notnull {
                    return Err(LimboError::Constraint(format!(
                        "NOT NULL constraint failed: {}.{}",
                        self.table_name, col.name
                    )));
                }
                sources.push(base_tag);
                continue;
            }
            let needs_affinity = !matches!(
                (col.affinity, raw_ref),
                (Affinity::Blob, _)
                    | (
                        Affinity::Integer | Affinity::Numeric,
                        ValueRef::Numeric(crate::numeric::Numeric::Integer(_)),
                    )
                    | (
                        Affinity::Real,
                        ValueRef::Numeric(crate::numeric::Numeric::Float(_)),
                    )
                    | (Affinity::Text, ValueRef::Text(_))
            );
            if needs_affinity {
                let mut owned = raw_ref.to_owned().map_err(|_| LimboError::OutOfMemory)?;
                apply_affinity_value(&mut owned, col.affinity, self.conn.fp_digits());
                if matches!(owned, Value::Null) && col.notnull {
                    return Err(LimboError::Constraint(format!(
                        "NOT NULL constraint failed: {}.{}",
                        self.table_name, col.name
                    )));
                }
                let slot = self.scratch_owned.len();
                self.scratch_owned.push(owned);
                let enc = i32::try_from(slot)
                    .ok()
                    .and_then(|s| s.checked_add(2))
                    .and_then(|s| s.checked_neg())
                    .ok_or(LimboError::IntegerOverflow)?;
                sources.push(enc);
            } else {
                sources.push(base_tag);
            }
        }

        // Sizing pass.
        let mut size_header = 0usize;
        let mut size_values = 0usize;
        for (col_idx, &tag) in sources.iter().enumerate() {
            let vref =
                Self::resolve_source_ref(&self.columns, &self.scratch_owned, col_idx, tag, fields)?;
            let st = SerialType::from(vref);
            size_header = size_header
                .checked_add(varint_len(st.into()))
                .ok_or(LimboError::TooBig)?;
            size_values = size_values
                .checked_add(st.size())
                .ok_or(LimboError::TooBig)?;
        }
        let header_size = Record::calc_header_size(size_header);
        let record_len = header_size
            .checked_add(size_values)
            .ok_or(LimboError::TooBig)?;
        let record_len_u32 = u32::try_from(record_len).map_err(|_| LimboError::TooBig)?;
        let entry_bytes = 4usize.checked_add(record_len).ok_or(LimboError::TooBig)?;
        self.packed
            .try_reserve_exact(entry_bytes)
            .map_err(|_| LimboError::OutOfMemory)?;
        let start = self.packed.len();
        self.packed.extend_from_slice(&record_len_u32.to_le_bytes());
        let rec_start = self.packed.len();
        let new_len = rec_start
            .checked_add(record_len)
            .ok_or(LimboError::TooBig)?;
        self.packed.resize(new_len, 0u8);

        let mut header_pos = {
            let hdr_slice = self
                .packed
                .get_mut(
                    rec_start
                        ..rec_start
                            .checked_add(header_size)
                            .ok_or(LimboError::TooBig)?,
                )
                .ok_or_else(|| LimboError::InternalError("fresh copy header slice".into()))?;
            write_varint(
                hdr_slice,
                u64::try_from(header_size).map_err(|_| LimboError::TooBig)?,
            )
        };
        let mut value_pos = header_size;
        for (col_idx, &tag) in sources.iter().enumerate() {
            let vref =
                Self::resolve_source_ref(&self.columns, &self.scratch_owned, col_idx, tag, fields)?;
            let st = SerialType::from(vref);
            let h_start = rec_start
                .checked_add(header_pos)
                .ok_or(LimboError::TooBig)?;
            let h_end = rec_start
                .checked_add(header_size)
                .ok_or(LimboError::TooBig)?;
            let h_slice = self
                .packed
                .get_mut(h_start..h_end)
                .ok_or_else(|| LimboError::InternalError("fresh copy st slice".into()))?;
            let wn = write_varint(h_slice, st.into());
            header_pos = header_pos.checked_add(wn).ok_or(LimboError::TooBig)?;

            let v_len = st.size();
            if v_len > 0 {
                let v_start = rec_start.checked_add(value_pos).ok_or(LimboError::TooBig)?;
                let v_end = v_start.checked_add(v_len).ok_or(LimboError::TooBig)?;
                let v_slice = self
                    .packed
                    .get_mut(v_start..v_end)
                    .ok_or_else(|| LimboError::InternalError("fresh copy val slice".into()))?;
                write_serial_value(v_slice, vref, st)?;
                value_pos = value_pos.checked_add(v_len).ok_or(LimboError::TooBig)?;
            }
        }
        let _ = start;
        self.row_count = self
            .row_count
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        self.total_rows = self
            .total_rows
            .checked_add(1)
            .ok_or(LimboError::IntegerOverflow)?;
        Ok(self.packed.capacity())
    }

    /// Convenience wrapper accepting owned [`Value`] slices (CSV, BINARY, or escaped TEXT rows).
    pub fn push_owned_row(&mut self, values: &[Value]) -> Result<usize> {
        let mut refs: smallvec::SmallVec<[ValueRef<'_>; 16]> = smallvec::SmallVec::new();
        for v in values {
            refs.push(v.as_value_ref());
        }
        self.push_borrowed_refs(&refs)
    }

    #[inline]
    fn resolve_source_ref<'a>(
        columns: &'a [BulkColumnSpec],
        scratch_owned: &'a [Value],
        col_idx: usize,
        tag: i32,
        fields: &'a [ValueRef<'a>],
    ) -> Result<ValueRef<'a>> {
        if tag >= 0 {
            let idx = usize::try_from(tag).map_err(|_| LimboError::IntegerOverflow)?;
            fields
                .get(idx)
                .copied()
                .ok_or_else(|| LimboError::InternalError("fresh copy field ref missing".into()))
        } else if tag == -1 {
            let col = columns
                .get(col_idx)
                .ok_or_else(|| LimboError::InternalError("fresh copy col spec missing".into()))?;
            if col.is_rowid_alias {
                Ok(ValueRef::Null)
            } else {
                Ok(col.default_value.as_value_ref())
            }
        } else {
            let slot = usize::try_from(
                tag.checked_neg()
                    .and_then(|n| n.checked_sub(2))
                    .ok_or(LimboError::IntegerOverflow)?,
            )
            .map_err(|_| LimboError::IntegerOverflow)?;
            scratch_owned
                .get(slot)
                .map(AsValueRef::as_value_ref)
                .ok_or_else(|| LimboError::InternalError("fresh copy owned slot missing".into()))
        }
    }

    /// Checks whether any buffered record in `self.packed` exceeds inline B-link capacity and
    /// therefore requires overflow chunk storage.
    fn packed_has_overflow(&self) -> Result<bool> {
        let mut pos = 0usize;
        let sample_key = [0u8; 8];
        while pos < self.packed.len() {
            let len_end = pos.checked_add(4).ok_or(LimboError::IntegerOverflow)?;
            let len_bytes: [u8; 4] = self
                .packed
                .get(pos..len_end)
                .and_then(|s| s.try_into().ok())
                .ok_or_else(|| LimboError::Corrupt("fresh copy packed entry truncated".into()))?;
            let rec_len = usize::try_from(u32::from_le_bytes(len_bytes))
                .map_err(|_| LimboError::IntegerOverflow)?;
            let rec_end = len_end
                .checked_add(rec_len)
                .ok_or(LimboError::IntegerOverflow)?;
            let rec = self.packed.get(len_end..rec_end).ok_or_else(|| {
                LimboError::Corrupt("fresh copy packed record out of bounds".into())
            })?;
            if crate::storage::versioned::overflow::continues(&sample_key, rec) {
                return Ok(true);
            }
            pos = rec_end;
        }
        Ok(false)
    }

    /// Streams the currently buffered wave (`<= wave_cap`) directly into an active bottom-up
    /// `OwnedFreshTreeSession` so multi-wave streams (e.g. 1M-row `pgbench_accounts`) stay bounded
    /// to `<= wave_cap` transient session heap while still publishing one atomic fresh tree.
    /// Falls back cleanly to live leaf-batched writes if a wave contains overflow rows or a
    /// concurrent writer conflicts.
    pub fn flush_wave(&mut self) -> Result<u64> {
        use crate::storage::versioned::{blink::Descender, cursor::rowid_key, switch::Reading};

        if self.row_count == 0 {
            return Ok(0);
        }
        if !self.spilled_to_live && !self.packed_has_overflow()? {
            if let Some(switch) = self.conn.main_versioned() {
                if !switch.is_speculative() {
                    if self.owned_fresh.is_none() {
                        let gen = switch.pinned_generation();
                        self.check_schema_current(&gen)?;
                        let pager = self.conn.get_pager();
                        let _write_guard = switch.cursor(self.root_page, None, pager)?;
                        self.mark_conn_write_tx();
                        if let Reading::Txn(shared_txn) = switch.reading(false)? {
                            let mut guard = shared_txn.lock();
                            if let Some(txn) = guard.as_mut() {
                                txn.schema_seen_by(self.schema_seen);
                                self.check_schema_current(&gen)?;
                                if let Ok(session) =
                                    gen.db.v.begin_owned_fresh_tree_build(txn, self.tree)
                                {
                                    self.owned_fresh = Some((Arc::clone(&gen), session));
                                }
                            }
                        }
                    }
                    let (schema_gen, schema_seen) = (self.schema_gen, self.schema_seen);
                    if let Some((gen, session)) = self.owned_fresh.as_mut() {
                        if gen.gen_id != schema_gen || gen.db.v.catalog_changed_at() > schema_seen {
                            session.abort(&gen.db.v);
                            self.owned_fresh = None;
                            self.packed = Vec::new();
                            self.row_count = 0;
                            return Err(LimboError::SchemaConflict);
                        }
                        let mut pos = 0usize;
                        let mut last_pages = session.allocated_page_count();
                        while pos < self.packed.len() {
                            let cur_pages = session.allocated_page_count();
                            if cur_pages != last_pages {
                                last_pages = cur_pages;
                                if self.conn.is_interrupted() {
                                    session.abort(&gen.db.v);
                                    self.owned_fresh = None;
                                    self.packed = Vec::new();
                                    self.row_count = 0;
                                    return Err(LimboError::Interrupt);
                                }
                            }
                            let len_end = pos.checked_add(4).ok_or(LimboError::IntegerOverflow)?;
                            let len_bytes: [u8; 4] = self
                                .packed
                                .get(pos..len_end)
                                .and_then(|s| s.try_into().ok())
                                .ok_or_else(|| {
                                    LimboError::Corrupt("fresh copy packed header truncated".into())
                                })?;
                            let rec_len = usize::try_from(u32::from_le_bytes(len_bytes))
                                .map_err(|_| LimboError::IntegerOverflow)?;
                            let rec_end = len_end
                                .checked_add(rec_len)
                                .ok_or(LimboError::IntegerOverflow)?;
                            let rec = self.packed.get(len_end..rec_end).ok_or_else(|| {
                                LimboError::Corrupt("fresh copy packed record truncated".into())
                            })?;
                            let key = rowid_key(self.next_rowid);
                            if let Err(err) = session.push(&gen.db.v, &key, rec) {
                                self.owned_fresh = None;
                                self.packed = Vec::new();
                                self.row_count = 0;
                                return Err(err);
                            }
                            self.next_rowid = self
                                .next_rowid
                                .checked_add(1)
                                .ok_or(LimboError::IntegerOverflow)?;
                            pos = rec_end;
                        }
                        let flushed = self.row_count;
                        self.packed = Vec::new();
                        self.row_count = 0;
                        self.conn.record_bulk_insert_fast_path_run();
                        return Ok(flushed);
                    }
                }
            }
        }

        // Overflow row mid-stream after an earlier fresh wave: demote the already-built fresh
        // pages into live MVCC writes on the same transaction before spilling this wave live.
        if let Some((gen, session)) = self.owned_fresh.take() {
            if let Some(switch) = self.conn.main_versioned() {
                if let Reading::Txn(shared_txn) = switch.reading(false)? {
                    let mut guard = shared_txn.lock();
                    let Some(txn) = guard.as_mut() else {
                        let mut session = session;
                        session.abort(&gen.db.v);
                        return Err(LimboError::TxError(
                            "versioned storage: no transaction for fresh copy demotion".into(),
                        ));
                    };
                    txn.schema_seen_by(self.schema_seen);
                    if let Err(err) = self.check_schema_current(&gen) {
                        let mut session = session;
                        session.abort(&gen.db.v);
                        return Err(err);
                    }
                    let prior_max = self.next_rowid.saturating_sub(1);
                    if prior_max > 0 {
                        gen.db.v.observe_rowid_for_txn(txn, self.tree, prior_max)?;
                    }
                    let _ = session.finish_and_stage(&gen.db.v, txn)?;
                    let mut d = Descender::new();
                    gen.db.v.demote_staged_fresh_trees(&mut d, txn)?;
                }
            }
        }

        self.flush_live_wave()
    }

    /// Spills currently buffered records directly into live leaf-batched storage when a concurrent
    /// writer mutated the target tree or a multi-wave stream encountered an overflow row.
    pub fn flush_live_wave(&mut self) -> Result<u64> {
        use crate::storage::versioned::cursor::rowid_key;

        if self.row_count == 0 {
            return Ok(0);
        }
        let Some(switch) = self.conn.main_versioned() else {
            return Err(LimboError::InternalError(
                "fresh copy missing versioned switch".into(),
            ));
        };
        let gen = switch.pinned_generation();
        self.check_schema_current(&gen)?;
        let pager = self.conn.get_pager();
        let mut cursor = switch.cursor(self.root_page, None, pager)?;
        switch.constrain_txn_schema_seen(self.schema_seen);
        self.check_schema_current(&gen)?;
        self.mark_conn_write_tx();
        let count_usize =
            usize::try_from(self.row_count).map_err(|_| LimboError::IntegerOverflow)?;
        let count_i64 = i64::try_from(self.row_count).map_err(|_| LimboError::IntegerOverflow)?;
        let Some(base_max) = cursor.next_rowid_block(count_usize)? else {
            return Err(LimboError::InternalError(
                "fresh copy rowid allocation exhausted".into(),
            ));
        };
        let first_rowid = base_max.checked_add(1).ok_or(LimboError::IntegerOverflow)?;
        let max_rowid = base_max
            .checked_add(count_i64)
            .ok_or(LimboError::IntegerOverflow)?;

        let mut pos = 0usize;
        let mut next_rowid = first_rowid;
        let mut keys: Vec<[u8; 8]> = Vec::new();
        let mut spans: Vec<(usize, usize)> = Vec::new();
        let chunk_cap = LEAF_BATCH_ROWS;
        keys.try_reserve_exact(chunk_cap)
            .map_err(|_| LimboError::OutOfMemory)?;
        spans
            .try_reserve_exact(chunk_cap)
            .map_err(|_| LimboError::OutOfMemory)?;

        let mut first_chunk = true;
        while pos < self.packed.len() {
            keys.clear();
            spans.clear();
            while pos < self.packed.len() && keys.len() < chunk_cap {
                let len_end = pos.checked_add(4).ok_or(LimboError::IntegerOverflow)?;
                let len_bytes: [u8; 4] = self
                    .packed
                    .get(pos..len_end)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| {
                        LimboError::Corrupt("fresh copy packed entry truncated".into())
                    })?;
                let rec_len = usize::try_from(u32::from_le_bytes(len_bytes))
                    .map_err(|_| LimboError::IntegerOverflow)?;
                let rec_end = len_end
                    .checked_add(rec_len)
                    .ok_or(LimboError::IntegerOverflow)?;
                if rec_end > self.packed.len() {
                    return Err(LimboError::Corrupt(
                        "fresh copy packed record out of bounds".into(),
                    ));
                }
                keys.push(rowid_key(next_rowid));
                spans.push((len_end, rec_end));
                next_rowid = next_rowid
                    .checked_add(1)
                    .ok_or(LimboError::IntegerOverflow)?;
                pos = rec_end;
            }
            let mut pairs: [(&[u8], &[u8]); LEAF_BATCH_ROWS] = [(&[], &[]); LEAF_BATCH_ROWS];
            let count = keys.len();
            for (slot, (k, &(s, e))) in pairs.iter_mut().zip(keys.iter().zip(spans.iter())) {
                let v = self
                    .packed
                    .get(s..e)
                    .ok_or_else(|| LimboError::Corrupt("fresh copy span invalid".into()))?;
                *slot = (k.as_slice(), v);
            }
            let pair_slice = pairs
                .get(..count)
                .ok_or_else(|| LimboError::InternalError("fresh copy pair slice".into()))?;
            let observe = if first_chunk { Some(max_rowid) } else { None };
            first_chunk = false;
            match cursor.insert_sorted_fresh_rowid_batch(pair_slice, observe)? {
                crate::storage::versioned::version::BatchInsertOutcome::AllInserted => {}
                crate::storage::versioned::version::BatchInsertOutcome::ConflictAt { .. } => {
                    return Err(LimboError::Constraint(format!(
                        "UNIQUE constraint failed: {}.rowid",
                        self.table_name
                    )));
                }
            }
        }

        let flushed = self.row_count;
        self.packed = Vec::new();
        self.row_count = 0;
        self.spilled_to_live = true;
        self.conn.record_bulk_insert_fast_path_run();
        Ok(flushed)
    }

    /// Finalizes the COPY stream: finishes the streaming `OwnedFreshTreeSession` if multi-wave,
    /// builds the table in one shot via `Database::begin_fresh_tree_build` (supporting overflow)
    /// when single-wave and empty, or flushes the final live wave otherwise.
    pub fn finish(mut self) -> Result<u64> {
        use crate::storage::versioned::{blink::Descender, cursor::rowid_key, switch::Reading};

        if self.total_rows == 0 {
            self.conn.set_changes(0);
            return Ok(0);
        }

        if self.owned_fresh.is_some() {
            if self.row_count > 0 {
                let _ = self.flush_wave()?;
            }
            if let Some((gen, session)) = self.owned_fresh.take() {
                let Some(switch) = self.conn.main_versioned() else {
                    let mut session = session;
                    session.abort(&gen.db.v);
                    return Err(LimboError::InternalError(
                        "fresh copy missing versioned switch".into(),
                    ));
                };
                if let Reading::Txn(shared_txn) = switch.reading(false)? {
                    let mut guard = shared_txn.lock();
                    let Some(txn) = guard.as_mut() else {
                        let mut session = session;
                        session.abort(&gen.db.v);
                        return Err(LimboError::TxError(
                            "versioned storage: no transaction for fresh copy".into(),
                        ));
                    };
                    txn.schema_seen_by(self.schema_seen);
                    if let Err(err) = self.check_schema_current(&gen) {
                        let mut session = session;
                        session.abort(&gen.db.v);
                        return Err(err);
                    }
                    let max_rowid =
                        i64::try_from(self.total_rows).map_err(|_| LimboError::IntegerOverflow)?;
                    gen.db.v.observe_rowid_for_txn(txn, self.tree, max_rowid)?;
                    let _summary = session.finish_and_stage(&gen.db.v, txn)?;
                    self.mark_conn_write_tx();
                    self.conn.set_changes(max_rowid);
                    return Ok(self.total_rows);
                }
                let mut session = session;
                session.abort(&gen.db.v);
                return Err(LimboError::TxError(
                    "versioned storage: missing transaction for fresh copy finish".into(),
                ));
            }
            let total = i64::try_from(self.total_rows).map_err(|_| LimboError::IntegerOverflow)?;
            self.conn.set_changes(total);
            return Ok(self.total_rows);
        }

        if self.row_count == 0 {
            let total = i64::try_from(self.total_rows).map_err(|_| LimboError::IntegerOverflow)?;
            self.conn.set_changes(total);
            return Ok(self.total_rows);
        }

        if !self.spilled_to_live {
            if let Some(switch) = self.conn.main_versioned() {
                if !switch.is_speculative() {
                    let gen = switch.pinned_generation();
                    self.check_schema_current(&gen)?;
                    let pager = self.conn.get_pager();
                    let _write_guard = switch.cursor(self.root_page, None, pager)?;
                    let db = &gen.db;
                    if let Reading::Txn(shared_txn) = switch.reading(false)? {
                        let built = {
                            let mut guard = shared_txn.lock();
                            let Some(txn) = guard.as_mut() else {
                                return Err(LimboError::TxError(
                                    "versioned storage: no transaction for fresh copy".into(),
                                ));
                            };
                            txn.schema_seen_by(self.schema_seen);
                            self.check_schema_current(&gen)?;
                            match db.begin_fresh_tree_build(txn, self.tree) {
                                Ok(mut session) => {
                                    let mut d = Descender::new();
                                    let mut pos = 0usize;
                                    let mut rowid = 1i64;
                                    let mut last_pages = 0usize;
                                    while pos < self.packed.len() {
                                        let cur_pages = session.allocated_page_count();
                                        if cur_pages != last_pages {
                                            last_pages = cur_pages;
                                            if self.conn.is_interrupted() {
                                                let _ = session.abort(&mut d, txn);
                                                return Err(LimboError::Interrupt);
                                            }
                                        }
                                        let len_end = pos
                                            .checked_add(4)
                                            .ok_or(LimboError::IntegerOverflow)?;
                                        let len_bytes: [u8; 4] = self
                                            .packed
                                            .get(pos..len_end)
                                            .and_then(|s| s.try_into().ok())
                                            .ok_or_else(|| {
                                                LimboError::Corrupt(
                                                    "fresh copy packed header truncated".into(),
                                                )
                                            })?;
                                        let rec_len =
                                            usize::try_from(u32::from_le_bytes(len_bytes))
                                                .map_err(|_| LimboError::IntegerOverflow)?;
                                        let rec_end = len_end
                                            .checked_add(rec_len)
                                            .ok_or(LimboError::IntegerOverflow)?;
                                        let rec =
                                            self.packed.get(len_end..rec_end).ok_or_else(|| {
                                                LimboError::Corrupt(
                                                    "fresh copy packed record truncated".into(),
                                                )
                                            })?;
                                        let key = rowid_key(rowid);
                                        session.push(&mut d, txn, &key, rec)?;
                                        rowid = rowid
                                            .checked_add(1)
                                            .ok_or(LimboError::IntegerOverflow)?;
                                        pos = rec_end;
                                    }
                                    let max_rowid = i64::try_from(self.row_count)
                                        .map_err(|_| LimboError::IntegerOverflow)?;
                                    db.v.observe_rowid_for_txn(txn, self.tree, max_rowid)?;
                                    let _summary = session.finish_and_stage(txn)?;
                                    true
                                }
                                Err(_) => false,
                            }
                        };
                        if built {
                            self.packed = Vec::new();
                            self.mark_conn_write_tx();
                            self.conn.record_bulk_insert_fast_path_run();
                            let total = i64::try_from(self.total_rows)
                                .map_err(|_| LimboError::IntegerOverflow)?;
                            self.conn.set_changes(total);
                            return Ok(self.total_rows);
                        }
                    }
                }
            }
        }

        let _ = self.flush_live_wave()?;
        let total = i64::try_from(self.total_rows).map_err(|_| LimboError::IntegerOverflow)?;
        self.conn.set_changes(total);
        Ok(self.total_rows)
    }
}

#[inline]
fn write_serial_value(
    dst: &mut [u8],
    value: ValueRef<'_>,
    st: crate::types::SerialType,
) -> Result<()> {
    use crate::numeric::Numeric;
    use crate::types::SerialTypeKind;

    match (st.kind(), value) {
        (SerialTypeKind::Null | SerialTypeKind::ConstInt0 | SerialTypeKind::ConstInt1, _) => Ok(()),
        (SerialTypeKind::I8, ValueRef::Numeric(Numeric::Integer(v))) => {
            let slot = dst
                .first_mut()
                .ok_or_else(|| LimboError::InternalError("serial i8 dst".into()))?;
            let b = v.to_be_bytes();
            *slot = *b
                .get(7)
                .ok_or_else(|| LimboError::InternalError("serial i8 src".into()))?;
            Ok(())
        }
        (SerialTypeKind::I16, ValueRef::Numeric(Numeric::Integer(v))) => {
            let b = v.to_be_bytes();
            let src = b
                .get(6..8)
                .ok_or_else(|| LimboError::InternalError("serial i16 src".into()))?;
            dst.copy_from_slice(src);
            Ok(())
        }
        (SerialTypeKind::I24, ValueRef::Numeric(Numeric::Integer(v))) => {
            let b = v.to_be_bytes();
            let src = b
                .get(5..8)
                .ok_or_else(|| LimboError::InternalError("serial i24 src".into()))?;
            dst.copy_from_slice(src);
            Ok(())
        }
        (SerialTypeKind::I32, ValueRef::Numeric(Numeric::Integer(v))) => {
            let b = v.to_be_bytes();
            let src = b
                .get(4..8)
                .ok_or_else(|| LimboError::InternalError("serial i32 src".into()))?;
            dst.copy_from_slice(src);
            Ok(())
        }
        (SerialTypeKind::I48, ValueRef::Numeric(Numeric::Integer(v))) => {
            let b = v.to_be_bytes();
            let src = b
                .get(2..8)
                .ok_or_else(|| LimboError::InternalError("serial i48 src".into()))?;
            dst.copy_from_slice(src);
            Ok(())
        }
        (SerialTypeKind::I64, ValueRef::Numeric(Numeric::Integer(v))) => {
            dst.copy_from_slice(&v.to_be_bytes());
            Ok(())
        }
        (SerialTypeKind::F64, ValueRef::Numeric(Numeric::Float(v))) => {
            dst.copy_from_slice(&f64::from(v).to_be_bytes());
            Ok(())
        }
        (SerialTypeKind::Text, ValueRef::Text(t)) => {
            dst.copy_from_slice(t.as_str().as_bytes());
            Ok(())
        }
        (SerialTypeKind::Blob, ValueRef::Blob(b)) => {
            dst.copy_from_slice(b);
            Ok(())
        }
        _ => Err(LimboError::InternalError(
            "fresh copy serial type mismatch".into(),
        )),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn slab_bytes_canonicalizes_empty_text_and_blob_across_retire_and_compact() {
        let mut row = SlabRow::default();
        row.push_ref(ValueRef::Text(TextRef::new("hello", TextSubtype::Text)))
            .unwrap();
        row.push_ref(ValueRef::Text(TextRef::new("", TextSubtype::Json)))
            .unwrap();
        row.push_ref(ValueRef::Blob(b"abcde")).unwrap();
        row.push_ref(ValueRef::Blob(&[])).unwrap();

        // Empty slots are canonicalized at start=0, len=0 with subtype preserved.
        assert!(matches!(
            row.vals[1],
            SlabValue::Text {
                start: 0,
                len: 0,
                subtype: TextSubtype::Json
            }
        ));
        assert!(matches!(row.vals[3], SlabValue::Blob { start: 0, len: 0 }));

        // Overwriting column 0 with shorter text / multi-byte UTF-8 / NULL must never corrupt
        // the sibling empty TEXT or its subtype, nor empty BLOB.
        for next in ["xy", "ééé", "p"] {
            row.set_ref(0, ValueRef::Text(TextRef::new(next, TextSubtype::Text)))
                .unwrap();
            assert_eq!(
                row.get_ref(1),
                Some(ValueRef::Text(TextRef::new("", TextSubtype::Json)))
            );
        }
        row.set_ref(0, ValueRef::Null).unwrap();
        assert_eq!(
            row.get_ref(1),
            Some(ValueRef::Text(TextRef::new("", TextSubtype::Json)))
        );

        row.set_ref(2, ValueRef::Blob(b"x")).unwrap();
        assert_eq!(row.get_ref(3), Some(ValueRef::Blob(&[])));
        row.set_ref(2, ValueRef::Null).unwrap();
        assert_eq!(row.get_ref(3), Some(ValueRef::Blob(&[])));
    }

    #[test]
    fn conflict_tracked_slab_push_methods_enforce_2x_compaction_bound() {
        const PAYLOAD: usize = 4096;
        let big_text = "x".repeat(PAYLOAD);
        let big_blob = vec![b'B'; PAYLOAD];
        let tracked_cols = [0usize, 1usize];

        // Path 3 DO UPDATE (`push_from_slabs`): anchor row 0 keeps 1 live TEXT + 1 live BLOB,
        // while rows 1..=64 push `PAYLOAD` then retire to `Null`.
        let mut tracked = ConflictTrackedSlab::default();
        let mut old_row = SlabRow::default();
        old_row.push_ref(ValueRef::Null).unwrap();
        old_row.push_ref(ValueRef::Null).unwrap();
        let mut live_row = SlabRow::default();
        live_row
            .push_ref(ValueRef::Text(TextRef::new(&big_text, TextSubtype::Text)))
            .unwrap();
        live_row.push_ref(ValueRef::Blob(&big_blob)).unwrap();

        tracked
            .push_from_slabs(0, &old_row, &live_row, &tracked_cols)
            .unwrap();
        let mut null_row = SlabRow::default();
        null_row.push_ref(ValueRef::Null).unwrap();
        null_row.push_ref(ValueRef::Null).unwrap();

        for i in 1..=64i64 {
            let ti = tracked
                .push_from_slabs(i, &old_row, &live_row, &tracked_cols)
                .unwrap();
            assert!(
                tracked.bytes.text.len() <= 4 * PAYLOAD,
                "push_from_slabs text arena grew unbounded at row {i}: {}",
                tracked.bytes.text.len()
            );
            assert!(
                tracked.bytes.blobs.len() <= 4 * PAYLOAD,
                "push_from_slabs blob arena grew unbounded at row {i}: {}",
                tracked.bytes.blobs.len()
            );
            tracked
                .update_live_from_slab(ti, &null_row, &tracked_cols)
                .unwrap();
        }
        assert_eq!(tracked.bytes.live_text_bytes, PAYLOAD);
        assert_eq!(tracked.bytes.live_blob_bytes, PAYLOAD);

        // Path 3 OR REPLACE (`push_from_slab_old_and_slice_live`): same invariant for slice path.
        let mut tracked_replace = ConflictTrackedSlab::default();
        let live_slice = [
            Value::from_text(big_text.clone()),
            Value::from_blob(big_blob.clone()),
        ];
        let null_slice = [Value::Null, Value::Null];
        tracked_replace
            .push_from_slab_old_and_slice_live(0, &old_row, &live_slice, &tracked_cols)
            .unwrap();
        for i in 1..=64i64 {
            let ti = tracked_replace
                .push_from_slab_old_and_slice_live(i, &old_row, &live_slice, &tracked_cols)
                .unwrap();
            assert!(
                tracked_replace.bytes.text.len() <= 4 * PAYLOAD,
                "push_from_slab_old_and_slice_live text arena grew unbounded at row {i}: {}",
                tracked_replace.bytes.text.len()
            );
            assert!(
                tracked_replace.bytes.blobs.len() <= 4 * PAYLOAD,
                "push_from_slab_old_and_slice_live blob arena grew unbounded at row {i}: {}",
                tracked_replace.bytes.blobs.len()
            );
            tracked_replace
                .update_live_from_slice(ti, &null_slice, &tracked_cols)
                .unwrap();
        }
        assert_eq!(tracked_replace.bytes.live_text_bytes, PAYLOAD);
        assert_eq!(tracked_replace.bytes.live_blob_bytes, PAYLOAD);
    }

    /// AC-NS.2.1: K0 `ON CONFLICT` bulk insert on versioned storage when the table already holds
    /// `rowid = i64::MAX` must route to random unused rowids instead of overwriting rows `1..N`
    /// and diverging from the UNIQUE index.
    #[test]
    fn k0_on_conflict_batch_after_max_rowid_preserves_existing_rows_and_unique_index() {
        use crate::io::MemoryIO;
        use crate::storage::versioned::memory::Capped;
        use crate::sync::Arc;
        use crate::types::Value;
        use crate::{ConnectOpts, Database, SqliteDialect};

        let budget = Arc::new(Capped::new(256 * 1024 * 1024));
        let db = Database::open_file(
            Arc::new(MemoryIO::new()),
            ":memory:",
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(budget),
            )
            .unwrap();

        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT UNIQUE, v TEXT)")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (1,'a','keep-1'),(2,'b','keep-2')")
            .unwrap();
        conn.execute("INSERT INTO t VALUES (9223372036854775807,'z','max')")
            .unwrap();

        let mut sql = String::from("INSERT INTO t(k, v) VALUES ");
        for i in 0..64 {
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("('n{i:02}','new-{i:02}')"));
        }
        sql.push_str(" ON CONFLICT(k) DO NOTHING");
        conn.execute(sql).unwrap();

        // Follow-up DO UPDATE batch with both fresh and conflicting keys must also stay sound.
        let mut upsert_sql = String::from("INSERT INTO t(k, v) VALUES ('a','updated-a')");
        for i in 0..16 {
            upsert_sql.push_str(&format!(",('u{i:02}','up-{i:02}')"));
        }
        upsert_sql.push_str(" ON CONFLICT(k) DO UPDATE SET v = excluded.v");
        conn.execute(upsert_sql).unwrap();

        let kept = conn
            .prepare("SELECT id, k, v FROM t WHERE id IN (1, 2) ORDER BY id")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            kept,
            vec![
                vec![
                    Value::from_i64(1),
                    Value::build_text("a"),
                    Value::build_text("updated-a"),
                ],
                vec![
                    Value::from_i64(2),
                    Value::build_text("b"),
                    Value::build_text("keep-2"),
                ],
            ],
            "existing rows 1 and 2 must not be overwritten after rowid = i64::MAX"
        );

        let via_index_a = conn
            .prepare("SELECT id, v FROM t WHERE k = 'a'")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            via_index_a,
            vec![vec![Value::from_i64(1), Value::build_text("updated-a")]]
        );
        let via_index_b = conn
            .prepare("SELECT id, v FROM t WHERE k = 'b'")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            via_index_b,
            vec![vec![Value::from_i64(2), Value::build_text("keep-2")]]
        );

        let counts = conn
            .prepare("SELECT count(*), count(DISTINCT id) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(counts, vec![vec![Value::from_i64(83), Value::from_i64(83)]]);

        let integrity = conn
            .prepare("PRAGMA integrity_check")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(integrity, vec![vec![Value::build_text("ok")]]);
    }

    /// AC-NS.2.1: Concurrent K0 `ON CONFLICT` block-reservation batches across multiple writer
    /// threads assign strictly disjoint rowids with zero lost rows and an intact UNIQUE index.
    #[test]
    fn concurrent_k0_block_reservation_batches_assign_disjoint_rowids_with_zero_lost_rows() {
        use crate::io::MemoryIO;
        use crate::storage::versioned::memory::Capped;
        use crate::sync::Arc;
        use crate::types::Value;
        use crate::{ConnectOpts, Database, SqliteDialect};
        use std::sync::Barrier;

        const THREADS: usize = 8;
        const BATCHES_PER_THREAD: usize = 4;
        const ROWS_PER_BATCH: usize = 32;
        let expected_rows = i64::try_from(THREADS * BATCHES_PER_THREAD * ROWS_PER_BATCH).unwrap();

        let budget = Arc::new(Capped::new(256 * 1024 * 1024));
        let db = Database::open_file(
            Arc::new(MemoryIO::new()),
            ":memory:",
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let setup = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(budget.clone()),
            )
            .unwrap();
        setup
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT UNIQUE, v TEXT)")
            .unwrap();

        let barrier = Arc::new(Barrier::new(THREADS));
        let mut handles = Vec::with_capacity(THREADS);
        for tid in 0..THREADS {
            let db = Arc::clone(&db);
            let budget = Arc::clone(&budget);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let conn = db
                    .connect(
                        ConnectOpts::new()
                            .with_versioned_storage()
                            .with_memory(budget),
                    )
                    .unwrap();
                barrier.wait();
                for batch in 0..BATCHES_PER_THREAD {
                    let mut sql = String::from("INSERT INTO t(k, v) VALUES ");
                    for row in 0..ROWS_PER_BATCH {
                        if row > 0 {
                            sql.push(',');
                        }
                        sql.push_str(&format!(
                            "('t{tid}_b{batch}_r{row:02}','v{tid}_{batch}_{row}')"
                        ));
                    }
                    sql.push_str(" ON CONFLICT(k) DO NOTHING");
                    loop {
                        match conn.execute(sql.as_str()) {
                            Ok(()) => break,
                            Err(LimboError::SerializationFailure | LimboError::Busy) => continue,
                            Err(err) => panic!("thread {tid} batch {batch} failed: {err:?}"),
                        }
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }

        let counts = setup
            .prepare("SELECT count(*), count(DISTINCT id), count(DISTINCT k) FROM t")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(
            counts,
            vec![vec![
                Value::from_i64(expected_rows),
                Value::from_i64(expected_rows),
                Value::from_i64(expected_rows),
            ]]
        );

        let sample = setup
            .prepare("SELECT v FROM t WHERE k = 't7_b3_r31'")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(sample, vec![vec![Value::build_text("v7_3_31")]]);

        let integrity = setup
            .prepare("PRAGMA integrity_check")
            .unwrap()
            .run_collect_rows()
            .unwrap();
        assert_eq!(integrity, vec![vec![Value::build_text("ok")]]);
    }

    /// AC-NS.2.1: Single-row `ON CONFLICT` upserts (`run_rbr_fetch_max_rowid`) reserve disjoint
    /// rowids via `next_rowid_block` across concurrent writers AND cleanly route to random rowid
    /// assignment at the `i64::MAX` boundary without losing rows.
    #[test]
    fn k0_b1_on_conflict_uses_rowid_block_and_handles_i64_max_overflow() {
        use crate::io::MemoryIO;
        use crate::storage::versioned::memory::Capped;
        use crate::sync::Arc;
        use crate::types::Value;
        use crate::{ConnectOpts, Database, SqliteDialect};
        use std::sync::Barrier;

        let budget = Arc::new(Capped::new(256 * 1024 * 1024));
        let db = Database::open_file(
            Arc::new(MemoryIO::new()),
            ":memory:",
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let setup = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(budget.clone()),
            )
            .unwrap();
        setup
            .execute("CREATE TABLE t(id INTEGER PRIMARY KEY, k TEXT UNIQUE, v TEXT)")
            .unwrap();

        // Concurrent single-row ON CONFLICT upserts must assign disjoint rowids with zero lost rows.
        const THREADS: usize = 4;
        const ROWS_PER_THREAD: usize = 16;
        let barrier = Arc::new(Barrier::new(THREADS));
        let mut handles = Vec::with_capacity(THREADS);
        for tid in 0..THREADS {
            let db = Arc::clone(&db);
            let budget = Arc::clone(&budget);
            let barrier = Arc::clone(&barrier);
            handles.push(std::thread::spawn(move || {
                let conn = db
                    .connect(
                        ConnectOpts::new()
                            .with_versioned_storage()
                            .with_memory(budget),
                    )
                    .unwrap();
                barrier.wait();
                for r in 0..ROWS_PER_THREAD {
                    let sql = format!(
                        "INSERT INTO t(k, v) VALUES ('t{tid}_r{r}', 'v{tid}_{r}') ON CONFLICT(k) DO UPDATE SET v = excluded.v"
                    );
                    loop {
                        match conn.execute(sql.as_str()) {
                            Ok(()) => break,
                            Err(LimboError::SerializationFailure | LimboError::Busy) => continue,
                            Err(e) => panic!("b=1 upsert failed: {e:?}"),
                        }
                    }
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        let expected = i64::try_from(THREADS * ROWS_PER_THREAD).unwrap();
        assert_eq!(
            setup
                .prepare("SELECT count(*), count(DISTINCT id) FROM t")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![Value::from_i64(expected), Value::from_i64(expected)]]
        );

        // Seed `i64::MAX` explicitly and ensure a subsequent b=1 ON CONFLICT insert handles
        // `next_rowid_block` overflow cleanly via random rowid fallback.
        setup
            .execute(format!(
                "INSERT INTO t(id, k, v) VALUES ({}, 'at_max', 'max_val')",
                i64::MAX
            ))
            .unwrap();
        setup
            .execute("INSERT INTO t(k, v) VALUES ('after_max', 'ok') ON CONFLICT(k) DO NOTHING")
            .unwrap();
        assert_eq!(
            setup
                .prepare("SELECT count(*) FROM t")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![Value::from_i64(expected + 2)]]
        );
        assert_eq!(
            setup
                .prepare("PRAGMA integrity_check")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![Value::build_text("ok")]]
        );
    }

    /// `L3` (REV-W3-BULK-L3-GEMINI P2 #1, `T-T1.7.1`, `AC-T1.8.6`): do a 100,000-row
    /// `bulk_insert_flat_values` wave and then a one-row `bulk_insert_rows` wave on one kept
    /// program; expect its rows slot to hold no row and no buffer after each wave, so no wave's
    /// values outlive the call that handed them over.
    #[test]
    fn l3_kept_program_holds_no_rows_buffer_between_waves() {
        use crate::io::MemoryIO;
        use crate::sync::Arc;
        use crate::types::Value;
        use crate::{BulkInsertOpts, ConnectOpts, Database, SqliteDialect};

        const ROWS: i64 = 100_000;
        let db = Database::open_file(
            Arc::new(MemoryIO::new()),
            ":memory:",
            Arc::new(SqliteDialect),
        )
        .unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY, v INTEGER NOT NULL)")
            .unwrap();
        let slot_is_empty = || {
            CONNECTION_BULK
                .lock()
                .get(&conn.skipping_id())
                .and_then(|entry| entry.program.as_ref())
                .map(|program| program.rows.lock().is_none())
        };

        let values: Vec<Value> = (1..=ROWS)
            .flat_map(|id| [Value::from_i64(id), Value::from_i64(-id)])
            .collect();
        let out = conn
            .bulk_insert_flat_values("t", None, 2, values, BulkInsertOpts::default())
            .unwrap();
        assert!(out.used_fast_path);
        assert_eq!(out.rows_inserted, 100_000);
        assert_eq!(slot_is_empty(), Some(true), "after the large wave");

        let row = [vec![Value::from_i64(ROWS + 1), Value::from_i64(0)]];
        let out = conn
            .bulk_insert_rows("t", None, &row, BulkInsertOpts::default())
            .unwrap();
        assert!(out.used_fast_path);
        assert_eq!(slot_is_empty(), Some(true), "after a one-row wave");
        assert_eq!(conn.bulk_insert_program_builds(), 1);
        assert_eq!(
            conn.prepare("SELECT count(*), sum(id), sum(v) FROM t")
                .unwrap()
                .run_collect_rows()
                .unwrap(),
            vec![vec![
                Value::from_i64(100_001),
                Value::from_i64(5_000_150_001),
                Value::from_i64(-5_000_050_000),
            ]]
        );
    }
}
