use crate::{alloc, turso_assert, turso_assert_eq, Result, Value, ValueRef};

use amphora_engine_parser::ast::{self, ResolveType, SortOrder, TableInternalId};
use rustc_hash::FxHashMap as HashMap;
use std::ops::Range;
use tracing::{instrument, Level};

use crate::{
    index_method::IndexMethodAttachment,
    parameters::Parameters,
    schema::{BTreeTable, Column, ColumnLayout, Index, PseudoCursorType, Schema, Table, Trigger},
    translate::{
        collate::CollationSeq,
        emitter::{MaterializedColumnRef, TransactionMode},
        plan::{ResultSetColumn, TableReferences},
    },
    vdbe::row_counts::RowCountSite,
    Arc, CaptureDataChangesInfo, Connection, VirtualTable,
};

// Keep distinct hash-table ids far from table internal ids to avoid collisions.
pub(crate) const HASH_TABLE_ID_BASE: usize = 1 << 30;

#[derive(Default)]
pub struct TableRefIdCounter {
    next_free: ast::TableInternalId,
}

impl TableRefIdCounter {
    pub fn new() -> Self {
        Self {
            next_free: TableInternalId::default(),
        }
    }

    #[allow(clippy::should_implement_trait)]
    pub fn next(&mut self) -> ast::TableInternalId {
        let id = self.next_free;
        self.next_free += 1;
        id
    }
}

use super::{
    affinity::Affinity, explain::ExplainInfo, BranchOffset, CursorID, Insn, InsnReference,
    PrepareContext, PreparedProgram, Program,
};
use crate::translate::eqp::{EqpCteMaterialization, EqpDetail};
use crate::translate::plan::BitSet;
use std::num::NonZeroUsize;

/// Identifies the table source that a cursor reads.
/// A temporary cursor can share this key. A cursor override selects that cursor.
#[derive(Debug, Clone)]
pub struct CursorKey {
    /// The table reference that the cursor is associated with.
    /// We cannot use e.g. the table query identifier (e.g. 'users' or 'u')
    /// because it might be ambiguous, e.g. this silly example:
    /// `SELECT * FROM t WHERE EXISTS (SELECT * from t)` <-- two different cursors, which 't' should we use as key?
    ///  TableInternalIds are unique within a program, since there is one id per table reference.
    pub table_reference_id: TableInternalId,
    /// The index, in case of an index cursor.
    /// The table reference and index identify one logical index read.
    pub index: Option<Arc<Index>>,
    /// Whether this cursor is an special case build cursor.
    pub is_build: bool,
}

impl CursorKey {
    pub fn table(table_reference_id: TableInternalId) -> Self {
        Self {
            table_reference_id,
            index: None,
            is_build: false,
        }
    }

    pub fn index(table_reference_id: TableInternalId, index: Arc<Index>) -> Self {
        Self {
            table_reference_id,
            index: Some(index),
            is_build: false,
        }
    }

    /// Create a cursor key for hash join build operations.
    /// This creates a separate cursor from the regular table cursor.
    pub fn hash_build(table_reference_id: TableInternalId) -> Self {
        Self {
            table_reference_id,
            index: None,
            is_build: true,
        }
    }

    pub fn equals(&self, other: &CursorKey) -> bool {
        if self.table_reference_id != other.table_reference_id {
            return false;
        }
        if self.is_build != other.is_build {
            return false;
        }
        match (self.index.as_ref(), other.index.as_ref()) {
            (Some(self_index), Some(other_index)) => self_index.name == other_index.name,
            (None, None) => true,
            _ => false,
        }
    }
}

/// Context for resolving `Expr::Column` that has a `TableInternalId::SELF_TABLE` placeholder.
#[derive(Clone)]
pub enum SelfTableContext {
    ForSelect {
        table_ref_id: TableInternalId,
        referenced_tables: TableReferences,
    },
    ForDML {
        dml_ctx: DmlColumnContext,
        table: Arc<BTreeTable>,
    },
}

#[derive(Clone)]
enum DmlColumnRegisters {
    // Used to compute column registers lazily
    Layout {
        base_reg: usize,
        rowid_reg: usize,
        layout: ColumnLayout,
    },
    Indexed {
        column_regs: Vec<usize>,
    },
}

#[derive(Clone)]
pub struct DmlColumnContext {
    registers: DmlColumnRegisters,
    rowid_alias_col: Option<usize>,
}

impl DmlColumnContext {
    pub fn layout(
        columns: &[Column],
        base_reg: usize,
        rowid_reg: usize,
        layout: ColumnLayout,
    ) -> Self {
        let rowid_alias_col = columns.iter().position(|c| c.is_rowid_alias());

        Self {
            registers: DmlColumnRegisters::Layout {
                base_reg,
                rowid_reg,
                layout,
            },
            rowid_alias_col,
        }
    }

    pub fn from_column_reg_mapping<'a>(pairs: impl Iterator<Item = (&'a Column, usize)>) -> Self {
        let mut rowid_alias_col = None;
        let mut column_regs = Vec::new();
        for (idx, (col, reg)) in pairs.enumerate() {
            column_regs.push(reg);
            if col.is_rowid_alias() {
                rowid_alias_col = Some(idx);
            }
        }
        Self {
            registers: DmlColumnRegisters::Indexed { column_regs },
            rowid_alias_col,
        }
    }

    pub fn to_column_reg(&self, col_idx: usize) -> usize {
        match &self.registers {
            DmlColumnRegisters::Layout {
                base_reg,
                rowid_reg,
                layout,
            } => {
                if self.rowid_alias_col == Some(col_idx) {
                    *rowid_reg
                } else {
                    layout.to_register(*base_reg, col_idx)
                }
            }
            DmlColumnRegisters::Indexed { column_regs } => column_regs[col_idx],
        }
    }
}

enum BuilderQueryMode {
    Normal,
    Explain,
    ExplainQueryPlan {
        format: ast::EqpFormat,
        current_parent_idx: Option<usize>,
    },
}

impl BuilderQueryMode {
    const fn new(query_mode: QueryMode) -> Self {
        match query_mode {
            QueryMode::Normal => Self::Normal,
            QueryMode::Explain => Self::Explain,
            QueryMode::ExplainQueryPlan { format } => Self::ExplainQueryPlan {
                format,
                current_parent_idx: None,
            },
        }
    }

    const fn query_mode(&self) -> QueryMode {
        match self {
            Self::Normal => QueryMode::Normal,
            Self::Explain => QueryMode::Explain,
            Self::ExplainQueryPlan { format, .. } => {
                QueryMode::ExplainQueryPlan { format: *format }
            }
        }
    }

    const fn is_explain_query_plan(&self) -> bool {
        matches!(self, Self::ExplainQueryPlan { .. })
    }
}

/// Amphora: the row counters a program is given as it is built (`vdbe/row_counts.rs`).
#[derive(Debug, Default)]
struct RowCounters {
    sites: Vec<RowCountSite>,
    next_plan: usize,
}

pub struct ProgramBuilder {
    /// A span of instructions from (offset_start_inclusive, offset_end_exclusive),
    /// that are deemed to be compile-time constant and can be hoisted out of loops
    /// so that they get evaluated only once at the start of the program.
    pub constant_spans: Vec<(usize, usize)>,
    /// Cursors that are referenced by the program. Indexed by [CursorKey].
    /// Certain types of cursors do not need a [CursorKey] (e.g. temp tables, sorter),
    /// because they never need to use [ProgramBuilder::resolve_cursor_id] to find it
    /// again. Hence, the key is optional.
    pub cursor_ref: Vec<(Option<CursorKey>, CursorType)>,
    /// A vector where index=label number, value=resolved offset. Resolved in build().
    /// For each allocated label, the offset of the instruction emitted *just
    /// before* the label's logical "next-insn" anchor. The label resolves to
    /// `anchor_offset + 1` so it tracks whichever instruction ends up at that
    /// position, even after `emit_constant_insns` reorders the program.
    label_to_resolved_offset: Vec<Option<InsnReference>>,
    explain: ExplainInfo,
    pub parameters: Parameters,
    pub result_columns: Vec<ResultSetColumn>,
    /// Instruction, the function to execute it with, and its original index in the vector.
    pub insns: Vec<(Insn, usize)>,
    /// Registry of materialized CTEs, keyed by cte_id.
    /// Used to share materialized data across multiple CTE references via OpenDup.
    materialized_ctes: HashMap<usize, MaterializedCteInfo>,
    /// Stack of CTE names currently being planned. Used to detect circular
    /// references in non-recursive CTEs and to prevent fallthrough to schema
    /// resolution for same-named tables/views.
    ctes_being_defined: Vec<String>,
    /// How many recursive CTEs' arms are being planned for the first time, a plan that isn't kept
    /// where the arms' own types turn out other than the initial query's.
    recursive_arms_being_typed: usize,
    /// A recursive CTE within those was planned by types its arms turned out not to have.
    recursive_arms_mistyped: bool,
    /// Stack of views currently being expanded, keyed by `(database_id, name)`
    /// so a view is distinguished from a same-named view in another attached or
    /// temp schema. Used to detect self-referential views.
    views_being_expanded: Vec<(usize, String)>,
    /// If this ProgramBuilder is building trigger subprogram, a ref to the trigger is stored here.
    pub trigger: Option<Arc<Trigger>>,
    pub table_reference_counter: TableRefIdCounter,
    /// Curr collation sequence. Bool indicates whether it was set by a COLLATE expr
    collation: Option<(CollationSeq, bool)>,
    capture_data_changes_info: Option<CaptureDataChangesInfo>,
    /// Whether the main database uses MVCC journal mode, set once at translation time from the connection.
    mvcc_enabled: bool,
    // TODO: when we support multiple dbs, this should be a write mask to track which DBs need to be written
    txn_mode: TransactionMode,
    /// Set of database IDs that need write transactions (for attached databases).
    write_databases: BitSet,
    /// Amphora (G5 step 4, T-G5.4.3): the scans that may skip rows by a summary.
    pub skip_hints: Vec<crate::skipping::SkipHint>,
    /// Set of attached database IDs that need read transactions.
    read_databases: BitSet,
    /// Schema cookies for attached databases at prepare time.
    write_database_cookies: HashMap<usize, u32>,
    /// Schema cookies for attached databases opened for reading.
    read_database_cookies: HashMap<usize, u32>,
    /// Temporary cursor mappings for code that reads a source through a second cursor.
    /// A later mapping takes priority, which permits nested translation scopes.
    cursor_overrides: Vec<(CursorKey, CursorID)>,
    /// Maps identifier names to registers for custom type encode/decode expressions.
    /// When set, `Expr::Id("value")` resolves to the register holding the input value,
    /// and type parameter names resolve to registers holding their concrete values.
    pub id_register_overrides: HashMap<String, usize>,
    /// Hash join build signatures keyed by hash table id.
    hash_build_signatures: HashMap<usize, HashBuildSignature>,
    /// Dominating RPT+ cascade transfer filter cursors keyed by `(scope_id, filter_id)`.
    transfer_filter_cursors: HashMap<(TableInternalId, usize), CursorID>,
    /// Hash tables to keep open across subplans (e.g. materialization).
    hash_tables_to_keep_open: BitSet,
    /// Maps table internal_id to result_columns_start_reg for FROM clause subqueries.
    /// Used when nested subqueries need to reference columns from outer query subqueries.
    subquery_result_regs: HashMap<TableInternalId, usize>,
    /// Subqueries that run where they are read, as SQLite's do (sqlite3CodeSubselect): each one's
    /// subroutine, the register its Gosub returns through, its first instruction and whether it
    /// runs once (uncorrelated) or at every read (correlated), by its id and a result register
    /// (each of a row value's) or its IN cursor. A copy of a subquery, made for a join's unmatched
    /// rows, keeps the id and writes elsewhere, so its reads find its own.
    lazy_subqueries: HashMap<(TableInternalId, usize), (usize, BranchOffset, bool)>,
    /// The mode in which the query is being executed.
    mode: BuilderQueryMode,
    pub flags: ProgramBuilderFlags,
    /// True once an instruction that can refuse a value has been emitted: a function's call, or a
    /// rowid's MustBeInt. See [`Self::may_abort`].
    emitted_refusal: bool,
    next_free_register: usize,
    free_register_ranges: Vec<Range<usize>>,
    next_free_cursor_id: usize,
    free_cursor_ids: Vec<usize>,
    next_hash_table_id: usize,
    pub table_references: TableReferences,
    /// Current parsing nesting level
    nested_level: usize,
    init_label: BranchOffset,
    start_offset: BranchOffset,
    pub(crate) reg_result_cols_start: Option<usize>,
    /// The rows the top-level statement is estimated to return, which EXPLAIN QUERY PLAN
    /// FORMAT=JSON reports as `output_rows`: a SELECT's join after grouping, aggregation and a
    /// literal LIMIT, a compound SELECT's arms combined (`optimizer::select_output_rows`,
    /// `compound_output_rows`). Set as each SELECT's plan is emitted, so the top-level statement,
    /// emitted after the subqueries it holds, sets it last.
    pub(crate) output_rows: Option<f64>,
    /// Amphora (PL.12): the top-level SELECT's estimated cost (`SelectPlan::estimated_cost`, a
    /// compound's arms summed), set as `output_rows` is, so the top-level statement sets it last.
    pub(crate) plan_cost: Option<f64>,
    /// Amphora (PL.12): an estimate asked for a parameter's value while the statement was planned,
    /// so a plan made with a run's values could differ from this one (`plan_cache.rs`).
    pub(crate) reads_parameter_values: bool,
    /// Amphora (PL.9): the tables whose row counts the plan read (`row_changes.rs`).
    pub(crate) planned_tables: Vec<crate::row_changes::PlannedTable>,
    /// Amphora (PL.8, lane pl8-16): the join orders the plan chose (`join::JoinOrders`).
    pub(crate) join_orders: Option<crate::sync::Arc<crate::translate::optimizer::join::JoinOrders>>,
    /// Amphora (PL.8, lane pl8-17): the fast plan ordered a join greedily (`background_search.rs`).
    pub(crate) fast_planned: bool,
    /// Amphora (PL.13, lane replan-5): the filter shares the plan read (`filter_shares.rs`).
    pub(crate) planned_filters: Vec<crate::filter_shares::PlannedFilter>,
    /// Amphora (PL.13, lane replan-6): the subquery rows the plan read (`subquery_rows.rs`).
    pub(crate) planned_subqueries: Vec<crate::subquery_rows::PlannedSubquery>,
    /// Amphora (PL.9): the table an INSERT or DELETE folds its change count into.
    pub(crate) write_target: Option<crate::row_changes::WriteTarget>,
    pub resolve_type: ResolveType,
    /// When set, all triggers fired from this program should use this conflict resolution.
    /// This is used in UPSERT DO UPDATE context to ensure nested trigger's OR IGNORE/REPLACE
    /// clauses don't suppress errors.
    pub trigger_conflict_override: Option<ResolveType>,
    /// Counter for CTE identity tracking. Each CTE definition gets a unique ID
    /// so that multiple references to the same CTE can share materialized data.
    next_cte_id: usize,
    /// Counter for subquery numbering in EXPLAIN QUERY PLAN output.
    next_subquery_eqp_id: usize,
    /// Counter for per-instruction compiled LIKE matcher slots.
    next_like_matcher_slot: u32,
    /// Amphora: the program's row counters when the connection asked for them
    /// (`vdbe/row_counts.rs`), `None` when it did not.
    row_counters: Option<RowCounters>,
    /// Write-context for union-typed columns: tells `union_value('tag', val)`
    /// which union TypeDef to resolve the tag against.
    ///
    /// Unlike read-path functions (`union_tag(col)`, `union_extract(col, 'tag')`)
    /// which resolve the union type from the column expression they operate on,
    /// `union_value()` constructs a *new* value — the SQL syntax doesn't reference
    /// the target column, so the type must come from the INSERT/UPDATE/UPSERT context.
    ///
    /// This follows the same save/restore pattern as `id_register_overrides`
    /// (ENCODE/DECODE context).
    /// Callers must save with `.take()`, set the new value, translate the expression,
    /// then restore the saved value. For nested unions (union-in-union), the
    /// `UnionValueFunc` handler in expr.rs saves/restores this to the inner union
    /// type before translating the value argument.
    pub(crate) target_union_type: Option<Arc<crate::schema::TypeDef>>,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
#[repr(transparent)]
pub struct ProgramBuilderFlags(u16);

impl ProgramBuilderFlags {
    const ROLLBACK: u16 = 1 << 0;
    const IS_MULTI_WRITE: u16 = 1 << 1;
    const MAY_ABORT: u16 = 1 << 2;
    const READONLY: u16 = 1 << 3;
    const IS_SUBPROGRAM: u16 = 1 << 4;
    const HAS_STATEMENT_CONFLICT: u16 = 1 << 5;
    const SUPPRESS_CUSTOM_TYPE_DECODE: u16 = 1 << 6;
    const SUPPRESS_COLUMN_DEFAULT: u16 = 1 << 7;
    const SKIP_EXPRESSION_INDEX_VALUES: u16 = 1 << 8;
    const USES_BLOB_IO: u16 = 1 << 9;

    const fn new(is_subprogram: bool) -> Self {
        let mut new = Self(0);
        new.set_is_multi_write(true);
        new.set_may_abort(true);
        new.set_readonly(true);
        new.set_is_subprogram(is_subprogram);
        new.set_is_multi_write(true);
        new.set_may_abort(true);
        new
    }

    #[inline]
    const fn get(self, bit: u16) -> bool {
        (self.0 & bit) != 0
    }

    #[inline]
    const fn set(&mut self, bit: u16, value: bool) {
        if value {
            self.0 |= bit;
        } else {
            self.0 &= !bit;
        }
    }

    #[inline]
    pub const fn rollback(self) -> bool {
        self.get(Self::ROLLBACK)
    }
    #[inline]
    pub const fn set_rollback(&mut self, v: bool) {
        self.set(Self::ROLLBACK, v)
    }

    #[inline]
    /// Mirrors SQLite's isMultiWrite: true if the statement may modify/insert multiple rows.
    /// If a non-autocommit transaction can modify multiple rows, statement subjournaling is always
    /// required for proper cleanup on abort. If only one row can be modified, then journaling is not
    /// necessary because on abort there is nothing to clean up.
    /// Defaults to true for safety; specific translate paths (e.g., single-row INSERT) set false.
    pub const fn is_multi_write(self) -> bool {
        self.get(Self::IS_MULTI_WRITE)
    }
    #[inline]
    pub const fn set_is_multi_write(&mut self, v: bool) {
        self.set(Self::IS_MULTI_WRITE, v)
    }

    #[inline]
    /// Mirrors SQLite's mayAbort: true if the statement may throw an ABORT exception.
    /// This flag is used in combination with is_multi_write to determine if statement subjournaling is required.
    /// Defaults to true for safety; specific translate paths (e.g., INSERT with no constraints) set false.
    pub const fn may_abort(self) -> bool {
        self.get(Self::MAY_ABORT)
    }
    #[inline]
    pub const fn set_may_abort(&mut self, v: bool) {
        self.set(Self::MAY_ABORT, v)
    }

    #[inline]
    /// True until the builder emits an opcode that may directly modify persistent
    /// database contents, mirroring sqlite3_stmt_readonly() classification over
    /// compiled bytecode.
    pub const fn readonly(self) -> bool {
        self.get(Self::READONLY)
    }
    #[inline]
    pub const fn set_readonly(&mut self, v: bool) {
        self.set(Self::READONLY, v)
    }

    #[inline]
    /// Whether this is a subprogram (trigger or FK action). Subprograms skip Transaction instructions.
    pub const fn is_subprogram(self) -> bool {
        self.get(Self::IS_SUBPROGRAM)
    }
    #[inline]
    pub const fn set_is_subprogram(&mut self, v: bool) {
        self.set(Self::IS_SUBPROGRAM, v)
    }

    #[inline]
    /// Whether the resolve_type was explicitly set from a statement-level OR clause.
    /// When false, per-constraint ON CONFLICT clauses from CREATE TABLE should be used.
    pub fn has_statement_conflict(self) -> bool {
        self.get(Self::HAS_STATEMENT_CONFLICT)
    }
    #[inline]
    pub fn set_has_statement_conflict(&mut self, v: bool) {
        self.set(Self::HAS_STATEMENT_CONFLICT, v)
    }

    #[inline]
    /// When set, translate_expr will skip custom type decode for Expr::Column.
    /// This is used when building ORDER BY sort keys so the sorter compares
    /// encoded (on-disk) values. Decode is presentation-only.
    pub const fn suppress_custom_type_decode(self) -> bool {
        self.get(Self::SUPPRESS_CUSTOM_TYPE_DECODE)
    }
    #[inline]
    pub const fn set_suppress_custom_type_decode(&mut self, v: bool) {
        self.set(Self::SUPPRESS_CUSTOM_TYPE_DECODE, v)
    }

    #[inline]
    /// When true, the next `emit_column` call will not bake the default value
    /// into the Column instruction. Used for custom type columns where the default
    /// needs to be encoded before use.
    pub const fn suppress_column_default(self) -> bool {
        self.get(Self::SUPPRESS_COLUMN_DEFAULT)
    }
    #[inline]
    pub const fn set_suppress_column_default(&mut self, v: bool) {
        self.set(Self::SUPPRESS_COLUMN_DEFAULT, v)
    }

    /// Whether expression translation must ignore selected expression indexes.
    pub const fn skip_expression_index_values(self) -> bool {
        self.get(Self::SKIP_EXPRESSION_INDEX_VALUES)
    }

    /// Set this while an `IfNullRow` fallback computes the original expression,
    /// as SQLite clears `pIdxEpr`, so the same index match does not recur.
    pub const fn set_skip_expression_index_values(&mut self, value: bool) {
        self.set(Self::SKIP_EXPRESSION_INDEX_VALUES, value)
    }

    #[inline]
    pub const fn uses_blob_io(self) -> bool {
        self.get(Self::USES_BLOB_IO)
    }

    #[inline]
    pub const fn set_uses_blob_io(&mut self, value: bool) {
        self.set(Self::USES_BLOB_IO, value)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
/// Signature of a hash build to allow reuse when inputs are unchanged.
/// TODO: this is very heavy... we might consider hashing instead of storing full data.
pub struct HashBuildSignature {
    /// WHERE term indices used as hash join keys.
    pub join_key_indices: Vec<usize>,
    /// Build-table columns stored as payload.
    pub payload_refs: Vec<MaterializedColumnRef>,
    /// Affinity string applied to join keys.
    pub key_affinities: String,
    /// Whether a bloom filter is enabled for this build.
    pub use_bloom_filter: bool,
    /// Rowid input cursor when the build side is materialized.
    pub materialized_input_cursor: Option<CursorID>,
}

/// Information about a materialized CTE, used for sharing data across multiple references.
#[derive(Debug, Clone)]
pub struct MaterializedCteInfo {
    /// The ephemeral table cursor holding materialized CTE data.
    pub cursor_id: CursorID,
    /// The table definition, needed for allocating dup cursors with the same CursorType.
    pub table: Arc<BTreeTable>,
    /// Number of result columns.
    pub num_columns: usize,
    /// Subroutine that fills the table the first time it runs. A later reference
    /// calls it before `OpenDup`, because the first reference can be on a path
    /// that never runs. A CTE that reads an outer row is never shared, so each of
    /// its references fills its own table.
    pub fill_subroutine: CteFillSubroutine,
}

#[derive(Debug, Clone, Copy)]
pub struct CteFillSubroutine {
    pub label: BranchOffset,
    pub return_reg: usize,
}

#[derive(Debug, Clone)]
pub enum CursorType {
    BTreeTable(Arc<BTreeTable>),
    BTreeIndex(Arc<Index>),
    IndexMethod(Arc<dyn IndexMethodAttachment>),
    Pseudo(PseudoCursorType),
    Sorter,
    VirtualTable(Arc<VirtualTable>),
    MaterializedView(
        Arc<BTreeTable>,
        Arc<crate::sync::Mutex<crate::incremental::view::IncrementalView>>,
    ),
}

impl CursorType {
    pub const fn is_index(&self) -> bool {
        matches!(self, CursorType::BTreeIndex(_))
    }

    pub fn get_explain_description(&self) -> String {
        let out = match self {
            CursorType::BTreeTable(btree_table) => {
                let mut col_count = btree_table.columns().len();
                if btree_table.get_rowid_alias_column().is_none() {
                    col_count += 1;
                }
                Some((
                    col_count,
                    btree_table
                        .columns()
                        .iter()
                        .map(|col| {
                            if let Some(coll) = col.collation_opt() {
                                format!("{coll}")
                            } else {
                                "B".to_string()
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(","),
                ))
            }
            CursorType::BTreeIndex(index) => {
                let mut col_count = index.columns.len();
                if index.has_rowid {
                    col_count += 1;
                }
                Some((
                    col_count,
                    index
                        .columns
                        .iter()
                        .map(|col| {
                            let sign = match col.order {
                                SortOrder::Asc => "",
                                SortOrder::Desc => "-",
                            };
                            if let Some(coll) = col.collation {
                                format!("{sign}{coll}")
                            } else {
                                format!("{sign}B")
                            }
                        })
                        .collect::<Vec<_>>()
                        .join(","),
                ))
            }
            _ => None,
        };

        out.map_or(String::new(), |(col_count, collations)| {
            format!("k({col_count},{collations})")
        })
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Copy)]
pub enum QueryMode {
    Normal,
    Explain,
    ExplainQueryPlan { format: ast::EqpFormat },
}

impl QueryMode {
    pub const fn new(cmd: &ast::Cmd) -> Self {
        match cmd {
            ast::Cmd::ExplainQueryPlan { format, .. } => {
                QueryMode::ExplainQueryPlan { format: *format }
            }
            ast::Cmd::Explain(_) => QueryMode::Explain,
            ast::Cmd::Stmt(_) => QueryMode::Normal,
        }
    }
}

pub struct ProgramBuilderOpts {
    pub num_cursors: usize,
    pub approx_num_insns: usize,
    pub approx_num_labels: usize,
}

impl ProgramBuilderOpts {
    pub const fn new(
        num_cursors: usize,
        approx_num_insns: usize,
        approx_num_labels: usize,
    ) -> Self {
        Self {
            num_cursors,
            approx_num_insns,
            approx_num_labels,
        }
    }
}

/// Use this macro to emit an OP_Explain instruction.
/// Please use this macro instead of calling emit_explain() directly,
/// because we want to avoid building the `EqpDetail` if we are not in explain mode.
#[macro_export]
macro_rules! emit_explain {
    ($builder:expr, $push:expr, $detail:expr) => {
        if let $crate::QueryMode::ExplainQueryPlan { .. } = $builder.get_query_mode() {
            $builder.emit_explain_should_not_be_called_directly($push, $detail);
        }
    };
}

impl ProgramBuilder {
    /// Register an `ast::Variable` in the parameter list. Returns the
    /// `NonZeroUsize` index for use in `Insn::Variable`.
    pub fn register_variable(&mut self, variable: &ast::Variable) -> NonZeroUsize {
        let index = usize::try_from(variable.index.get())
            .expect("u32 variable index must fit into usize")
            .try_into()
            .expect("variable index must be non-zero");
        if let Some(name) = variable.name.as_deref() {
            self.parameters.push_named_at(name, index);
        } else if variable.numbered {
            self.parameters.push_numbered(index);
        } else {
            self.parameters.push_index(index);
        }
        index
    }

    /// Run a nested emission scope without leaking its result-column register base
    /// into the surrounding builder state.
    pub fn with_scoped_result_cols_start<T>(
        &mut self,
        f: impl FnOnce(&mut Self) -> crate::Result<T>,
    ) -> crate::Result<T> {
        let saved = self.reg_result_cols_start;
        let result = f(self);
        self.reg_result_cols_start = saved;
        result
    }

    pub fn new(
        query_mode: QueryMode,
        capture_data_changes_info: Option<CaptureDataChangesInfo>,
        opts: ProgramBuilderOpts,
    ) -> Self {
        ProgramBuilder::_new(query_mode, capture_data_changes_info, opts, None, false)
    }
    pub fn new_for_trigger(
        query_mode: QueryMode,
        capture_data_changes_info: Option<CaptureDataChangesInfo>,
        opts: ProgramBuilderOpts,
        trigger: Arc<Trigger>,
    ) -> Self {
        ProgramBuilder::_new(
            query_mode,
            capture_data_changes_info,
            opts,
            Some(trigger),
            true,
        )
    }
    /// Create a ProgramBuilder for a subprogram (FK actions, etc.) that runs within
    /// an existing transaction and doesn't emit Transaction instructions.
    pub fn new_for_subprogram(
        query_mode: QueryMode,
        capture_data_changes_info: Option<CaptureDataChangesInfo>,
        opts: ProgramBuilderOpts,
    ) -> Self {
        ProgramBuilder::_new(query_mode, capture_data_changes_info, opts, None, true)
    }

    #[amphora_engine_macros::trace_stack]
    fn _new(
        query_mode: QueryMode,
        capture_data_changes_info: Option<CaptureDataChangesInfo>,
        opts: ProgramBuilderOpts,
        trigger: Option<Arc<Trigger>>,
        is_subprogram: bool,
    ) -> Self {
        Self {
            table_reference_counter: TableRefIdCounter::new(),
            next_free_register: 1,
            free_register_ranges: Vec::new(),
            next_free_cursor_id: 0,
            free_cursor_ids: Vec::new(),
            next_hash_table_id: HASH_TABLE_ID_BASE,
            insns: Vec::with_capacity(opts.approx_num_insns),
            cursor_ref: Vec::with_capacity(opts.num_cursors),
            constant_spans: Vec::new(),
            label_to_resolved_offset: Vec::with_capacity(opts.approx_num_labels),
            explain: ExplainInfo::default(),
            parameters: Parameters::new(),
            result_columns: Vec::new(),
            table_references: TableReferences::new(vec![], vec![]),
            collation: None,
            nested_level: 0,
            // These labels will be filled when `prologue()` is called
            init_label: BranchOffset::Placeholder,
            start_offset: BranchOffset::Placeholder,
            capture_data_changes_info,
            mvcc_enabled: false,
            txn_mode: TransactionMode::None,
            write_databases: BitSet::default(),
            skip_hints: Vec::new(),
            read_databases: BitSet::default(),
            write_database_cookies: HashMap::default(),
            read_database_cookies: HashMap::default(),
            mode: BuilderQueryMode::new(query_mode),
            reg_result_cols_start: None,
            output_rows: None,
            plan_cost: None,
            reads_parameter_values: false,
            planned_tables: Vec::new(),
            join_orders: None,
            fast_planned: false,
            planned_filters: Vec::new(),
            planned_subqueries: Vec::new(),
            write_target: None,
            flags: ProgramBuilderFlags::new(is_subprogram),
            emitted_refusal: false,
            trigger,
            resolve_type: ResolveType::Abort,
            trigger_conflict_override: None,
            cursor_overrides: Vec::new(),
            id_register_overrides: HashMap::default(),
            hash_build_signatures: HashMap::default(),
            transfer_filter_cursors: HashMap::default(),
            hash_tables_to_keep_open: BitSet::default(),
            subquery_result_regs: HashMap::default(),
            lazy_subqueries: HashMap::default(),
            next_cte_id: 0,
            materialized_ctes: HashMap::default(),
            ctes_being_defined: Vec::new(),
            recursive_arms_being_typed: 0,
            recursive_arms_mistyped: false,
            views_being_expanded: Vec::new(),
            next_subquery_eqp_id: 1,
            next_like_matcher_slot: 0,
            row_counters: None,
            target_union_type: None,
        }
    }

    /// Amphora: count the rows of each table access and join this program runs
    /// (`vdbe/row_counts.rs`).
    pub fn count_rows(&mut self) {
        self.row_counters = Some(RowCounters::default());
    }

    /// Amphora: the number of the next query to open its loops, if rows are counted.
    pub fn row_count_plan(&mut self) -> Result<Option<usize>> {
        let Some(counters) = self.row_counters.as_mut() else {
            return Ok(None);
        };
        let plan = counters.next_plan;
        counters.next_plan = plan
            .checked_add(1)
            .ok_or(crate::LimboError::IntegerOverflow)?;
        Ok(Some(plan))
    }

    /// Amphora: count each pass of the next instruction at `site`, if rows are counted.
    pub fn emit_row_count(&mut self, site: RowCountSite) {
        let Some(counters) = self.row_counters.as_mut() else {
            return;
        };
        let slot = counters.sites.len();
        counters.sites.push(site);
        self.emit_insn(Insn::CountRows { slot });
    }

    pub const fn next_subquery_eqp_id(&mut self) -> usize {
        let id = self.next_subquery_eqp_id;
        self.next_subquery_eqp_id += 1;
        id
    }

    pub const fn alloc_hash_table_id(&mut self) -> usize {
        let id = self.next_hash_table_id;
        self.next_hash_table_id = self
            .next_hash_table_id
            .checked_add(1)
            .expect("hash table id overflow");
        id
    }

    /// Allocate a unique CTE identity. Each CTE definition in a query gets a unique ID
    /// so that multiple references to the same CTE can share materialized data via OpenDup.
    pub const fn alloc_cte_id(&mut self) -> usize {
        let id = self.next_cte_id;
        self.next_cte_id += 1;
        id
    }

    /// Check if a CTE has already been materialized.
    /// Returns the materialization info if the CTE cursor can be shared via OpenDup.
    pub fn get_materialized_cte(&self, cte_id: usize) -> Option<&MaterializedCteInfo> {
        self.materialized_ctes.get(&cte_id)
    }

    /// Register a materialized CTE so that subsequent references can share it via OpenDup.
    pub fn register_materialized_cte(&mut self, cte_id: usize, info: MaterializedCteInfo) {
        self.materialized_ctes.insert(cte_id, info);
    }

    /// Mark a CTE name as currently being planned. While on the stack,
    /// `parse_table` will reject references to this name with "circular
    /// reference" instead of falling through to schema resolution.
    pub fn push_cte_being_defined(&mut self, name: String) {
        self.ctes_being_defined.push(name);
    }

    /// Remove the most recently pushed CTE name after planning completes.
    pub fn pop_cte_being_defined(&mut self) {
        self.ctes_being_defined.pop();
    }

    /// Plans a recursive CTE's arms for the first time. Also returns whether a recursive CTE within
    /// them was planned by types its arms turned out not to have.
    pub fn typing_recursive_arms<T>(
        &mut self,
        plan: impl FnOnce(&mut Self) -> crate::Result<T>,
    ) -> crate::Result<(T, bool)> {
        let outer_mistyped = std::mem::take(&mut self.recursive_arms_mistyped);
        self.recursive_arms_being_typed = self.recursive_arms_being_typed.saturating_add(1);
        let planned = plan(self);
        self.recursive_arms_being_typed = self.recursive_arms_being_typed.saturating_sub(1);
        let mistyped = std::mem::replace(&mut self.recursive_arms_mistyped, outer_mistyped);
        Ok((planned?, mistyped))
    }

    pub const fn is_typing_recursive_arms(&self) -> bool {
        self.recursive_arms_being_typed > 0
    }

    pub const fn mark_recursive_arms_mistyped(&mut self) {
        self.recursive_arms_mistyped = true;
    }

    /// Check whether a name refers to a CTE currently being planned.
    pub fn is_cte_being_defined(&self, name: &str) -> bool {
        self.ctes_being_defined.iter().any(|n| n == name)
    }

    /// Hide CTEs being defined whose names an inner WITH clause redefines:
    /// the inner definitions shadow the outer names for that lexical scope,
    /// so references to them are not circular. Returns the CTEs being defined
    /// around it for [Self::unmask_shadowed_ctes_being_defined].
    pub fn mask_shadowed_ctes_being_defined(&mut self, shadowing_names: &[String]) -> Vec<String> {
        let around = self.ctes_being_defined.clone();
        self.ctes_being_defined
            .retain(|name| !shadowing_names.contains(name));
        around
    }

    /// Give back what [Self::mask_shadowed_ctes_being_defined] returned when
    /// the shadowing scope ends, in its order: a CTE's definition ends by
    /// taking the last.
    pub fn unmask_shadowed_ctes_being_defined(&mut self, around: Vec<String>) {
        self.ctes_being_defined = around;
    }

    /// Plans a use of a CTE without the names of the CTEs being defined around the use: its body reads
    /// the names around its own definition.
    pub fn outside_ctes_being_defined<T>(
        &mut self,
        plan: impl FnOnce(&mut Self) -> crate::Result<T>,
    ) -> crate::Result<T> {
        let around_the_use = std::mem::take(&mut self.ctes_being_defined);
        let planned = plan(self);
        self.ctes_being_defined = around_the_use;
        planned
    }

    /// Expand a view with circular-reference tracking and without the caller's
    /// CTE context. Restore both stacks even when expansion returns an error.
    pub fn with_view_expansion<T>(
        &mut self,
        database_id: usize,
        name: &str,
        expand: impl FnOnce(&mut Self) -> crate::Result<T>,
    ) -> crate::Result<T> {
        // check
        if self
            .views_being_expanded
            .iter()
            .any(|(db, n)| *db == database_id && n == name)
        {
            crate::bail_parse_error!("view {} is circularly defined", name);
        }

        // push
        self.views_being_expanded
            .push((database_id, name.to_owned()));
        let saved_ctes = std::mem::take(&mut self.ctes_being_defined);

        // expand
        let result = expand(self);

        // pop
        self.ctes_being_defined = saved_ctes;
        self.views_being_expanded.pop();

        result
    }

    pub const fn set_resolve_type(&mut self, resolve_type: ResolveType) {
        self.resolve_type = resolve_type;
    }

    /// Set the trigger conflict override. When set, all triggers fired from this program
    /// should use this conflict resolution instead of their own OR clauses.
    pub const fn set_trigger_conflict_override(&mut self, resolve_type: ResolveType) {
        self.trigger_conflict_override = Some(resolve_type);
    }

    /// Returns true if the given hash table id should be kept open across subplans.
    pub fn should_keep_hash_table_open(&self, hash_table_id: usize) -> bool {
        self.hash_tables_to_keep_open.get(hash_table_id)
    }

    /// Set the set of hash tables to keep open across subplans.
    pub fn set_hash_tables_to_keep_open(&mut self, tables: &BitSet) {
        self.hash_tables_to_keep_open.clone_from(tables);
    }

    /// Reset the set of hash tables to keep open.
    pub fn clear_hash_tables_to_keep_open(&mut self) {
        self.hash_tables_to_keep_open = BitSet::default();
    }

    /// Returns true if the given hash build signature matches the recorded one for the given hash table id.
    pub fn hash_build_signature_matches(
        &self,
        hash_table_id: usize,
        signature: &HashBuildSignature,
    ) -> bool {
        self.hash_build_signatures
            .get(&hash_table_id)
            .is_some_and(|existing| existing == signature)
    }

    /// Returns true if there is a recorded hash build signature for the given hash table id.
    pub fn has_hash_build_signature(&self, hash_table_id: usize) -> bool {
        self.hash_build_signatures.contains_key(&hash_table_id)
    }

    /// Insert or update the hash build signature for the given hash table id.
    pub fn record_hash_build_signature(
        &mut self,
        hash_table_id: usize,
        signature: HashBuildSignature,
    ) {
        self.hash_build_signatures.insert(hash_table_id, signature);
    }

    /// Clear the hash build signature for the given hash table id.
    pub fn clear_hash_build_signature(&mut self, hash_table_id: usize) {
        self.hash_build_signatures.remove(&hash_table_id);
    }

    /// Look up a previously built dominating RPT+ transfer filter cursor for `(scope, filter_id)`.
    pub fn transfer_filter_cursor(
        &self,
        scope: TableInternalId,
        filter_id: usize,
    ) -> Option<CursorID> {
        self.transfer_filter_cursors
            .get(&(scope, filter_id))
            .copied()
    }

    /// Record a dominating RPT+ transfer filter cursor so downstream loops and subplans reuse it
    /// without rescanning its source table.
    pub fn record_transfer_filter_cursor(
        &mut self,
        scope: TableInternalId,
        filter_id: usize,
        cursor_id: CursorID,
    ) {
        self.transfer_filter_cursors
            .insert((scope, filter_id), cursor_id);
    }

    /// All dominating transfer filter cursors recorded for `scope`.
    pub fn transfer_filter_cursors_for_scope(&self, scope: TableInternalId) -> Vec<CursorID> {
        self.transfer_filter_cursors
            .iter()
            .filter_map(|(&(s, _), &cid)| (s == scope).then_some(cid))
            .collect()
    }

    /// Whether `label` has already been preassigned/resolved to an instruction offset.
    pub fn is_label_resolved(&self, label: BranchOffset) -> bool {
        match label {
            BranchOffset::Label(label_number) => usize::try_from(label_number)
                .ok()
                .and_then(|idx| self.label_to_resolved_offset.get(idx))
                .is_some_and(Option::is_some),
            BranchOffset::Offset(_) => true,
            BranchOffset::Placeholder => false,
        }
    }

    /// Store the result_columns_start_reg for a FROM clause subquery by its internal_id.
    /// Used so nested subqueries can access columns from outer query subqueries.
    pub fn set_subquery_result_reg(&mut self, internal_id: TableInternalId, result_reg: usize) {
        self.subquery_result_regs.insert(internal_id, result_reg);
    }

    /// Look up the result_columns_start_reg for a FROM clause subquery by its internal_id.
    /// Returns None if the subquery hasn't been emitted yet.
    pub fn get_subquery_result_reg(&self, internal_id: TableInternalId) -> Option<usize> {
        self.subquery_result_regs.get(&internal_id).copied()
    }

    /// Records that the subquery `internal_id`, read through `result` (a result register or its IN
    /// cursor), runs where it is read: its subroutine starts at `start` and returns through
    /// `return_reg`, once in all (`once`) or at every read.
    pub fn set_lazy_subquery(
        &mut self,
        internal_id: TableInternalId,
        result: usize,
        return_reg: usize,
        start: BranchOffset,
        once: bool,
    ) {
        self.lazy_subqueries
            .insert((internal_id, result), (return_reg, start, once));
    }

    /// Whether the subquery `internal_id`, read through `result`, is coded as a subroutine that runs
    /// once, which every later read calls.
    pub fn has_once_subquery(&self, internal_id: TableInternalId, result: usize) -> bool {
        self.lazy_subqueries
            .get(&(internal_id, result))
            .is_some_and(|&(_, _, once)| once)
    }

    /// Runs the subquery `internal_id`, read through `result`, here when it runs where read: a
    /// Gosub to its subroutine. One that runs once is skipped once this place has made it (the
    /// subroutine's own Once runs it once in all); a correlated one runs at each read, for the row
    /// in hand. A subquery that runs elsewhere has nothing to emit.
    pub fn emit_lazy_subquery_call(&mut self, internal_id: TableInternalId, result: usize) {
        let Some(&(return_reg, start, once)) = self.lazy_subqueries.get(&(internal_id, result))
        else {
            return;
        };
        let made = self.allocate_label();
        if once {
            self.emit_insn(Insn::Once {
                target_pc_when_reentered: made,
            });
        }
        self.emit_insn(Insn::Gosub {
            target_pc: start,
            return_reg,
        });
        self.preassign_label_to_next_insn(made);
    }

    /// Mark that this statement may modify/insert multiple rows (mirrors SQLite's sqlite3MultiWrite).
    /// When false, statement journals are skipped since single-write statements are atomic.
    pub const fn set_multi_write(&mut self, is_multi_write: bool) {
        self.flags.set_is_multi_write(is_multi_write);
    }

    /// Mark that this statement may throw an ABORT exception (mirrors SQLite's sqlite3MayAbort).
    pub const fn set_may_abort(&mut self, may_abort: bool) {
        self.flags.set_may_abort(may_abort);
    }

    /// True if this statement may throw an ABORT exception. Combines the
    /// translate paths' constraint analysis with emission taint: any emitted
    /// function call can raise at runtime, like SQLite's
    /// sqlite3VdbeAddFunctionCall() → sqlite3MayAbort(), and a rowid that is
    /// no integer is refused under no conflict clause but ABORT, whatever the
    /// statement's. The taint is a separate monotonic bit (not folded into the
    /// flag) because the analysis assigns the flag mid-translation and would
    /// clobber it.
    pub const fn may_abort(&self) -> bool {
        self.flags.may_abort() || self.emitted_refusal
    }

    pub const fn capture_data_changes_info(&self) -> &Option<CaptureDataChangesInfo> {
        &self.capture_data_changes_info
    }

    /// Whether the main database uses MVCC journal mode. See `Self::mvcc_enabled`.
    pub const fn is_mvcc_enabled(&self) -> bool {
        self.mvcc_enabled
    }

    pub fn set_mvcc_enabled(&mut self, enabled: bool) {
        self.mvcc_enabled = enabled;
    }

    pub fn extend(&mut self, opts: &ProgramBuilderOpts) {
        self.insns.reserve(opts.approx_num_insns);
        self.cursor_ref.reserve(opts.num_cursors);
        self.label_to_resolved_offset
            .reserve(opts.approx_num_labels);
    }

    /// Start a new constant span. The next instruction to be emitted will be the first
    /// instruction in the span.
    pub fn constant_span_start(&mut self) -> usize {
        let span = self.constant_spans.len();
        let start = self.insns.len();
        self.constant_spans.push((start, usize::MAX));
        span
    }

    /// End the current constant span. The last instruction that was emitted is the last
    /// instruction in the span.
    pub fn constant_span_end(&mut self, span_idx: usize) {
        let span = &mut self.constant_spans[span_idx];
        if span.1 == usize::MAX {
            span.1 = self.insns.len().saturating_sub(1);
        }
    }

    /// End all constant spans that are currently open. This is used to handle edge cases
    /// where we think a parent expression is constant, but we decide during the evaluation
    /// of one of its children that it is not.
    pub fn constant_span_end_all(&mut self) {
        for span in self.constant_spans.iter_mut() {
            if span.1 == usize::MAX {
                span.1 = self.insns.len().saturating_sub(1);
            }
        }
    }

    /// Check if there is a constant span that is currently open.
    pub fn constant_span_is_open(&self) -> bool {
        self.constant_spans
            .last()
            .is_some_and(|(_, end)| *end == usize::MAX)
    }

    /// Get the index of the next constant span.
    /// Used in `crate::translate::expr::translate_expr_no_constant_opt()` to invalidate
    /// all constant spans after the given index.
    pub const fn constant_spans_next_idx(&self) -> usize {
        self.constant_spans.len()
    }

    /// Invalidate all constant spans after the given index. This is used when we want to
    /// be sure that constant optimization is never used for translating a given expression.
    /// See `crate::translate::expr::translate_expr_no_constant_opt()` for more details.
    pub fn constant_spans_invalidate_after(&mut self, idx: usize) {
        self.constant_spans.truncate(idx);
    }

    pub fn alloc_register(&mut self) -> usize {
        self.alloc_registers(1)
    }

    pub fn alloc_registers(&mut self, amount: usize) -> usize {
        if amount == 0 {
            return self.next_free_register;
        }
        if let Some(index) = self
            .free_register_ranges
            .iter()
            .position(|range| range.len() >= amount)
        {
            let reg = self.free_register_ranges[index].start;
            self.free_register_ranges[index].start += amount;
            if self.free_register_ranges[index].is_empty() {
                self.free_register_ranges.remove(index);
            }
            return reg;
        }
        let reg = self.next_free_register;
        self.next_free_register += amount;
        reg
    }

    /// Allow later code to use registers that a removed plan had reserved.
    pub(crate) fn release_registers(&mut self, start: usize, amount: usize) {
        if amount == 0 {
            return;
        }
        let end = start.checked_add(amount).expect("register range overflow");
        turso_assert!(start > 0 && end <= self.next_free_register);
        self.free_register_ranges.push(start..end);
        self.free_register_ranges
            .sort_unstable_by_key(|range| range.start);

        let mut merged: Vec<Range<usize>> = Vec::with_capacity(self.free_register_ranges.len());
        for range in self.free_register_ranges.drain(..) {
            if let Some(last) = merged.last_mut() {
                turso_assert!(last.end <= range.start, "register range released twice");
                if last.end == range.start {
                    last.end = range.end;
                    continue;
                }
            }
            merged.push(range);
        }
        self.free_register_ranges = merged;

        while self
            .free_register_ranges
            .last()
            .is_some_and(|range| range.end == self.next_free_register)
        {
            let range = self
                .free_register_ranges
                .pop()
                .expect("last register range was present");
            self.next_free_register = range.start;
        }
    }

    /// Returns the next register that will be allocated by alloc_register/alloc_registers.
    pub const fn peek_next_register(&self) -> usize {
        self.next_free_register
    }

    pub fn alloc_registers_and_init_w_null(&mut self, amount: usize) -> usize {
        let reg = self.alloc_registers(amount);
        self.emit_insn(Insn::Null {
            dest: reg,
            dest_end: if amount == 1 {
                None
            } else {
                Some(reg + amount - 1)
            },
        });
        reg
    }

    pub fn alloc_cursor_id_keyed(&mut self, key: CursorKey, cursor_type: CursorType) -> usize {
        turso_assert!(
            !self
                .cursor_ref
                .iter()
                .any(|(k, _)| k.as_ref().is_some_and(|k| k.equals(&key))),
            "duplicate cursor key"
        );
        self._alloc_cursor_id(Some(key), cursor_type)
    }

    pub fn alloc_cursor_id_keyed_if_not_exists(
        &mut self,
        key: CursorKey,
        cursor_type: CursorType,
    ) -> usize {
        if let Some(cursor_id) = self.resolve_cursor_id_safe(&key) {
            cursor_id
        } else {
            self._alloc_cursor_id(Some(key), cursor_type)
        }
    }

    /// allocate proper cursor for the given index (either [CursorType::BTreeIndex] or [CursorType::IndexMethod])
    pub fn alloc_cursor_index(
        &mut self,
        key: Option<CursorKey>,
        index: &Arc<Index>,
    ) -> crate::Result<usize> {
        tracing::debug!("alloc cursor: {:?} {:?}", key, index.index_method.is_some());
        let module = index.index_method.as_ref();
        if let Some(m) = module {
            if !m.definition().backing_btree {
                return Ok(self._alloc_cursor_id(key, CursorType::IndexMethod(m.clone())));
            }
        }
        Ok(self._alloc_cursor_id(key, CursorType::BTreeIndex(index.clone())))
    }

    pub fn alloc_cursor_index_if_not_exists(
        &mut self,
        key: CursorKey,
        index: &Arc<Index>,
    ) -> crate::Result<usize> {
        if let Some(cursor_id) = self.resolve_cursor_id_safe(&key) {
            Ok(cursor_id)
        } else {
            self.alloc_cursor_index(Some(key), index)
        }
    }

    pub fn alloc_cursor_id(&mut self, cursor_type: CursorType) -> usize {
        self._alloc_cursor_id(None, cursor_type)
    }

    fn _alloc_cursor_id(&mut self, key: Option<CursorKey>, cursor_type: CursorType) -> usize {
        if let Some(cursor) = self.free_cursor_ids.pop() {
            self.cursor_ref[cursor] = (key, cursor_type);
            return cursor;
        }
        let cursor = self.next_free_cursor_id;
        self.next_free_cursor_id += 1;
        self.cursor_ref.push((key, cursor_type));
        turso_assert_eq!(self.cursor_ref.len(), self.next_free_cursor_id);
        cursor
    }

    /// Allow later code to use a cursor that a removed plan had reserved.
    pub(crate) fn release_cursor_id(&mut self, cursor_id: usize) {
        turso_assert!(cursor_id < self.next_free_cursor_id);
        turso_assert!(!self.free_cursor_ids.contains(&cursor_id));

        if cursor_id + 1 == self.next_free_cursor_id {
            self.cursor_ref.pop();
            self.next_free_cursor_id -= 1;
            while let Some(index) = self
                .free_cursor_ids
                .iter()
                .position(|id| *id + 1 == self.next_free_cursor_id)
            {
                self.free_cursor_ids.remove(index);
                self.cursor_ref.pop();
                self.next_free_cursor_id -= 1;
            }
            return;
        }

        self.free_cursor_ids.push(cursor_id);
        self.free_cursor_ids
            .sort_unstable_by(|left, right| right.cmp(left));
    }

    pub fn add_pragma_result_column(&mut self, col_name: String) {
        // TODO figure out a better type definition for ResultSetColumn
        // or invent another way to set pragma result columns
        let expr = ast::Expr::Id(ast::Name::empty());
        self.result_columns.push(ResultSetColumn {
            expr,
            alias: Some(col_name),
            implicit_column_name: None,
            contains_aggregates: false,
        });
    }

    #[instrument(skip(self), level = Level::DEBUG)]
    pub fn emit_insn(&mut self, insn: Insn) {
        // This seemingly empty trace here is needed so that a function span is emmited with it
        tracing::trace!("");
        self.flags
            .set_readonly(self.flags.readonly() & insn.is_readonly());
        if matches!(
            insn,
            Insn::BlobLen { .. } | Insn::BlobRead { .. } | Insn::BlobWrite { .. }
        ) {
            self.flags.set_uses_blob_io(true);
        }
        // See Self::may_abort.
        if matches!(
            insn,
            Insn::Function { .. }
                | Insn::ColumnLike { .. }
                | Insn::MustBeInt {
                    target_pc: None,
                    ..
                }
        ) {
            self.emitted_refusal = true;
        }
        if let Insn::Column {
            cursor_id,
            column,
            dest,
            default,
        } = insn
        {
            self.emit_column_maybe_fused(cursor_id, column, dest, default);
            return;
        }
        self.insns.push((insn, self.insns.len()));
    }

    /// Secondary indexes identify WITHOUT ROWID rows by their composite primary key.
    /// Position that index-btree table explicitly; ordinary tables retain deferred rowid seeks.
    pub fn emit_deferred_seek(
        &mut self,
        index_cursor_id: CursorID,
        table_cursor_id: CursorID,
    ) -> Result<()> {
        // Amphora: a WITHOUT ROWID primary key read through the table's own cursor is the row
        // already (JoinedTable::reads_primary_key_through_table): nothing to find again.
        if index_cursor_id == table_cursor_id {
            return Ok(());
        }
        let index_type = self.get_cursor_type(index_cursor_id).cloned();
        let table_type = self.get_cursor_type(table_cursor_id).cloned();
        if let (Some(CursorType::BTreeIndex(index)), Some(CursorType::BTreeTable(table))) =
            (&index_type, &table_type)
        {
            if !table.has_rowid {
                let count = table.primary_key_columns.len();
                let start = self.alloc_registers(count);
                for (key, (name, _)) in table.primary_key_columns.iter().enumerate() {
                    let (logical, _) = table.get_column(name).ok_or_else(|| {
                        crate::LimboError::InternalError(
                            "WITHOUT ROWID primary key column missing".into(),
                        )
                    })?;
                    let physical = index
                        .columns
                        .iter()
                        .position(|column| column.expr.is_none() && column.pos_in_table == logical)
                        .ok_or_else(|| {
                            crate::LimboError::InternalError(
                                "secondary index lacks primary key locator".into(),
                            )
                        })?;
                    let dest = start.checked_add(key).ok_or_else(|| {
                        crate::LimboError::InternalError("primary key register overflow".into())
                    })?;
                    self.emit_column_or_rowid(index_cursor_id, physical, dest);
                }
                let found = self.allocate_label();
                self.emit_insn(Insn::Found {
                    cursor_id: table_cursor_id,
                    target_pc: found,
                    record_reg: start,
                    num_regs: count,
                });
                self.emit_halt_err(
                    1,
                    "secondary index references a missing WITHOUT ROWID row".into(),
                );
                self.preassign_label_to_next_insn(found);
                return Ok(());
            }
        }
        // Ephemeral rowid-free covering indexes have no base-table locator.
        if matches!(&index_type, Some(CursorType::BTreeIndex(index)) if !index.has_rowid) {
            return Ok(());
        }
        if !matches!(
            index_type,
            Some(CursorType::BTreeIndex(_) | CursorType::IndexMethod(_))
        ) {
            return Err(crate::LimboError::InternalError(
                "a deferred seek requires an index cursor".into(),
            ));
        }
        self.emit_insn(Insn::DeferredSeek {
            index_cursor_id,
            table_cursor_id,
        });
        Ok(())
    }

    /// Emits a `Column` or `ColumnRange` opcode, fusing it into an immediately preceding `Column`
    /// or `ColumnRange` on the same cursor when both the column index and the destination register
    /// are exactly consecutive and no label is set to target the current opcode.
    fn emit_column_maybe_fused(
        &mut self,
        cursor_id: CursorID,
        column: usize,
        dest: usize,
        default: Option<Value>,
    ) {
        if self.column_run_fusable(cursor_id) && !self.label_targets_next_insn() {
            if let Some((prev_insn, _)) = self.insns.last_mut() {
                match prev_insn {
                    Insn::Column {
                        cursor_id: prev_cursor,
                        column: prev_column,
                        dest: prev_dest,
                        default: prev_default,
                    } if *prev_cursor == cursor_id
                        && column == *prev_column + 1
                        && dest == *prev_dest + 1 =>
                    {
                        let defaults = vec![prev_default.take(), default];
                        *prev_insn = Insn::ColumnRange {
                            cursor_id,
                            start_column: *prev_column,
                            dest: *prev_dest,
                            defaults,
                        };
                        return;
                    }
                    Insn::ColumnRange {
                        cursor_id: prev_cursor,
                        start_column,
                        dest: prev_dest,
                        defaults,
                    } if *prev_cursor == cursor_id
                        && column == *start_column + defaults.len()
                        && dest == *prev_dest + defaults.len() =>
                    {
                        defaults.push(default);
                        return;
                    }
                    _ => {}
                }
            }
        }

        self.insns.push((
            Insn::Column {
                cursor_id,
                column,
                dest,
                default,
            },
            self.insns.len(),
        ));
    }

    fn column_run_fusable(&self, cursor_id: CursorID) -> bool {
        self.cursor_ref
            .get(cursor_id)
            .map(|(_, cursor_type)| cursor_type.accepts_column_range_fusing())
            .unwrap_or(false)
    }

    fn label_targets_next_insn(&self) -> bool {
        let Some(last) = self.insns.len().checked_sub(1) else {
            return false;
        };
        let last = last as u32;
        self.label_to_resolved_offset.contains(&Some(last))
    }

    /// Emit an instruction that should not start or extend a constant span on its own.
    /// If a parent constant span is already open, the instruction is emitted normally
    /// within that span (the parent's `is_constant` classification takes precedence).
    #[instrument(skip(self), level = Level::DEBUG)]
    pub fn emit_no_constant_insn(&mut self, insn: Insn) {
        if !self.constant_span_is_open() {
            self.constant_span_end_all();
        }
        self.emit_insn(insn);
    }

    pub fn close_cursors(&mut self, cursors: &[CursorID]) {
        for cursor in cursors {
            self.emit_insn(Insn::Close { cursor_id: *cursor });
        }
    }

    pub fn emit_string8(&mut self, value: String, dest: usize) {
        self.emit_insn(Insn::String8 { value, dest });
    }

    pub fn emit_string8_new_reg(&mut self, value: String) -> usize {
        let dest = self.alloc_register();
        self.emit_insn(Insn::String8 { value, dest });
        dest
    }

    pub fn emit_int(&mut self, value: i64, dest: usize) {
        self.emit_insn(Insn::Integer { value, dest });
    }

    pub fn emit_bool(&mut self, value: bool, dest: usize) {
        self.emit_insn(Insn::Integer {
            value: if value { 1 } else { 0 },
            dest,
        });
    }

    pub fn emit_null(&mut self, dest: usize, dest_end: Option<usize>) {
        self.emit_insn(Insn::Null { dest, dest_end });
    }

    pub fn emit_result_row(&mut self, start_reg: usize, count: usize) {
        self.emit_insn(Insn::ResultRow { start_reg, count });
    }

    fn emit_halt(&mut self, rollback: bool) {
        self.emit_insn(Insn::Halt {
            err_code: 0,
            description: if rollback {
                "rollback".to_string()
            } else {
                String::new()
            },
            on_error: None,
            description_reg: None,
        });
    }

    /// Emit a runtime refusal for an inconsistent cursor locator.
    pub fn emit_halt_err(&mut self, err_code: usize, description: String) {
        self.emit_insn(Insn::Halt {
            err_code,
            description,
            on_error: None,
            description_reg: None,
        });
    }

    pub fn add_comment(&mut self, insn_index: BranchOffset, comment: &'static str) {
        if let BuilderQueryMode::Explain | BuilderQueryMode::ExplainQueryPlan { .. } = self.mode {
            self.explain
                .comments
                .push((insn_index.as_offset_int(), comment));
        }
    }

    pub const fn get_query_mode(&self) -> QueryMode {
        self.mode.query_mode()
    }

    /// Prefer calling the emit_explain! macro instead.
    pub fn emit_explain_should_not_be_called_directly(&mut self, push: bool, detail: EqpDetail) {
        let BuilderQueryMode::ExplainQueryPlan {
            current_parent_idx, ..
        } = self.mode
        else {
            return;
        };
        self.emit_insn(Insn::Explain {
            p1: self.insns.len(),
            p2: current_parent_idx,
            detail: Box::new(detail),
        });
        if push {
            let emitted = self.insns.len() - 1;
            *self.current_parent_idx_mut() = Some(emitted);
        }
    }

    pub fn with_cte_materialization_eqp<T>(
        &mut self,
        cte_id: usize,
        name: &str,
        emit: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let insns_start = self.insns.len();
        let emitted = emit(self)?;
        if self.mode.is_explain_query_plan() {
            let node_ids: Vec<usize> = (insns_start..self.insns.len())
                .filter(|&i| matches!(self.insns[i].0, Insn::Explain { .. }))
                .collect();
            if !node_ids.is_empty() {
                self.explain
                    .cte_materializations
                    .push(EqpCteMaterialization {
                        cte_id,
                        name: name.to_string(),
                        node_ids,
                    });
            }
        }
        Ok(emitted)
    }

    pub fn pop_current_parent_explain(&mut self) {
        let BuilderQueryMode::ExplainQueryPlan {
            current_parent_idx: Some(current),
            ..
        } = self.mode
        else {
            return;
        };
        let (Insn::Explain { p2, .. }, _) = &self.insns[current] else {
            unreachable!("current_parent_idx must point to an Explain insn");
        };
        let grandparent = *p2;
        *self.current_parent_idx_mut() = grandparent;
    }

    /// Panics if `self.mode` is not `ExplainQueryPlan`.
    fn current_parent_idx_mut(&mut self) -> &mut Option<usize> {
        match &mut self.mode {
            BuilderQueryMode::ExplainQueryPlan {
                current_parent_idx, ..
            } => current_parent_idx,
            BuilderQueryMode::Normal | BuilderQueryMode::Explain => {
                unreachable!("caller must check EXPLAIN QUERY PLAN mode first")
            }
        }
    }

    pub fn mark_last_insn_constant(&mut self) {
        if self.constant_span_is_open() {
            // no need to mark this insn as constant as the surrounding parent expression is already constant
            return;
        }

        let prev = self.insns.len().saturating_sub(1);
        self.constant_spans.push((prev, prev));
    }

    fn emit_constant_insns(&mut self) {
        // Move compile-time constant instructions to the end of the program,
        // where they are executed once after Init jumps to it.

        // Stable partition: non-constant instructions first, then constant.
        // Since spans are sorted and non-overlapping, we track our position
        // in the span list and never look back - O(n + m) total, where
        // n = number of instructions, m = number of constant spans.
        let mut non_constant = Vec::with_capacity(self.insns.len());
        let mut constant = Vec::new();
        let mut span_idx = 0;

        for item in self.insns.drain(..) {
            let idx = item.1;

            // Advance past spans we've completely passed
            while span_idx < self.constant_spans.len() && self.constant_spans[span_idx].1 < idx {
                span_idx += 1;
            }

            // Check if current span contains this index
            let is_constant =
                span_idx < self.constant_spans.len() && self.constant_spans[span_idx].0 <= idx;

            if is_constant {
                constant.push(item);
            } else {
                non_constant.push(item);
            }
        }

        self.insns = non_constant;
        self.insns.extend(constant);

        // Build old index -> new position mapping
        let mut old_to_new = vec![0usize; self.insns.len()];
        for (new_pos, (_, old_idx)) in self.insns.iter().enumerate() {
            old_to_new[*old_idx] = new_pos;
        }

        for resolved_offset in self.label_to_resolved_offset.iter_mut() {
            if let Some(old_offset) = resolved_offset {
                *resolved_offset = Some(old_to_new[*old_offset as usize] as u32);
            }
        }

        self.explain.remap_insn_indices(&old_to_new);

        if self.mode.is_explain_query_plan() {
            for i in 0..self.insns.len() {
                let (Insn::Explain { p2, .. }, _) = &self.insns[i] else {
                    continue;
                };

                let new_p2 = p2.map(|old| old_to_new[old]);

                let (Insn::Explain { p1, p2, .. }, _) = &mut self.insns[i] else {
                    unreachable!();
                };

                *p1 = i;
                *p2 = new_p2;
            }

            let current_parent_idx = self.current_parent_idx_mut();
            *current_parent_idx = current_parent_idx.map(|old| old_to_new[old]);
        }
    }

    pub const fn offset(&self) -> BranchOffset {
        BranchOffset::Offset(self.insns.len() as InsnReference)
    }

    pub fn allocate_label(&mut self) -> BranchOffset {
        let label_n = self.label_to_resolved_offset.len();
        self.label_to_resolved_offset.push(None);
        BranchOffset::Label(label_n as u32)
    }

    /// Resolve a label to whatever instruction follows the one that was
    /// last emitted.
    ///
    /// Use this when your use case is: "the program should jump to whatever instruction
    /// follows the one that was previously emitted", and you don't care exactly
    /// which instruction that is. Examples include "the start of a loop", or
    /// "after the loop ends".
    ///
    /// It is important to handle those cases this way, because the precise
    /// instruction that follows any given instruction might change due to
    /// reordering the emitted instructions.
    #[inline]
    pub fn preassign_label_to_next_insn(&mut self, label: BranchOffset) {
        let BranchOffset::Label(label_number) = label else {
            unreachable!("preassign_label_to_next_insn requires a Label, got {label:?}");
        };
        let anchor = self.offset().as_offset_int().saturating_sub(1);
        self.label_to_resolved_offset[label_number as usize] = Some(anchor);
    }

    /// Resolve `dest` so that it ends up pointing at the same final offset as
    /// `anchor`. `anchor` must already be preassigned. Use when several labels
    /// have to target the same logical program point but the point was
    /// anchored earlier (or in a different function) and
    /// `preassign_label_to_next_insn` cannot be called again at that moment.
    ///
    /// Using this helper (instead of capturing a raw `BranchOffset::Offset`
    /// from `program.offset()` and passing it to multiple resolutions) keeps
    /// all the linked labels correctly remapped when `emit_constant_insns`
    /// hoists compile-time constants — raw offsets don't get remapped, but
    /// label resolutions do.
    #[inline]
    pub fn link_label_to_other_label(&mut self, dest: BranchOffset, anchor: BranchOffset) {
        let BranchOffset::Label(dest_n) = dest else {
            unreachable!("link_label_to_other_label dest must be a Label, got {dest:?}");
        };
        let BranchOffset::Label(anchor_n) = anchor else {
            unreachable!("link_label_to_other_label anchor must be a Label, got {anchor:?}");
        };
        let resolution = self.label_to_resolved_offset[anchor_n as usize]
            .expect("anchor label must already be preassigned/resolved");
        self.label_to_resolved_offset[dest_n as usize] = Some(resolution);
    }

    /// Resolve unresolved labels to a specific offset in the instruction list.
    ///
    /// This function scans all instructions and resolves any labels to their corresponding offsets.
    /// It ensures that all labels are resolved correctly and updates the target program counter (PC)
    /// of each instruction that references a label.
    pub fn resolve_labels(&mut self) -> crate::Result<()> {
        let resolve = |pc: &mut BranchOffset, insn_name: &str| -> crate::Result<()> {
            if let BranchOffset::Label(label) = pc {
                let Some(Some(anchor)) = self.label_to_resolved_offset.get(*label as usize) else {
                    crate::bail_corrupt_error!(
                        "Reference to undefined or unresolved label in {insn_name}: {label}"
                    );
                };
                *pc = BranchOffset::Offset(anchor + 1);
            }
            Ok(())
        };
        for (insn, _) in self.insns.iter_mut() {
            match insn {
                Insn::Init { target_pc } => {
                    resolve(target_pc, "Init")?;
                }
                Insn::Eq {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Eq")?;
                }
                Insn::Ne {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Ne")?;
                }
                Insn::Lt {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Lt")?;
                }
                Insn::Le {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Le")?;
                }
                Insn::Gt {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Gt")?;
                }
                Insn::Ge {
                    lhs: _lhs,
                    rhs: _rhs,
                    target_pc,
                    ..
                } => {
                    resolve(target_pc, "Ge")?;
                }
                Insn::If {
                    reg: _reg,
                    target_pc,
                    jump_if_null: _,
                } => {
                    resolve(target_pc, "If")?;
                }
                Insn::IfNot {
                    reg: _reg,
                    target_pc,
                    jump_if_null: _,
                } => {
                    resolve(target_pc, "IfNot")?;
                }
                Insn::Rewind { pc_if_empty, .. } => {
                    resolve(pc_if_empty, "Rewind")?;
                }
                Insn::Last { pc_if_empty, .. } => {
                    resolve(pc_if_empty, "Last")?;
                }
                Insn::Goto { target_pc } => {
                    resolve(target_pc, "Goto")?;
                }
                Insn::DecrJumpZero {
                    reg: _reg,
                    target_pc,
                } => {
                    resolve(target_pc, "DecrJumpZero")?;
                }
                Insn::SorterNext {
                    cursor_id: _cursor_id,
                    pc_if_next,
                } => {
                    resolve(pc_if_next, "SorterNext")?;
                }
                Insn::SorterSort { pc_if_empty, .. } => {
                    resolve(pc_if_empty, "SorterSort")?;
                }
                Insn::BulkInsert { data } => match &mut data.source {
                    crate::storage::bulk_insert::BulkBatchSource::FreshIndexDirect(spec) => {
                        resolve(&mut spec.pc_done, "BulkInsert(FreshIndexDirect)")?;
                    }
                    crate::storage::bulk_insert::BulkBatchSource::FreshIndexFromSorter(spec) => {
                        resolve(&mut spec.pc_done, "BulkInsert(FreshIndexFromSorter)")?;
                    }
                    crate::storage::bulk_insert::BulkBatchSource::Template { .. }
                    | crate::storage::bulk_insert::BulkBatchSource::Direct(_) => {}
                },
                Insn::SorterCompare {
                    pc_when_nonequal: target_pc,
                    ..
                } => {
                    resolve(target_pc, "SorterCompare")?;
                }
                Insn::NotNull {
                    reg: _reg,
                    target_pc,
                } => {
                    resolve(target_pc, "NotNull")?;
                }
                Insn::IsType { target_pc, .. } => {
                    resolve(target_pc, "IsType")?;
                }
                Insn::IfNullRow { target_pc, .. } => {
                    resolve(target_pc, "IfNullRow")?;
                }
                Insn::ColumnHasField { target_pc, .. } => {
                    resolve(target_pc, "ColumnHasField")?;
                }
                Insn::ColumnLike {
                    outcome: crate::vdbe::insn::ColumnLikeOutcome::Jump { target_pc, .. },
                    ..
                } => {
                    resolve(target_pc, "ColumnLike")?;
                }
                Insn::IfPos { target_pc, .. } => {
                    resolve(target_pc, "IfPos")?;
                }
                Insn::Next { pc_if_next, .. } => {
                    resolve(pc_if_next, "Next")?;
                }
                Insn::Once {
                    target_pc_when_reentered,
                    ..
                } => {
                    resolve(target_pc_when_reentered, "Once")?;
                }
                Insn::ResetOnce { region_end, .. } => {
                    resolve(region_end, "ResetOnce")?;
                }
                Insn::Prev { pc_if_prev, .. } => {
                    resolve(pc_if_prev, "Prev")?;
                }
                Insn::InitCoroutine {
                    yield_reg: _,
                    jump_on_definition,
                    start_offset,
                } => {
                    resolve(jump_on_definition, "InitCoroutine")?;
                    resolve(start_offset, "InitCoroutine")?;
                }
                Insn::NotExists {
                    cursor: _,
                    rowid_reg: _,
                    target_pc,
                } => {
                    resolve(target_pc, "NotExists")?;
                }
                Insn::LockRow { held, gone, .. } => {
                    resolve(held, "LockRow")?;
                    resolve(gone, "LockRow")?;
                }
                Insn::MustBeInt {
                    target_pc: Some(target_pc),
                    ..
                } => {
                    resolve(target_pc, "MustBeInt")?;
                }
                Insn::Yield {
                    yield_reg: _,
                    end_offset,
                    subtype_clear_start_reg: _,
                    subtype_clear_count: _,
                } => {
                    resolve(end_offset, "Yield")?;
                }
                Insn::SeekRowid { target_pc, .. } => {
                    resolve(target_pc, "SeekRowid")?;
                }
                Insn::Gosub { target_pc, .. } => {
                    resolve(target_pc, "Gosub")?;
                }
                Insn::Jump {
                    target_pc_eq,
                    target_pc_lt,
                    target_pc_gt,
                } => {
                    resolve(target_pc_eq, "Jump")?;
                    resolve(target_pc_lt, "Jump")?;
                    resolve(target_pc_gt, "Jump")?;
                }
                Insn::SeekGE { target_pc, .. } => resolve(target_pc, "SeekGE")?,
                Insn::SeekGT { target_pc, .. } => resolve(target_pc, "SeekGT")?,
                Insn::SeekLE { target_pc, .. } => resolve(target_pc, "SeekLE")?,
                Insn::SeekLT { target_pc, .. } => resolve(target_pc, "SeekLT")?,
                Insn::IdxGE { target_pc, .. } => resolve(target_pc, "IdxGE")?,
                Insn::IdxLE { target_pc, .. } => resolve(target_pc, "IdxLE")?,
                Insn::IdxGT { target_pc, .. } => resolve(target_pc, "IdxGT")?,
                Insn::IdxLT { target_pc, .. } => resolve(target_pc, "IdxLT")?,
                Insn::SorterRejects { target_pc, .. } => resolve(target_pc, "SorterRejects")?,
                Insn::IndexMethodQuery { pc_if_empty, .. } => {
                    resolve(pc_if_empty, "IndexMethodQuery")?;
                }
                Insn::IsNull { reg: _, target_pc } => resolve(target_pc, "IsNull")?,
                Insn::VNext { pc_if_next, .. } => resolve(pc_if_next, "VNext")?,
                Insn::VFilter { pc_if_empty, .. } => resolve(pc_if_empty, "VFilter")?,
                Insn::RowSetRead { pc_if_empty, .. } => resolve(pc_if_empty, "RowSetRead")?,
                Insn::RowSetTest { pc_if_found, .. } => resolve(pc_if_found, "RowSetTest")?,
                Insn::NoConflict { target_pc, .. } => resolve(target_pc, "NoConflict")?,
                Insn::Found { target_pc, .. } => resolve(target_pc, "Found")?,
                Insn::NotFound { target_pc, .. } => resolve(target_pc, "NotFound")?,
                Insn::FkIfZero { target_pc, .. } => resolve(target_pc, "FkIfZero")?,
                Insn::Filter { target_pc, .. } => resolve(target_pc, "Filter")?,
                Insn::HashProbe {
                    target_pc,
                    deferred_target_pc,
                    ..
                } => {
                    resolve(target_pc, "HashProbe")?;
                    resolve(deferred_target_pc, "HashProbe")?;
                }
                Insn::HashNext { target_pc, .. } => resolve(target_pc, "HashNext")?,
                Insn::HashLookup { data } => resolve(&mut data.target_pc, "HashLookup")?,
                Insn::HashExpand { data } => resolve(&mut data.target_pc, "HashExpand")?,
                Insn::HashColtIntersect { data } => {
                    resolve(&mut data.target_pc, "HashColtIntersect")?
                }
                Insn::HashColtNext { data } => resolve(&mut data.target_pc, "HashColtNext")?,
                Insn::JoinSwitchStep { data } => {
                    resolve(&mut data.build_pc, "JoinSwitchStep")?;
                    resolve(&mut data.probe_pc, "JoinSwitchStep")?;
                }
                Insn::JoinSwitchHash { target_pc, .. } => resolve(target_pc, "JoinSwitchHash")?,
                Insn::JoinSwitchBuilt { data } => resolve(&mut data.target_pc, "JoinSwitchBuilt")?,
                Insn::StarProbes { data } => resolve(&mut data.target_pc, "StarProbes")?,
                Insn::FilterInit { data } => resolve(&mut data.pc_if_empty, "FilterInit")?,
                Insn::HashDistinct { data } => resolve(&mut data.target_pc, "HashDistinct")?,
                Insn::GroupFind { data } => resolve(&mut data.target_pc_full, "GroupFind")?,
                Insn::GroupDrain { data } => resolve(&mut data.target_pc_done, "GroupDrain")?,
                Insn::MorselAggregate { data } => {
                    resolve(&mut data.target_pc_serial, "MorselAggregate")?;
                    if let Some(body) = data.body.as_mut() {
                        // An outer join's ON code (lane qs6-12) and a chain's links' (lane qs6-14).
                        if let Some(on) = body.on.as_mut() {
                            resolve(on, "MorselAggregate")?;
                        }
                        for (from, pass) in body.links_on.iter_mut().flatten() {
                            resolve(from, "MorselAggregate")?;
                            resolve(pass, "MorselAggregate")?;
                        }
                        resolve(&mut body.start, "MorselAggregate")?;
                        resolve(&mut body.keep, "MorselAggregate")?;
                        resolve(&mut body.skip, "MorselAggregate")?;
                    }
                }
                Insn::MorselNext { target_pc_done, .. } => resolve(target_pc_done, "MorselNext")?,
                Insn::HashMarkFirstMatch { target_pc, .. } => {
                    resolve(target_pc, "HashMarkFirstMatch")?
                }
                Insn::HashScanUnmatched { target_pc, .. } => {
                    resolve(target_pc, "HashScanUnmatched")?
                }
                Insn::HashNextUnmatched { target_pc, .. } => {
                    resolve(target_pc, "HashNextUnmatched")?
                }
                Insn::HashGraceInit { target_pc, .. } => resolve(target_pc, "HashGraceInit")?,
                Insn::HashGraceLoadPartition { target_pc, .. } => {
                    resolve(target_pc, "HashGraceLoadPartition")?
                }
                Insn::HashGraceNextProbe { target_pc, .. } => {
                    resolve(target_pc, "HashGraceNextProbe")?
                }
                Insn::HashGraceAdvancePartition { target_pc, .. } => {
                    resolve(target_pc, "HashGraceAdvancePartition")?
                }
                Insn::Program {
                    ignore_jump_target, ..
                } => resolve(ignore_jump_target, "Program")?,
                _ => {}
            }
        }
        self.label_to_resolved_offset.clear();
        Ok(())
    }

    /// Use a different table cursor until [`Self::clear_table_cursor_override`] removes it.
    pub fn set_table_cursor_override(
        &mut self,
        table_ref_id: TableInternalId,
        cursor_id: CursorID,
    ) {
        self.cursor_overrides
            .push((CursorKey::table(table_ref_id), cursor_id));
    }

    /// Remove the newest table-cursor mapping for this table reference.
    pub fn clear_table_cursor_override(&mut self, table_ref_id: TableInternalId) {
        let key = CursorKey::table(table_ref_id);
        if let Some(position) = self
            .cursor_overrides
            .iter()
            .rposition(|(candidate, _)| candidate.equals(&key))
        {
            self.cursor_overrides.remove(position);
        }
    }

    /// Clear all cursor overrides.
    pub fn clear_all_cursor_overrides(&mut self) {
        self.cursor_overrides.clear();
    }

    /// Return true if this table reference has a temporary table cursor.
    pub fn has_table_cursor_override(&self, table_ref_id: TableInternalId) -> bool {
        let key = CursorKey::table(table_ref_id);
        self.cursor_overrides
            .iter()
            .any(|(candidate, _)| candidate.equals(&key))
    }

    /// Emit code with temporary cursor mappings, then restore the prior mappings.
    /// The mappings are also restored when code generation returns an error.
    pub fn with_cursor_overrides<T>(
        &mut self,
        overrides: &[(CursorKey, CursorID)],
        emit: impl FnOnce(&mut Self) -> Result<T>,
    ) -> Result<T> {
        let previous_overrides = self.cursor_overrides.clone();
        self.cursor_overrides.extend_from_slice(overrides);
        let result = emit(self);
        self.cursor_overrides = previous_overrides;
        result
    }

    // translate [CursorKey] to cursor id
    pub fn resolve_cursor_id_safe(&self, key: &CursorKey) -> Option<CursorID> {
        if let Some((_, cursor_id)) = self
            .cursor_overrides
            .iter()
            .rev()
            .find(|(candidate, _)| candidate.equals(key))
        {
            return Some(*cursor_id);
        }
        self.cursor_ref
            .iter()
            .position(|(k, _)| k.as_ref().is_some_and(|k| k.equals(key)))
    }

    pub fn resolve_cursor_id(&self, key: &CursorKey) -> CursorID {
        self.resolve_cursor_id_safe(key)
            .unwrap_or_else(|| panic!("Cursor not found: {key:?}"))
    }

    /// Resolve the first allocated index cursor for a given table reference.
    /// This method exists due to a limitation of our translation system where
    /// a subquery that references an outer query table cannot know whether a
    /// table cursor, index cursor, or both were opened for that table reference.
    /// Hence: currently we first try to resolve a table cursor, and if that fails,
    /// we resolve an index cursor via this method.
    pub fn resolve_any_index_cursor_id_for_table(&self, table_ref_id: TableInternalId) -> CursorID {
        self.resolve_any_index_cursor_id_for_table_safe(table_ref_id)
            .unwrap_or_else(|| panic!("No index cursor found for table {table_ref_id}"))
    }

    pub fn resolve_any_index_cursor_id_for_table_safe(
        &self,
        table_ref_id: TableInternalId,
    ) -> Option<CursorID> {
        self.cursor_ref.iter().position(|(k, _)| {
            k.as_ref()
                .is_some_and(|k| k.table_reference_id == table_ref_id && k.index.is_some())
        })
    }

    /// Resolve the [Index] that a given cursor is associated with.
    pub fn resolve_index_for_cursor_id(&self, cursor_id: CursorID) -> Arc<Index> {
        let cursor_ref = &self
            .cursor_ref
            .get(cursor_id)
            .unwrap_or_else(|| panic!("Cursor not found: {cursor_id}"))
            .1;
        let CursorType::BTreeIndex(index) = cursor_ref else {
            panic!("Cursor is not an index: {cursor_id}");
        };
        index.clone()
    }

    /// Get the [CursorType] of a given cursor.
    pub fn get_cursor_type(&self, cursor_id: CursorID) -> Option<&CursorType> {
        self.cursor_ref
            .get(cursor_id)
            .map(|(_, cursor_type)| cursor_type)
    }

    pub const fn set_collation(&mut self, c: Option<(CollationSeq, bool)>) {
        self.collation = c
    }

    pub const fn curr_collation_ctx(&self) -> Option<(CollationSeq, bool)> {
        self.collation
    }

    pub fn curr_collation(&self) -> Option<CollationSeq> {
        self.collation.map(|c| c.0)
    }

    pub const fn reset_collation(&mut self) {
        self.collation = None;
    }

    #[inline]
    pub fn nested<T>(&mut self, body: impl FnOnce(&mut Self) -> T) -> T {
        self.incr_nesting();
        let res = body(self);
        self.decr_nesting();
        res
    }

    #[inline]
    const fn incr_nesting(&mut self) {
        self.nested_level += 1;
    }

    #[inline]
    const fn decr_nesting(&mut self) {
        self.nested_level -= 1;
    }

    /// Returns true if we are inside a nested subquery context.
    #[inline]
    pub const fn is_nested(&self) -> bool {
        self.nested_level > 0
    }

    /// Initialize the program with basic setup and return initial metadata and labels
    pub fn prologue(&mut self) {
        if self.flags.is_subprogram() {
            // Subprograms (triggers, FK actions) don't need Transaction - they run within parent's tx
            self.init_label = self.allocate_label();
            self.emit_insn(Insn::Init {
                target_pc: self.init_label,
            });
            self.preassign_label_to_next_insn(self.init_label);
            self.start_offset = self.offset();
            return;
        }
        if self.nested_level == 0 {
            self.init_label = self.allocate_label();

            self.emit_insn(Insn::Init {
                target_pc: self.init_label,
            });

            self.start_offset = self.offset();
        }
    }

    /// Tries to mirror: <https://github.com/sqlite/sqlite/blob/e77e589a35862f6ac9c4141cfd1beb2844b84c61/src/build.c#L5379>
    pub fn begin_write_operation(&mut self) -> Result<(), alloc::TryReserveError> {
        self.txn_mode = TransactionMode::Write;
        self.write_databases.set(crate::MAIN_DB_ID)
    }

    /// Begin a write operation on a specific database (for attached databases).
    pub fn begin_write_on_database(
        &mut self,
        database_id: usize,
        schema_cookie: u32,
    ) -> Result<(), alloc::TryReserveError> {
        self.txn_mode = TransactionMode::Write;
        self.write_databases.set(database_id)?;
        self.write_database_cookies
            .insert(database_id, schema_cookie);
        Ok(())
    }

    pub fn begin_read_operation(&mut self) -> Result<(), alloc::TryReserveError> {
        // Just override the transaction mode when it is None
        if matches!(self.txn_mode, TransactionMode::None) {
            self.txn_mode = TransactionMode::Read;
        }
        self.read_databases.set(crate::MAIN_DB_ID)
    }

    /// Begin a read operation on a specific attached database.
    /// This ensures a Transaction instruction is emitted for the attached pager
    /// so that a WAL read lock is acquired.
    pub fn begin_read_on_database(
        &mut self,
        database_id: usize,
        schema_cookie: u32,
    ) -> Result<(), alloc::TryReserveError> {
        if matches!(self.txn_mode, TransactionMode::None) {
            self.txn_mode = TransactionMode::Read;
        }
        self.read_databases.set(database_id)?;
        self.read_database_cookies
            .insert(database_id, schema_cookie);
        Ok(())
    }

    pub const fn begin_concurrent_operation(&mut self) {
        self.txn_mode = TransactionMode::Concurrent;
    }

    /// Indicates the rollback behvaiour for the halt instruction in epilogue
    pub const fn rollback(&mut self) {
        self.flags.set_rollback(true);
    }

    /// Clean up and finalize the program, resolving any remaining labels
    /// Note that although these are the final instructions, typically an SQLite
    /// query will jump to the Transaction instruction via init_label.
    pub fn epilogue(&mut self, schema: &Schema) {
        if self.flags.is_subprogram() {
            // Subprograms (triggers, FK actions) just emit Halt without Transaction
            let description = if self.trigger.is_some() {
                "trigger"
            } else {
                "fk action"
            };
            self.emit_insn(Insn::Halt {
                err_code: 0,
                description: description.to_string(),
                on_error: None,
                description_reg: None,
            });
            return;
        }
        if self.nested_level == 0 {
            // "rollback" flag is used to determine if halt should rollback the transaction.
            self.emit_halt(self.flags.rollback());
            self.preassign_label_to_next_insn(self.init_label);

            if !matches!(self.txn_mode, TransactionMode::None) {
                let write_dbs = self.write_databases.clone();
                for db_id in &write_dbs {
                    let schema_cookie = if db_id == crate::MAIN_DB_ID {
                        schema.schema_version
                    } else {
                        self.write_database_cookies
                            .get(&db_id)
                            .copied()
                            .unwrap_or(0)
                    };
                    self.emit_insn(Insn::Transaction {
                        db: db_id,
                        tx_mode: self.txn_mode,
                        schema_cookie,
                    });
                }
                // Emit Transaction for each non-main database that only needs a read
                // (skip databases already covered by write_databases)
                let read_dbs = self.read_databases.clone();
                for db_id in &read_dbs {
                    if !write_dbs.get(db_id) {
                        let schema_cookie = if db_id == crate::MAIN_DB_ID {
                            schema.schema_version
                        } else {
                            self.read_database_cookies.get(&db_id).copied().unwrap_or(0)
                        };
                        self.emit_insn(Insn::Transaction {
                            db: db_id,
                            tx_mode: TransactionMode::Read,
                            schema_cookie,
                        });
                    }
                }
            }

            if !self.constant_spans.is_empty() {
                self.emit_constant_insns();
            }
            self.emit_insn(Insn::Goto {
                target_pc: self.start_offset,
            });
        }
    }

    /// Checks whether `table` or any of its indices has been opened in the program
    pub fn is_table_open(&self, table: &Table) -> bool {
        self.table_references.contains_table(table)
    }

    /// Returns true if the cursor is backed by a table or index B-tree.
    pub fn cursor_is_btree(&self, cursor_id: CursorID) -> bool {
        matches!(
            self.cursor_ref[cursor_id].1,
            CursorType::BTreeTable(_) | CursorType::BTreeIndex(_)
        )
    }

    /// Returns the BTreeTable for the given cursor, if it is a BTreeTable cursor.
    pub fn btree_table_from_cursor(&self, cursor_id: CursorID) -> Option<&Arc<BTreeTable>> {
        match &self.cursor_ref[cursor_id].1 {
            CursorType::BTreeTable(t) => Some(t),
            _ => None,
        }
    }

    #[inline]
    pub fn cursor_loop<R>(
        &mut self,
        cursor_id: CursorID,
        f: impl FnOnce(&mut ProgramBuilder, usize) -> R,
    ) -> R {
        let loop_start = self.allocate_label();
        let loop_end = self.allocate_label();

        self.emit_insn(Insn::Rewind {
            cursor_id,
            pc_if_empty: loop_end,
        });
        self.preassign_label_to_next_insn(loop_start);

        let rowid = self.alloc_register();

        self.emit_insn(Insn::RowId {
            cursor_id,
            dest: rowid,
        });

        self.emit_insn(Insn::IsNull {
            reg: rowid,
            target_pc: loop_end,
        });

        let result = f(self, rowid);

        self.emit_insn(Insn::Next {
            cursor_id,
            pc_if_next: loop_start,
            fullscan: false,
            is_index: false,
        });
        self.preassign_label_to_next_insn(loop_end);
        result
    }

    pub fn emit_column_or_rowid(&mut self, cursor_id: CursorID, column: usize, out: usize) {
        let (_, cursor_type) = self.cursor_ref.get(cursor_id).expect("cursor_id is valid");
        if let CursorType::BTreeTable(btree) = cursor_type {
            let column_def = btree
                .columns()
                .get(column)
                .expect("column index out of bounds");
            if column_def.is_rowid_alias() {
                // Consume the suppress_column_default flag so it doesn't
                // leak to the next column (emit_column normally consumes it).
                self.flags.set_suppress_column_default(false);
                self.emit_insn(Insn::RowId {
                    cursor_id,
                    dest: out,
                });
            } else {
                self.emit_column(cursor_id, column, out);
            }
        } else {
            self.emit_column(cursor_id, column, out);
        }
    }

    /// Emit a ColumnHasField instruction that jumps to `target_pc` if the
    /// cursor's record has a field at the given logical column index.
    /// Falls through if the record is short (ALTER TABLE ADD COLUMN).
    pub fn emit_column_has_field(
        &mut self,
        cursor_id: CursorID,
        column: usize,
        target_pc: BranchOffset,
    ) {
        let (_, cursor_type) = self.cursor_ref.get(cursor_id).expect("cursor_id is valid");
        let physical_column = match cursor_type {
            CursorType::BTreeTable(btree) => btree.logical_to_physical_column(column),
            _ => column,
        };
        self.emit_insn(Insn::ColumnHasField {
            cursor_id,
            column: physical_column,
            target_pc,
        });
    }

    /// Emits a fused zero-copy `Insn::ColumnLike` for logical column `column` of `cursor_id`.
    pub fn emit_column_like(
        &mut self,
        cursor_id: CursorID,
        column: usize,
        pattern_reg: usize,
        escape_reg: Option<usize>,
        outcome: crate::vdbe::insn::ColumnLikeOutcome,
    ) -> crate::Result<()> {
        let Some((_, cursor_type)) = self.cursor_ref.get(cursor_id) else {
            return Err(crate::LimboError::InternalError(format!(
                "emit_column_like: cursor id {cursor_id} out of bounds"
            )));
        };
        let physical_column = match cursor_type {
            CursorType::BTreeTable(btree) => btree.logical_to_physical_column(column),
            _ => column,
        };
        let default = match cursor_type {
            CursorType::BTreeTable(btree) => btree.columns().get(column).and_then(|col| {
                col.default
                    .as_ref()
                    .and_then(|expr| folded_default(expr, col.affinity()))
            }),
            CursorType::BTreeIndex(index) => index
                .columns
                .get(column)
                .and_then(|col| col.default.as_ref())
                .and_then(|expr| folded_default(expr, Affinity::Blob)),
            CursorType::MaterializedView(btree, _) => btree.columns().get(column).and_then(|col| {
                col.default
                    .as_ref()
                    .and_then(|expr| folded_default(expr, col.affinity()))
            }),
            _ => None,
        };
        let default = if self.flags.suppress_column_default() {
            self.flags.set_suppress_column_default(false);
            None
        } else {
            default.map(Box::new)
        };
        let matcher_slot = self.next_like_matcher_slot;
        self.next_like_matcher_slot = self
            .next_like_matcher_slot
            .checked_add(1)
            .ok_or_else(|| crate::LimboError::InternalError("LIKE matcher slot overflow".into()))?;
        self.emit_insn(Insn::ColumnLike {
            cursor_id,
            column: physical_column,
            pattern_reg,
            escape_reg,
            outcome,
            default,
            matcher_slot,
        });
        Ok(())
    }

    /// Emit an Affinity instruction for a single register with the given column affinity.
    pub fn emit_column_affinity(&mut self, register: usize, affinity: Affinity) {
        if matches!(affinity, Affinity::Blob | Affinity::None) {
            return;
        }
        self.emit_insn(Insn::Affinity {
            start_reg: register,
            count: NonZeroUsize::MIN,
            affinities: affinity.aff_mask().to_string(),
        });
    }

    fn emit_column(&mut self, cursor_id: CursorID, column: usize, out: usize) {
        let (_, cursor_type) = self.cursor_ref.get(cursor_id).expect("cursor_id is valid");

        if let CursorType::BTreeTable(btree) = cursor_type {
            let column_def = btree
                .columns()
                .get(column)
                .expect("column index out of bounds");
            turso_assert!(
                !column_def.is_virtual_generated(),
                "emit_column called with virtual generated column index",
                {"column_index": column}
            );
        }

        let physical_column = match cursor_type {
            CursorType::BTreeTable(btree) => btree.logical_to_physical_column(column),
            _ => column,
        };

        let default = 'value: {
            let default = match cursor_type {
                CursorType::BTreeTable(btree) => &btree.columns()[column].default,
                CursorType::BTreeIndex(index) => &index.columns[column].default,
                CursorType::MaterializedView(btree, _) => &btree.columns()[column].default,
                _ => break 'value None,
            };

            let Some(ref default_expr) = default else {
                break 'value None;
            };
            let affinity = match cursor_type {
                CursorType::BTreeTable(btree) => btree.columns()[column].affinity(),
                CursorType::MaterializedView(btree, _) => btree.columns()[column].affinity(),
                _ => Affinity::Blob,
            };
            folded_default(default_expr, affinity)
        };

        let default = if self.flags.suppress_column_default() {
            self.flags.set_suppress_column_default(false);
            None
        } else {
            default
        };

        self.emit_insn(Insn::Column {
            cursor_id,
            column: physical_column,
            dest: out,
            default,
        });
    }

    pub fn build_prepared_program(
        mut self,
        prepare_context: PrepareContext,
        change_cnt_on: bool,
        sql: &str,
    ) -> crate::Result<PreparedProgram> {
        self.resolve_labels()?;

        // Fill in the is_index field on Next and Prev, now that we know all cursor types
        for (insn, _) in self.insns.iter_mut() {
            if let Insn::Next {
                cursor_id,
                is_index,
                ..
            }
            | Insn::Prev {
                cursor_id,
                is_index,
                ..
            } = insn
            {
                *is_index = self
                    .cursor_ref
                    .get(*cursor_id)
                    .is_some_and(|(_, cursor_type)| cursor_type.is_index());
            }
        }

        self.parameters.list.dedup();

        // Mirrors SQLite's: usesStmtJournal = isMultiWrite && mayAbort
        // Statement journals are only needed when a statement writes multiple rows AND could
        // abort midway (e.g. constraint violation). Single-row writes are atomic and don't
        // need statement-level rollback. Both flags default to true; specific translate paths
        // (e.g., single-row INSERT) set is_multi_write=false to opt out.
        let needs_stmt_subtransactions = matches!(self.txn_mode, TransactionMode::Write)
            && self.flags.is_multi_write()
            && self.may_abort();

        let row_count_sites = self
            .row_counters
            .take()
            .map(|counters| counters.sites)
            .unwrap_or_default();
        let memory_tables = memory_tables(&self.insns);
        let writes_pager_header = super::writes_pager_header(&self.insns);
        let reads_pager_directly = super::reads_pager_directly(&self.insns);
        let uses_blob_io = self.flags.uses_blob_io();
        let refreshes_analyze_stats = sql
            .trim_start()
            .as_bytes()
            .get(..7)
            .is_some_and(|head| head.eq_ignore_ascii_case(b"ANALYZE"));
        let rowid_point_lookup = if self.flags.readonly()
            && !self.flags.is_subprogram()
            && !writes_pager_header
            && !reads_pager_directly
            && !uses_blob_io
            && !refreshes_analyze_stats
            && self.write_databases.is_empty()
            && row_count_sites.is_empty()
        {
            super::rowid_point_lookup::RowidPointLookupPlan::for_program(
                &self.insns,
                &self.cursor_ref,
                self.next_free_register,
            )
        } else {
            None
        };
        let columnar_walk_plans = if self.flags.readonly() && !self.flags.is_subprogram() {
            build_columnar_walk_plans(&self.insns, &self.cursor_ref)
        } else {
            Vec::new()
        };
        let prepared = PreparedProgram {
            row_count_sites,
            max_registers: self.next_free_register,
            memory_tables,
            insns: self.insns,
            cursor_ref: self.cursor_ref,
            explain: self.explain,
            parameters: self.parameters,
            change_cnt_on,
            readonly: self.flags.readonly(),
            result_columns: self.result_columns,
            table_references: self.table_references,
            output_rows: self.output_rows,
            plan_cost: self.plan_cost,
            reads_parameter_values: self.reads_parameter_values,
            planned_tables: self.planned_tables,
            join_orders: self.join_orders,
            fast_planned: self.fast_planned,
            planned_filters: self.planned_filters,
            planned_subqueries: self.planned_subqueries,
            write_target: self.write_target,
            sql: sql.to_string(),
            bridged_ast: None,
            refreshes_analyze_stats,
            needs_stmt_subtransactions: crate::Arc::new(crate::AtomicBool::new(
                needs_stmt_subtransactions,
            )),
            trigger: self.trigger.take(),
            is_subprogram: self.flags.is_subprogram(),
            prepare_context,
            write_databases: self.write_databases,
            skip_hints: self.skip_hints,
            read_databases: self.read_databases,
            leaf_batch_plan: None,
            rowid_point_lookup,
            writes_pager_header,
            reads_pager_directly,
            uses_blob_io,
            columnar_walk_plans,
        };
        Ok(prepared)
    }

    #[amphora_engine_macros::trace_stack]
    pub fn build(
        self,
        connection: Arc<Connection>,
        change_cnt_on: bool,
        sql: &str,
    ) -> crate::Result<Program> {
        let prepare_context = PrepareContext::from_connection(&connection);
        let mut prepared = self.build_prepared_program(prepare_context, change_cnt_on, sql)?;
        // Amphora (QT.7): a read-only program's scans read their leaves by column batches when
        // the connection's switch is on; a program that writes keeps the row-at-a-time read.
        if connection.vectorized_scans() && prepared.readonly {
            prepared.leaf_batch_plan =
                super::leaf_batch::BatchPlan::for_program(&prepared.insns, &prepared.cursor_ref)
                    .map(Arc::new);
        }
        Ok(Program::from_prepared(Arc::new(prepared), connection))
    }
}

/// The distinct hash and group tables `insns` build: each `HashBuild`, `HashDistinct` and
/// `GroupFind` names its table, and a table built in two places counts once. A loop over the
/// program's instructions, which are already bounded by the program.
fn memory_tables(insns: &[(Insn, usize)]) -> usize {
    let mut hash = Vec::new();
    let mut group = Vec::new();
    for (insn, _) in insns {
        match insn {
            Insn::HashBuild { data } => hash.push(data.hash_table_id),
            Insn::HashDistinct { data } => hash.push(data.hash_table_id),
            Insn::GroupFind { data } => group.push(data.table_id),
            _ => {}
        }
    }
    hash.sort_unstable();
    hash.dedup();
    group.sort_unstable();
    group.dedup();
    hash.len().saturating_add(group.len())
}

pub(crate) trait CursorTypeExt {
    fn accepts_column_range_fusing(&self) -> bool;
}

impl CursorTypeExt for CursorType {
    fn accepts_column_range_fusing(&self) -> bool {
        matches!(
            self,
            CursorType::BTreeTable(_)
                | CursorType::BTreeIndex(_)
                | CursorType::Pseudo(_)
                | CursorType::Sorter
        )
    }
}

/// The value a short row (one written before ALTER TABLE ADD COLUMN) reads for a column whose
/// DEFAULT is `default_expr`: the default constant-folded, with the column's affinity applied, as
/// SQLite's sqlite3ColumnDefault reads it; `None` (NULL) for a default that doesn't fold. The
/// serial loop's Column and the morsel scans' padding (QT.6, lane qs6-17) both take it from here.
pub(crate) fn folded_default(default_expr: &ast::Expr, affinity: Affinity) -> Option<Value> {
    // Try to constant-fold the default expression into a Value for the
    // Column instruction. Non-constant defaults (e.g. DEFAULT (ABS(-5)))
    // can't be folded and yield None here — that's correct: they are
    // evaluated at INSERT time via translate_expr. The Column default
    // only matters for pre-existing rows after ALTER TABLE ADD COLUMN,
    // and ALTER TABLE already validates that the default is constant.
    let mut value = crate::translate::alter::eval_constant_default_value(default_expr).ok()?;

    // Apply column affinity to the default value, matching SQLite's
    // sqlite3ColumnDefault which calls sqlite3ValueFromExpr with
    // pCol->affinity. This ensures e.g. ALTER TABLE ADD COLUMN c TEXT
    // DEFAULT 0 returns text "0" rather than integer 0 for pre-existing rows.
    if let Some(converted) = affinity.convert(&value, crate::numeric::fp::FpDigits::DEFAULT) {
        value = match converted {
            either::Either::Left(ValueRef::Numeric(numeric)) => Value::from(numeric),
            either::Either::Left(_) => {
                unreachable!("affinity conversion returned an unexpected borrowed value")
            }
            either::Either::Right(val) => val,
        };
    }
    Some(value)
}

/// Exhaustively reports whether `insn` accesses or mutates `state.cursors[target]`.
/// No wildcard arm is permitted so any newly added `Insn` variant touching a cursor must be
/// classified at compile time (`W4-B6a` V2 #1).
fn insn_touches_cursor(insn: &Insn, target: CursorID) -> bool {
    match insn {
        Insn::Next { cursor_id, .. }
        | Insn::Column { cursor_id, .. }
        | Insn::ColumnRange { cursor_id, .. }
        | Insn::RowId { cursor_id, .. }
        | Insn::Prev { cursor_id, .. }
        | Insn::NullRow { cursor_id }
        | Insn::IfNullRow { cursor_id, .. }
        | Insn::OpenRead { cursor_id, .. }
        | Insn::VOpen { cursor_id }
        | Insn::VFilter { cursor_id, .. }
        | Insn::VColumn { cursor_id, .. }
        | Insn::VUpdate { cursor_id, .. }
        | Insn::VNext { cursor_id, .. }
        | Insn::VBegin { cursor_id }
        | Insn::VRename { cursor_id, .. }
        | Insn::OpenPseudo { cursor_id, .. }
        | Insn::Rewind { cursor_id, .. }
        | Insn::Last { cursor_id, .. }
        | Insn::ColumnHasField { cursor_id, .. }
        | Insn::ColumnLike { cursor_id, .. }
        | Insn::RowData { cursor_id, .. }
        | Insn::IdxRowId { cursor_id, .. }
        | Insn::SeekRowid { cursor_id, .. }
        | Insn::SeekEnd { cursor_id }
        | Insn::FinishSeek { cursor_id }
        | Insn::SeekGE { cursor_id, .. }
        | Insn::SeekGT { cursor_id, .. }
        | Insn::IdxInsert { cursor_id, .. }
        | Insn::SeekLE { cursor_id, .. }
        | Insn::SeekLT { cursor_id, .. }
        | Insn::IdxGE { cursor_id, .. }
        | Insn::IdxGT { cursor_id, .. }
        | Insn::IdxLE { cursor_id, .. }
        | Insn::IdxLT { cursor_id, .. }
        | Insn::SorterInsert { cursor_id, .. }
        | Insn::SorterRejects { cursor_id, .. }
        | Insn::SorterCompare { cursor_id, .. }
        | Insn::SorterSort { cursor_id, .. }
        | Insn::SorterNext { cursor_id, .. }
        | Insn::Delete { cursor_id, .. }
        | Insn::IdxDelete { cursor_id, .. }
        | Insn::NoConflict { cursor_id, .. }
        | Insn::OpenWrite { cursor_id, .. }
        | Insn::IndexMethodCreate { cursor_id, .. }
        | Insn::IndexMethodDestroy { cursor_id, .. }
        | Insn::IndexMethodOptimize { cursor_id, .. }
        | Insn::IndexMethodQuery { cursor_id, .. }
        | Insn::ResetSorter { cursor_id }
        | Insn::Close { cursor_id }
        | Insn::OpenEphemeral { cursor_id, .. }
        | Insn::OpenAutoindex { cursor_id }
        | Insn::Found { cursor_id, .. }
        | Insn::NotFound { cursor_id, .. }
        | Insn::Count { cursor_id, .. }
        | Insn::Sequence { cursor_id, .. }
        | Insn::SequenceTest { cursor_id, .. }
        | Insn::TreePages { cursor_id, .. } => *cursor_id == target,

        Insn::BlobRead { cursor, .. }
        | Insn::BlobWrite { cursor, .. }
        | Insn::BlobLen { cursor, .. }
        | Insn::Insert { cursor, .. }
        | Insn::NewRowid { cursor, .. }
        | Insn::NotExists { cursor, .. } => *cursor == target,

        Insn::DeferredSeek {
            index_cursor_id,
            table_cursor_id,
        } => *index_cursor_id == target || *table_cursor_id == target,
        Insn::LockRow {
            cursor_id, indexes, ..
        } => *cursor_id == target || indexes.contains(&target),
        Insn::SorterOpen { data } => data.cursor_id == target,
        Insn::SorterData {
            cursor_id,
            pseudo_cursor,
            ..
        } => *cursor_id == target || *pseudo_cursor == target,
        Insn::SorterCounted { data } => data.cursor_id == target,
        Insn::PopulateMaterializedViews { cursors } => cursors.iter().any(|(_, c)| *c == target),
        Insn::OpenDup {
            new_cursor_id,
            original_cursor_id,
        } => *new_cursor_id == target || *original_cursor_id == target,
        Insn::HashBuild { data } => data.cursor_id == target,
        Insn::BulkInsert { data } => {
            data.table_cursor_id == target
                || match &data.source {
                    crate::storage::bulk_insert::BulkBatchSource::FreshIndexDirect(spec) => {
                        spec.index_cursor_id == target
                    }
                    crate::storage::bulk_insert::BulkBatchSource::FreshIndexFromSorter(spec) => {
                        spec.index_cursor_id == target || spec.sorter_cursor_id == target
                    }
                    crate::storage::bulk_insert::BulkBatchSource::Template { .. }
                    | crate::storage::bulk_insert::BulkBatchSource::Direct(_) => false,
                }
        }
        Insn::PgUpsertRowid { rowid_reg, .. } => *rowid_reg == target,

        // Bloom filter ops touch `state.bloom_filters`, never `state.cursors`.
        Insn::Filter { .. }
        | Insn::FilterAdd { .. }
        | Insn::FilterInit { .. }
        | Insn::FilterSeal { .. }
        | Insn::StarProbes { .. }
        | Insn::ResultRow { .. }
        | Insn::Eq { .. }
        | Insn::Ne { .. }
        | Insn::Lt { .. }
        | Insn::Le { .. }
        | Insn::Gt { .. }
        | Insn::Ge { .. }
        | Insn::If { .. }
        | Insn::IfNot { .. }
        | Insn::Goto { .. }
        | Insn::Gosub { .. }
        | Insn::Return { .. }
        | Insn::Integer { .. }
        | Insn::Init { .. }
        | Insn::Null { .. }
        | Insn::BeginSubrtn { .. }
        | Insn::Add { .. }
        | Insn::Subtract { .. }
        | Insn::Multiply { .. }
        | Insn::MemMax { .. }
        | Insn::Divide { .. }
        | Insn::Compare { .. }
        | Insn::BitAnd { .. }
        | Insn::BitOr { .. }
        | Insn::BitNot { .. }
        | Insn::Checkpoint { .. }
        | Insn::Remainder { .. }
        | Insn::Jump { .. }
        | Insn::Move { .. }
        | Insn::IfPos { .. }
        | Insn::NotNull { .. }
        | Insn::VCreate { .. }
        | Insn::VDestroy { .. }
        | Insn::IsType { .. }
        | Insn::TypeCheck { .. }
        | Insn::ArrayEncode { .. }
        | Insn::ArrayDecode { .. }
        | Insn::ArrayElement { .. }
        | Insn::ArrayLength { .. }
        | Insn::MakeArray { .. }
        | Insn::MakeArrayDynamic { .. }
        | Insn::StructField { .. }
        | Insn::UnionPack { .. }
        | Insn::UnionTag { .. }
        | Insn::UnionExtract { .. }
        | Insn::RegCopyOffset { .. }
        | Insn::ArrayConcat { .. }
        | Insn::ArraySetElement { .. }
        | Insn::ArraySlice { .. }
        | Insn::MakeRecord { .. }
        | Insn::Halt { .. }
        | Insn::HaltIfNull { .. }
        | Insn::Transaction { .. }
        | Insn::AutoCommit { .. }
        | Insn::Savepoint { .. }
        | Insn::Program { .. }
        | Insn::ResetCount
        | Insn::ChangeCount { .. }
        | Insn::Real { .. }
        | Insn::RealAffinity { .. }
        | Insn::String8 { .. }
        | Insn::Blob { .. }
        | Insn::DecrJumpZero { .. }
        | Insn::AggStep { .. }
        | Insn::AggInverse { .. }
        | Insn::AggFinal { .. }
        | Insn::AggValue { .. }
        | Insn::RowSetAdd { .. }
        | Insn::RowSetRead { .. }
        | Insn::RowSetTest { .. }
        | Insn::Function { .. }
        | Insn::Cast { .. }
        | Insn::InitCoroutine { .. }
        | Insn::EndCoroutine { .. }
        | Insn::Yield { .. }
        | Insn::Int64 { .. }
        | Insn::MustBeInt { .. }
        | Insn::SoftNull { .. }
        | Insn::OffsetLimit { .. }
        | Insn::Copy { .. }
        | Insn::CreateBtree { .. }
        | Insn::ClearBtree { .. }
        | Insn::Destroy { .. }
        | Insn::DropTable { .. }
        | Insn::DropView { .. }
        | Insn::DropIndex { .. }
        | Insn::DropTrigger { .. }
        | Insn::DropType { .. }
        | Insn::AddSequence { .. }
        | Insn::DropSequence { .. }
        | Insn::SequenceBeginInnerTx { .. }
        | Insn::SequenceCommitInnerTx { .. }
        | Insn::SequenceComputeNext { .. }
        | Insn::SetSequenceCurrval { .. }
        | Insn::SequenceTrackAllocation { .. }
        | Insn::SequenceRegisterAllocation { .. }
        | Insn::AddType { .. }
        | Insn::IsNull { .. }
        | Insn::ParseSchema { .. }
        | Insn::ShiftRight { .. }
        | Insn::ShiftLeft { .. }
        | Insn::AddImm { .. }
        | Insn::Variable { .. }
        | Insn::ZeroOrNull { .. }
        | Insn::Not { .. }
        | Insn::IsTrue { .. }
        | Insn::Concat { .. }
        | Insn::And { .. }
        | Insn::Or { .. }
        | Insn::Noop
        | Insn::PageCount { .. }
        | Insn::ReadCookie { .. }
        | Insn::SetCookie { .. }
        | Insn::Once { .. }
        | Insn::CountRows { .. }
        | Insn::ResetOnce { .. }
        | Insn::Affinity { .. }
        | Insn::IntegrityCk { .. }
        | Insn::RenameTable { .. }
        | Insn::DropColumn { .. }
        | Insn::AddColumn { .. }
        | Insn::AlterColumn { .. }
        | Insn::SetTableForeignKeys { .. }
        | Insn::MaxPgcnt { .. }
        | Insn::JournalMode { .. }
        | Insn::IfNeg { .. }
        | Insn::Explain { .. }
        | Insn::FkCounter { .. }
        | Insn::FkIfZero { .. }
        | Insn::FkCheck { .. }
        | Insn::HashDistinct { .. }
        | Insn::GroupFind { .. }
        | Insn::GroupClear { .. }
        | Insn::GroupSave { .. }
        | Insn::GroupSort { .. }
        | Insn::GroupDrain { .. }
        | Insn::HashBuildFinalize { .. }
        | Insn::HashProbe { .. }
        | Insn::HashNext { .. }
        | Insn::HashLookup { .. }
        | Insn::HashExpand { .. }
        | Insn::HashColtIntersect { .. }
        | Insn::HashColtNext { .. }
        | Insn::HashClose { .. }
        | Insn::HashClear { .. }
        | Insn::HashMarkMatched { .. }
        | Insn::HashMarkFirstMatch { .. }
        | Insn::HashResetMatched { .. }
        | Insn::HashScanUnmatched { .. }
        | Insn::HashNextUnmatched { .. }
        | Insn::HashGraceInit { .. }
        | Insn::HashGraceLoadPartition { .. }
        | Insn::HashGraceNextProbe { .. }
        | Insn::HashGraceAdvancePartition { .. }
        | Insn::VacuumInto { .. }
        | Insn::Vacuum { .. }
        | Insn::InitCdcVersion { .. }
        | Insn::MorselAggregate { .. }
        | Insn::MorselNext { .. }
        | Insn::JoinSwitchStep { .. }
        | Insn::JoinSwitchHash { .. }
        | Insn::JoinSwitchBuilt { .. }
        | Insn::BuildCounted { .. }
        | Insn::SubqueryCounted { .. }
        | Insn::SetSkipping { .. } => false,
    }
}

/// Precomputes eligible read-only full-table `Rewind` loops once at prepare time using a strict
/// exhaustive opcode allowlist (`W4-B6a` V2 #1, #3, Sug #3).
fn build_columnar_walk_plans(
    insns: &[(Insn, usize)],
    cursor_ref: &[(Option<CursorKey>, CursorType)],
) -> Vec<super::ColumnarWalkPlan> {
    let mut morsel_roots: Vec<i64> = Vec::new();
    let mut enclosing_loops: Vec<(usize, usize)> = Vec::new();
    for (pc_idx, (insn, _)) in insns.iter().enumerate() {
        match insn {
            Insn::MorselAggregate { data } => {
                morsel_roots.push(data.root_page);
                for j in &data.joins {
                    morsel_roots.push(j.root_page);
                }
            }
            Insn::Next { pc_if_next, .. }
            | Insn::Prev {
                pc_if_prev: pc_if_next,
                ..
            }
            | Insn::VNext { pc_if_next, .. }
            | Insn::SorterNext { pc_if_next, .. }
            | Insn::HashNext {
                target_pc: pc_if_next,
                ..
            } if pc_if_next.is_offset() => {
                if let Ok(start_idx) = usize::try_from(pc_if_next.as_offset_int()) {
                    if start_idx < pc_idx {
                        enclosing_loops.push((start_idx, pc_idx));
                    }
                }
            }
            _ => {}
        }
    }

    let mut plans = Vec::new();
    for (rewind_idx, (insn, _)) in insns.iter().enumerate() {
        let Insn::Rewind {
            cursor_id,
            pc_if_empty,
        } = insn
        else {
            continue;
        };
        if !pc_if_empty.is_offset() {
            continue;
        }
        // Skip inner nested-loop Rewinds that re-execute once per outer row.
        if enclosing_loops
            .iter()
            .any(|&(lo, hi)| lo <= rewind_idx && rewind_idx < hi)
        {
            continue;
        }
        let Some((_, CursorType::BTreeTable(btree))) = cursor_ref.get(*cursor_id) else {
            continue;
        };
        if !btree.has_rowid || btree.root_page <= 1 || morsel_roots.contains(&btree.root_page) {
            continue;
        }
        // Decline defaults and generated (virtual/stored) columns so stored record indices match
        // schema column indices identically (`translate/parallel.rs:1732-1734`, V2 #3).
        if btree.has_virtual_columns()
            || btree
                .columns()
                .iter()
                .any(|c| c.default.is_some() || c.is_generated())
        {
            continue;
        }
        let Ok(rewind_pc) = u32::try_from(rewind_idx) else {
            continue;
        };
        let Some(loop_start) = rewind_pc.checked_add(1) else {
            continue;
        };
        let Ok(loop_start_idx) = usize::try_from(loop_start) else {
            continue;
        };
        let Ok(end_idx) = usize::try_from(pc_if_empty.as_offset_int()) else {
            continue;
        };
        if loop_start_idx >= end_idx || end_idx > insns.len() {
            continue;
        }

        let rowid_alias = btree.get_rowid_alias_column().map(|(at, _)| at);
        let mut next_pc: Option<u32> = None;
        let mut wanted_cols: Vec<usize> = Vec::new();
        let mut eligible = true;

        for (pc_idx, (cand, _)) in insns.iter().enumerate() {
            let in_loop = pc_idx >= loop_start_idx && pc_idx < end_idx;
            if !insn_touches_cursor(cand, *cursor_id) {
                continue;
            }
            match cand {
                Insn::OpenRead { .. } | Insn::Close { .. } => {}
                Insn::Rewind { .. } if pc_idx == rewind_idx => {}
                Insn::Next {
                    pc_if_next,
                    fullscan: true,
                    is_index: false,
                    ..
                } if in_loop
                    && pc_if_next.is_offset()
                    && pc_if_next.as_offset_int() == loop_start
                    && next_pc.is_none() =>
                {
                    next_pc = u32::try_from(pc_idx).ok();
                }
                Insn::Column {
                    column,
                    default: None,
                    ..
                } if in_loop => {
                    if !wanted_cols.contains(column) {
                        wanted_cols.push(*column);
                    }
                }
                Insn::ColumnRange {
                    start_column,
                    defaults,
                    ..
                } if in_loop && defaults.iter().all(Option::is_none) => {
                    for offset in 0..defaults.len() {
                        let col = start_column.saturating_add(offset);
                        if !wanted_cols.contains(&col) {
                            wanted_cols.push(col);
                        }
                    }
                }
                Insn::RowId { .. } if in_loop => {
                    if let Some(alias) = rowid_alias {
                        if !wanted_cols.contains(&alias) {
                            wanted_cols.push(alias);
                        }
                    }
                }
                _ => {
                    eligible = false;
                    break;
                }
            }
        }
        if !eligible {
            continue;
        }
        let Some(next_pc) = next_pc else {
            continue;
        };
        let Ok(next_idx) = usize::try_from(next_pc) else {
            continue;
        };
        let Some(body) = insns.get(loop_start_idx..next_idx) else {
            continue;
        };
        // Decline if loop body can call out to a subroutine or yield a coroutine while the walk
        // is active (`RIGHT JOIN` unmatched-rows `Gosub body_label`, V2 #1).
        if body
            .iter()
            .any(|(i, _)| matches!(i, Insn::Gosub { .. } | Insn::Yield { .. }))
        {
            continue;
        }

        // Precompute leading RPT+ StarProbes / Filter Bloom templates whose key registers come
        // directly from this cursor's columns.
        let mut reg_col: Vec<(usize, usize)> = Vec::new();
        let mut reg_aff: Vec<(usize, Affinity)> = Vec::new();
        let mut star_seal_groups: Vec<Vec<CursorID>> = Vec::new();
        let mut filter_seal_cursors: Vec<CursorID> = Vec::new();
        let mut bloom_probes: Vec<super::ColumnarBloomProbe> = Vec::new();

        for (body_insn, _) in body {
            match body_insn {
                Insn::Column {
                    cursor_id: c,
                    column,
                    dest,
                    default: None,
                } if *c == *cursor_id => {
                    if let Some(entry) = reg_col.iter_mut().find(|(r, _)| *r == *dest) {
                        entry.1 = *column;
                    } else {
                        reg_col.push((*dest, *column));
                    }
                    reg_aff.retain(|(r, _)| *r != *dest);
                }
                Insn::ColumnRange {
                    cursor_id: c,
                    start_column,
                    dest,
                    defaults,
                } if *c == *cursor_id && defaults.iter().all(Option::is_none) => {
                    for offset in 0..defaults.len() {
                        let r = dest.saturating_add(offset);
                        let col = start_column.saturating_add(offset);
                        if let Some(entry) = reg_col.iter_mut().find(|(reg, _)| *reg == r) {
                            entry.1 = col;
                        } else {
                            reg_col.push((r, col));
                        }
                        reg_aff.retain(|(reg, _)| *reg != r);
                    }
                }
                Insn::RowId { cursor_id: c, dest } if *c == *cursor_id => {
                    if let Some(alias) = rowid_alias {
                        if let Some(entry) = reg_col.iter_mut().find(|(r, _)| *r == *dest) {
                            entry.1 = alias;
                        } else {
                            reg_col.push((*dest, alias));
                        }
                        reg_aff.retain(|(r, _)| *r != *dest);
                    } else {
                        reg_col.retain(|(r, _)| *r != *dest);
                    }
                }
                Insn::Affinity {
                    start_reg,
                    count,
                    affinities,
                } if affinities.len() == count.get() => {
                    for (offset, &code) in affinities.as_bytes().iter().enumerate() {
                        let r = start_reg.saturating_add(offset);
                        let aff = Affinity::from_char_code(code);
                        if let Some(entry) = reg_aff.iter_mut().find(|(reg, _)| *reg == r) {
                            entry.1 = aff;
                        } else {
                            reg_aff.push((r, aff));
                        }
                    }
                }
                Insn::IsNull { target_pc, .. }
                    if target_pc.is_offset() && target_pc.as_offset_int() == next_pc => {}
                Insn::StarProbes { data }
                    if data.target_pc.is_offset() && data.target_pc.as_offset_int() == next_pc =>
                {
                    let seal_group: Vec<CursorID> =
                        data.probes.iter().map(|p| p.cursor_id).collect();
                    if !seal_group.is_empty() {
                        star_seal_groups.push(seal_group);
                    }
                    for probe in data.probes.iter() {
                        let mut cols = Vec::with_capacity(probe.num_keys);
                        let mut affs = Vec::with_capacity(probe.num_keys);
                        let mut ok = probe.num_keys > 0;
                        for offset in 0..probe.num_keys {
                            let r = probe.key_reg.saturating_add(offset);
                            if let Some(&(_, col)) = reg_col.iter().find(|(reg, _)| *reg == r) {
                                cols.push(col);
                                let aff = reg_aff
                                    .iter()
                                    .find(|(reg, _)| *reg == r)
                                    .map_or(Affinity::Blob, |&(_, a)| a);
                                affs.push(aff);
                            } else {
                                ok = false;
                                break;
                            }
                        }
                        if ok {
                            bloom_probes.push(super::ColumnarBloomProbe {
                                cols,
                                affinities: affs,
                                bloom_cursor_id: probe.cursor_id,
                                from_star_probes: true,
                            });
                        }
                    }
                }
                Insn::Filter {
                    cursor_id: bf_cid,
                    target_pc,
                    key_reg,
                    num_keys,
                } if target_pc.is_offset() && target_pc.as_offset_int() == next_pc => {
                    if !filter_seal_cursors.contains(bf_cid) {
                        filter_seal_cursors.push(*bf_cid);
                    }
                    let mut cols = Vec::with_capacity(*num_keys);
                    let mut affs = Vec::with_capacity(*num_keys);
                    let mut ok = *num_keys > 0;
                    for offset in 0..*num_keys {
                        let r = key_reg.saturating_add(offset);
                        if let Some(&(_, col)) = reg_col.iter().find(|(reg, _)| *reg == r) {
                            cols.push(col);
                            let aff = reg_aff
                                .iter()
                                .find(|(reg, _)| *reg == r)
                                .map_or(Affinity::Blob, |&(_, a)| a);
                            affs.push(aff);
                        } else {
                            ok = false;
                            break;
                        }
                    }
                    if ok {
                        bloom_probes.push(super::ColumnarBloomProbe {
                            cols,
                            affinities: affs,
                            bloom_cursor_id: *bf_cid,
                            from_star_probes: false,
                        });
                    }
                }
                _ => break,
            }
        }

        let reals: Vec<usize> = btree
            .columns()
            .iter()
            .enumerate()
            .filter(|(_, c)| c.affinity() == Affinity::Real)
            .map(|(at, _)| at)
            .collect();
        plans.push(super::ColumnarWalkPlan {
            rewind_pc,
            cursor_id: *cursor_id,
            root_page: btree.root_page,
            is_declared_columnar: btree.columnar,
            rowid_alias,
            reals,
            wanted_cols,
            star_seal_groups,
            filter_seal_cursors,
            bloom_probes,
        });
    }
    plans
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cursor_override_scope_restores_prior_mapping_after_error() {
        let mut builder =
            ProgramBuilder::new(QueryMode::Normal, None, ProgramBuilderOpts::new(3, 0, 0));
        let table_id = TableInternalId::default();
        let table_key = CursorKey::table(table_id);
        let main_cursor = builder.alloc_cursor_id_keyed(table_key.clone(), CursorType::Sorter);
        let outer_cursor = builder.alloc_cursor_id(CursorType::Sorter);
        builder.set_table_cursor_override(table_id, outer_cursor);

        let inner_cursor = builder.alloc_cursor_id(CursorType::Sorter);
        let result: Result<()> =
            builder.with_cursor_overrides(&[(table_key.clone(), inner_cursor)], |builder| {
                assert_eq!(builder.resolve_cursor_id(&table_key), inner_cursor);
                Err(crate::LimboError::InternalError(
                    "expected test error".into(),
                ))
            });

        assert!(result.is_err());
        assert_eq!(builder.resolve_cursor_id(&table_key), outer_cursor);
        builder.clear_table_cursor_override(table_id);
        assert_eq!(builder.resolve_cursor_id(&table_key), main_cursor);
    }
}
