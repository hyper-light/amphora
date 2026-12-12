// This module contains code for emitting bytecode instructions for SQL query execution.
// It handles translating high-level SQL operations into low-level bytecode that can be executed by the virtual machine.
use super::{
    collate::{get_expr_collation_ctx_with_symbols, CollationSeq},
    compound_select::emit_program_for_compound_select,
    emitter::{
        delete::emit_program_for_delete, select::emit_program_for_select,
        update::emit_program_for_update,
    },
    expr::{
        bind_and_rewrite_expr, emit_table_column, translate_expr_no_constant_opt, walk_expr,
        BindingBehavior, NoConstantOptReason, WalkControl,
    },
    group_by::GroupByMetadata,
    main_loop::{LeftJoinMetadata, LoopLabels, RightJoinMetadata, SemiAntiJoinMetadata},
    order_by::SortMetadata,
    plan::{
        BitSet, HashJoinType, JoinedTable, NonFromClauseSubquery, Plan, ResultSetColumn,
        TableReferences,
    },
    planner::{TableMask, ROWID_STRS},
    trigger_exec::{get_triggers_including_temp, has_triggers_including_temp},
    window::WindowMetadata,
};
use crate::alloc::{TursoIteratorExt, TursoVecExt};
use crate::instrument;
use crate::schema::{
    BTreeTable, CheckConstraint, Column, ColumnLayout, GeneratedType, Index, IndexColumn, Schema,
    Table, EXPR_INDEX_SENTINEL,
};
use crate::translate::fkeys::FkActionCompileStack;
use crate::translate::plan::{Aggregate, ColumnMask};
use crate::translate::trigger_exec::TriggerCompileStack;
use crate::vdbe::{
    affinity::Affinity,
    builder::{CursorKey, CursorType, DmlColumnContext, ProgramBuilder, SelfTableContext},
    insn::{to_u32, HaltAction, InsertFlags, Insn},
    BranchOffset, CursorID,
};
use crate::{
    error::SQLITE_CONSTRAINT_CHECK,
    function::Func,
    sync::Arc,
    turso_assert_ne,
    util::{
        check_expr_references_column, exprs_are_equivalent, normalize_ident, parse_numeric_literal,
    },
    CaptureDataChangesExt, Connection, Database, DatabaseCatalog, LimboError, Result, RwLock,
    SymbolTable,
};
use amphora_engine_parser::ast::{
    self, Expr, Literal, ResolveType, SubqueryType, TableInternalId, TriggerTime,
};
use rustc_hash::{FxHashMap as HashMap, FxHashSet as HashSet};
use std::borrow::Cow;
use std::cell::RefCell;

pub(crate) mod delete;
pub(crate) mod gencol;
pub(crate) mod select;
pub(crate) mod update;

/// Initialize EXISTS subquery result registers to 0, but only for subqueries that haven't
/// been evaluated yet (i.e., correlated subqueries that will be evaluated in the loop).
/// Non-correlated EXISTS subqueries are evaluated before the loop and their result_reg
/// is already properly initialized and populated by emit_non_from_clause_subquery.
fn init_exists_result_regs(
    program: &mut ProgramBuilder,
    expr: &ast::Expr,
    non_from_clause_subqueries: &[NonFromClauseSubquery],
) {
    let _ = walk_expr(expr, &mut |e| {
        if let ast::Expr::SubqueryResult {
            subquery_id,
            query_type: SubqueryType::Exists { result_reg },
            ..
        } = e
        {
            // Only initialize if the subquery hasn't been evaluated yet.
            // Non-correlated EXISTS subqueries are evaluated before the loop and their
            // result_reg is already set correctly. Initializing them here would overwrite
            // the correct result with 0.
            let already_evaluated = non_from_clause_subqueries
                .iter()
                .find(|s| s.internal_id == *subquery_id)
                .is_some_and(|s| s.has_been_evaluated());
            if !already_evaluated {
                program.emit_insn(Insn::Integer {
                    value: 0,
                    dest: *result_reg,
                });
            }
        }
        Ok(WalkControl::Continue)
    });
}

// Would make more sense to not have RwLock for the attached databases and get all the schemas on prepare,
// because there could be some data race where at 1 point you check the attached db, it has a table,
// but after some write it could not be there anymore. However, leaving it as it is to avoid more complicated logic on something that is experimental
#[derive(Debug, Clone)]
pub struct CachedExprReg<'a> {
    pub expr: Cow<'a, ast::Expr>,
    pub reg: usize,
    pub needs_decode: bool,
    pub collation: CachedExprCollation,
}

pub type CachedExprCollation = Option<(CollationSeq, bool)>;
pub type CachedExprRegHit = (usize, bool, CachedExprCollation);

/// Whether SQLite's DQS (double-quoted strings) misfeature is enabled for DML.
/// When `Enabled`, unresolved double-quoted identifiers fall back to string literals;
/// when `Disabled`, they raise "no such column" errors.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DoubleQuotedDml {
    Enabled,
    Disabled,
}

impl DoubleQuotedDml {
    pub fn is_enabled(self) -> bool {
        matches!(self, DoubleQuotedDml::Enabled)
    }
}

impl From<bool> for DoubleQuotedDml {
    fn from(value: bool) -> Self {
        if value {
            DoubleQuotedDml::Enabled
        } else {
            DoubleQuotedDml::Disabled
        }
    }
}

/// Amphora: what the hook ahead of a qualifying scan (`translate::parallel`) is for.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum MorselHookFor {
    /// No hook: the serial loop alone.
    Off,
    /// The pager's leaf-page morsels (`Connection::set_parallel_mode`, QT.6), for every
    /// qualifying statement.
    Morsels,
    /// The versioned storage's column copies (G11 step 5, CS.5), for a statement on a table
    /// declared `COLUMNAR` (`docs/design/columnar.md`, decision 1, item 1).
    Copies,
    /// The versioned storage with parallel morsels enabled: column copies for qualifying
    /// `COLUMNAR` aggregates, and B-link row-range morsels for row tables, joins, and fallbacks.
    Versioned,
}

pub struct Resolver<'a> {
    schema: &'a Schema,
    database_schemas: &'a RwLock<HashMap<usize, Arc<Schema>>>,
    temp_database: &'a RwLock<Option<crate::connection::TempDatabase>>,
    attached_databases: &'a RwLock<DatabaseCatalog>,
    non_main_schema_cache: RefCell<HashMap<usize, Arc<Schema>>>,
    pub symbol_table: &'a SymbolTable,
    pub expr_to_reg_cache_enabled: bool,
    /// Cache entries for previously translated expressions.
    /// The `needs_custom_type_decode` flag is true for hash-join payload registers
    /// that contain raw encoded values and need DECODE applied when read.
    pub expr_to_reg_cache: Vec<CachedExprReg<'a>>,
    /// Maps register indices to column affinities for expression index evaluation.
    /// Populated temporarily during UPDATE new-image expression index key computation,
    /// where column references have been rewritten to Expr::Register and comparison
    /// operators need the original column affinity. Analogous to SQLite's iSelfTab
    /// mechanism, but operates as a side-channel since limbo rewrites the AST rather
    /// than redirecting column reads at codegen time.
    pub register_affinities: HashMap<usize, Affinity>,
    /// Maps register indices to declared column collations, the collation
    /// counterpart of `register_affinities`: when column references are
    /// rewritten to Expr::Register (UPSERT DO UPDATE WHERE/SET), comparisons
    /// must still use the column's implicit collation per SQLite's rule 2.
    pub register_collations: HashMap<usize, CollationSeq>,
    /// Affinity metadata for planned scalar subqueries keyed by their internal ID.
    /// This lets comparison affinity follow SQLite rules for expressions like
    /// `(SELECT text_col FROM ...) > some_numeric_expr`.
    pub(crate) subquery_affinities: RefCell<HashMap<TableInternalId, Affinity>>,
    /// Context and metadata for resolving Expr::Column values that use
    /// [TableInternalId::SELF_TABLE] as a placeholder.
    self_table_scope: RefCell<Option<SelfTableScope>>,
    /// One list per enclosing query, mirroring SQLite's NameContext chain
    /// (resolve.c `resolveExprStep`). An aggregate whose argument columns
    /// belong to an enclosing query is computed by that query, not by the
    /// subquery it is written in. When a subquery resolves such an aggregate it
    /// adds it to the enclosing query's list here (the last entry) instead of
    /// keeping it, so the outer query never has to reach in and take it out
    /// later. Each query adds an empty list before planning its subqueries and
    /// removes it — folding the collected aggregates into its own aggregate
    /// list — afterwards.
    enclosing_query_aggregates: RefCell<Vec<Vec<Aggregate>>>,
    pub enable_custom_types: bool,
    /// Controls whether unresolved double-quoted identifiers fall back to string
    /// literals (SQLite's DQS misfeature) in DML statements.
    pub dqs_dml: DoubleQuotedDml,
    #[cfg(feature = "simulator")]
    subquery_unnesting_mode: crate::SubqueryUnnestingMode,
    /// Schema dialect of the database being compiled against; used when a
    /// fresh placeholder schema must be constructed during resolution.
    pub(crate) dialect: Arc<dyn crate::dialect::Dialect>,
    /// When set, we are compiling a trigger subprogram for this database.
    /// Ordinary triggers are restricted to their own database, but temp-backed
    /// triggers follow SQLite's looser resolution rules and may access objects
    /// across schemas.
    pub(crate) trigger_context: Option<TriggerDatabaseContext>,
    /// Amphora: the pages a read finds without reading the file, which decides what a table lookup
    /// costs (`docs/design/planner.md`, decision 5): the connection's, set at prepare; the engine's
    /// default page cache until then.
    cache_pages: usize,
    /// Amphora (PL.7): the usable bytes of the connection's pages, where its pager knows them; set
    /// at prepare.
    page_bytes: Option<usize>,
    /// Amphora (PL.12): the values the estimates may read for the statement's parameters (none for
    /// the generic plan), and where they note that one asked; set at prepare.
    plan_values: Option<Arc<crate::plan_cache::PlanValues>>,
    /// Amphora: the memory a statement's hash and group tables hold together (decision 8 of
    /// docs/design/executor.md): `Pager::statement_memory_budget`.
    statement_memory: usize,
    /// Amphora (QT.5): the cost weights the connection's database has learned
    /// (`optimizer::learned_costs`), set at prepare.
    learned_weights: Option<crate::translate::optimizer::learned_costs::LearnedWeights>,
    /// Amphora (QT.5): learned table-rowid (`INTEGER PRIMARY KEY`) seek weight, in rows' visits
    /// (`Work::RowidSeek`), kept separate from secondary-index record seeks.
    learned_rowid_seek: Option<f64>,
    /// Amphora (QT.5): learned in-memory cached page lookup weight, in rows' visits
    /// (`Work::CachedPage`).
    learned_cached_page: Option<f64>,
    /// Amphora (PL.7): the weights fitted to the database's measured statement times
    /// (`optimizer::cost_fit`), set at prepare; None with the switch off.
    fitted_weights: Option<crate::translate::optimizer::cost_fit::FittedWeights>,
    /// Amphora: the join methods the planner may choose (`Connection::set_join_methods`).
    join_methods: crate::JoinMethods,
    /// Amphora (PL.8, lane pl8-20): whether a bushy plan may probe with a LEFT JOIN's table
    /// (`Connection::set_bushy_left_join_probes`).
    bushy_left_join_probes: bool,
    /// Amphora (T-QT.5.3): when a star join's fact scan checks its dimensions' filters.
    star_filters: crate::StarFilters,
    /// Amphora (QT.5): how an `IS` of a value planning doesn't know is estimated
    /// (`Connection::set_is_value_estimate`).
    is_value_estimate: crate::IsValueEstimate,
    /// Amphora (T-QT.5.11): the order a star join's fact row checks its filters in
    /// (`Connection::set_star_filter_order`).
    star_filter_order: crate::StarFilterOrder,
    /// Amphora (PL.8): what sizes the join search (`Connection::set_join_search_budget`).
    join_search: crate::translate::optimizer::search_budget::SearchBudget,
    /// Amphora (PL.8, lane pl8-16): where this plan notes each query block's join order, and the
    /// orders the statement's last plan noted (`join::JoinOrders`); set at prepare.
    join_orders: Option<crate::sync::Arc<crate::translate::optimizer::join::JoinOrders>>,
    carried_join_orders: Option<crate::sync::Arc<crate::translate::optimizer::join::JoinOrders>>,
    /// Amphora (PL.8, lane pl8-16): the share of a plan's cost a carried join order may cost past
    /// the search's best (`LearnedCosts::cost_margin`); set at prepare.
    join_margin: f64,
    /// Amphora (QT.6, lane qs6-15): which table a two-table outer join on morsels probes
    /// (`Connection::set_parallel_outer_probe`).
    outer_probe: crate::OuterJoinProbe,
    /// Amphora (QT.6, lane qs6-16): whether a table read by a seek may be a morsel join's hash
    /// link (`Connection::set_parallel_searched_links`).
    searched_links: crate::SearchedLinks,
    /// Amphora: whether the planner may choose a sorted fetch (`Connection::set_sorted_fetches`).
    sorted_fetches: bool,
    /// Amphora (PL.13): whether index nested loops carry a hash join to switch to
    /// (`Connection::set_adaptive_joins`).
    adaptive_joins: bool,
    /// Amphora: whether the planner may build an automatic index
    /// (`Connection::set_automatic_indexes`).
    automatic_indexes: bool,
    /// Amphora: what the hook ahead of a qualifying scan is for, if anything.
    morsel_hook: MorselHookFor,
    /// Amphora: active database skipping registry when any table has a summary installed.
    skipping: Option<&'a crate::skipping::SkipRegistry>,
    /// Amphora: live versioned storage handle for columnar access-method cost estimation.
    versioned_storage: Option<Arc<crate::storage::versioned::switch::Storage>>,
    /// Cached flag: true when this connection has an active temp database.
    ///
    /// Computed once at Resolver construction to avoid repeated
    /// `RwLock` reads on every table-name resolution. Safe because a
    /// `Resolver` is short-lived (single translate pass) and a
    /// connection is single-threaded at the VDBE layer: the temp
    /// database can only be initialized / torn down *between*
    /// Resolvers on the same connection, not during. If you add a
    /// path that can initialize the temp database *inside* translate
    /// (e.g. via a nested sub-program), update this field on that
    /// path or switch to a live read.
    has_temp_schema: bool,
    /// Foreign-key action programs currently being compiled by this resolver.
    ///
    /// This is shared with forked resolvers because `translate_inner` can fork
    /// the resolver while compiling generated foreign-key action SQL. Without
    /// shared state, a self-referential `ON DELETE CASCADE` could fail to see
    /// that its own action program is already being built.
    pub(super) fk_action_compile_stack: FkActionCompileStack,
    /// The trigger programs being compiled, shared with forked resolvers as the actions' are.
    pub(super) trigger_compile_stack: TriggerCompileStack,
    unqualified_database_search_path: Option<Vec<String>>,
}

#[derive(Clone)]
struct SelfTableScope {
    context: SelfTableContext,
    affinities: Option<Arc<[Affinity]>>,
}

impl SelfTableScope {
    fn new(context: SelfTableContext) -> Self {
        let affinities = match &context {
            SelfTableContext::ForDML { table, .. } => {
                Some(table.columns().iter().map(|c| c.affinity()).collect())
            }
            SelfTableContext::ForSelect {
                table_ref_id,
                referenced_tables,
            } => referenced_tables
                .find_table_by_internal_id(*table_ref_id)
                .and_then(|(_, table_ref)| table_ref.btree())
                .map(|btree| btree.columns().iter().map(|c| c.affinity()).collect()),
        };

        Self {
            context,
            affinities,
        }
    }

    fn affinity(&self, column: usize) -> Option<Affinity> {
        self.affinities
            .as_ref()
            .and_then(|affinities| affinities.get(column).copied())
    }

    fn column_type_str(&self, column: usize) -> Option<String> {
        match &self.context {
            SelfTableContext::ForDML { table, .. } => {
                table.columns().get(column).map(|c| c.ty_str.clone())
            }
            SelfTableContext::ForSelect {
                table_ref_id,
                referenced_tables,
            } => referenced_tables
                .find_table_by_internal_id(*table_ref_id)
                .and_then(|(_, table_ref)| table_ref.columns().get(column))
                .map(|c| c.ty_str.clone()),
        }
    }
}

/// Context for restricting table resolution during trigger subprogram compilation.
#[derive(Debug, Clone)]
pub(crate) struct TriggerDatabaseContext {
    /// The database ID the trigger belongs to.
    database_id: usize,
    /// The trigger name (for error messages).
    trigger_name: String,
}

impl TriggerDatabaseContext {
    fn restricts_db_references(&self) -> bool {
        self.database_id != crate::TEMP_DB_ID
    }
}

impl<'a> Resolver<'a> {
    const MAIN_DB: &'static str = "main";
    const TEMP_DB: &'static str = "temp";

    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        schema: &'a Schema,
        database_schemas: &'a RwLock<HashMap<usize, Arc<Schema>>>,
        temp_database: &'a RwLock<Option<crate::connection::TempDatabase>>,
        attached_databases: &'a RwLock<DatabaseCatalog>,
        symbol_table: &'a SymbolTable,
        enable_custom_types: bool,
        dqs_dml: DoubleQuotedDml,
        dialect: Arc<dyn crate::dialect::Dialect>,
        unqualified_database_search_path: &Option<Vec<String>>,
    ) -> Self {
        let has_temp_schema = temp_database.read().is_some();
        Self {
            schema,
            database_schemas,
            temp_database,
            attached_databases,
            non_main_schema_cache: RefCell::new(HashMap::default()),
            symbol_table,
            expr_to_reg_cache_enabled: false,
            expr_to_reg_cache: Vec::new(),
            register_affinities: HashMap::default(),
            register_collations: HashMap::default(),
            subquery_affinities: RefCell::new(HashMap::default()),
            self_table_scope: RefCell::new(None),
            enclosing_query_aggregates: RefCell::new(Vec::new()),
            enable_custom_types,
            dqs_dml,
            #[cfg(feature = "simulator")]
            subquery_unnesting_mode: crate::SubqueryUnnestingMode::Auto,
            dialect,
            trigger_context: None,
            cache_pages: crate::storage::page_cache::DEFAULT_PAGE_CACHE_SIZE_IN_PAGES,
            page_bytes: None,
            plan_values: None,
            statement_memory: 0,
            learned_weights: None,
            learned_rowid_seek: None,
            learned_cached_page: None,
            fitted_weights: None,
            join_methods: crate::JoinMethods::ByCost,
            bushy_left_join_probes: false,
            star_filters: crate::StarFilters::ByCost,
            is_value_estimate: crate::IsValueEstimate::Equality,
            star_filter_order: crate::StarFilterOrder::Planned,
            join_search: crate::translate::optimizer::search_budget::SearchBudget::FIXED,
            join_orders: None,
            carried_join_orders: None,
            join_margin: 0.0,
            outer_probe: crate::OuterJoinProbe::Padded,
            searched_links: crate::SearchedLinks::Off,
            sorted_fetches: false,
            adaptive_joins: false,
            automatic_indexes: true,
            morsel_hook: MorselHookFor::Off,
            skipping: None,
            versioned_storage: None,
            has_temp_schema,
            fk_action_compile_stack: FkActionCompileStack::default(),
            trigger_compile_stack: TriggerCompileStack::default(),
            unqualified_database_search_path: unqualified_database_search_path.clone(),
        }
    }

    pub fn schema(&self) -> &Schema {
        self.schema
    }

    #[cfg(feature = "simulator")]
    pub(crate) fn set_subquery_unnesting_mode(&mut self, mode: crate::SubqueryUnnestingMode) {
        self.subquery_unnesting_mode = mode;
    }

    #[cfg(feature = "simulator")]
    pub(crate) fn subquery_unnesting_mode(&self) -> crate::SubqueryUnnestingMode {
        self.subquery_unnesting_mode
    }

    pub fn has_temp_database(&self) -> bool {
        self.has_temp_schema
    }

    /// Amphora: the pages a read finds without reading the file (decision 5).
    pub fn cache_pages(&self) -> usize {
        self.cache_pages
    }

    /// Amphora: sets the pages a read finds without reading the file: the connection's.
    pub(crate) fn set_cache_pages(&mut self, pages: usize) {
        self.cache_pages = pages;
    }

    /// Amphora (PL.7): the usable bytes of the connection's pages, where its pager knows them.
    pub fn page_bytes(&self) -> Option<usize> {
        self.page_bytes
    }

    /// Amphora (PL.7): sets the usable bytes of the connection's pages.
    pub(crate) fn set_page_bytes(&mut self, bytes: Option<usize>) {
        self.page_bytes = bytes;
    }

    /// Amphora (PL.12): the values the statement's estimates may read, if any were set.
    pub(crate) fn plan_values(&self) -> Option<&Arc<crate::plan_cache::PlanValues>> {
        self.plan_values.as_ref()
    }

    /// Amphora (PL.12): sets the values the statement's estimates may read.
    pub(crate) fn set_plan_values(&mut self, values: Arc<crate::plan_cache::PlanValues>) {
        self.plan_values = Some(values);
    }

    pub fn statement_memory(&self) -> usize {
        self.statement_memory
    }

    /// Amphora: sets the memory the statement's hash and group tables hold: the connection's.
    pub(crate) fn set_statement_memory(&mut self, bytes: usize) {
        self.statement_memory = bytes;
    }

    pub(crate) fn learned_weights(
        &self,
    ) -> Option<crate::translate::optimizer::learned_costs::LearnedWeights> {
        self.learned_weights
    }

    /// Amphora (QT.5): sets the cost weights the planner uses: the database's, as learned.
    pub(crate) fn set_learned_weights(
        &mut self,
        weights: Option<crate::translate::optimizer::learned_costs::LearnedWeights>,
    ) {
        self.learned_weights = weights;
    }

    pub(crate) fn learned_rowid_seek(&self) -> Option<f64> {
        self.learned_rowid_seek
    }

    pub(crate) fn set_learned_rowid_seek(&mut self, rowid_seek: Option<f64>) {
        self.learned_rowid_seek = rowid_seek;
    }

    pub(crate) fn learned_cached_page(&self) -> Option<f64> {
        self.learned_cached_page
    }

    pub(crate) fn set_learned_cached_page(&mut self, cached_page: Option<f64>) {
        self.learned_cached_page = cached_page;
    }

    pub(crate) fn fitted_weights(
        &self,
    ) -> Option<crate::translate::optimizer::cost_fit::FittedWeights> {
        self.fitted_weights
    }

    /// Amphora (PL.7): sets the fitted cost weights the planner reads over the learned ones.
    pub(crate) fn set_fitted_weights(
        &mut self,
        weights: Option<crate::translate::optimizer::cost_fit::FittedWeights>,
    ) {
        self.fitted_weights = weights;
    }

    pub(crate) fn join_methods(&self) -> crate::JoinMethods {
        self.join_methods
    }

    pub(crate) fn set_join_methods(&mut self, methods: crate::JoinMethods) {
        self.join_methods = methods;
    }

    pub(crate) fn bushy_left_join_probes(&self) -> bool {
        self.bushy_left_join_probes
    }

    pub(crate) fn set_bushy_left_join_probes(&mut self, allowed: bool) {
        self.bushy_left_join_probes = allowed;
    }

    pub(crate) fn star_filters(&self) -> crate::StarFilters {
        self.star_filters
    }

    pub(crate) fn set_star_filters(&mut self, rule: crate::StarFilters) {
        self.star_filters = rule;
    }

    pub(crate) fn is_value_estimate(&self) -> crate::IsValueEstimate {
        self.is_value_estimate
    }

    pub(crate) fn set_is_value_estimate(&mut self, rule: crate::IsValueEstimate) {
        self.is_value_estimate = rule;
    }

    pub(crate) fn star_filter_order(&self) -> crate::StarFilterOrder {
        self.star_filter_order
    }

    pub(crate) fn set_star_filter_order(&mut self, order: crate::StarFilterOrder) {
        self.star_filter_order = order;
    }

    pub(crate) fn join_search(&self) -> crate::translate::optimizer::search_budget::SearchBudget {
        self.join_search
    }

    pub(crate) fn set_join_search(
        &mut self,
        budget: crate::translate::optimizer::search_budget::SearchBudget,
    ) {
        self.join_search = budget;
    }

    /// PL.8 (lane pl8-16): where this plan notes its join orders, and the last plan's.
    pub(crate) fn set_join_orders(
        &mut self,
        record: crate::sync::Arc<crate::translate::optimizer::join::JoinOrders>,
        carried: Option<crate::sync::Arc<crate::translate::optimizer::join::JoinOrders>>,
        margin: f64,
    ) {
        self.join_orders = Some(record);
        self.carried_join_orders = carried;
        self.join_margin = margin;
    }

    /// The order the statement's last plan read the block of `tables` in (`join::JoinOrders`).
    pub(crate) fn carried_join_order(&self, tables: &[String]) -> Option<Vec<usize>> {
        self.carried_join_orders.as_ref()?.get(tables)
    }

    pub(crate) fn join_margin(&self) -> f64 {
        self.join_margin
    }

    /// Notes the order the block of `tables` chose, for the statement's next plan.
    pub(crate) fn record_join_order(&self, tables: Vec<String>, order: Vec<usize>) {
        if let Some(orders) = &self.join_orders {
            orders.record(tables, order);
        }
    }

    pub(crate) fn outer_probe(&self) -> crate::OuterJoinProbe {
        self.outer_probe
    }

    pub(crate) fn set_outer_probe(&mut self, probe: crate::OuterJoinProbe) {
        self.outer_probe = probe;
    }

    pub(crate) fn searched_links(&self) -> crate::SearchedLinks {
        self.searched_links
    }

    pub(crate) fn set_searched_links(&mut self, links: crate::SearchedLinks) {
        self.searched_links = links;
    }

    pub(crate) fn sorted_fetches(&self) -> bool {
        self.sorted_fetches
    }

    pub(crate) fn set_sorted_fetches(&mut self, on: bool) {
        self.sorted_fetches = on;
    }

    pub(crate) fn adaptive_joins(&self) -> bool {
        self.adaptive_joins
    }

    pub(crate) fn set_adaptive_joins(&mut self, on: bool) {
        self.adaptive_joins = on;
    }

    pub(crate) fn automatic_indexes(&self) -> bool {
        self.automatic_indexes
    }

    pub(crate) fn set_automatic_indexes(&mut self, on: bool) {
        self.automatic_indexes = on;
    }

    pub(crate) fn morsel_hook(&self) -> MorselHookFor {
        self.morsel_hook
    }

    pub(crate) fn set_morsel_hook(&mut self, hook: MorselHookFor) {
        self.morsel_hook = hook;
    }

    pub(crate) fn set_skipping(&mut self, skipping: Option<&'a crate::skipping::SkipRegistry>) {
        self.skipping = skipping;
    }

    pub(crate) fn table_has_skipping(&self, root_page: i64) -> bool {
        self.skipping
            .is_some_and(|skipping| skipping.column_of(root_page).is_some())
    }

    pub(crate) fn versioned_storage(&self) -> Option<&crate::storage::versioned::switch::Storage> {
        self.versioned_storage.as_deref()
    }

    pub(crate) fn set_versioned_storage(
        &mut self,
        storage: Option<Arc<crate::storage::versioned::switch::Storage>>,
    ) {
        self.versioned_storage = storage;
    }

    pub fn fork(&self) -> Resolver<'a> {
        Resolver {
            schema: self.schema,
            database_schemas: self.database_schemas,
            temp_database: self.temp_database,
            attached_databases: self.attached_databases,
            non_main_schema_cache: RefCell::new(HashMap::default()),
            symbol_table: self.symbol_table,
            expr_to_reg_cache_enabled: false,
            expr_to_reg_cache: Vec::new(),
            register_affinities: HashMap::default(),
            register_collations: HashMap::default(),
            subquery_affinities: RefCell::new(self.subquery_affinities.borrow().clone()),
            self_table_scope: RefCell::new(self.self_table_scope.borrow().clone()),
            enclosing_query_aggregates: RefCell::new(Vec::new()),
            enable_custom_types: self.enable_custom_types,
            dqs_dml: self.dqs_dml,
            #[cfg(feature = "simulator")]
            subquery_unnesting_mode: self.subquery_unnesting_mode,
            dialect: self.dialect.clone(),
            trigger_context: self.trigger_context.clone(),
            cache_pages: self.cache_pages,
            page_bytes: self.page_bytes,
            plan_values: self.plan_values.clone(),
            statement_memory: self.statement_memory,
            learned_weights: self.learned_weights,
            learned_rowid_seek: self.learned_rowid_seek,
            learned_cached_page: self.learned_cached_page,
            fitted_weights: self.fitted_weights,
            join_methods: self.join_methods,
            bushy_left_join_probes: self.bushy_left_join_probes,
            star_filters: self.star_filters,
            is_value_estimate: self.is_value_estimate,
            star_filter_order: self.star_filter_order,
            join_search: self.join_search,
            join_orders: self.join_orders.clone(),
            carried_join_orders: self.carried_join_orders.clone(),
            join_margin: self.join_margin,
            outer_probe: self.outer_probe,
            searched_links: self.searched_links,
            sorted_fetches: self.sorted_fetches,
            adaptive_joins: self.adaptive_joins,
            automatic_indexes: self.automatic_indexes,
            morsel_hook: self.morsel_hook,
            skipping: self.skipping,
            versioned_storage: self.versioned_storage.clone(),
            has_temp_schema: self.has_temp_schema,
            fk_action_compile_stack: self.fk_action_compile_stack.clone(),
            trigger_compile_stack: self.trigger_compile_stack.clone(),
            unqualified_database_search_path: self.unqualified_database_search_path.clone(),
        }
    }

    pub fn fork_with_expr_cache(&self) -> Resolver<'a> {
        Resolver {
            schema: self.schema,
            database_schemas: self.database_schemas,
            temp_database: self.temp_database,
            attached_databases: self.attached_databases,
            non_main_schema_cache: RefCell::new(HashMap::default()),
            symbol_table: self.symbol_table,
            expr_to_reg_cache_enabled: self.expr_to_reg_cache_enabled,
            expr_to_reg_cache: self.expr_to_reg_cache.clone(),
            register_affinities: self.register_affinities.clone(),
            register_collations: self.register_collations.clone(),
            subquery_affinities: RefCell::new(self.subquery_affinities.borrow().clone()),
            self_table_scope: RefCell::new(self.self_table_scope.borrow().clone()),
            enclosing_query_aggregates: RefCell::new(Vec::new()),
            enable_custom_types: self.enable_custom_types,
            dqs_dml: self.dqs_dml,
            #[cfg(feature = "simulator")]
            subquery_unnesting_mode: self.subquery_unnesting_mode,
            dialect: self.dialect.clone(),
            trigger_context: self.trigger_context.clone(),
            cache_pages: self.cache_pages,
            page_bytes: self.page_bytes,
            plan_values: self.plan_values.clone(),
            statement_memory: self.statement_memory,
            learned_weights: self.learned_weights,
            learned_rowid_seek: self.learned_rowid_seek,
            learned_cached_page: self.learned_cached_page,
            fitted_weights: self.fitted_weights,
            join_methods: self.join_methods,
            bushy_left_join_probes: self.bushy_left_join_probes,
            star_filters: self.star_filters,
            is_value_estimate: self.is_value_estimate,
            star_filter_order: self.star_filter_order,
            join_search: self.join_search,
            join_orders: self.join_orders.clone(),
            carried_join_orders: self.carried_join_orders.clone(),
            join_margin: self.join_margin,
            outer_probe: self.outer_probe,
            searched_links: self.searched_links,
            sorted_fetches: self.sorted_fetches,
            adaptive_joins: self.adaptive_joins,
            automatic_indexes: self.automatic_indexes,
            morsel_hook: self.morsel_hook,
            skipping: self.skipping,
            versioned_storage: self.versioned_storage.clone(),
            has_temp_schema: self.has_temp_schema,
            fk_action_compile_stack: self.fk_action_compile_stack.clone(),
            trigger_compile_stack: self.trigger_compile_stack.clone(),
            unqualified_database_search_path: self.unqualified_database_search_path.clone(),
        }
    }

    /// A fork that keeps the cached expressions that read none of `own` tables: what an enclosing
    /// query's output phase read into registers (a group's columns, its aggregates), so that a
    /// subquery of a subquery run there reads them from those registers as its parent does, and
    /// not from the enclosing query's cursors, which its scan has left behind. `None` when there
    /// are none to keep.
    pub fn fork_with_outer_expr_cache(&self, own: &TableReferences) -> Option<Resolver<'a>> {
        if !self.expr_to_reg_cache_enabled {
            return None;
        }
        let reads_own = |expr: &ast::Expr| {
            let mut reads = false;
            let _ = walk_expr(expr, &mut |e: &ast::Expr| -> crate::Result<WalkControl> {
                if let ast::Expr::Column { table, .. } | ast::Expr::RowId { table, .. } = e {
                    reads |= own.find_joined_table_by_internal_id(*table).is_some();
                }
                Ok(if reads {
                    WalkControl::SkipChildren
                } else {
                    WalkControl::Continue
                })
            });
            reads
        };
        let mut forked = self.fork_with_expr_cache();
        forked
            .expr_to_reg_cache
            .retain(|entry| !reads_own(&entry.expr));
        if forked.expr_to_reg_cache.is_empty() {
            None
        } else {
            Some(forked)
        }
    }

    pub fn require_custom_types(&self, feature: &str) -> crate::Result<()> {
        if !self.enable_custom_types {
            crate::bail_parse_error!("{} require --experimental-custom-types flag", feature);
        }
        Ok(())
    }

    pub(crate) fn with_self_table_context<T>(
        &self,
        program: &mut ProgramBuilder,
        ctx: Option<&SelfTableContext>,
        f: impl FnOnce(&mut ProgramBuilder, Option<&SelfTableContext>) -> Result<T>,
    ) -> Result<T> {
        match ctx {
            Some(ctx) => {
                let scope = SelfTableScope::new(ctx.clone());
                let prev = self.self_table_scope.borrow_mut().replace(scope);
                let result = f(program, Some(ctx));
                *self.self_table_scope.borrow_mut() = prev;
                result
            }
            None => f(program, None),
        }
    }

    pub(crate) fn with_existing_self_table_context<T>(
        &self,
        f: impl FnOnce(Option<&SelfTableContext>) -> Result<T>,
    ) -> Result<T> {
        let ctx = self
            .self_table_scope
            .borrow()
            .as_ref()
            .map(|scope| scope.context.clone());
        f(ctx.as_ref())
    }

    pub(crate) fn self_table_affinity(&self, column: usize) -> Option<Affinity> {
        self.self_table_scope
            .borrow()
            .as_ref()
            .and_then(|scope| scope.affinity(column))
    }

    pub(crate) fn self_table_collation(&self, column: Option<usize>) -> Option<CollationSeq> {
        let scope = self.self_table_scope.borrow();
        let context = &scope.as_ref()?.context;
        let table = match context {
            SelfTableContext::ForDML { table, .. } => Arc::clone(table),
            SelfTableContext::ForSelect {
                table_ref_id,
                referenced_tables,
            } => referenced_tables
                .find_table_by_internal_id(*table_ref_id)?
                .1
                .btree()?,
        };
        match column {
            Some(column) => table.columns().get(column)?.collation_opt(),
            None => table.get_rowid_alias_column()?.1.collation_opt(),
        }
    }

    pub(crate) fn self_table_column_type_str(&self, column: usize) -> Option<String> {
        self.self_table_scope
            .borrow()
            .as_ref()
            .and_then(|scope| scope.column_type_str(column))
    }

    fn cached_non_main_schema(&self, database_id: usize) -> Arc<Schema> {
        turso_assert_ne!(database_id, crate::MAIN_DB_ID);

        if let Some(schema) = self
            .non_main_schema_cache
            .borrow()
            .get(&database_id)
            .cloned()
        {
            return schema;
        }

        // TEMP uses `temp_db.db.schema` as its single source of truth; skip
        // `database_schemas` which is never populated for TEMP.
        if database_id != crate::TEMP_DB_ID {
            if let Some(schema) = self.database_schemas.read().get(&database_id).cloned() {
                self.non_main_schema_cache
                    .borrow_mut()
                    .insert(database_id, schema.clone());
                return schema;
            }
        }

        let loaded_schema = match database_id {
            crate::TEMP_DB_ID => self
                .temp_database
                .read()
                .as_ref()
                .map(|temp_db| temp_db.db.schema.lock().clone())
                .unwrap_or_else(|| {
                    // with_options only fails if built-in type SQL is malformed (programmer bug).
                    let mut schema =
                        Schema::with_options(self.enable_custom_types, self.dialect.as_ref())
                            .expect("built-in type definitions are malformed");
                    schema.copy_table_valued_functions(self.schema);
                    Arc::new(schema)
                }),
            _ => {
                let attached_dbs = self.attached_databases.read();
                let entry = attached_dbs
                    .index_to_data
                    .get(&database_id)
                    .expect("Database ID should be valid after resolve_database_id");
                let schema = entry.db.schema.lock().clone();
                schema
            }
        };

        self.non_main_schema_cache
            .borrow_mut()
            .insert(database_id, loaded_schema.clone());
        loaded_schema
    }

    /// Set trigger database context to restrict table resolution to the trigger's database.
    pub(crate) fn set_trigger_context(&mut self, database_id: usize, trigger_name: String) {
        self.trigger_context = Some(TriggerDatabaseContext {
            database_id,
            trigger_name,
        });
    }

    pub fn resolve_function(
        &self,
        func_name: &str,
        arg_count: usize,
    ) -> Result<Option<Func>, LimboError> {
        // The dialect owns the function name surface of user SQL; extension
        // functions resolve after it.
        match self.dialect.resolve_function(func_name, arg_count)? {
            Some(func) => Ok(Some(func)),
            None => Ok(self
                .symbol_table
                .resolve_function(func_name, arg_count)
                .map(Func::External)),
        }
    }

    pub(crate) fn enable_expr_to_reg_cache(&mut self) {
        self.expr_to_reg_cache_enabled = true;
    }

    /// Start collecting aggregates that this query's subqueries find to belong
    /// to this query, before planning those subqueries.
    /// [`Self::take_aggregates_from_subqueries`] retrieves them afterwards.
    pub(crate) fn begin_collecting_aggregates_from_subqueries(&self) {
        self.enclosing_query_aggregates
            .borrow_mut()
            .push(Vec::new());
    }

    /// Stop collecting and return the aggregates this query's subqueries moved
    /// up to it.
    pub(crate) fn take_aggregates_from_subqueries(&self) -> Vec<Aggregate> {
        self.enclosing_query_aggregates
            .borrow_mut()
            .pop()
            .unwrap_or_default()
    }

    /// Number of aggregates moved up so far to the innermost collecting query.
    pub(crate) fn count_aggregates_moved_from_subqueries(&self) -> usize {
        self.enclosing_query_aggregates
            .borrow()
            .last()
            .map_or(0, Vec::len)
    }

    /// The function name of the aggregate at `index` among those moved up to
    /// the innermost collecting query, if there is one.
    pub(crate) fn aggregate_moved_from_subqueries(&self, index: usize) -> Option<String> {
        self.enclosing_query_aggregates
            .borrow()
            .last()
            .and_then(|collected| collected.get(index))
            .map(|agg| agg.func.to_string())
    }

    /// Move an aggregate up to the innermost enclosing query that is
    /// collecting. Returns false when there is none — the aggregate then stays
    /// with the query that resolved it.
    pub(crate) fn move_aggregate_to_enclosing_query(&self, agg: Aggregate) -> bool {
        match self.enclosing_query_aggregates.borrow_mut().last_mut() {
            Some(collected) => {
                collected.push(agg);
                true
            }
            None => false,
        }
    }

    pub fn cache_expr_reg(
        &mut self,
        expr: Cow<'a, ast::Expr>,
        reg: usize,
        needs_decode: bool,
        collation: CachedExprCollation,
    ) {
        self.expr_to_reg_cache.push(CachedExprReg {
            expr,
            reg,
            needs_decode,
            collation,
        });
    }

    /// Cache a scalar expression result together with the collation metadata that
    /// standalone expression translation would have propagated to a parent comparison.
    pub fn cache_scalar_expr_reg(
        &mut self,
        expr: Cow<'a, ast::Expr>,
        reg: usize,
        needs_decode: bool,
        referenced_tables: &TableReferences,
    ) -> Result<()> {
        let collation = get_expr_collation_ctx_with_symbols(
            expr.as_ref(),
            referenced_tables,
            Some(self.symbol_table),
        )?;
        self.cache_expr_reg(expr, reg, needs_decode, collation);
        Ok(())
    }

    pub fn resolve_collation(&self, name: &str) -> Result<CollationSeq> {
        if let Some(collation) = self.symbol_table.resolve_collation(name) {
            return Ok(collation);
        }
        CollationSeq::new(name)
    }

    /// Returns the register, decode flag, and collation metadata for a previously translated expression.
    ///
    /// We scan from newest to oldest so later translations win when equivalent
    /// expressions are seen multiple times in the same translation pass.
    /// Returns `(register, needs_custom_type_decode, collation_ctx)`.
    pub fn resolve_cached_expr_reg(&self, expr: &ast::Expr) -> Option<CachedExprRegHit> {
        if self.expr_to_reg_cache_enabled {
            self.expr_to_reg_cache
                .iter()
                .rev()
                .find(|entry| exprs_are_equivalent(expr, &entry.expr))
                .map(|entry| (entry.reg, entry.needs_decode, entry.collation))
        } else {
            None
        }
    }

    /// Access schema for a database using a closure pattern to avoid cloning
    pub(crate) fn with_schema<T>(&self, database_id: usize, f: impl FnOnce(&Schema) -> T) -> T {
        match database_id {
            crate::MAIN_DB_ID => f(self.schema),
            _ => {
                let schema = self.cached_non_main_schema(database_id);
                f(&schema)
            }
        }
    }

    pub(crate) fn attached_database_ids_in_search_order(&self) -> Result<BitSet> {
        Ok(self
            .attached_databases
            .read()
            .index_to_data
            .keys()
            .copied()
            .try_collect()?)
    }

    fn resolve_unqualified_existing_database_id<F>(
        &self,
        object_name: &str,
        schema_contains_object: F,
    ) -> Result<usize>
    where
        F: Fn(usize, &Schema, &str) -> bool,
    {
        let holds = |database_id: usize| {
            self.with_schema(database_id, |schema| {
                schema_contains_object(database_id, schema, object_name)
            })
        };
        // Only check the temp schema when a temp database actually exists.
        // This avoids expensive schema construction/lookup on every table
        // resolution when no temp objects have been created.
        if self.has_temp_schema && holds(crate::TEMP_DB_ID) {
            return Ok(crate::TEMP_DB_ID);
        }

        if let Some(search_path) = &self.unqualified_database_search_path {
            for schema_name in search_path {
                let Some(database_id) = self.resolve_search_path_database_id(schema_name) else {
                    continue;
                };
                if holds(database_id) {
                    return Ok(database_id);
                }
            }
            return Err(LimboError::ParseError(format!(
                "no such object: {object_name}"
            )));
        }

        if holds(crate::MAIN_DB_ID) {
            return Ok(crate::MAIN_DB_ID);
        }

        let attached_in_order: Vec<usize> = self
            .attached_databases
            .read()
            .indexes_in_attach_order()
            .iter()
            .copied()
            .try_collect()?;
        for database_id in attached_in_order {
            if holds(database_id) {
                return Ok(database_id);
            }
        }

        Ok(crate::MAIN_DB_ID)
    }

    fn resolve_search_path_database_id(&self, schema_name: &str) -> Option<usize> {
        if schema_name.eq_ignore_ascii_case("public") {
            return Some(crate::MAIN_DB_ID);
        }
        self.get_attached_database(schema_name).map(|x| x.0)
    }

    /// Whether `schema`, of `database_id`, holds a table, view or materialized view named
    /// `table_name`. Every schema holds a copy of `main`'s table-valued functions
    /// (`Schema::copy_table_valued_functions`), which SQLite 3.54.1 reads from `main`
    /// (`sqlite3VtabEponymousTableInit`): elsewhere an unqualified name never finds them.
    fn schema_has_table_like_object(database_id: usize, schema: &Schema, table_name: &str) -> bool {
        schema.get_table(table_name).is_some_and(|table| {
            database_id == crate::MAIN_DB_ID
                || !matches!(table.as_ref(), Table::Virtual(vtab)
                    if vtab.kind == amphora_engine_ext::VTabKind::TableValuedFunction)
        }) || schema.get_view(table_name).is_some()
            || schema.get_materialized_view(table_name).is_some()
    }

    fn schema_has_index(schema: &Schema, index_name: &str) -> bool {
        schema
            .indexes
            .values()
            .flat_map(|indexes| indexes.iter())
            .any(|index| index.name.eq_ignore_ascii_case(index_name))
    }

    fn schema_has_trigger(schema: &Schema, trigger_name: &str) -> bool {
        schema.get_trigger(trigger_name).is_some()
    }

    fn resolve_schema_table_database_id(table_name: &str) -> Option<usize> {
        if table_name.eq_ignore_ascii_case(crate::schema::TEMP_SCHEMA_TABLE_NAME)
            || table_name.eq_ignore_ascii_case(crate::schema::TEMP_SCHEMA_TABLE_NAME_ALT)
        {
            return Some(crate::TEMP_DB_ID);
        }

        if table_name.eq_ignore_ascii_case(crate::schema::SCHEMA_TABLE_NAME)
            || table_name.eq_ignore_ascii_case(crate::schema::SCHEMA_TABLE_NAME_ALT)
        {
            return Some(crate::MAIN_DB_ID);
        }

        None
    }

    pub(crate) fn resolve_existing_table_database_id_qualified(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<usize> {
        if qualified_name.db_name.is_some() {
            return self.resolve_database_id(qualified_name);
        }
        self.resolve_existing_table_database_id(qualified_name.name.as_str())
    }

    pub(crate) fn resolve_existing_table_database_id(&self, table_name: &str) -> Result<usize> {
        if let Some(ref ctx) = self.trigger_context {
            if ctx.restricts_db_references() {
                return Ok(ctx.database_id);
            }

            return self.resolve_unqualified_existing_database_id(
                table_name,
                Self::schema_has_table_like_object,
            );
        }

        if let Some(database_id) = Self::resolve_schema_table_database_id(table_name) {
            return Ok(database_id);
        }

        self.resolve_unqualified_existing_database_id(
            table_name,
            Self::schema_has_table_like_object,
        )
    }

    pub(crate) fn resolve_existing_index_database_id(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<usize> {
        if qualified_name.db_name.is_some() {
            return self.resolve_database_id(qualified_name);
        }

        let index_name = normalize_ident(qualified_name.name.as_str());
        self.resolve_unqualified_existing_database_id(&index_name, |_, schema, name| {
            Self::schema_has_index(schema, name)
        })
    }

    pub(crate) fn resolve_existing_trigger_database_id(
        &self,
        qualified_name: &ast::QualifiedName,
    ) -> Result<usize> {
        if qualified_name.db_name.is_some() {
            return self.resolve_database_id(qualified_name);
        }

        let trigger_name = qualified_name.name.as_str();
        self.resolve_unqualified_existing_database_id(trigger_name, |_, schema, name| {
            Self::schema_has_trigger(schema, name)
        })
    }

    /// Resolve database ID from a qualified name
    pub(crate) fn resolve_database_id(&self, qualified_name: &ast::QualifiedName) -> Result<usize> {
        // Check if this is a qualified name (database.table) or unqualified
        let resolved_id = if let Some(db_name) = &qualified_name.db_name {
            self.qualifier_database_id(db_name).ok_or_else(|| {
                LimboError::InvalidArgument(format!(
                    "no such database: {}",
                    normalize_ident(db_name.as_str())
                ))
            })
        } else {
            // Unqualified table name — when compiling a trigger subprogram,
            // resolve to the trigger's database (matching SQLite behavior).
            // Otherwise default to main.
            if let Some(ref ctx) = self.trigger_context {
                if ctx.restricts_db_references() {
                    Ok(ctx.database_id)
                } else {
                    Ok(crate::MAIN_DB_ID)
                }
            } else {
                Ok(0)
            }
        }?;

        // Triggers can only reference tables in their own database.
        // This only fires for explicitly qualified names (e.g. "aux.table")
        // since unqualified names already resolve to the trigger's database above.
        if let Some(ref ctx) = self.trigger_context {
            if !ctx.restricts_db_references() {
                return Ok(resolved_id);
            }
            if resolved_id != ctx.database_id {
                let db_name = qualified_name
                    .db_name
                    .as_ref()
                    .map(|n| n.as_str())
                    .unwrap_or("main");
                return Err(LimboError::ParseError(format!(
                    "trigger {} cannot reference objects in database {}",
                    ctx.trigger_name, db_name
                )));
            }
        }

        Ok(resolved_id)
    }

    /// The database a schema qualifier names: `main`, `temp` or an attached database's name,
    /// case-insensitively, or a PostgreSQL schema name ([Self::postgres_schema_database_id]).
    fn qualifier_database_id(&self, db_name: &ast::Name) -> Option<usize> {
        self.postgres_schema_database_id(db_name).or_else(|| {
            let db_name = normalize_ident(db_name.as_str());
            match db_name.as_str() {
                "main" => Some(crate::MAIN_DB_ID),
                "temp" => Some(crate::TEMP_DB_ID),
                _ => self.get_attached_database(&db_name).map(|(idx, _)| idx),
            }
        })
    }

    /// The database a PostgreSQL schema name names in PostgreSQL's SQL: `public` the main one,
    /// `pg_temp` the session's temporary one. The qualifier folds as PostgreSQL folds every
    /// identifier, an unquoted one to lower case and a quoted one as written
    /// (`downcase_identifier`, scansup.c), so `"PUBLIC"` is neither.
    fn postgres_schema_database_id(&self, db_name: &ast::Name) -> Option<usize> {
        if self.dialect.name() != "postgres" {
            return None;
        }
        let spells = |schema: &str| {
            if db_name.quoted() {
                db_name.as_str() == schema
            } else {
                db_name.as_str().eq_ignore_ascii_case(schema)
            }
        };
        if spells("public") {
            Some(crate::MAIN_DB_ID)
        } else if spells("pg_temp") {
            Some(crate::TEMP_DB_ID)
        } else {
            None
        }
    }

    /// Whether a column qualified by `db_name` reaches a table through its alias.
    ///
    /// The engine's database names do, as in SQLite (`main.u.c` over `FROM t AS u`), which is
    /// how a partial index's `main.t.c` binds through a statement's alias for `t`. A PostgreSQL
    /// schema name qualifies only a table's own name: `refnameNamespaceItem` (parse_relation.c)
    /// looks the relation up and `scanNameSpaceForRelid` passes over entries with an alias.
    pub(crate) fn qualifier_reaches_aliases(&self, db_name: &ast::Name) -> bool {
        self.postgres_schema_database_id(db_name).is_none()
    }

    /// Whether `table`, a plan's reference to a stored table, is the one `database_id` keeps
    /// under its name.
    ///
    /// A reference shares its schema's table, so where a temporary table shadows a main one of
    /// the same name and root page, only the database holding that very table answers. A
    /// reference built from a copy, as DROP COLUMN builds one to re-read a partial index's
    /// WHERE, is held by no database: it is `database_id`'s table if that one has its root page.
    pub(crate) fn holds_table(&self, database_id: usize, table: &Table) -> Result<bool> {
        let stored = |id: usize| {
            (id != crate::TEMP_DB_ID || self.has_temp_schema)
                .then(|| self.with_schema(id, |schema| schema.get_table(table.get_name())))
                .flatten()
        };
        let is_this_table = |stored: &Table| match (stored, table) {
            (Table::BTree(stored), Table::BTree(table)) => Arc::ptr_eq(stored, table),
            (Table::Virtual(stored), Table::Virtual(table)) => Arc::ptr_eq(stored, table),
            _ => false,
        };
        let Some(named) = stored(database_id) else {
            return Ok(false);
        };
        if is_this_table(&named) {
            return Ok(true);
        }
        let held_elsewhere = [crate::MAIN_DB_ID, crate::TEMP_DB_ID]
            .into_iter()
            .chain(self.attached_database_ids_in_search_order()?)
            .filter(|&id| id != database_id)
            .any(|id| stored(id).is_some_and(|other| is_this_table(&other)));
        Ok(!held_elsewhere
            && matches!(
                (named.as_ref(), table),
                (Table::BTree(named), Table::BTree(table)) if named.root_page == table.root_page
            ))
    }

    // Get an attached database by alias name
    pub(crate) fn get_attached_database(&self, alias: &str) -> Option<(usize, Arc<Database>)> {
        self.attached_databases.read().get_database_by_name(alias)
    }

    /// Get the database name for a given database index.
    /// Returns "main" for index 0, "temp" for index 1, and the alias for attached databases.
    pub(crate) fn get_database_name_by_index(&self, index: usize) -> Option<String> {
        match index {
            crate::MAIN_DB_ID => Some(Self::MAIN_DB.to_string()),
            crate::TEMP_DB_ID => Some(Self::TEMP_DB.to_string()),
            _ => self.attached_databases.read().get_name_by_index(index),
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct LimitCtx {
    /// Register holding the LIMIT value (e.g. LIMIT 5)
    pub reg_limit: usize,
    /// Whether to initialize the LIMIT counter to the LIMIT value;
    /// There are cases like compound SELECTs where all the sub-selects
    /// utilize the same limit register, but it is initialized only once.
    pub initialize_counter: bool,
}

/// Identifies a value stored in a materialized hash-build input.
///
/// These references are used to map payload registers back to the original
/// table expressions during hash-probe evaluation. They are deliberately
/// table-qualified so payloads can span multiple tables when the build input
/// is derived from a join prefix.
#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum MaterializedColumnRef {
    /// A concrete column from a specific table, including rowid alias metadata.
    Column {
        table_id: TableInternalId,
        column_idx: usize,
        is_rowid_alias: bool,
    },
    /// The implicit rowid (or integer primary key) of a specific table.
    RowId { table_id: TableInternalId },
}

/// Describes how a hash-join build input was materialized.
///
/// Rowid-only materialization preserves prior join constraints while keeping
/// the hash table payload small, but requires `SeekRowid` into the build table
/// during probing. Key+payload materialization stores the join keys and needed
/// payload columns directly so the hash build can operate without seeking.
#[derive(Debug, Clone)]
pub enum MaterializedBuildInputMode {
    /// Ephemeral table contains only build-side rowids.
    RowidOnly,
    /// Ephemeral table contains join keys followed by payload columns.
    KeyPayload {
        /// Number of join keys stored at the start of each row.
        num_keys: usize,
        /// Payload columns (after the keys) in ephemeral-table order.
        payload_columns: Vec<MaterializedColumnRef>,
    },
}

/// Metadata for a materialized build input keyed by build table index.
///
/// The cursor refers to the ephemeral table containing the materialized rows.
/// `prefix_tables` tracks which join-prefix tables were captured so we can
/// prune redundant scans from downstream join orders.
#[derive(Debug, Clone)]
pub struct MaterializedBuildInput {
    /// Cursor id for the ephemeral table holding the materialized rows.
    pub cursor_id: CursorID,
    /// Encoding mode for the materialized rows.
    pub mode: MaterializedBuildInputMode,
    /// Join-prefix table indices folded into this materialization.
    pub prefix_tables: TableMask,
}

impl MaterializedBuildInput {
    pub(crate) fn requires_build_table(&self) -> bool {
        matches!(self.mode, MaterializedBuildInputMode::RowidOnly)
    }
}

impl LimitCtx {
    pub fn new(program: &mut ProgramBuilder) -> Self {
        Self {
            reg_limit: program.alloc_register(),
            initialize_counter: true,
        }
    }

    pub fn new_shared(reg_limit: usize) -> Self {
        Self {
            reg_limit,
            initialize_counter: false,
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct HashLabels {
    /// Label for hash join match processing (points to just after HashProbe instruction)
    /// Used by HashNext to jump back to process additional matches without re-probing
    pub match_found: BranchOffset,
    /// Label for advancing to the next hash match (points to HashNext instruction).
    /// When conditions fail within a hash join, they should jump here to try the next
    /// hash match, rather than jumping to the outer loop's next label.
    pub next: BranchOffset,
    /// Jump target for unmatched probe rows (outer joins only).
    pub check_outer: Option<BranchOffset>,
    /// Entry label for the inner-loop subroutine.
    pub inner_loop_gosub: Option<BranchOffset>,
    /// Return label for the inner-loop subroutine.
    pub inner_loop_return: Option<BranchOffset>,
    /// Label that skips past the subroutine body (resolved after Return).
    pub inner_loop_skip: Option<BranchOffset>,
    /// Label for the grace loop's own HashNext (resolved during grace loop emission).
    pub grace_hash_next: Option<BranchOffset>,
}

impl HashLabels {
    pub fn new(match_found: BranchOffset, next: BranchOffset) -> Self {
        Self {
            match_found,
            next,
            check_outer: None,
            inner_loop_gosub: None,
            inner_loop_return: None,
            inner_loop_skip: None,
            grace_hash_next: None,
        }
    }
}

#[derive(Debug, Clone)]
pub struct HashCtx {
    pub match_reg: usize,
    pub hash_table_reg: usize,
    pub labels: HashLabels,
    /// Starting register where payload columns are stored after HashProbe/HashNext.
    /// None if payload optimization is not used for this hash join.
    pub payload_start_reg: Option<usize>,
    /// Column references stored in payload, in order.
    /// `payload_start_reg + i` contains the value for `payload_columns[i]`.
    /// These references may point at multiple tables when a build input was
    /// materialized from a join prefix.
    pub payload_columns: Vec<MaterializedColumnRef>,
    pub build_table_cursor_id: Option<CursorID>,
    pub join_type: HashJoinType,
    /// Gosub register for the inner-loop subroutine wrapping subsequent tables.
    /// Outer hash joins wrap inner loops so unmatched-row paths can re-enter via Gosub.
    pub inner_loop_gosub_reg: Option<usize>,
    /// Probe-side rowid register for grace hash join (from RowId before HashProbe).
    pub probe_rowid_reg: Option<usize>,
    /// Starting register for probe key values.
    pub key_start_reg: usize,
    /// Number of join keys.
    pub num_keys: usize,
    /// Register: 0 during main probe loop, 1 during grace loop.
    /// Used by IfPos dispatch before HashNext to route to the grace loop's HashNext.
    pub grace_flag_reg: Option<usize>,
}

/// The TranslateCtx struct holds various information and labels used during bytecode generation.
/// It is used for maintaining state and control flow during the bytecode
/// generation process.
pub struct TranslateCtx<'a> {
    // A typical query plan is a nested loop. Each loop has its own LoopLabels (see the definition of LoopLabels for more details)
    pub labels_main_loop: Vec<LoopLabels>,
    // label for the instruction that jumps to the next phase of the query after the main loop
    // we don't know ahead of time what that is (GROUP BY, ORDER BY, etc.)
    pub label_main_loop_end: Option<BranchOffset>,
    // First register of the aggregation results
    pub reg_agg_start: Option<usize>,
    // In non-group-by statements with aggregations (e.g. SELECT foo, bar, sum(baz) FROM t),
    // we want to emit the non-aggregate columns (foo and bar) only once.
    // This register is a flag that tracks whether we have already done that.
    pub reg_nonagg_emit_once_flag: Option<usize>,
    // First register of the result columns of the query
    pub reg_result_cols_start: Option<usize>,
    pub limit_ctx: Option<LimitCtx>,
    // The register holding the offset value, if any.
    pub reg_offset: Option<usize>,
    // The register holding the limit+offset value, if any.
    pub reg_limit_offset_sum: Option<usize>,
    // metadata for the group by operator
    pub meta_group_by: Option<GroupByMetadata>,
    // metadata for the order by operator
    pub meta_sort: Option<SortMetadata>,
    /// Optional outer-loop `SorterRejects` hoist emitted before inner PK `SeekRowid` loops.
    pub early_sort_reject: Option<super::order_by::EarlySortReject>,
    /// Match state for each JOIN that keeps unmatched left rows.
    ///
    /// Left-row and right-row match state are separate because a FULL JOIN needs both.
    /// This matches SQLite's `WhereLevel.iLeftJoin` and `WhereLevel.pRJ` fields.
    pub meta_left_joins: Vec<Option<LeftJoinMetadata>>,
    /// Match state for each JOIN that keeps unmatched right rows.
    pub meta_right_joins: Vec<Option<RightJoinMetadata>>,
    /// mapping between table loop index and associated metadata (for semi/anti joins)
    pub meta_semi_anti_joins: Vec<Option<SemiAntiJoinMetadata>>,
    pub resolver: Resolver<'a>,
    /// Hash table contexts for hash joins, keyed by build table index.
    pub hash_table_contexts: HashMap<usize, HashCtx>,
    /// Materialized build inputs for hash joins, keyed by build table index.
    /// These entries are reused during nested materialization so we avoid
    /// re-scanning prefix tables and preserve prior join constraints.
    pub materialized_build_inputs: HashMap<usize, MaterializedBuildInput>,
    /// A list of expressions that are not aggregates, along with a flag indicating
    /// whether the expression should be included in the output for each group.
    ///
    /// Each entry is a tuple:
    /// - `&'ast Expr`: the expression itself
    /// - `bool`: `true` if the expression should be included in the output for each group, `false` otherwise.
    ///
    /// The order of expressions is **significant**:
    /// - First: all `GROUP BY` expressions, in the order they appear in the `GROUP BY` clause.
    /// - Then: remaining non-aggregate expressions that are not part of `GROUP BY`.
    pub non_aggregate_expressions: Vec<(&'a Expr, bool)>,
    /// Unique leaf column expressions extracted from aggregate function arguments.
    /// Only populated when GROUP BY uses a sorter, enabling deferred expression
    /// evaluation: the sorter stores raw columns instead of pre-computed expressions,
    /// and full expressions are re-evaluated from the pseudo cursor during aggregation.
    /// An expression that the selected index stores is kept whole.
    pub agg_leaf_columns: Vec<Expr>,
    /// Cursor id for cdc table (if capture_data_changes PRAGMA is set and query can modify the data)
    pub cdc_cursor_id: Option<usize>,
    pub meta_window: Option<WindowMetadata<'a>>,
    /// Metadata stored during `open_loop` for `Search::InSeek`, consumed by `close_loop`.
    pub meta_in_seeks: Vec<Option<InSeekMetadata>>,
    /// Amphora (PL.13): each adaptive join's labels and registers, by table index, set in
    /// `open_loop` and read in `close_loop`.
    pub adaptive_joins: HashMap<usize, AdaptiveJoinCtx>,
    pub unsafe_testing: bool,
    /// Amphora: the number of the query whose loops are open, when rows are counted
    /// (`vdbe/row_counts.rs`).
    pub row_count_plan: Option<usize>,
}

/// Amphora (PL.13): what an adaptive join's close needs: the switch, and the hash table's
/// next match, read in place of the index's next entry once the join has switched.
#[derive(Debug, Clone, Copy)]
pub struct AdaptiveJoinCtx {
    pub switch_id: usize,
    /// Reads the hash table's next match for the outer row and enters the body with it.
    pub hash_next: BranchOffset,
}

/// Metadata for the two-level loop emitted by `Search::InSeek`.
#[derive(Debug)]
pub struct InSeekMetadata {
    pub ephemeral_cursor_id: CursorID,
    pub outer_loop_start: BranchOffset,
    pub next_val_label: BranchOffset,
}

impl<'a> TranslateCtx<'a> {
    pub fn new(
        program: &mut ProgramBuilder,
        resolver: Resolver<'a>,
        table_count: usize,
        unsafe_testing: bool,
    ) -> Self {
        TranslateCtx {
            labels_main_loop: (0..table_count).map(|_| LoopLabels::new(program)).collect(),
            label_main_loop_end: None,
            reg_agg_start: None,
            reg_nonagg_emit_once_flag: None,
            limit_ctx: None,
            reg_offset: None,
            reg_limit_offset_sum: None,
            reg_result_cols_start: None,
            meta_group_by: None,
            meta_left_joins: (0..table_count).map(|_| None).collect(),
            meta_right_joins: (0..table_count).map(|_| None).collect(),
            meta_semi_anti_joins: (0..table_count).map(|_| None).collect(),
            meta_sort: None,
            early_sort_reject: None,
            hash_table_contexts: HashMap::default(),
            materialized_build_inputs: HashMap::default(),
            resolver,
            non_aggregate_expressions: Vec::new(),
            agg_leaf_columns: Vec::new(),
            cdc_cursor_id: None,
            meta_window: None,
            meta_in_seeks: (0..table_count).map(|_| None).collect(),
            adaptive_joins: HashMap::default(),
            unsafe_testing,
            row_count_plan: None,
        }
    }
}

#[derive(Debug, Clone)]
/// Update row source for UPDATE statements
/// `Normal` is the default mode, it will iterate either the table itself or an index on the table.
/// `PrebuiltEphemeralTable` is used when an ephemeral table containing the target rowids to update has
/// been built and it is being used for iteration.
pub enum UpdateRowSource {
    /// Iterate over the table itself or an index on the table
    Normal,
    /// Iterate over an ephemeral table containing the target rowids to update
    PrebuiltEphemeralTable {
        /// The cursor id of the ephemeral table that is being used to iterate the target rowids to update.
        ephemeral_table_cursor_id: usize,
        /// The table that is being updated.
        target_table: Arc<JoinedTable>,
    },
}

/// Used to distinguish database operations
#[allow(clippy::upper_case_acronyms, dead_code)]
#[derive(Debug, Clone)]
pub enum OperationMode {
    SELECT,
    INSERT,
    UPDATE(UpdateRowSource),
    DELETE,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
/// Sqlite always considers Read transactions implicit
pub enum TransactionMode {
    None,
    Read,
    Write,
    Concurrent,
}

/// Main entry point for emitting bytecode for a SQL query
/// Takes a query plan and generates the corresponding bytecode program
#[instrument(skip_all, level = tracing::Level::DEBUG)]
#[amphora_engine_macros::trace_stack]
pub fn emit_program(
    connection: &Arc<Connection>,
    resolver: &Resolver,
    program: &mut ProgramBuilder,
    plan: Plan,
    after: impl FnOnce(&mut ProgramBuilder),
) -> Result<()> {
    match plan {
        Plan::Select(plan) => emit_program_for_select(program, resolver, *plan),
        Plan::Delete(plan) => emit_program_for_delete(connection, resolver, program, *plan),
        Plan::Update(plan) => emit_program_for_update(connection, resolver, program, *plan, after),
        mut plan @ Plan::CompoundSelect { .. } => {
            emit_program_for_compound_select(program, resolver, &mut plan).map(|_| ())
        }
        Plan::RecursiveCte(mut recursive_cte) => {
            super::recursive_cte::emit_recursive_cte(program, resolver, &mut recursive_cte)
                .map(|_| ())
        }
    }
}

/// Returns the single-column schema used by rowid-only hash build inputs.
fn build_rowid_column() -> Column {
    Column::new_default_integer(Some("build_rowid".to_string()), "INTEGER".to_string(), None)
}

pub fn prepare_cdc_if_necessary(
    program: &mut ProgramBuilder,
    schema: &Schema,
    changed_table_name: Option<&str>,
) -> Result<Option<(usize, Arc<BTreeTable>)>> {
    let mode = program.capture_data_changes_info();
    let cdc_table = mode.table();
    let Some(cdc_table) = cdc_table else {
        return Ok(None);
    };
    // Self-exclusion: never capture changes to CDC's own bookkeeping tables. `None` means the
    // caller has no associated table (e.g. a transaction-boundary COMMIT record) and always
    // gets the cursor.
    if let Some(changed_table_name) = changed_table_name {
        if changed_table_name == cdc_table
            || changed_table_name == crate::cdc::TURSO_CDC_VERSION_TABLE_NAME
        {
            return Ok(None);
        }
    }
    let Some(turso_cdc_table) = schema.get_table(cdc_table) else {
        crate::bail_parse_error!("no such table: {}", cdc_table);
    };
    let Some(cdc_btree) = turso_cdc_table.btree() else {
        crate::bail_parse_error!("no such table: {}", cdc_table);
    };
    let cursor_id = program.alloc_cursor_id(CursorType::BTreeTable(cdc_btree.clone()));
    program.emit_insn(Insn::OpenWrite {
        cursor_id,
        root_page: cdc_btree.root_page.into(),
        db: crate::MAIN_DB_ID, // CDC table always lives in the main database
    });
    Ok(Some((cursor_id, cdc_btree)))
}

pub fn emit_cdc_patch_record(
    program: &mut ProgramBuilder,
    table: &Table,
    columns_reg: usize,
    record_reg: usize,
    rowid_reg: usize,
    layout: &ColumnLayout,
) -> usize {
    let columns = table.columns();
    let rowid_alias_position = columns.iter().position(|x| x.is_rowid_alias());
    if let Some(rowid_alias_position) = rowid_alias_position {
        let record_reg = program.alloc_register();
        program.emit_insn(Insn::Copy {
            src_reg: rowid_reg,
            dst_reg: layout.to_register(columns_reg, rowid_alias_position),
            extra_amount: 0,
        });
        let storable_count = columns.iter().filter(|c| !c.is_virtual_generated()).count();
        let affinity_str = columns
            .iter()
            .filter(|col| !col.is_virtual_generated())
            .map(|col| col.affinity().aff_mask())
            .collect::<String>();

        program.emit_insn(Insn::MakeRecord {
            start_reg: to_u32(columns_reg),
            count: to_u32(storable_count),
            dest_reg: to_u32(record_reg),
            index_name: None,
            affinity_str: Some(affinity_str),
        });
        record_reg
    } else {
        record_reg
    }
}

pub(super) fn emit_make_record<'a>(
    program: &mut ProgramBuilder,
    cols: impl IntoIterator<Item = &'a Column>,
    start_reg: usize,
    dest_reg: usize,
) {
    let storable_cols: Vec<&Column> = cols
        .into_iter()
        .filter(|c| !c.is_virtual_generated())
        .collect();
    let storable_count = storable_cols.len();

    let affinity_str: String = storable_cols
        .iter()
        .map(|c| c.affinity().aff_mask())
        .collect();

    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(start_reg),
        count: to_u32(storable_count),
        dest_reg: to_u32(dest_reg),
        index_name: None,
        affinity_str: Some(affinity_str),
    });
}

pub fn emit_cdc_full_record(
    program: &mut ProgramBuilder,
    columns: &[Column],
    table_cursor_id: usize,
    rowid_reg: usize,
) -> usize {
    let storable_count = columns.iter().filter(|c| !c.is_virtual_generated()).count();
    let columns_reg = program.alloc_registers(storable_count + 1);
    let mut slot = 0;
    for (i, column) in columns.iter().enumerate() {
        if column.is_virtual_generated() {
            continue;
        }
        if column.is_rowid_alias() {
            program.emit_insn(Insn::Copy {
                src_reg: rowid_reg,
                dst_reg: columns_reg + 1 + slot,
                extra_amount: 0,
            });
        } else {
            program.emit_column_or_rowid(table_cursor_id, i, columns_reg + 1 + slot);
        }
        slot += 1;
    }
    let affinity_str = columns
        .iter()
        .filter(|col| !col.is_virtual_generated())
        .map(|col| col.affinity().aff_mask())
        .collect::<String>();

    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(columns_reg + 1),
        count: to_u32(storable_count),
        dest_reg: to_u32(columns_reg),
        index_name: None,
        affinity_str: Some(affinity_str),
    });
    columns_reg
}

#[allow(clippy::too_many_arguments)]
/// Allocate the rowid for a CDC row into `dest_reg`. The CDC table's `change_id`
/// column is `INTEGER PRIMARY KEY`, so the rowid IS the change id.
///
/// In MVCC journal mode the id is drawn from the CDC table's implicit
/// AUTOINCREMENT sequence. This makes change ids monotonic and never reused after
/// CDC rows are pruned, and registers each in-flight allocation with the MVCC
/// store so the sync push loop can call `sequence_watermark_experimental` to
/// avoid advancing the push watermark past a change id that a concurrent
/// transaction commits out of change-id order under snapshot isolation. In WAL
/// mode we keep the cheaper `NewRowid` (max rowid + 1) assignment; the WAL push
/// loop does not depend on the sequence watermark, so its insert path is
/// unchanged and pays no per-row sequence cost.
fn emit_cdc_change_id(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    cdc_cursor_id: usize,
    dest_reg: usize,
) -> Result<()> {
    if !program.is_mvcc_enabled() {
        program.emit_insn(Insn::NewRowid {
            cursor: cdc_cursor_id,
            rowid_reg: dest_reg,
            prev_largest_reg: 0,
        });
        return Ok(());
    }
    let Some(cdc_table) = program
        .capture_data_changes_info()
        .as_ref()
        .map(|info| info.table.clone())
    else {
        return Err(crate::LimboError::InternalError(
            "CDC change-id allocation requested without an active CDC config".to_string(),
        ));
    };
    let seq_name = crate::schema::autoincrement_sequence_name(&cdc_table);
    let seq = resolver
        .with_schema(crate::MAIN_DB_ID, |s| s.get_sequence(&seq_name).cloned())
        .ok_or_else(|| {
            crate::LimboError::InternalError(format!(
                "missing implicit AUTOINCREMENT sequence for CDC table \"{cdc_table}\""
            ))
        })?;
    crate::translate::sequence::emit_disk_read_nextval(
        program,
        resolver,
        crate::MAIN_DB_ID,
        &seq_name,
        &seq,
        dest_reg,
        None,
    )
}

#[allow(clippy::too_many_arguments)]
pub fn emit_cdc_insns(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    operation_mode: OperationMode,
    cdc_cursor_id: usize,
    rowid_reg: usize,
    before_record_reg: Option<usize>,
    after_record_reg: Option<usize>,
    updates_record_reg: Option<usize>,
    table_name: &str,
) -> Result<()> {
    let cdc_info = program.capture_data_changes_info().as_ref();
    match cdc_info.map(|info| info.cdc_version()) {
        Some(crate::CdcVersion::V2) => emit_cdc_insns_v2(
            program,
            resolver,
            operation_mode,
            cdc_cursor_id,
            rowid_reg,
            before_record_reg,
            after_record_reg,
            updates_record_reg,
            table_name,
        ),
        Some(crate::CdcVersion::V1) => emit_cdc_insns_v1(
            program,
            operation_mode,
            cdc_cursor_id,
            rowid_reg,
            before_record_reg,
            after_record_reg,
            updates_record_reg,
            table_name,
        ),
        None => Err(crate::LimboError::InternalError(
            "cdc info not set".to_string(),
        )),
    }
}

#[allow(clippy::too_many_arguments)]
fn emit_cdc_insns_v1(
    program: &mut ProgramBuilder,
    operation_mode: OperationMode,
    cdc_cursor_id: usize,
    rowid_reg: usize,
    before_record_reg: Option<usize>,
    after_record_reg: Option<usize>,
    updates_record_reg: Option<usize>,
    table_name: &str,
) -> Result<()> {
    // v1: (change_id, change_time, change_type, table_name, id, before, after, updates)
    let turso_cdc_registers = program.alloc_registers(8);
    program.emit_insn(Insn::Null {
        dest: turso_cdc_registers,
        dest_end: None,
    });
    program.mark_last_insn_constant();

    let unixepoch_fn_ctx = crate::function::FuncCtx {
        func: Func::Scalar(crate::function::ScalarFunc::UnixEpoch),
        arg_count: 0,
        collation: None,
    };

    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: 0,
        dest: turso_cdc_registers + 1,
        func: unixepoch_fn_ctx,
    });

    let change_type = match operation_mode {
        OperationMode::INSERT => 1,
        OperationMode::UPDATE { .. } | OperationMode::SELECT => 0,
        OperationMode::DELETE => -1,
    };
    program.emit_int(change_type, turso_cdc_registers + 2);
    program.mark_last_insn_constant();

    program.emit_string8(table_name.to_string(), turso_cdc_registers + 3);
    program.mark_last_insn_constant();

    program.emit_insn(Insn::Copy {
        src_reg: rowid_reg,
        dst_reg: turso_cdc_registers + 4,
        extra_amount: 0,
    });

    if let Some(before_record_reg) = before_record_reg {
        program.emit_insn(Insn::Copy {
            src_reg: before_record_reg,
            dst_reg: turso_cdc_registers + 5,
            extra_amount: 0,
        });
    } else {
        program.emit_null(turso_cdc_registers + 5, None);
        program.mark_last_insn_constant();
    }

    if let Some(after_record_reg) = after_record_reg {
        program.emit_insn(Insn::Copy {
            src_reg: after_record_reg,
            dst_reg: turso_cdc_registers + 6,
            extra_amount: 0,
        });
    } else {
        program.emit_null(turso_cdc_registers + 6, None);
        program.mark_last_insn_constant();
    }

    if let Some(updates_record_reg) = updates_record_reg {
        program.emit_insn(Insn::Copy {
            src_reg: updates_record_reg,
            dst_reg: turso_cdc_registers + 7,
            extra_amount: 0,
        });
    } else {
        program.emit_null(turso_cdc_registers + 7, None);
        program.mark_last_insn_constant();
    }

    let rowid_reg = program.alloc_register();
    program.emit_insn(Insn::NewRowid {
        cursor: cdc_cursor_id,
        rowid_reg,
        prev_largest_reg: 0, // todo(sivukhin): properly set value here from sqlite_sequence table when AUTOINCREMENT will be properly implemented in Turso
    });

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(turso_cdc_registers),
        count: to_u32(8),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });

    program.emit_insn(Insn::Insert {
        cursor: cdc_cursor_id,
        key_reg: rowid_reg,
        record_reg,
        flag: InsertFlags::new()
            .skip_last_rowid()
            .skip_statement_change_count(),
        table_name: "".to_string(),
    });
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn emit_cdc_insns_v2(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    operation_mode: OperationMode,
    cdc_cursor_id: usize,
    rowid_reg: usize,
    before_record_reg: Option<usize>,
    after_record_reg: Option<usize>,
    updates_record_reg: Option<usize>,
    table_name: &str,
) -> Result<()> {
    // v2: (change_id, change_time, change_txn_id, change_type, table_name, id, before, after, updates)
    let turso_cdc_registers = program.alloc_registers(9);
    program.emit_insn(Insn::Null {
        dest: turso_cdc_registers,
        dest_end: None,
    });
    program.mark_last_insn_constant();

    // change_time = unixepoch()
    let unixepoch_fn_ctx = crate::function::FuncCtx {
        func: Func::Scalar(crate::function::ScalarFunc::UnixEpoch),
        arg_count: 0,
        collation: None,
    };
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: 0,
        dest: turso_cdc_registers + 1,
        func: unixepoch_fn_ctx,
    });

    // change_txn_id = conn_txn_id(change_id)
    // First allocate the change id (the CDC rowid), then pass it to conn_txn_id
    // for get-or-set. In MVCC mode this draws from the CDC AUTOINCREMENT sequence
    // (see `emit_cdc_change_id`); in WAL mode it is a plain NewRowid.
    let candidate_reg = program.alloc_register();
    emit_cdc_change_id(program, resolver, cdc_cursor_id, candidate_reg)?;
    let conn_txn_id_fn_ctx = crate::function::FuncCtx {
        func: Func::Scalar(crate::function::ScalarFunc::ConnTxnId),
        arg_count: 1,
        collation: None,
    };
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: candidate_reg,
        dest: turso_cdc_registers + 2,
        func: conn_txn_id_fn_ctx,
    });

    // change_type
    let change_type = match operation_mode {
        OperationMode::INSERT => 1,
        OperationMode::UPDATE { .. } | OperationMode::SELECT => 0,
        OperationMode::DELETE => -1,
    };
    program.emit_int(change_type, turso_cdc_registers + 3);
    program.mark_last_insn_constant();

    // table_name
    program.emit_string8(table_name.to_string(), turso_cdc_registers + 4);
    program.mark_last_insn_constant();

    // id
    program.emit_insn(Insn::Copy {
        src_reg: rowid_reg,
        dst_reg: turso_cdc_registers + 5,
        extra_amount: 0,
    });

    // before
    if let Some(before_record_reg) = before_record_reg {
        program.emit_insn(Insn::Copy {
            src_reg: before_record_reg,
            dst_reg: turso_cdc_registers + 6,
            extra_amount: 0,
        });
    } else {
        program.emit_null(turso_cdc_registers + 6, None);
        program.mark_last_insn_constant();
    }

    // after
    if let Some(after_record_reg) = after_record_reg {
        program.emit_insn(Insn::Copy {
            src_reg: after_record_reg,
            dst_reg: turso_cdc_registers + 7,
            extra_amount: 0,
        });
    } else {
        program.emit_null(turso_cdc_registers + 7, None);
        program.mark_last_insn_constant();
    }

    // updates
    if let Some(updates_record_reg) = updates_record_reg {
        program.emit_insn(Insn::Copy {
            src_reg: updates_record_reg,
            dst_reg: turso_cdc_registers + 8,
            extra_amount: 0,
        });
    } else {
        program.emit_null(turso_cdc_registers + 8, None);
        program.mark_last_insn_constant();
    }

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(turso_cdc_registers),
        count: to_u32(9),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });

    program.emit_insn(Insn::Insert {
        cursor: cdc_cursor_id,
        key_reg: candidate_reg,
        record_reg,
        flag: InsertFlags::new()
            .skip_last_rowid()
            .skip_statement_change_count(),
        table_name: "".to_string(),
    });
    Ok(())
}

/// Emit a COMMIT record into the CDC table (v2 only).
/// change_type=2, all other data fields NULL.
pub fn emit_cdc_commit_insns(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    cdc_cursor_id: usize,
) -> Result<()> {
    // v2 COMMIT record: (NULL, unixepoch(), conn_txn_id(-1), 2, NULL, NULL, NULL, NULL, NULL)
    let regs = program.alloc_registers(9);
    // reg+0: NULL (change_id, autoincrement)
    program.emit_insn(Insn::Null {
        dest: regs,
        dest_end: None,
    });
    program.mark_last_insn_constant();

    // reg+1: change_time = unixepoch()
    let unixepoch_fn_ctx = crate::function::FuncCtx {
        func: Func::Scalar(crate::function::ScalarFunc::UnixEpoch),
        arg_count: 0,
        collation: None,
    };
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: 0,
        dest: regs + 1,
        func: unixepoch_fn_ctx,
    });

    // reg+2: change_txn_id = conn_txn_id(-1)
    // Pass -1 as candidate: if a txn_id exists, return it; if not, -1 is stored (and will be reset).
    let minus_one_reg = program.alloc_register();
    program.emit_int(-1, minus_one_reg);
    let conn_txn_id_fn_ctx = crate::function::FuncCtx {
        func: Func::Scalar(crate::function::ScalarFunc::ConnTxnId),
        arg_count: 1,
        collation: None,
    };
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: minus_one_reg,
        dest: regs + 2,
        func: conn_txn_id_fn_ctx,
    });

    // reg+3: change_type = 2 (COMMIT)
    program.emit_int(2, regs + 3);
    program.mark_last_insn_constant();

    // reg+4..8: NULL (table_name, id, before, after, updates)
    program.emit_insn(Insn::Null {
        dest: regs + 4,
        dest_end: Some(regs + 8),
    });
    program.mark_last_insn_constant();

    // Allocate the COMMIT record's change id from the same source as row records
    // (the CDC AUTOINCREMENT sequence in MVCC mode) so COMMIT and row change ids
    // stay in one monotonic, never-reused stream.
    let rowid_reg = program.alloc_register();
    emit_cdc_change_id(program, resolver, cdc_cursor_id, rowid_reg)?;

    let record_reg = program.alloc_register();
    program.emit_insn(Insn::MakeRecord {
        start_reg: to_u32(regs),
        count: to_u32(9),
        dest_reg: to_u32(record_reg),
        index_name: None,
        affinity_str: None,
    });

    program.emit_insn(Insn::Insert {
        cursor: cdc_cursor_id,
        key_reg: rowid_reg,
        record_reg,
        flag: InsertFlags::new()
            .skip_last_rowid()
            .skip_statement_change_count(),
        table_name: "".to_string(),
    });
    Ok(())
}

/// Emit a CDC COMMIT record at end-of-statement when in autocommit mode (v2 only).
/// This should be called once per statement, after the main loop, not per-row.
pub fn emit_cdc_autocommit_commit(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    cdc_cursor_id: usize,
) -> Result<()> {
    let cdc_info = program.capture_data_changes_info().as_ref();
    if cdc_info.is_some_and(|info| info.cdc_version().has_commit_record()) {
        // Check if we're in autocommit mode; if so, emit a COMMIT record.
        let is_autocommit_fn_ctx = crate::function::FuncCtx {
            func: Func::Scalar(crate::function::ScalarFunc::IsAutocommit),
            arg_count: 0,
            collation: None,
        };
        let autocommit_reg = program.alloc_register();
        program.emit_insn(Insn::Function {
            constant_mask: 0,
            start_reg: 0,
            dest: autocommit_reg,
            func: is_autocommit_fn_ctx,
        });

        // IfNot jumps when reg == 0 (not autocommit). Skip the COMMIT in that case.
        let skip_label = program.allocate_label();
        program.emit_insn(Insn::IfNot {
            reg: autocommit_reg,
            target_pc: skip_label,
            jump_if_null: true,
        });

        emit_cdc_commit_insns(program, resolver, cdc_cursor_id)?;

        program.preassign_label_to_next_insn(skip_label);
    }

    Ok(())
}

/// Emit the CDC COMMIT record for an explicit `COMMIT` statement, gated on the transaction
/// having actually captured a change.
///
/// Data-modifying statements always establish a write transaction before reaching their CDC
/// emission, but an explicit `COMMIT` does not: for an empty or read-only transaction the
/// connection's `tx_state` is still `None`/`Read`. Emitting the record unconditionally would
/// then dirty the CDC table page without a write transaction; the commit path neither flushes
/// nor clears that page, so it leaks into the next transaction and trips the "dirty pages
/// should be empty for read txn" assertion on a later ROLLBACK
/// (https://github.com/tursodatabase/turso/issues/7677).
///
/// `conn_txn_id(-1)` returns the active CDC transaction id, or -1 when nothing was captured.
/// When it is set, the transaction already performed a write (the data-change statement
/// established the write transaction), so inserting the commit record is safe. When it is -1
/// the transaction made no changes and we skip the record entirely, leaving the transaction
/// read-only.
pub fn emit_cdc_explicit_commit_insns(
    program: &mut ProgramBuilder,
    schema: &Schema,
    resolver: &Resolver,
) -> Result<()> {
    let minus_one_reg = program.alloc_register();
    program.emit_int(-1, minus_one_reg);
    let txn_id_reg = program.alloc_register();
    program.emit_insn(Insn::Function {
        constant_mask: 0,
        start_reg: minus_one_reg,
        dest: txn_id_reg,
        func: crate::function::FuncCtx {
            func: Func::Scalar(crate::function::ScalarFunc::ConnTxnId),
            arg_count: 1,
            collation: None,
        },
    });

    // Skip the whole record (including the CDC OpenWrite) when no change was captured.
    // `emit_cdc_commit_insns` recomputes `conn_txn_id(-1)` for the record itself; because the
    // opcode is an idempotent get-or-set, the second call returns the same value we gated on.
    let skip_label = program.allocate_label();
    program.emit_insn(Insn::Eq {
        lhs: txn_id_reg,
        rhs: minus_one_reg,
        target_pc: skip_label,
        flags: crate::vdbe::insn::CmpInsFlags::default(),
        collation: None,
    });

    // The CDC record write needs a transaction; joins the open one (keeping its mode) if any.
    program.emit_insn(Insn::Transaction {
        db: crate::MAIN_DB_ID,
        tx_mode: TransactionMode::Write,
        schema_cookie: schema.schema_version,
    });

    // A COMMIT record has no associated table, so pass `None` (no self-exclusion check).
    if let Some((cdc_cursor_id, _)) = prepare_cdc_if_necessary(program, schema, None)? {
        emit_cdc_commit_insns(program, resolver, cdc_cursor_id)?;
    }

    program.preassign_label_to_next_insn(skip_label);
    Ok(())
}
/// Initialize the limit/offset counters and registers.
/// In case of compound SELECTs, the limit counter is initialized only once,
/// hence [LimitCtx::initialize_counter] being false in those cases.
pub(crate) fn init_limit(
    program: &mut ProgramBuilder,
    t_ctx: &mut TranslateCtx,
    limit: &Option<Box<Expr>>,
    offset: &Option<Box<Expr>>,
) -> Result<()> {
    if t_ctx.limit_ctx.is_none() && limit.is_some() {
        t_ctx.limit_ctx = Some(LimitCtx::new(program));
    }
    let Some(limit_ctx) = &t_ctx.limit_ctx else {
        return Ok(());
    };

    if limit_ctx.initialize_counter {
        if let Some(expr) = limit {
            match expr.as_ref() {
                Expr::Literal(Literal::Numeric(n)) => match parse_numeric_literal(n)? {
                    crate::types::Value::Numeric(crate::Numeric::Integer(value)) => {
                        program.add_comment(program.offset(), "LIMIT counter");
                        program.emit_insn(Insn::Integer {
                            value,
                            dest: limit_ctx.reg_limit,
                        });
                    }
                    crate::types::Value::Numeric(crate::Numeric::Float(value)) => {
                        program.emit_insn(Insn::Real {
                            value: value.into(),
                            dest: limit_ctx.reg_limit,
                        });
                        program.add_comment(program.offset(), "LIMIT counter");
                        program.emit_insn(Insn::MustBeInt {
                            reg: limit_ctx.reg_limit,
                            target_pc: None,
                        });
                    }
                    _ => unreachable!("parse_numeric_literal only returns Integer or Float"),
                },
                _ => {
                    let r = limit_ctx.reg_limit;

                    _ = translate_expr_no_constant_opt(
                        program,
                        None,
                        expr,
                        r,
                        &t_ctx.resolver,
                        NoConstantOptReason::RegisterReuse,
                    )?;
                    program.emit_insn(Insn::MustBeInt {
                        reg: r,
                        target_pc: None,
                    });
                }
            }
        }
    }

    if t_ctx.reg_offset.is_none() {
        if let Some(expr) = offset {
            let offset_reg = program.alloc_register();
            t_ctx.reg_offset = Some(offset_reg);
            match expr.as_ref() {
                Expr::Literal(Literal::Numeric(n)) => match parse_numeric_literal(n)? {
                    crate::types::Value::Numeric(crate::Numeric::Integer(value)) => {
                        program.emit_insn(Insn::Integer {
                            value,
                            dest: offset_reg,
                        });
                    }
                    crate::types::Value::Numeric(crate::Numeric::Float(value)) => {
                        program.emit_insn(Insn::Real {
                            value: value.into(),
                            dest: offset_reg,
                        });
                        program.emit_insn(Insn::MustBeInt {
                            reg: offset_reg,
                            target_pc: None,
                        });
                    }
                    _ => unreachable!("parse_numeric_literal only returns Integer or Float"),
                },
                _ => {
                    _ = translate_expr_no_constant_opt(
                        program,
                        None,
                        expr,
                        offset_reg,
                        &t_ctx.resolver,
                        NoConstantOptReason::RegisterReuse,
                    )?;
                }
            }
            program.add_comment(program.offset(), "OFFSET counter");
            program.emit_insn(Insn::MustBeInt {
                reg: offset_reg,
                target_pc: None,
            });

            let combined_reg = program.alloc_register();
            t_ctx.reg_limit_offset_sum = Some(combined_reg);
            program.add_comment(program.offset(), "OFFSET + LIMIT");
            program.emit_insn(Insn::OffsetLimit {
                limit_reg: limit_ctx.reg_limit,
                offset_reg,
                combined_reg,
            });
        }
    }

    // exit early if LIMIT 0
    let main_loop_end = t_ctx
        .label_main_loop_end
        .expect("label_main_loop_end must be set before init_limit");
    program.emit_insn(Insn::IfNot {
        reg: limit_ctx.reg_limit,
        target_pc: main_loop_end,
        jump_if_null: false,
    });

    Ok(())
}

/// Emits `target_columns` into a DML row context, with every column they are computed from:
/// each target and each column the targets transitively read, stored or VIRTUAL, gets a register
/// of its own, stored ones are read from `cursor_id` and only those VIRTUAL ones are computed.
/// Columns outside that closure map to no register the context reads or writes.
///
/// Targets are taken once each, in column order, so a key naming a column twice reads it twice
/// from one register; the non-rowid targets get consecutive registers. Rowid-alias columns resolve
/// to `rowid_reg`, so callers that need an unpacked contiguous key or record must materialize one
/// from `DmlColumnContext::to_column_reg`.
pub(crate) fn emit_columns_and_dependencies(
    program: &mut ProgramBuilder,
    table: &BTreeTable,
    cursor_id: usize,
    rowid_reg: usize,
    target_columns: impl IntoIterator<Item = usize>,
    resolver: &Resolver,
) -> Result<DmlColumnContext> {
    let targets: ColumnMask = target_columns.into_iter().try_collect()?;
    let needed = table.columns_needed_for(targets.iter())?;
    let columns = table.columns();
    let held = |in_mask: &ColumnMask, beside: Option<&ColumnMask>| {
        columns
            .iter()
            .enumerate()
            .filter(|(idx, col)| {
                in_mask.get(*idx)
                    && beside.is_none_or(|other| !other.get(*idx))
                    && !col.is_rowid_alias()
            })
            .count()
    };
    let alloc = |program: &mut ProgramBuilder, count: usize| match count {
        0 => 0,
        count => program.alloc_registers(count),
    };
    let target_count = held(&targets, None);
    let extra_count = held(&needed, Some(&targets));
    let mut next_target = alloc(program, target_count);
    let mut next_extra = alloc(program, extra_count);
    let take = |next: &mut usize| -> Result<usize> {
        let reg = *next;
        *next = reg.checked_add(1).ok_or_else(|| {
            LimboError::InternalError("row context register overflow".to_string())
        })?;
        Ok(reg)
    };

    let mut pairs = Vec::new();
    for (idx, col) in columns.iter().enumerate() {
        let reg = if col.is_rowid_alias() {
            rowid_reg
        } else if targets.get(idx) {
            take(&mut next_target)?
        } else if needed.get(idx) {
            take(&mut next_extra)?
        } else {
            0
        };
        if needed.get(idx) && !col.is_rowid_alias() && !col.is_virtual_generated() {
            program.emit_column_or_rowid(cursor_id, idx, reg);
        }
        pairs.try_push((col, reg))?;
    }
    let dml_ctx = DmlColumnContext::from_column_reg_mapping(pairs.into_iter());

    let mut order = table.columns_topo_sort()?;
    order.retain(&needed);
    gencol::compute_virtual_columns(
        program,
        &order,
        &dml_ctx,
        resolver,
        &Arc::new(table.clone()),
    )?;

    Ok(dml_ctx)
}

/// Emit code to load the value of an IndexColumn from the OLD image of the row being updated.
/// Handling expression indexes and regular columns
pub(crate) fn emit_index_column_value_old_image(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table_references: &mut TableReferences,
    table_cursor_id: usize,
    table_internal_id: TableInternalId,
    idx_col: &IndexColumn,
    dest_reg: usize,
) -> Result<()> {
    if let Some(expr) = &idx_col.expr {
        let mut expr = expr.as_ref().clone();
        bind_and_rewrite_expr(
            &mut expr,
            Some(table_references),
            None,
            resolver,
            BindingBehavior::ResultColumnsNotAllowed,
        )?;

        let self_table_context = SelfTableContext::ForSelect {
            table_ref_id: table_internal_id,
            referenced_tables: table_references.clone(),
        };
        resolver.with_self_table_context(program, Some(&self_table_context), |program, _| {
            translate_expr_no_constant_opt(
                program,
                Some(table_references),
                &expr,
                dest_reg,
                resolver,
                NoConstantOptReason::RegisterReuse,
            )?;
            Ok(())
        })?;
        // For virtual generated column references, apply the column's
        // declared affinity to the computed expression result.
        if idx_col.pos_in_table != EXPR_INDEX_SENTINEL {
            if let Some(table) = program.btree_table_from_cursor(table_cursor_id) {
                let column = &table.columns()[idx_col.pos_in_table];
                if column.is_virtual_generated() {
                    program.emit_column_affinity(dest_reg, column.affinity());
                }
            }
        }
    } else if let Some(generated_column) = generated_column(program, table_cursor_id, idx_col) {
        emit_table_column(
            program,
            table_cursor_id,
            table_internal_id,
            table_references,
            &generated_column,
            idx_col.pos_in_table,
            dest_reg,
            resolver,
        )?;
    } else {
        program.emit_column_or_rowid(table_cursor_id, idx_col.pos_in_table, dest_reg);
    }
    Ok(())
}

/// Emit code that evaluates a partial index's WHERE for the row under the table
/// cursor, and return the register that holds the result. Return None for an
/// index without a WHERE. The columns are read from the table cursor because it
/// can be on a different row than a scan cursor, e.g. the row that REPLACE deletes.
pub(crate) fn emit_partial_index_where_old_image(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    table_references: &mut TableReferences,
    table_cursor_id: usize,
    table_internal_id: TableInternalId,
    index: &Index,
) -> Result<Option<usize>> {
    let Some(where_clause) = index.bind_where_expr(Some(table_references), resolver)? else {
        return Ok(None);
    };
    let result_reg = program.alloc_register();
    let table_cursor = [(CursorKey::table(table_internal_id), table_cursor_id)];
    program.with_cursor_overrides(&table_cursor, |program| {
        translate_expr_no_constant_opt(
            program,
            Some(table_references),
            &where_clause,
            result_reg,
            resolver,
            NoConstantOptReason::RegisterReuse,
        )
    })?;
    Ok(Some(result_reg))
}

fn generated_column(
    program: &mut ProgramBuilder,
    table_cursor_id: usize,
    idx_col: &IndexColumn,
) -> Option<Column> {
    program
        .btree_table_from_cursor(table_cursor_id)
        .iter()
        .cloned()
        .flat_map(|table| {
            table
                .columns()
                .get(idx_col.pos_in_table)
                .filter(|col| col.is_virtual_generated())
                .cloned()
        })
        .next()
}

/// Emit code to load the value of an IndexColumn from the NEW image of the row being updated.
/// Handling expression indexes and regular columns
#[allow(clippy::too_many_arguments)]
fn emit_index_column_value_new_image(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    columns: &[Column],
    columns_start_reg: usize,
    rowid_reg: usize,
    idx_col: &IndexColumn,
    dest_reg: usize,
    layout: &ColumnLayout,
    table: &Arc<BTreeTable>,
) -> Result<()> {
    if let Some(expr) = &idx_col.expr {
        let expr = expr.as_ref().clone();
        let mut column_regs: Vec<usize> = columns
            .iter()
            .enumerate()
            .map(|(i, col)| {
                if col.is_rowid_alias() {
                    rowid_reg
                } else {
                    layout.to_register(columns_start_reg, i)
                }
            })
            .collect();
        crate::translate::expr::emit_dml_expr_index_value(
            program,
            resolver,
            expr,
            columns,
            &mut column_regs,
            table,
            dest_reg,
        )?;
    } else {
        let col_in_table = columns
            .get(idx_col.pos_in_table)
            .expect("column index out of bounds");
        match col_in_table.generated_type() {
            GeneratedType::Virtual { ref expr, .. } => {
                gencol::emit_gencol_expr_from_registers(
                    program,
                    expr,
                    dest_reg,
                    columns_start_reg,
                    columns,
                    resolver,
                    rowid_reg,
                    layout,
                    table,
                )?;
                program.emit_column_affinity(dest_reg, col_in_table.affinity());
            }
            GeneratedType::NotGenerated => {
                let src_reg = if col_in_table.is_rowid_alias() {
                    rowid_reg
                } else {
                    layout.to_register(columns_start_reg, idx_col.pos_in_table)
                };
                program.emit_insn(Insn::Copy {
                    src_reg,
                    dst_reg: dest_reg,
                    extra_amount: 0,
                });
            }
        }
    }
    Ok(())
}

/// Emit bytecode for evaluating CHECK constraints.
/// Assumes the resolver cache is already populated with column-to-register mappings.
fn emit_check_constraint_bytecode(
    program: &mut ProgramBuilder,
    check_constraints: &[CheckConstraint],
    resolver: &mut Resolver,
    or_conflict: ResolveType,
    skip_row_label: BranchOffset,
    referenced_tables: Option<&TableReferences>,
    table_name: &str,
) -> Result<()> {
    for check_constraint in check_constraints {
        let expr_result_reg = program.alloc_register();

        let mut rewritten_expr = check_constraint.expr.clone();
        if let Some(referenced_tables) = referenced_tables {
            let mut binding_tables = referenced_tables.clone();
            if let Some(joined_table) = binding_tables.joined_tables_mut().first_mut() {
                // CHECK expressions come from schema SQL and may use the base table name
                // even when the query references the table through an alias.
                joined_table.identifier = table_name.to_string();
            }
            bind_and_rewrite_expr(
                &mut rewritten_expr,
                Some(&mut binding_tables),
                None,
                resolver,
                BindingBehavior::ResultColumnsNotAllowed,
            )?;
        }

        translate_expr_no_constant_opt(
            program,
            referenced_tables,
            &rewritten_expr,
            expr_result_reg,
            resolver,
            NoConstantOptReason::RegisterReuse,
        )?;

        // CHECK constraint passes if the result is NULL or non-zero (truthy)
        let constraint_passed_label = program.allocate_label();

        // NULL means unknown, which passes CHECK constraints in SQLite
        program.emit_insn(Insn::IsNull {
            reg: expr_result_reg,
            target_pc: constraint_passed_label,
        });

        program.emit_insn(Insn::If {
            reg: expr_result_reg,
            target_pc: constraint_passed_label,
            jump_if_null: false,
        });

        // SQLite reports a failed CHECK by its constraint name, or by the
        // expression's source text exactly as the user wrote it.
        let constraint_name = match (&check_constraint.name, &check_constraint.source) {
            (Some(name), _) => name.clone(),
            (None, Some(source)) => crate::util::check_source_for_error(source),
            (None, None) => format!("{}", check_constraint.expr),
        };

        match or_conflict {
            ResolveType::Ignore => {
                program.emit_insn(Insn::Goto {
                    target_pc: skip_row_label,
                });
            }
            // In SQLite, REPLACE does not apply to CHECK constraints — it aborts,
            // same as Abort/Fail/Rollback.
            ResolveType::Abort
            | ResolveType::Fail
            | ResolveType::Rollback
            | ResolveType::Replace => {
                program.emit_insn(Insn::Halt {
                    err_code: SQLITE_CONSTRAINT_CHECK,
                    description: constraint_name.to_string(),
                    on_error: HaltAction::of_constraint(or_conflict),
                    description_reg: None,
                });
            }
        }

        program.preassign_label_to_next_insn(constraint_passed_label);
    }
    Ok(())
}

/// Returns true if the CHECK constraint expression references any column whose
/// normalized name is in `column_names`. This is used during UPDATE to skip
/// CHECK constraints that only reference columns not in the SET clause, matching
/// SQLite's optimization behavior.
fn check_expr_references_columns(expr: &ast::Expr, column_names: &HashSet<String>) -> bool {
    column_names
        .iter()
        .any(|name| check_expr_references_column(expr, name))
}

/// The CHECK constraints an UPDATE checks: as SQLite does, those that read a column it sets or one
/// computed from such a column (sqlite3ExprReferencesUpdatedColumn).
pub(crate) fn check_constraints_of_update(
    table: &BTreeTable,
    affected_columns: &ColumnMask,
    updates_rowid: bool,
) -> Vec<CheckConstraint> {
    let mut names: HashSet<String> = table
        .columns()
        .iter()
        .enumerate()
        .filter(|(idx, _)| affected_columns.get(*idx))
        .filter_map(|(_, column)| column.name.as_deref())
        .map(normalize_ident)
        .collect();
    // CHECK(rowid > 0) reads the rowid by a name of its own.
    if updates_rowid {
        names.extend(ROWID_STRS.iter().map(|name| (*name).to_string()));
    }
    table
        .check_constraints
        .iter()
        .filter(|check| check_expr_references_columns(&check.expr, &names))
        .cloned()
        .collect()
}

/// Emit CHECK constraint evaluation with resolver cache setup and teardown.
/// Takes column-to-register mappings as an iterator to avoid heap allocation.
#[allow(clippy::too_many_arguments)]
pub(crate) fn emit_check_constraints<'a>(
    program: &mut ProgramBuilder,
    check_constraints: &[CheckConstraint],
    resolver: &mut Resolver,
    table_name: &str,
    rowid_reg: usize,
    column_mappings: impl Iterator<Item = (&'a str, usize)>,
    connection: &Arc<Connection>,
    or_conflict: ResolveType,
    skip_row_label: BranchOffset,
    referenced_tables: Option<&TableReferences>,
) -> Result<()> {
    if connection.check_constraints_ignored() || check_constraints.is_empty() {
        return Ok(());
    }

    let column_mappings: Vec<(&str, usize)> = column_mappings.collect();
    let initial_cache_size = resolver.expr_to_reg_cache.len();
    let joined_table = referenced_tables.and_then(|tables| tables.joined_tables().first());

    // Map rowid aliases to the actual rowid register.
    // We cache both unqualified (Expr::Id) and qualified (Expr::Qualified) forms
    // so that CHECK expressions like `CHECK(rowid > 0)` and `CHECK(t.rowid > 0)` both resolve.
    for rowid_name in ROWID_STRS {
        let rowid_expr = ast::Expr::Id(ast::Name::exact(rowid_name.to_string()));
        resolver.cache_expr_reg(Cow::Owned(rowid_expr), rowid_reg, false, None);
        let qualified_expr = ast::Expr::Qualified(
            ast::Name::exact(table_name.to_string()),
            ast::Name::exact(rowid_name.to_string()),
        );
        resolver.cache_expr_reg(Cow::Owned(qualified_expr), rowid_reg, false, None);
    }

    // Map each column to its register (both unqualified and qualified forms).
    for (col_name, register) in column_mappings.iter().copied() {
        let collation = joined_table
            .and_then(|table| {
                table.columns().iter().find(|col| {
                    col.name
                        .as_ref()
                        .is_some_and(|name| name.eq_ignore_ascii_case(col_name))
                })
            })
            .map(|col| (col.collation(), false));
        let column_expr = ast::Expr::Id(ast::Name::exact(col_name.to_string()));
        resolver.cache_expr_reg(Cow::Owned(column_expr), register, false, collation);
        let qualified_expr = ast::Expr::Qualified(
            ast::Name::exact(table_name.to_string()),
            ast::Name::exact(col_name.to_string()),
        );
        resolver.cache_expr_reg(Cow::Owned(qualified_expr), register, false, collation);
    }

    if let Some(joined_table) = joined_table {
        resolver.cache_expr_reg(
            Cow::Owned(ast::Expr::RowId {
                database: None,
                table: joined_table.internal_id,
            }),
            rowid_reg,
            false,
            None,
        );

        for (col_name, register) in column_mappings.iter().copied() {
            if let Some((idx, col)) = joined_table.columns().iter().enumerate().find(|(_, c)| {
                c.name
                    .as_ref()
                    .is_some_and(|n| n.eq_ignore_ascii_case(col_name))
            }) {
                resolver.cache_expr_reg(
                    Cow::Owned(ast::Expr::Column {
                        database: None,
                        table: joined_table.internal_id,
                        column: idx,
                        is_rowid_alias: col.is_rowid_alias(),
                    }),
                    register,
                    false,
                    Some((col.collation(), false)),
                );
            }
        }
    }

    resolver.enable_expr_to_reg_cache();

    let result = emit_check_constraint_bytecode(
        program,
        check_constraints,
        resolver,
        or_conflict,
        skip_row_label,
        referenced_tables,
        table_name,
    );

    // Always restore resolver state, even on error.
    resolver.expr_to_reg_cache.truncate(initial_cache_size);
    resolver.expr_to_reg_cache_enabled = false;

    result
}
