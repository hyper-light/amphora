//! The VDBE bytecode code generator.
//!
//! This module is responsible for translating the SQL AST into a sequence of
//! instructions for the VDBE. The VDBE is a register-based virtual machine that
//! executes bytecode instructions. This code generator is responsible for taking
//! the SQL AST and generating the corresponding VDBE instructions. For example,
//! a SELECT statement will be translated into a sequence of instructions that
//! will read rows from the database and filter them according to a WHERE clause.

pub(crate) mod aggregation;
pub(crate) mod alter;
pub(crate) mod analyze;
pub(crate) mod attach;
pub(crate) mod collate;
mod compound_select;
pub(crate) mod delete;
pub(crate) mod direct;
pub(crate) mod display;
pub(crate) mod emitter;
pub mod eqp;
pub(crate) mod expr;
pub(crate) mod expression_index;
pub(crate) mod fkeys;
pub(crate) mod group_by;
pub(crate) mod index;
pub(crate) mod insert;
pub(crate) mod integrity_check;
pub(crate) mod logical;
pub(crate) mod main_loop;
pub(crate) mod optimizer;
pub(crate) mod order_by;
pub(crate) mod parallel;
pub(crate) mod pg_bridge;
pub(crate) mod plan;
pub(crate) mod planner;
pub(crate) mod pragma;
pub(crate) mod recursive_cte;
pub(crate) mod result_row;
pub(crate) mod rollback;
pub(crate) mod schema;
pub(crate) mod select;
pub(crate) mod sequence;
pub(crate) mod stmt_journal;
pub(crate) mod subquery;
pub(crate) mod transaction;
pub(crate) mod trigger;
pub(crate) mod trigger_exec;
pub(crate) mod update;
pub(crate) mod upsert;
pub(crate) mod vacuum;
mod values;
pub(crate) mod view;
mod window;
pub(crate) mod without_rowid;

use crate::connection::PrepareOptions;
use crate::schema::Schema;
use crate::storage::pager::Pager;
use crate::sync::Arc;
use crate::translate::emitter::Resolver;
use crate::vdbe::builder::{ProgramBuilder, ProgramBuilderOpts, QueryMode};
use crate::vdbe::Program;
use crate::{bail_parse_error, Connection, Result, SymbolTable};
use alter::translate_alter_table;
use amphora_engine_parser::ast;
use analyze::translate_analyze;
use index::{translate_create_index, translate_drop_index, translate_optimize, translate_reindex};
use rollback::{translate_release, translate_rollback, translate_savepoint};
use schema::{translate_create_table, translate_create_virtual_table, translate_drop_table};
use tracing::{instrument, Level};
use transaction::{translate_tx_begin, translate_tx_commit};

#[instrument(skip_all, level = Level::DEBUG)]
#[allow(clippy::too_many_arguments)]
#[amphora_engine_macros::trace_stack]
pub(crate) fn translate(
    schema: &Schema,
    stmt: ast::Stmt,
    pager: Arc<Pager>,
    connection: Arc<Connection>,
    syms: &SymbolTable,
    query_mode: QueryMode,
    source: pg_bridge::PlanSource<'_>,
    origin: crate::statement::StatementOrigin,
    prepare_options: &PrepareOptions,
) -> Result<Program> {
    let (input, bridged_ast) = match source {
        pg_bridge::PlanSource::Sql(sql) => (sql, None),
        pg_bridge::PlanSource::Bridged(bridged) => ("", Some(Arc::clone(bridged))),
    };
    tracing::trace!("querying {}", input);
    let change_cnt_on = matches!(
        stmt,
        ast::Stmt::CreateIndex { .. }
            | ast::Stmt::Delete { .. }
            | ast::Stmt::Insert { .. }
            | ast::Stmt::Update { .. }
    );

    // Amphora (PL.8, T-PL.8.11, lane pl8-18): only a SELECT takes the fast plan with an exact
    // search to follow, because only a SELECT's plan reads nothing of what the connection is
    // doing: a write's reads whether the connection is inside a nested statement and pushes onto
    // its stack of triggers compiling (`trigger_exec.rs`), state a search made off the connection's
    // thread would read and change while the connection runs (docs/design/planner.md, decision
    // pl8-18).
    let fast_search = prepare_options.fast_search && matches!(stmt, ast::Stmt::Select { .. });

    let capture_data_changes_info = if connection.is_mvcc_bootstrap_connection() {
        None
    } else {
        connection.get_capture_data_changes_info().clone()
    };
    // Boxed so the ~800 B builder sits on the heap instead of the prepare frame.
    let mut program = Box::new(ProgramBuilder::new(
        query_mode,
        capture_data_changes_info,
        // These options will be extended whithin each translate program
        ProgramBuilderOpts::new(1, 32, 2),
    ));
    program.set_mvcc_enabled(connection.mvcc_enabled());
    if connection.row_counters() && matches!(query_mode, QueryMode::Normal) {
        program.count_rows();
    }

    program.prologue();
    let mut resolver = Resolver::new(
        schema,
        connection.effective_database_schemas(),
        &connection.temp.database,
        connection.attached_databases(),
        syms,
        connection.experimental_custom_types_enabled(),
        connection.get_dqs_dml().into(),
        // Engine-generated helper statements are always SQLite text and
        // must resolve functions with SQLite semantics regardless of the
        // database's dialect — the same invariant as unmarked schema rows.
        if matches!(origin, crate::statement::StatementOrigin::InternalHelper) {
            Arc::new(crate::dialect::SqliteDialect) as Arc<dyn crate::dialect::Dialect>
        } else {
            connection.dialect()
        },
        &prepare_options.unqualified_database_search_path,
    );
    #[cfg(feature = "simulator")]
    resolver.set_subquery_unnesting_mode(connection.subquery_unnesting_mode());
    // Amphora: what a table lookup costs depends on what the connection caches (decision 5).
    resolver.set_cache_pages(connection.get_pager().cached_page_capacity());
    // Amphora (PL.7): a table's rows a page, before ANALYZE counts them, come from its pages' size.
    let page_pager = connection.get_pager();
    resolver.set_page_bytes(page_pager.get_page_size().map(|size| {
        let reserved = page_pager.get_reserved_space().unwrap_or(0);
        (size.get() as usize).saturating_sub(usize::from(reserved))
    }));
    // Amphora (PL.12): the values the estimates may read (none for the generic plan), and where
    // they note that one asked, which says whether a custom plan could differ.
    let plan_values = prepare_options
        .plan_values
        .clone()
        .unwrap_or_else(|| Arc::new(crate::plan_cache::PlanValues::generic()));
    resolver.set_plan_values(plan_values.clone());
    // Amphora (PL.9): the row counts read each table's changes since ANALYZE.
    plan_values.attach_row_changes(connection.db.row_changes.clone());
    // Amphora (PL.13, lane replan-5): with adaptive joins on, the filter estimates read the shares
    // filtered builds counted.
    if connection.adaptive_joins() {
        plan_values.attach_filter_shares(connection.db.filter_shares.clone());
        // Amphora (PL.13, lane replan-6): and the subquery estimates the rows fills counted.
        plan_values.attach_subquery_rows(connection.db.subquery_rows.clone());
    }
    // Amphora (PL.9): an INSERT or DELETE of a main-database table folds its change count into
    // that table's counter when it finishes.
    let write_target = match &stmt {
        ast::Stmt::Insert { tbl_name, .. } => Some((tbl_name, 1)),
        ast::Stmt::Delete { tbl_name, .. } => Some((tbl_name, -1)),
        _ => None,
    }
    .filter(|(tbl_name, _)| tbl_name.db_name.is_none())
    .and_then(|(tbl_name, sign)| {
        let table =
            schema.get_btree_table(&crate::util::normalize_ident(tbl_name.name.as_str()))?;
        Some(crate::row_changes::WriteTarget {
            counter: connection.db.row_changes.counter(&table.name),
            changes: connection.db.row_changes.clone(),
            sign,
        })
    });
    // Amphora: what its hash and group tables hold before they spill (executor decision 8).
    resolver.set_statement_memory(connection.get_pager().statement_memory_budget());
    resolver.set_join_methods(connection.join_methods());
    // PL.8 (lane pl8-20): whether a bushy plan may probe with a LEFT JOIN's table.
    resolver.set_bushy_left_join_probes(
        connection.bushy_left_join_probes() == crate::BushyLeftJoinProbes::ByCost,
    );
    resolver.set_star_filters(connection.star_filters());
    resolver.set_is_value_estimate(connection.is_value_estimate());
    resolver.set_star_filter_order(connection.star_filter_order());
    // Amphora (PL.8): the join search's budget, from the rule and this database's measured rates.
    resolver.set_join_search(
        crate::translate::optimizer::search_budget::SearchBudget::new(
            connection.join_search_budget(),
            &connection.db.learned_costs,
            prepare_options.expected_runs,
        )
        .fast(fast_search),
    );
    // Amphora (PL.8, lane pl8-16): where this plan notes its join orders, the last plan's, and the
    // share of a plan's cost the weights' error could explain, which a carried order keeps its
    // place by.
    let join_orders = Arc::new(crate::translate::optimizer::join::JoinOrders::default());
    resolver.set_join_orders(
        join_orders.clone(),
        prepare_options.carried_join_orders.clone(),
        connection.db.learned_costs.cost_margin(),
    );
    resolver.set_outer_probe(connection.parallel_outer_probe());
    resolver.set_searched_links(connection.parallel_searched_links());
    resolver.set_sorted_fetches(connection.sorted_fetches());
    resolver.set_adaptive_joins(connection.adaptive_joins());
    resolver.set_automatic_indexes(connection.automatic_indexes());
    // Amphora (QT.6): leaf-page morsels read the pager's b-trees, which MVCC and the versioned
    // storage don't keep a table's rows in.
    // On the versioned storage the hook reads a table's column copy instead (G11 step 5, CS.5),
    // for the tables declared COLUMNAR (docs/design/columnar.md, decision 1, item 1).
    let allow_morsels = connection.parallel_mode() == crate::vdbe::morsel::ParallelMode::On
        && !connection.db.cost_fit.is_on()
        && !{
            #[cfg(any(test, injected_yields))]
            {
                connection.yield_injector().is_some()
            }
            #[cfg(not(any(test, injected_yields)))]
            {
                false
            }
        };
    use crate::translate::emitter::MorselHookFor;
    resolver.set_morsel_hook(if connection.mvcc_enabled() {
        MorselHookFor::Off
    } else if connection.versioned.is_some() {
        if allow_morsels {
            MorselHookFor::Versioned
        } else {
            MorselHookFor::Copies
        }
    } else if allow_morsels {
        MorselHookFor::Morsels
    } else {
        MorselHookFor::Off
    });
    resolver.set_skipping(
        connection
            .db
            .skipping
            .state()
            .has_active()
            .then_some(&connection.db.skipping),
    );
    resolver.set_versioned_storage(
        connection
            .versioned
            .as_ref()
            .map(|switch| switch.storage().clone()),
    );
    // Amphora: what a seek, a hash table and a sort cost, as this database has timed them (QT.5).
    // A page is priced by how often the connection's recent fetches read a file (QT.5).
    // On the versioned storage (G7 step 2) every page is resident in its pool (`pool.rs`: a page
    // number is its frame), so no fetch reads a file; the pager, which then reads no table's
    // pages, has no recent fetches to say otherwise.
    let page_miss = if connection.versioned.is_some() {
        Some(0.0)
    } else {
        connection.get_pager().page_miss_ratio()
    };
    // Amphora (PL.13, lane T9): a test's whole set of pinned weights in their place
    // (`Connection::pin_cost_weights`).
    let pinned = connection.pinned_cost_weights();
    let weights = pinned.or_else(|| connection.db.learned_costs.weights_at(page_miss));
    resolver.set_learned_weights(weights);
    resolver.set_learned_rowid_seek(if pinned.is_some() {
        None
    } else {
        connection.db.learned_costs.rowid_seek_weight()
    });
    resolver.set_learned_cached_page(if pinned.is_some() {
        None
    } else {
        connection.db.learned_costs.cached_page_weight()
    });
    // Amphora (PL.7): and, with its switch on, as its statements' measured times fit them.
    let fitted = connection.db.cost_fit.weights();
    // Lane T12 (PL.13): what each plan is made on, so a plan that changes between two prepares
    // of one statement can be traced to the input that moved.
    let rowid_seek = resolver.learned_rowid_seek();
    let cached_page = resolver.learned_cached_page();
    tracing::debug!(target: "amphora::join_search", ?weights, ?rowid_seek, ?cached_page, ?page_miss, ?fitted, "the weights this plan is made on");
    resolver.set_fitted_weights(fitted);

    let mut direct_plan: Option<direct::DirectPlan> = None;
    match stmt {
        // There can be no nesting with pragma, so lift it up here
        ast::Stmt::Pragma { name, body } => {
            pragma::translate_pragma(
                &resolver,
                &name,
                body,
                pager,
                connection.clone(),
                &mut program,
            )?;
        }
        stmt => translate_inner_with_direct(
            stmt,
            &mut resolver,
            &mut program,
            &connection,
            input,
            Some(&mut direct_plan),
        )?,
    };

    program.epilogue(schema);
    let searches = crate::translate::optimizer::search_budget::end_statement();
    connection.db.learned_costs.search().add(searches);
    // Amphora (PL.8, lane pl8-17): a fast plan the greedy search ordered has an exact search to
    // follow; one the exact search planned within the fast budget is already exact.
    program.fast_planned = fast_search && searches.greedy_searches > 0;
    program.reads_parameter_values = plan_values.asked();
    program.planned_tables = plan_values.take_planned();
    program.join_orders = Some(join_orders);
    program.planned_filters = plan_values.take_planned_filters();
    program.planned_subqueries = plan_values.take_planned_subqueries();
    program.write_target = write_target;

    let mut built = program.build(connection, change_cnt_on, input)?;
    if built
        .connection
        .main_versioned()
        .is_some_and(|s| built.touches_escrowed_tree(s))
    {
        if let Some(prepared) = Arc::get_mut(&mut built.prepared) {
            prepared.leaf_batch_plan = None;
        }
    }
    if let Some(plan) = direct_plan {
        let valid = !built.writes_pager_header
            && !built.reads_pager_directly
            && !built.refreshes_analyze_stats
            && !built.is_subprogram
            && built.row_count_sites.is_empty()
            && match &plan {
                direct::DirectPlan::PointSelect(select) => {
                    built.readonly
                        && built.write_databases.is_empty()
                        && select
                            .start_reg
                            .checked_add(select.count)
                            .is_some_and(|end| end <= built.max_registers)
                }
                direct::DirectPlan::SecondaryPointSelect(select) => {
                    built.readonly
                        && built.write_databases.is_empty()
                        && select
                            .start_reg
                            .checked_add(select.count)
                            .is_some_and(|end| end <= built.max_registers)
                }
                direct::DirectPlan::CommutativeDeltaUpdate(_)
                | direct::DirectPlan::PointUpdate(_)
                | direct::DirectPlan::PointDelete(_)
                | direct::DirectPlan::PointInsert(_) => {
                    !built.readonly && built.result_columns.is_empty()
                }
            };
        if valid {
            built.set_direct_plan(Some(plan));
        }
    }
    if let Some(bridged) = bridged_ast {
        if let Some(prepared) = Arc::get_mut(&mut built.prepared) {
            prepared.bridged_ast = Some(bridged);
        }
    }
    Ok(built)
}

/// Amphora: the program of one online index backfill batch ([`index::emit_index_backfill`]),
/// set up as [`translate`] sets up a statement's. `input` is the statement's text, which no SQL
/// parses: a statement made stale by a schema change refuses to run again rather than be
/// prepared as some other statement.
pub(crate) fn translate_index_backfill(
    schema: &Schema,
    connection: Arc<Connection>,
    syms: &SymbolTable,
    input: &str,
    index_name: &str,
    after: Option<i64>,
    rows: u64,
) -> Result<Program> {
    let prepare_options = PrepareOptions::default();
    let mut program = Box::new(ProgramBuilder::new(
        QueryMode::Normal,
        None,
        ProgramBuilderOpts::new(1, 32, 2),
    ));
    program.set_mvcc_enabled(connection.mvcc_enabled());
    program.prologue();
    let resolver = Resolver::new(
        schema,
        connection.effective_database_schemas(),
        &connection.temp.database,
        connection.attached_databases(),
        syms,
        connection.experimental_custom_types_enabled(),
        connection.get_dqs_dml().into(),
        Arc::new(crate::dialect::SqliteDialect) as Arc<dyn crate::dialect::Dialect>,
        &prepare_options.unqualified_database_search_path,
    );
    index::emit_index_backfill(&mut program, &resolver, index_name, after, rows)?;
    program.epilogue(schema);
    program.build(connection, false, input)
}

// TODO: for now leaving the return value as a Program. But ideally to support nested parsing of arbitraty
// statements, we would have to return a program builder instead
/// Translate SQL statement into bytecode program.
#[amphora_engine_macros::trace_stack(detail = stmt_kind(&stmt))]
pub fn translate_inner(
    stmt: ast::Stmt,
    resolver: &mut Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
    input: &str,
) -> Result<()> {
    translate_inner_with_direct(stmt, resolver, program, connection, input, None)
}

#[amphora_engine_macros::trace_stack(detail = stmt_kind(&stmt))]
fn translate_inner_with_direct(
    stmt: ast::Stmt,
    resolver: &mut Resolver,
    program: &mut ProgramBuilder,
    connection: &Arc<Connection>,
    input: &str,
    direct_plan: Option<&mut Option<direct::DirectPlan>>,
) -> Result<()> {
    let is_write = matches!(
        stmt,
        ast::Stmt::AlterTable { .. }
            | ast::Stmt::Analyze { .. }
            | ast::Stmt::CreateIndex { .. }
            | ast::Stmt::CreateTable { .. }
            | ast::Stmt::CreateTrigger { .. }
            | ast::Stmt::CreateView { .. }
            | ast::Stmt::CreateMaterializedView { .. }
            | ast::Stmt::CreateVirtualTable(..)
            | ast::Stmt::CreateType { .. }
            | ast::Stmt::CreateDomain { .. }
            | ast::Stmt::Delete { .. }
            | ast::Stmt::DropIndex { .. }
            | ast::Stmt::DropTable { .. }
            | ast::Stmt::DropTrigger { .. }
            | ast::Stmt::DropType { .. }
            | ast::Stmt::DropDomain { .. }
            | ast::Stmt::DropView { .. }
            | ast::Stmt::Optimize { .. }
            | ast::Stmt::Update { .. }
            | ast::Stmt::Insert { .. }
            | ast::Stmt::CreateSequence { .. }
            | ast::Stmt::DropSequence { .. }
    );
    let is_vacuum = matches!(stmt, ast::Stmt::Vacuum { .. });

    if is_vacuum && connection.get_query_only() {
        bail_parse_error!("Cannot execute VACUUM in query_only mode")
    }

    if is_write && connection.get_query_only() {
        bail_parse_error!("Cannot execute write statement in query_only mode")
    }

    let is_select = matches!(stmt, ast::Stmt::Select { .. });
    let is_dml = matches!(
        stmt,
        ast::Stmt::Delete { .. } | ast::Stmt::Insert { .. } | ast::Stmt::Update { .. }
    );

    // PRAGMA count_changes: top-level INSERT/UPDATE/DELETE statements return one row
    // with the number of rows they changed. Trigger bodies, foreign key actions and
    // engine-internal nested statements never return count rows, matching SQLite.
    let count_changes_column = if connection.get_count_changes()
        && !connection.is_nested_stmt()
        && !program.flags.is_subprogram()
    {
        match &stmt {
            ast::Stmt::Insert { .. } => Some("rows inserted"),
            ast::Stmt::Update { .. } => Some("rows updated"),
            ast::Stmt::Delete { .. } => Some("rows deleted"),
            _ => None,
        }
    } else {
        None
    };

    match stmt {
        ast::Stmt::AlterTable(alter) => {
            translate_alter_table(alter, resolver, program, connection, input)?;
        }
        ast::Stmt::Analyze { name } => translate_analyze(name, resolver, program)?,
        ast::Stmt::Attach { expr, db_name, key } => {
            attach::translate_attach(&expr, resolver, &db_name, &key, program, connection.clone())?;
        }
        ast::Stmt::Begin { typ, name } => translate_tx_begin(typ, name, resolver, program)?,
        ast::Stmt::Commit { name } => {
            translate_tx_commit(name, resolver.schema(), resolver, program)?
        }
        ast::Stmt::CreateIndex { .. } => {
            translate_create_index(program, connection, resolver, stmt)?;
        }
        ast::Stmt::CreateTable {
            temporary,
            if_not_exists,
            tbl_name,
            body,
        } => translate_create_table(
            tbl_name,
            resolver,
            temporary,
            if_not_exists,
            body,
            program,
            connection,
            input,
        )?,
        ast::Stmt::CreateTrigger {
            temporary,
            if_not_exists,
            trigger_name,
            time,
            event,
            tbl_name,
            for_each_row,
            when_clause,
            commands,
        } => {
            // Reconstruct SQL for storage
            let sql = trigger::create_trigger_to_sql(
                temporary,
                if_not_exists,
                &trigger_name,
                time,
                &event,
                &tbl_name,
                for_each_row,
                when_clause.as_deref(),
                &commands,
            );
            trigger::translate_create_trigger(
                trigger_name,
                resolver,
                temporary,
                if_not_exists,
                time,
                tbl_name,
                program,
                sql,
                &commands,
                when_clause.as_deref(),
            )?
        }
        ast::Stmt::CreateView {
            view_name,
            select,
            columns,
            if_not_exists,
            temporary,
        } => view::translate_create_view(
            &view_name,
            resolver,
            &select,
            &columns,
            temporary,
            if_not_exists,
            program,
        )?,
        ast::Stmt::CreateMaterializedView {
            view_name,
            select,
            if_not_exists,
            ..
        } => view::translate_create_materialized_view(
            &view_name,
            resolver,
            &select,
            if_not_exists,
            connection.clone(),
            program,
        )?,
        ast::Stmt::CreateVirtualTable(vtab) => {
            translate_create_virtual_table(vtab, resolver, program, connection)?
        }
        ast::Stmt::Delete {
            tbl_name,
            where_clause,
            returning,
            indexed,
            with,
        } => {
            if where_clause.is_none() && connection.get_dml_require_where() {
                bail_parse_error!(
                    "DELETE without a WHERE clause is not allowed when require_where (or i_am_a_dummy) is enabled"
                );
            }
            delete::translate_delete_with_direct(
                delete::DeleteDirectArgs {
                    tbl_name: &tbl_name,
                    where_clause,
                    returning,
                    indexed,
                    with,
                },
                resolver,
                program,
                connection,
                direct_plan,
            )?
        }
        ast::Stmt::Detach { name } => {
            attach::translate_detach(&name, resolver, program, connection.clone())?
        }
        ast::Stmt::DropIndex {
            if_exists,
            idx_name,
        } => translate_drop_index(&idx_name, resolver, if_exists, program)?,
        ast::Stmt::DropTable {
            if_exists,
            tbl_name,
        } => translate_drop_table(tbl_name, resolver, if_exists, program, connection)?,
        ast::Stmt::DropTrigger {
            if_exists,
            trigger_name,
        } => trigger::translate_drop_trigger(resolver, &trigger_name, if_exists, program)?,
        ast::Stmt::DropView {
            if_exists,
            view_name,
        } => view::translate_drop_view(resolver, &view_name, if_exists, program)?,
        ast::Stmt::CreateType {
            if_not_exists,
            type_name,
            body,
        } => {
            if !connection.experimental_custom_types_enabled() {
                bail_parse_error!("Custom types require --experimental-custom-types flag");
            }
            schema::translate_create_type(&type_name, &body, if_not_exists, resolver, program)?
        }
        ast::Stmt::CreateDomain {
            if_not_exists,
            domain_name,
            base_type,
            default,
            not_null,
            constraints,
        } => {
            if !connection.experimental_custom_types_enabled() {
                bail_parse_error!("Custom types require --experimental-custom-types flag");
            }
            schema::translate_create_domain(
                &domain_name,
                &base_type,
                not_null,
                &constraints,
                default,
                if_not_exists,
                resolver,
                program,
            )?
        }
        ast::Stmt::DropType {
            if_exists,
            type_name,
        } => {
            if !connection.experimental_custom_types_enabled() {
                bail_parse_error!("Custom types require --experimental-custom-types flag");
            }
            schema::translate_drop_type(&type_name, if_exists, false, resolver, program)?
        }
        ast::Stmt::DropDomain {
            if_exists,
            domain_name,
        } => {
            if !connection.experimental_custom_types_enabled() {
                bail_parse_error!("Custom types require --experimental-custom-types flag");
            }
            schema::translate_drop_type(&domain_name, if_exists, true, resolver, program)?
        }
        ast::Stmt::Pragma { .. } => {
            bail_parse_error!("PRAGMA statement cannot be evaluated in a nested context")
        }
        ast::Stmt::Reindex { name } => translate_reindex(name, resolver, program, connection)?,
        ast::Stmt::Optimize { idx_name } => {
            translate_optimize(idx_name, resolver, program, connection)?
        }
        ast::Stmt::Release { name } => translate_release(program, name)?,
        ast::Stmt::Rollback {
            tx_name,
            savepoint_name,
        } => translate_rollback(program, tx_name, savepoint_name)?,
        ast::Stmt::Savepoint { name } => translate_savepoint(program, name)?,
        ast::Stmt::Select(select) => {
            select::translate_select_with_direct(
                select,
                &[],
                resolver,
                program,
                plan::QueryDestination::ResultRows,
                connection,
                direct_plan,
            )?;
        }
        ast::Stmt::Update(update) => {
            if update.where_clause.is_none() && connection.get_dml_require_where() {
                bail_parse_error!(
                    "UPDATE without a WHERE clause is not allowed when require_where (or i_am_a_dummy) is enabled"
                );
            }
            update::translate_update_with_direct(
                update,
                resolver,
                program,
                connection,
                direct_plan,
            )?
        }
        ast::Stmt::Vacuum { name, into } => {
            vacuum::translate_vacuum(program, name.as_ref(), into.as_deref(), connection.clone())?
        }
        ast::Stmt::Insert {
            with,
            or_conflict,
            tbl_name,
            columns,
            body,
            returning,
        } => insert::translate_insert_with_direct(
            resolver,
            insert::InsertDirectArgs {
                on_conflict: or_conflict,
                tbl_name,
                columns,
                body,
                returning,
                with,
            },
            program,
            connection,
            direct_plan,
        )?,
        ast::Stmt::CreateSequence {
            if_not_exists,
            seq_name,
            start,
            increment,
            min_value,
            max_value,
            cycle,
        } => {
            sequence::translate_create_sequence(
                &seq_name,
                if_not_exists,
                &start,
                &increment,
                &min_value,
                &max_value,
                cycle,
                resolver,
                program,
            )?;
        }
        ast::Stmt::DropSequence {
            if_exists,
            seq_name,
        } => {
            sequence::translate_drop_sequence(&seq_name, if_exists, resolver, program)?;
        }
    };

    if is_write {
        if is_dml {
            // DML translators register their actual write database. Keep a
            // main read transaction to coordinate connection-level autocommit,
            // without upgrading an unrelated main snapshot for attached-only
            // writes.
            program.begin_read_operation()?;
        } else {
            program.begin_write_operation()?;
        }
    }

    // Indicate read operations so that in the epilogue we can emit the correct type of transaction
    if is_select && !program.table_references.is_empty() {
        program.begin_read_operation()?;
    }

    // A statement with RETURNING already produces rows, so it never also returns
    // a count row (same as SQLite).
    if let Some(column_name) = count_changes_column {
        if program.result_columns.is_empty() {
            let reg = program.alloc_register();
            program.emit_insn(crate::vdbe::insn::Insn::ChangeCount { dest: reg });
            program.emit_result_row(reg, 1);
            program.add_pragma_result_column(column_name.to_string());
        }
    }

    Ok(())
}

fn stmt_kind(stmt: &ast::Stmt) -> &'static str {
    match stmt {
        ast::Stmt::AlterTable(_) => "alter_table",
        ast::Stmt::Analyze { .. } => "analyze",
        ast::Stmt::Attach { .. } => "attach",
        ast::Stmt::Begin { .. } => "begin",
        ast::Stmt::Commit { .. } => "commit",
        ast::Stmt::CreateIndex { .. } => "create_index",
        ast::Stmt::CreateTable { .. } => "create_table",
        ast::Stmt::CreateTrigger { .. } => "create_trigger",
        ast::Stmt::CreateView { .. } => "create_view",
        ast::Stmt::CreateMaterializedView { .. } => "create_materialized_view",
        ast::Stmt::CreateVirtualTable(_) => "create_virtual_table",
        ast::Stmt::CreateType { .. } => "create_type",
        ast::Stmt::CreateDomain { .. } => "create_domain",
        ast::Stmt::Delete { .. } => "delete",
        ast::Stmt::Detach { .. } => "detach",
        ast::Stmt::DropIndex { .. } => "drop_index",
        ast::Stmt::DropTable { .. } => "drop_table",
        ast::Stmt::DropType { .. } => "drop_type",
        ast::Stmt::DropDomain { .. } => "drop_domain",
        ast::Stmt::DropTrigger { .. } => "drop_trigger",
        ast::Stmt::DropView { .. } => "drop_view",
        ast::Stmt::Insert { .. } => "insert",
        ast::Stmt::Pragma { .. } => "pragma",
        ast::Stmt::Reindex { .. } => "reindex",
        ast::Stmt::Release { .. } => "release",
        ast::Stmt::Rollback { .. } => "rollback",
        ast::Stmt::Savepoint { .. } => "savepoint",
        ast::Stmt::Select { .. } => "select",
        ast::Stmt::Update { .. } => "update",
        ast::Stmt::Vacuum { .. } => "vacuum",
        ast::Stmt::Optimize { .. } => "optimize",
        ast::Stmt::CreateSequence { .. } => "create_sequence",
        ast::Stmt::DropSequence { .. } => "drop_sequence",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::alloc::TryClone;
    use crate::io::MemoryIO;
    use crate::schema::{BTreeTable, Table, SQLITE_SEQUENCE_TABLE_NAME};
    use crate::vdbe::insn::{ClearBtreeCount, Insn};
    use crate::ConnectOpts;
    use crate::Database;
    use crate::SqliteDialect;

    #[test]
    fn view_expansion_restores_context_after_errors() {
        let mut program =
            ProgramBuilder::new(QueryMode::Normal, None, ProgramBuilderOpts::new(0, 0, 0));
        program.push_cte_being_defined("caller".into());

        let result = program.with_view_expansion(0, "v", |program| {
            assert!(!program.is_cte_being_defined("caller"));
            program.push_cte_being_defined("outer_view".into());

            // The same view name in another schema is not a circular reference.
            program.with_view_expansion(1, "v", |program| {
                assert!(!program.is_cte_being_defined("outer_view"));
                Ok(())
            })?;
            assert!(program.is_cte_being_defined("outer_view"));

            // An indirect circular reference must unwind both expansion scopes.
            program.with_view_expansion(0, "nested", |program| {
                program.with_view_expansion(0, "v", |_| -> crate::Result<()> {
                    panic!("a circular view must not be expanded")
                })?;
                Ok(())
            })?;
            Ok(())
        });
        assert!(
            matches!(result, Err(crate::LimboError::ParseError(ref message))
            if message == "view v is circularly defined")
        );
        assert!(program.is_cte_being_defined("caller"));
        assert!(!program.is_cte_being_defined("outer_view"));

        // Both names can be expanded again after the failed expansion.
        program
            .with_view_expansion(0, "v", |program| {
                program.with_view_expansion(0, "nested", |_| Ok(()))
            })
            .unwrap();
        assert!(program.is_cte_being_defined("caller"));
    }

    /// Verify that REGEXP produces the correct error when no regexp function is registered.
    #[test]
    fn test_regexp_no_function_registered() {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        let schema = db.schema.lock().clone();
        let pager = conn.pager.load().clone();

        // Use an empty SymbolTable so regexp() is not available.
        let empty_syms = SymbolTable::new();
        let mut parser = amphora_engine_parser::parser::Parser::new(b"SELECT 'x' REGEXP 'y'");
        let cmd = parser.next().unwrap().unwrap();
        let stmt = match cmd {
            ast::Cmd::Stmt(s) => s,
            _ => panic!("expected statement"),
        };

        let result = translate(
            &schema,
            stmt,
            pager,
            conn,
            &empty_syms,
            QueryMode::Normal,
            pg_bridge::PlanSource::Sql(""),
            crate::statement::StatementOrigin::Root,
            &crate::connection::PrepareOptions::default(),
        );
        let err = result.unwrap_err().to_string();
        assert!(
            err.contains("no such function: regexp"),
            "expected 'no such function: regexp', got: {err}"
        );
    }

    #[test]
    fn nth_value_reads_from_saved_rows_without_an_accumulator() {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE items(value)").unwrap();

        let statement = conn
            .prepare("SELECT nth_value(value, 2) OVER (ORDER BY value) FROM items")
            .unwrap();
        let instructions = &statement.get_program().insns;

        let missing_row_target = instructions
            .iter()
            .find_map(|(instruction, _)| match instruction {
                Insn::SeekRowid { target_pc, .. } => Some(target_pc.as_offset_int() as usize),
                _ => None,
            })
            .expect("nth_value must read its answer from the saved window rows");
        assert!(
            matches!(
                &instructions[missing_row_target].0,
                Insn::Halt { on_error: None, .. }
            ),
            "a missing saved row must stop execution instead of returning NULL"
        );
        assert!(
            instructions.iter().all(|(instruction, _)| !matches!(
                instruction,
                Insn::AggStep { .. } | Insn::AggValue { .. }
            )),
            "nth_value must not keep another copy of saved values in an accumulator"
        );
    }

    #[test]
    fn delete_without_where_clears_table_and_index_btrees() {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT, score INTEGER)")
            .unwrap();
        conn.execute("CREATE UNIQUE INDEX items_name ON items(name)")
            .unwrap();
        conn.execute("CREATE INDEX items_score ON items(score) WHERE score > 0")
            .unwrap();
        conn.execute("INSERT INTO items VALUES(1, 'one', -1), (2, 'two', 0), (3, 'three', 1)")
            .unwrap();

        let mut statement = conn.prepare("DELETE FROM items").unwrap();
        let instructions = &statement.get_program().insns;
        let clears = instructions
            .iter()
            .filter_map(|(instruction, _)| match instruction {
                Insn::ClearBtree { count, .. } => Some(*count),
                _ => None,
            })
            .collect::<Vec<_>>();

        assert_eq!(
            clears,
            vec![
                ClearBtreeCount::RowsWritten,
                ClearBtreeCount::RowsWritten,
                ClearBtreeCount::ChangesAndRowsWritten,
            ],
            "both indexes and then the table must be cleared, and only the table counts changes"
        );
        assert!(
            instructions
                .iter()
                .all(|(instruction, _)| !matches!(instruction, Insn::Delete { .. })),
            "a whole-table delete must not emit the row-at-a-time Delete opcode"
        );

        statement.run_ignore_rows().unwrap();
        assert_eq!(statement.n_change(), 3);
        assert_eq!(
            statement.metrics().rows_written,
            7,
            "metrics must count table, full-index, and partial-index entries"
        );

        statement.reset().unwrap();
        statement.reset_metrics();
        statement.run_ignore_rows().unwrap();
        assert_eq!(statement.n_change(), 0);
        assert_eq!(statement.metrics().rows_written, 0);

        statement.reset().unwrap();
        statement.reset_metrics();
        conn.execute("INSERT INTO items VALUES(4, 'four', -1), (5, 'five', 1)")
            .unwrap();
        statement.run_ignore_rows().unwrap();
        assert_eq!(statement.n_change(), 2);
        assert_eq!(
            statement.metrics().rows_written,
            5,
            "reused statements must recount table and index entries"
        );

        statement.reset().unwrap();
        statement.reset_metrics();
        conn.execute(
            "WITH RECURSIVE c(x) AS (VALUES(1) UNION ALL SELECT x + 1 FROM c WHERE x < 3000) \
             INSERT INTO items SELECT x, printf('name-%0200d', x), x % 2 FROM c",
        )
        .unwrap();
        statement.run_ignore_rows().unwrap();
        assert_eq!(statement.n_change(), 3000);
        assert_eq!(
            statement.metrics().rows_written,
            3000 + 3000 + 1500,
            "interior cells of the index B-trees are entries, interior cells of the table are not"
        );
    }

    #[test]
    fn delete_keeps_row_loop_when_rows_need_individual_processing() {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE items(id INTEGER PRIMARY KEY, name TEXT)")
            .unwrap();

        for sql in [
            "DELETE FROM items WHERE 1",
            "DELETE FROM items RETURNING id",
        ] {
            let statement = conn.prepare(sql).unwrap();
            assert!(
                statement
                    .get_program()
                    .insns
                    .iter()
                    .all(|(instruction, _)| !matches!(instruction, Insn::ClearBtree { .. })),
                "{sql} must process rows individually"
            );
        }

        conn.execute("CREATE TABLE deleted_items(id)").unwrap();
        conn.execute(
            "CREATE TRIGGER log_item_delete AFTER DELETE ON items \
             BEGIN INSERT INTO deleted_items VALUES(old.id); END",
        )
        .unwrap();
        let statement = conn.prepare("DELETE FROM items").unwrap();
        assert!(
            statement
                .get_program()
                .insns
                .iter()
                .all(|(instruction, _)| !matches!(instruction, Insn::ClearBtree { .. })),
            "DELETE triggers require the row loop"
        );

        conn.execute("PRAGMA foreign_keys = ON").unwrap();
        conn.execute("CREATE TABLE parents(id INTEGER PRIMARY KEY)")
            .unwrap();
        conn.execute("CREATE TABLE children(parent_id REFERENCES parents(id))")
            .unwrap();
        let statement = conn.prepare("DELETE FROM parents").unwrap();
        assert!(
            statement
                .get_program()
                .insns
                .iter()
                .all(|(instruction, _)| !matches!(instruction, Insn::ClearBtree { .. })),
            "foreign-key actions require the row loop"
        );
    }

    #[test]
    fn test_insert_autoincrement_with_malformed_sqlite_sequence_is_corrupt() {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)")
            .unwrap();

        let mut schema = db.schema.lock().as_ref().try_clone().unwrap();
        let seq_root_page = schema
            .get_btree_table(SQLITE_SEQUENCE_TABLE_NAME)
            .expect("sqlite_sequence should exist after creating AUTOINCREMENT table")
            .root_page;
        let malformed_seq =
            BTreeTable::from_sql("CREATE TABLE sqlite_sequence(name)", seq_root_page)
                .expect("malformed sqlite_sequence SQL should parse");
        schema.tables.insert(
            SQLITE_SEQUENCE_TABLE_NAME.to_string(),
            Arc::new(Table::BTree(Arc::new(malformed_seq))),
        );

        let pager = conn.pager.load().clone();
        let syms = SymbolTable::new();

        let mut parser =
            amphora_engine_parser::parser::Parser::new(b"INSERT INTO t(v) VALUES('x')");
        let cmd = parser.next().unwrap().unwrap();
        let stmt = match cmd {
            ast::Cmd::Stmt(s) => s,
            _ => panic!("expected statement"),
        };

        let err = translate(
            &schema,
            stmt,
            pager,
            conn,
            &syms,
            QueryMode::Normal,
            pg_bridge::PlanSource::Sql(""),
            crate::statement::StatementOrigin::Root,
            &crate::connection::PrepareOptions::default(),
        )
        .expect_err("translation should fail with malformed sqlite_sequence");
        match err {
            crate::LimboError::Corrupt(msg) => {
                assert!(
                    msg.contains("sqlite_sequence"),
                    "expected sqlite_sequence corruption error, got: {msg}"
                );
            }
            other => panic!("expected LimboError::Corrupt, got: {other}"),
        }
    }

    #[test]
    fn test_insert_autoincrement_with_missing_sqlite_sequence_is_corrupt() {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();
        conn.execute("CREATE TABLE t(id INTEGER PRIMARY KEY AUTOINCREMENT, v TEXT)")
            .unwrap();

        let mut schema = db.schema.lock().as_ref().try_clone().unwrap();
        schema.tables.remove(SQLITE_SEQUENCE_TABLE_NAME);

        let pager = conn.pager.load().clone();
        let syms = SymbolTable::new();

        let mut parser =
            amphora_engine_parser::parser::Parser::new(b"INSERT INTO t(v) VALUES('x')");
        let cmd = parser.next().unwrap().unwrap();
        let stmt = match cmd {
            ast::Cmd::Stmt(s) => s,
            _ => panic!("expected statement"),
        };

        let err = translate(
            &schema,
            stmt,
            pager,
            conn,
            &syms,
            QueryMode::Normal,
            pg_bridge::PlanSource::Sql(""),
            crate::statement::StatementOrigin::Root,
            &crate::connection::PrepareOptions::default(),
        )
        .expect_err("translation should fail with missing sqlite_sequence");
        match err {
            crate::LimboError::Corrupt(msg) => {
                assert!(
                    msg.contains("missing sqlite_sequence"),
                    "expected missing sqlite_sequence error, got: {msg}"
                );
            }
            other => panic!("expected LimboError::Corrupt, got: {other}"),
        }
    }

    #[test]
    fn test_trigger_compile_error_does_not_poison_future_insert_compilation() {
        let io = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let conn = db.connect(ConnectOpts::new()).unwrap();

        conn.execute("CREATE TABLE ref(x);").unwrap();
        conn.execute("CREATE TABLE t(a INTEGER);").unwrap();
        conn.execute("CREATE TRIGGER tr AFTER INSERT ON t BEGIN SELECT * FROM ref; END;")
            .unwrap();
        conn.execute("DROP TABLE ref;").unwrap();

        let err = conn
            .execute("INSERT INTO t VALUES (1);")
            .expect_err("single-row insert should fail while trigger references dropped table");
        assert!(
            err.to_string().contains("no such table: ref"),
            "expected missing-table error, got: {err}"
        );

        let err = conn.execute("INSERT INTO t VALUES (2), (3);").expect_err(
            "multi-row insert should still fail instead of skipping the poisoned trigger",
        );
        assert!(
            err.to_string().contains("no such table: ref"),
            "expected missing-table error, got: {err}"
        );
    }
}
