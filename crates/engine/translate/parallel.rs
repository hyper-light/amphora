//! Amphora (QT.6, the query-speed plan's step 6): the VDBE's hook for morsel-driven parallel
//! execution. A top-level SELECT whose whole work is one table scan with its filter and
//! aggregates is handed to `Insn::MorselAggregate`, which reads the table's leaf pages in
//! morsels, a cursor per worker (`vdbe/morsel_scan.rs`, docs/design/executor.md section 8). The
//! statement's serial loop is still emitted after it and runs when the parallel run declines a
//! value, so the answer never depends on the switch.
//!
//! Only the shapes whose answers equal the serial loop's value for value qualify: one rowid
//! table read whole or by a rowid range between integer literals or bound parameters (lane R11),
//! no index, every column it reads stored as written (INTEGER, TEXT or BLOB affinity, BINARY
//! collation, no generated column, a short row padded with its defaults); terms comparing a
//! column with an integer or text literal of its own kind, or testing it for NULL; plain-column
//! GROUP BY keys; COUNT, SUM and AVG over INTEGER or REAL columns (lane R11), MIN and MAX (and in
//! the loop body's copy, AVG and TOTAL over integers), HAVING over aggregates, ORDER BY + LIMIT/
//! OFFSET, DISTINCT, and selective uncorrelated IN / semi-anti joins; no window functions.
//!
//! A join's probe with its aggregates qualifies too (`shape_join`): two or more rowid tables the
//! planner joins inner, by hash joins and scans, keyed by equalities of columns of one affinity;
//! every other term and every output run in a copy of the serial loop's body over each joined row
//! (lane qs6-12). Each table but the probe is a link of a chain of hash tables (lane qs6-10), read and
//! built once, by the workers together (each scans its own build leaves and scatters its rows by
//! partition; each partition is filled by one worker); each worker probes over its own run of the
//! probe table's leaves, each probe row through every link in turn, and folds the joined rows into
//! its partial aggregates. Such a join with no aggregates returns its rows instead: each worker
//! keeps its joined rows, sorted when there is an ORDER BY over the tables' columns, and the runs
//! merge in leaf order, stably, so the rows come out as the serial loop gives them.

use crate::function::AggFunc;
use crate::schema::{BTreeTable, Table};
use crate::translate::collate::CollationSeq;
use crate::translate::emitter::Resolver;
use crate::translate::expr::{
    translate_condition_expr, translate_expr, walk_expr, walk_expr_mut, ConditionMetadata,
    WalkControl,
};
use crate::translate::plan::{
    Distinctness, EphemeralRowidMode, HashJoinType, IterationDirection, JoinType, JoinedTable,
    MultiIndexBranchAccess, Operation, QueryDestination, Scan, Search, SeekDef, SeekKeyComponent,
    SelectPlan, SetOperation, SimpleAggregate, WhereTermOrigin,
};
use crate::types::{KeyInfo, SeekOp, Value};
use crate::vdbe::affinity::Affinity;
use crate::vdbe::builder::ProgramBuilder;
use crate::vdbe::insn::{
    Insn, MorselAggregateData, MorselBody, MorselInSubquery, MorselIndexKeyTerm, MorselIndexSeek,
    MorselJoinData, MorselKeeps, MorselOuter, MorselRawRows, MorselRows, MorselSemiAnti,
};
use crate::vdbe::morsel::{
    Aggregate, Arm, Case, CmpOp, DateBucketFormat, DateBucketSpec, JsonIntFilter, JsonIntTarget,
    LikeFilter, LikeOperand, Predicate, When,
};
use amphora_engine_parser::ast::{
    Expr, LikeOperator, Literal, Operator, SortOrder, TableInternalId, UnaryOperator,
};

/// The labels the hook's code jumps to: the serial loop it falls back to, and the statement's end.
pub(crate) struct MorselHook {
    pub end: crate::vdbe::BranchOffset,
}

/// Emits the parallel run and its row loop ahead of the serial loop when `plan` qualifies.
pub(crate) fn emit_morsel_hook(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    resolver: &Resolver,
) -> crate::Result<Option<MorselHook>> {
    emit_morsel_hook_with_dest(program, plan, resolver, None)
}

/// Like [`emit_morsel_hook`], targeting `fixed_dest_start` when emitting for a coroutine or
/// materialized subquery (`QueryDestination::CoroutineYield` or `EphemeralTable { Auto }`).
pub(crate) fn emit_morsel_hook_with_dest(
    program: &mut ProgramBuilder,
    plan: &SelectPlan,
    resolver: &Resolver,
    fixed_dest_start: Option<usize>,
) -> crate::Result<Option<MorselHook>> {
    // Morsel execution always reads the main database's pager/versioned storage; attached and
    // temp databases must stay on the serial VDBE cursor path (which resolves database_id).
    if plan
        .table_references
        .joined_tables()
        .iter()
        .any(|t| t.database_id != crate::MAIN_DB_ID)
    {
        return Ok(None);
    }
    // Tables with an active PRAGMA skipping summary (zone maps / cracking / measured) rely on
    // the serial scan cursor's skipping hook unless answered by a declared COLUMNAR copy.
    if plan.table_references.joined_tables().iter().any(|t| {
        matches!(
            &t.table,
            Table::BTree(b) if !b.columnar && resolver.table_has_skipping(b.root_page)
        )
    }) {
        return Ok(None);
    }
    let (Some(window), Some(mut group_order)) = (window(plan), group_order(plan)) else {
        return Ok(None);
    };
    // A one-table scan runs a copy of its loop body in the workers (lane qs6-7), and so does a
    // join, over each joined row (lane qs6-12); the simple shape's own filter and aggregates stay
    // for the versioned storage's column copy, which also counts a whole table's rows (lane C3).
    let hook = resolver.morsel_hook();
    let copies_only = hook == crate::translate::emitter::MorselHookFor::Copies;
    let count_for_copy = matches!(
        hook,
        crate::translate::emitter::MorselHookFor::Copies
            | crate::translate::emitter::MorselHookFor::Versioned
    ) && has_columnar_single_table(plan);
    let simple = shape(plan, count_for_copy, &window);
    let raw_rows = if simple.is_none() {
        shape_raw_rows(plan, &window)
    } else {
        None
    };
    let is_simple = simple.is_some();
    // Whether a table the planner reads by a seek may be a link; how it is read (a hash table,
    // or a seek per joined row) is the executor's (lane qs6-16).
    let searched_links = resolver.searched_links() != crate::SearchedLinks::Off;
    let non_result_rows = !matches!(plan.query_destination, QueryDestination::ResultRows);
    let (data, looped) = if non_result_rows {
        let data = if let Some(data) = simple {
            data
        } else if !plan.order_by.is_empty()
            && matches!(
                plan.query_destination,
                QueryDestination::CoroutineYield { .. }
            )
        {
            let Some(data) = raw_rows else {
                return Ok(None);
            };
            data
        } else {
            return Ok(None);
        };
        (data, None)
    } else {
        match (raw_rows, body_plan(plan, &window), simple) {
            (Some(data), _, _) => (data, None),
            (None, looped, Some(data)) => (data, looped),
            (None, Some(looped), None) => {
                let data = MorselAggregateData {
                    root_page: looped.table.root_page,
                    columns: looped.table.columns().len(),
                    rowid_alias: rowid_alias(looped.table),
                    reals: Vec::new(),
                    defaults: defaults(looped.table),
                    rowid_range: looped.rowid_range,
                    filter: Vec::new(),
                    group_by: looped.group_by.clone(),
                    group_order: Vec::new(),
                    aggregates: looped.aggregates.clone(),
                    result_map: looped.result_map.clone(),
                    joins: Vec::new(),
                    // A scan's ORDER BY, sorted by the workers as a join's rows are (lane qs6-17).
                    joined_rows: looped.sorted.clone(),
                    body: None,
                    outer: None,
                    date_buckets: Vec::new(),
                    result_order: looped.result_order.clone(),
                    result_top_n: looped.result_top_n,
                    having_filters: Vec::new(),
                    raw_rows: None,
                    semi_anti: None,
                    index_seek: looped.index_seek.clone(),
                    columnar_only: false,
                    coroutine_slot: None,
                    target_pc_serial: crate::vdbe::BranchOffset::Placeholder,
                };
                (data, Some(looped))
            }
            // Which table a two-table outer join probes (lane qs6-15): `shape_join` takes the padded
            // one, `shape_chain` the kept one, as the connection's switch says.
            // A table the planner reads by a seek is a hash link when the switch says so (lane
            // qs6-16).
            (None, None, None) => {
                if let Some(data) = shape_semi_anti(plan, &window) {
                    (data, None)
                } else {
                    match shape_cte_pk_join(plan, resolver, &window)
                        .or_else(|| {
                            shape_join(plan, resolver.outer_probe(), searched_links, &window)
                        })
                        .or_else(|| shape_chain(plan, resolver.outer_probe(), searched_links))
                    {
                        Some((data, looped)) => (data, Some(looped)),
                        None => return Ok(None),
                    }
                }
            }
        }
    };
    // On the versioned storage the hook is the column copy's, which only a table declared
    // COLUMNAR keeps (docs/design/columnar.md, decision 1, item 1).
    if copies_only && !declared(plan, data.root_page) {
        return Ok(None);
    }
    let body = looped.as_ref().map(|looped| MorselBody {
        on: (!looped.on.is_empty()).then(|| program.allocate_label()),
        links_on: looped
            .links_on
            .iter()
            .map(|on| {
                (!on.is_empty()).then(|| (program.allocate_label(), program.allocate_label()))
            })
            .collect(),
        start: program.allocate_label(),
        keep: program.allocate_label(),
        skip: program.allocate_label(),
        columns_start: program.alloc_registers(looped.width),
        reals: real_places(&looped.places),
        rowid: program.alloc_register(),
        out_start: program.alloc_registers(looped.outs.len()),
        out_count: looped.outs.len(),
        group_by: looped.group_by.clone(),
        aggregates: looped.aggregates.clone(),
        no_real: looped.no_real.clone(),
        simple: is_simple,
        rows: looped.rows,
        // A join's LIMIT cuts rows the workers all produce (its ORDER BY tells every row apart),
        // and so does a sorted scan's (lane qs6-17), so only an unsorted scan's rows stop early.
        want: if looped.rows && data.joins.is_empty() && looped.sorted.is_none() {
            window
                .limit
                .map(|limit| limit.saturating_add(window.offset))
                .and_then(|want| u64::try_from(want).ok())
        } else {
            None
        },
        direct: if data.joins.is_empty() {
            None
        } else {
            direct_reads(looped)
        },
        used_columns: single_table_used_columns(looped),
    });
    let serial = program.allocate_label();
    let end = program.allocate_label();
    let next = program.allocate_label();
    let shown = plan.result_columns.len();
    // A HAVING (lane qs6-17): every aggregate's value is loaded after the result columns, for the
    // row loop to test its terms on.
    let having = plan.group_by.as_ref().is_some_and(|g| g.having.is_some());
    let mut data = data;
    let coroutine_slot = match plan.query_destination {
        QueryDestination::CoroutineYield { yield_reg, .. } => Some(yield_reg),
        _ => None,
    };
    let mut pushed_having = false;
    if having {
        if let Some(raw_terms) = having_terms(plan, 0) {
            if let Some(preds) = lower_having_predicates(&raw_terms, 0, data.group_by.len()) {
                data.having_filters = preds;
                if !data.result_order.is_empty() && data.result_top_n.is_none() {
                    data.result_top_n = window
                        .limit
                        .map(|lim| lim.saturating_add(window.offset))
                        .and_then(|n| usize::try_from(n).ok());
                }
                pushed_having = true;
            }
        }
    }
    let vdbe_having = having && !pushed_having;
    let count = if vdbe_having {
        let keys = data.group_by.len();
        for at in 0..plan.aggregates.len() {
            data.result_map.push(keys.checked_add(at).ok_or_else(|| {
                crate::LimboError::InternalError("a HAVING's place overflows".into())
            })?);
        }
        shown.saturating_add(plan.aggregates.len())
    } else {
        shown
    };
    let dest_start = match (vdbe_having, fixed_dest_start) {
        (false, Some(reg)) => reg,
        _ => program.alloc_registers(count),
    };
    let having_terms = if vdbe_having {
        let first = dest_start.checked_add(shown).ok_or_else(|| {
            crate::LimboError::InternalError("a HAVING's register overflows".into())
        })?;
        // `body_outputs` took the HAVING only where its terms qualify.
        having_terms(plan, first).ok_or_else(|| {
            crate::LimboError::InternalError("a HAVING the hook took doesn't qualify".into())
        })?
    } else {
        Vec::new()
    };
    // A LIMIT and an OFFSET count the hook's rows down as the serial loop's do (QT.6, lane qs6-6).
    let offset = (window.offset > 0).then(|| {
        let reg = program.alloc_register();
        program.emit_insn(Insn::Integer {
            value: window.offset,
            dest: reg,
        });
        reg
    });
    let limit = window.limit.map(|value| {
        let reg = program.alloc_register();
        program.emit_insn(Insn::Integer { value, dest: reg });
        reg
    });
    if group_order.is_empty() {
        if let Some(looped) = &looped {
            if !looped.order_key_info.is_empty() {
                group_order.clone_from(&looped.order_key_info);
            }
        } else if !data.group_by.is_empty() {
            group_order = vec![
                KeyInfo {
                    sort_order: SortOrder::Asc,
                    collation: CollationSeq::Binary,
                    nulls_order: None,
                };
                data.group_by.len()
            ];
        }
    }
    program.emit_insn(Insn::MorselAggregate {
        data: Box::new(MorselAggregateData {
            target_pc_serial: serial,
            body: body.clone().map(Box::new),
            group_order,
            coroutine_slot,
            ..data
        }),
    });
    program.preassign_label_to_next_insn(next);
    program.emit_insn(Insn::MorselNext {
        dest_start,
        count,
        coroutine_slot,
        target_pc_done: end,
    });
    // A group that fails a HAVING term is skipped before OFFSET/LIMIT count down.
    for term in &having_terms {
        let passed = program.allocate_label();
        translate_condition_expr(
            program,
            &plan.table_references,
            term,
            ConditionMetadata {
                jump_if_condition_is_true: false,
                jump_target_when_true: passed,
                jump_target_when_false: next,
                jump_target_when_null: next,
            },
            resolver,
        )?;
        program.preassign_label_to_next_insn(passed);
    }
    if let Some(reg) = offset {
        program.emit_insn(Insn::IfPos {
            reg,
            target_pc: next,
            decrement_by: 1,
        });
    }
    let emit_start = if let (true, Some(target)) = (vdbe_having, fixed_dest_start) {
        if let Some(extra) = shown.checked_sub(1) {
            program.emit_insn(Insn::Copy {
                src_reg: dest_start,
                dst_reg: target,
                extra_amount: extra,
            });
        }
        target
    } else {
        dest_start
    };
    crate::translate::result_row::emit_columns_to_destination(
        program,
        &plan.query_destination,
        emit_start,
        shown,
    )?;
    if let Some(reg) = limit {
        program.emit_insn(Insn::DecrJumpZero {
            reg,
            target_pc: end,
        });
    }
    program.emit_insn(Insn::Goto { target_pc: next });
    if let (Some(looped), Some(body)) = (&looped, &body) {
        emit_body(program, resolver, plan, looped, body)?;
    }
    program.preassign_label_to_next_insn(serial);
    Ok(Some(MorselHook { end }))
}

/// A join's body that is nothing but reads (lane qs6-13, T-QT.6.21): with no ON or WHERE term
/// left, each output a column of a table in the row or its rowid, the place each output's value
/// has in the joined row (`None`: the probe's own rowid), the very register the body's copy would
/// read (`emit_body`); otherwise none.
fn direct_reads(looped: &BodyPlan) -> Option<Vec<Option<usize>>> {
    if !looped.on.is_empty()
        || !looped.filter.is_empty()
        || !looped.agg_filters.is_empty()
        || looped.links_on.iter().any(|on| !on.is_empty())
    {
        return None;
    }
    let place = |id: TableInternalId| looped.places.iter().find(|p| p.id == id);
    let mut direct = Vec::new();
    for expr in &looped.outs {
        direct.push(match expr {
            Expr::Column { table, column, .. } => Some(place(*table)?.offset.checked_add(*column)?),
            Expr::RowId { table, .. } => {
                let p = place(*table)?;
                match p.rowid {
                    RowidAt::Own => None,
                    RowidAt::Column(column) => Some(p.offset.checked_add(column)?),
                    RowidAt::Nowhere => return None,
                }
            }
            _ => return None,
        });
    }
    Some(direct)
}

/// The loop body as the workers run it (QT.6, lane qs6-7): its filter terms, and the expressions
/// whose values the pipeline folds (the GROUP BY values, then each aggregate's input) or returns
/// (the result columns, then a join's ORDER BY keys), any expression the serial loop takes. A
/// one-table scan's row is the table's columns; a join's (lane qs6-12) is each table's in turn.
struct BodyPlan<'p> {
    /// The scan's table, or a join's probe.
    table: &'p BTreeTable,
    /// Each table the body reads, and where its columns and rowid are in the row.
    places: Vec<BodyTable<'p>>,
    /// The row's width: every table's columns.
    width: usize,
    /// An outer join's ON terms the hash keys and the probe's own `Predicate`s don't hold (lane
    /// qs6-12): a joined row that fails them did not match.
    on: Vec<&'p Expr>,
    /// A [`MorselOuter::Chain`]'s links' own ON terms (lane qs6-14), a list per link: a joined
    /// row up to the link that fails them did not match there.
    links_on: Vec<Vec<&'p Expr>>,
    filter: Vec<&'p Expr>,
    outs: Vec<&'p Expr>,
    group_by: Vec<usize>,
    aggregates: Vec<Aggregate>,
    no_real: Vec<usize>,
    result_map: Vec<usize>,
    /// Each aggregate's FILTER and its input's place in `outs` (lane qs6-17).
    agg_filters: Vec<(usize, &'p Expr)>,
    /// The scan's least and greatest rowid, `(None, None)` for the whole table (lane qs6-17).
    rowid_range: (Option<i64>, Option<i64>),
    /// A one-table scan's ORDER BY (lane qs6-17); a join's is its data's `joined_rows`.
    sorted: Option<MorselRows>,
    /// Full `KeyInfo` (sort direction + `NullsOrder`) for `ORDER BY` keys when `rows == true`.
    order_key_info: Vec<KeyInfo>,
    /// Post-aggregation ordering (`(slot_in_pipeline_row, KeyInfo)`) when `rows == false`.
    result_order: Vec<(usize, KeyInfo)>,
    /// Bounded `limit + offset` cap for post-aggregation `result_order` when no `HAVING` applies.
    result_top_n: Option<usize>,
    /// Optional single-branch secondary-index equality seek driving sorted rowid-list morsels.
    index_seek: Option<MorselIndexSeek>,
    /// The outputs are the result columns, returned as rows (lane qs6-8).
    rows: bool,
}

/// A table in the body's row: its id, its first column's place, and where its rowid is read.
struct BodyTable<'p> {
    id: TableInternalId,
    table: &'p BTreeTable,
    offset: usize,
    rowid: RowidAt,
}

/// Where the body reads a table's rowid: the row's own (the scan's or the probe's), its INTEGER
/// PRIMARY KEY column, or nowhere (a build table without one: a body reading it is declined).
#[derive(Clone, Copy, PartialEq, Eq)]
enum RowidAt {
    Own,
    Column(usize),
    Nowhere,
}

/// The body's outputs: the GROUP BY values, then each aggregate's input, or the result columns
/// when `rows`; the places a SUM reads; each result column's place in the pipeline's row; and
/// each aggregate's FILTER with its input's place (lane qs6-17).
struct BodyOutputs<'p> {
    outs: Vec<&'p Expr>,
    group_by: Vec<usize>,
    aggregates: Vec<Aggregate>,
    sums: Vec<usize>,
    result_map: Vec<usize>,
    agg_filters: Vec<(usize, &'p Expr)>,
}

fn body_outputs(plan: &SelectPlan, rows: bool) -> Option<BodyOutputs<'_>> {
    let mut outs: Vec<&Expr> = Vec::new();
    let mut group_by = Vec::new();
    if let Some(group) = &plan.group_by {
        // A HAVING over the aggregates alone is the row loop's (`having_terms`, lane qs6-17).
        if group.having.is_some() && having_terms(plan, 0).is_none() {
            return None;
        }
        for expr in &group.exprs {
            group_by.push(outs.len());
            outs.push(expr);
        }
    }
    let mut aggregates = Vec::new();
    let mut sums = Vec::new();
    let mut agg_filters = Vec::new();
    for aggregate in &plan.aggregates {
        let is_distinct = matches!(aggregate.distinctness, Distinctness::Distinct { .. });
        if is_distinct && (!matches!(aggregate.func, AggFunc::Count) || aggregate.args.len() != 1) {
            return None;
        }
        let at = outs.len();
        // An aggregate's FILTER (lane qs6-17): its input reads NULL on a row that fails it, which
        // every aggregate the pipeline folds skips, as the serial loop skips the row.
        if let Some(filter) = &aggregate.filter_expr {
            agg_filters.push((at, filter));
        }
        aggregates.push(match (&aggregate.func, aggregate.args.as_slice()) {
            // COUNT(*) FILTER (WHERE c) counts the rows where c holds: c itself as the input, a
            // true value never NULL.
            (AggFunc::Count0, []) => match &aggregate.filter_expr {
                None => Aggregate::CountStar,
                Some(filter) => {
                    outs.push(filter);
                    Aggregate::Count(at)
                }
            },
            (AggFunc::Count, [arg]) => {
                outs.push(arg);
                if is_distinct {
                    Aggregate::CountDistinct(at)
                } else {
                    Aggregate::Count(at)
                }
            }
            (AggFunc::Sum, [arg]) => {
                outs.push(arg);
                sums.push(at);
                Aggregate::Sum(at)
            }
            (AggFunc::Min, [arg]) => {
                outs.push(arg);
                Aggregate::Min(at)
            }
            (AggFunc::Max, [arg]) => {
                outs.push(arg);
                Aggregate::Max(at)
            }
            // Over integers only, as a SUM: a REAL sends the statement to the serial loop, whose
            // compensated double sum isn't the exact one (lane qs6-17).
            (AggFunc::Avg, [arg]) => {
                outs.push(arg);
                sums.push(at);
                Aggregate::Avg(at)
            }
            (AggFunc::Total, [arg]) => {
                outs.push(arg);
                sums.push(at);
                Aggregate::Total(at)
            }
            _ => return None,
        });
    }
    let keys = group_by.len();
    let mut result_map = Vec::new();
    if rows {
        for result in &plan.result_columns {
            result_map.push(outs.len());
            outs.push(&result.expr);
        }
    }
    for result in plan.result_columns.iter().filter(|_| !rows) {
        let key = if result.contains_aggregates {
            None
        } else {
            outs.iter().take(keys).position(|g| **g == result.expr)
        };
        let at = match key {
            Some(at) => at,
            None => keys.checked_add(
                plan.aggregates
                    .iter()
                    .position(|a| a.original_expr == result.expr)?,
            )?,
        };
        result_map.push(at);
    }
    Some(BodyOutputs {
        outs,
        group_by,
        aggregates,
        sums,
        result_map,
        agg_filters,
    })
}

/// Collects the sorted unique table column indices referenced by a single-table `BodyPlan`'s
/// filters and outputs so workers decode only referenced columns instead of every column in the row.
fn single_table_used_columns(looped: &BodyPlan<'_>) -> Option<Vec<usize>> {
    let [place] = looped.places.as_slice() else {
        return None;
    };
    let table_id = place.id;
    let width = looped.width;
    let mut cols = Vec::new();
    let mut collect = |expr: &Expr| -> bool {
        let mut ok = true;
        let _ = walk_expr(expr, &mut |e| {
            if let Expr::Column { table, column, .. } = e {
                if *table == table_id {
                    if *column < width {
                        cols.push(*column);
                    } else {
                        ok = false;
                        return Ok(WalkControl::SkipChildren);
                    }
                }
            }
            Ok(WalkControl::Continue)
        });
        ok
    };
    for expr in &looped.filter {
        if !collect(expr) {
            return None;
        }
    }
    for expr in &looped.outs {
        if !collect(expr) {
            return None;
        }
    }
    for (_, expr) in &looped.agg_filters {
        if !collect(expr) {
            return None;
        }
    }
    cols.sort_unstable();
    cols.dedup();
    Some(cols)
}

/// The places in the joined row of the columns of REAL affinity (audit 3, prototypes 2), which
/// the workers turn from INTEGER to REAL as they load a row ([`MorselBody::reals`]).
fn real_places(places: &[BodyTable]) -> Vec<usize> {
    places
        .iter()
        .flat_map(|p| {
            p.table
                .columns()
                .iter()
                .enumerate()
                .filter(|(_, col)| col.affinity() == Affinity::Real)
                .filter_map(move |(at, _)| p.offset.checked_add(at))
        })
        .collect()
}

/// Whether every column `exprs` read is one of `places`' tables', stored as written and compared
/// bytewise (the pipeline compares GROUP BY values and MIN and MAX bytewise), every rowid one the
/// row holds; no COLLATE, no subquery.
fn body_reads(exprs: &[&Expr], places: &[BodyTable]) -> Option<()> {
    body_reads_numeric(exprs, places, false)
}

/// [`body_reads`], with `numeric` also columns of REAL and NUMERIC affinity (audit 3, prototypes
/// 2): a one-table scan's, whose workers load a REAL column's INTEGER as a REAL
/// ([`MorselBody::reals`]), compare GROUP BY values as numbers (`morsel::key_part`: an integral
/// REAL is its INTEGER) and MIN and MAX by `Value`'s order (an INTEGER against a REAL by value),
/// ties keeping the earliest row in scan order as the serial loop does. A join keeps them out:
/// its probe row's matches come in its hash tables' order, not the serial loop's.
fn body_reads_numeric(exprs: &[&Expr], places: &[BodyTable], numeric: bool) -> Option<()> {
    let place = |id: TableInternalId| places.iter().find(|p| p.id == id);
    for expr in exprs {
        let mut fine = true;
        walk_expr(expr, &mut |e: &Expr| -> crate::Result<WalkControl> {
            match e {
                Expr::Column {
                    table: t, column, ..
                } => {
                    fine &= place(*t).is_some_and(|p| {
                        p.table.columns().get(*column).is_some_and(|col| {
                            (matches!(
                                col.affinity(),
                                Affinity::Integer
                                    | Affinity::Text
                                    | Affinity::Blob
                                    | Affinity::None
                            ) || (numeric
                                && matches!(col.affinity(), Affinity::Real | Affinity::Numeric)))
                                && matches!(
                                    col.collation(),
                                    CollationSeq::Binary | CollationSeq::Unset
                                )
                        })
                    });
                }
                Expr::RowId { table: t, .. } => {
                    fine &= place(*t).is_some_and(|p| p.rowid != RowidAt::Nowhere)
                }
                Expr::Collate(..)
                | Expr::Exists(..)
                | Expr::InSelect { .. }
                | Expr::Subquery(..)
                | Expr::TriggerRegister(..)
                | Expr::Register(..) => fine = false,
                _ => {}
            }
            Ok(WalkControl::Continue)
        })
        .ok()?;
        if !fine {
            return None;
        }
    }
    Some(())
}

fn body_plan<'p>(plan: &'p SelectPlan, window: &Window) -> Option<BodyPlan<'p>> {
    // A scan with no aggregates returns its rows (lane qs6-8). A LIMIT and OFFSET cut the rows
    // in scan order, or in the ORDER BY's, which each worker sorts its morsels' rows by and a
    // stable merge joins (lane qs6-17, `scan_order`).
    let rows = plan.aggregates.is_empty();
    if !(if rows {
        plain_rows(plan)
    } else {
        plain_agg_ordered(plan, false)
    }) {
        return None;
    }
    let [joined] = plan.table_references.joined_tables() else {
        return None;
    };
    let table = stored(joined)?;
    let (rowid_range, index_seek) = match scanned_rowids(&joined.op) {
        Some(range) => (range, None),
        None => {
            let allow_search_seek = !rows || !plan.order_by.is_empty();
            (
                (None, None),
                Some(extract_index_seek(&joined.op, table, allow_search_seek)?),
            )
        }
    };
    // A rowid range's leaves or an index seek's fetched rows may still carry consumed WHERE terms
    // from additional index branches or range bounds: test every term on each fetched row.
    let ranged = rowid_range != (None, None);
    let indexed = index_seek.is_some();
    let filter: Vec<&Expr> = plan
        .where_clause
        .iter()
        .filter(|term| ranged || indexed || !term.consumed)
        .map(|term| &term.expr)
        .collect();
    let BodyOutputs {
        mut outs,
        group_by,
        aggregates,
        sums,
        result_map,
        agg_filters,
    } = body_outputs(plan, rows)?;
    let (sorted, order_key_info, result_order, result_top_n) = if rows {
        let (sorted, order_key_info) = scan_order(plan, joined.internal_id, table, &mut outs)?;
        (sorted, order_key_info, Vec::new(), None)
    } else {
        let group_exprs: Vec<&Expr> = plan
            .group_by
            .as_ref()
            .map(|g| g.exprs.iter().collect())
            .unwrap_or_default();
        let result_order = agg_result_order(plan, &group_exprs, &result_map)?;
        let has_having = plan.group_by.as_ref().is_some_and(|g| g.having.is_some());
        let result_top_n = if !result_order.is_empty() && !has_having {
            window
                .limit
                .map(|lim| lim.saturating_add(window.offset))
                .and_then(|n| usize::try_from(n).ok())
        } else {
            None
        };
        (None, Vec::new(), result_order, result_top_n)
    };
    let places = vec![BodyTable {
        id: joined.internal_id,
        table,
        offset: 0,
        rowid: RowidAt::Own,
    }];
    body_reads_numeric(&filter, &places, true)?;
    body_reads_numeric(&outs, &places, true)?;
    body_reads_numeric(&filter_exprs(&agg_filters), &places, true)?;
    Some(BodyPlan {
        table,
        places,
        width: table.columns().len(),
        on: Vec::new(),
        links_on: Vec::new(),
        filter,
        outs,
        group_by,
        aggregates,
        no_real: sums,
        result_map,
        agg_filters,
        rowid_range,
        sorted,
        order_key_info,
        result_order,
        result_top_n,
        index_seek,
        rows,
    })
}

/// Extracts a single-branch secondary-index equality prefix seek from `idx` and `seek_def`.
fn extract_single_index_eq_seek(
    idx: &crate::schema::Index,
    seek_def: &SeekDef,
    table: &BTreeTable,
) -> Option<MorselIndexSeek> {
    if idx.ephemeral
        || idx.where_clause.is_some()
        || idx.index_method.is_some()
        || idx.columns.iter().any(|c| c.expr.is_some())
        || seek_def.skip > 0
        || seek_def.iter_dir != IterationDirection::Forwards
    {
        return None;
    }
    let mut eq_exprs: Vec<&Expr> = Vec::new();
    for constraint in &seek_def.prefix {
        let (_, expr, _) = constraint.eq.as_ref()?;
        eq_exprs.push(expr);
    }
    if matches!(seek_def.start.op, SeekOp::GE { eq_only: true })
        && matches!(seek_def.end.op, SeekOp::GT)
    {
        if let (SeekKeyComponent::Expr(start_expr), SeekKeyComponent::Expr(end_expr)) =
            (&seek_def.start.last_component, &seek_def.end.last_component)
        {
            if start_expr == end_expr {
                eq_exprs.push(start_expr);
            }
        }
    }
    if eq_exprs.is_empty() {
        return None;
    }
    let mut eq_terms = Vec::with_capacity(eq_exprs.len());
    let mut key_info = Vec::with_capacity(eq_exprs.len());
    let mut col_affinities = Vec::with_capacity(eq_exprs.len());
    for (i, expr) in eq_exprs.into_iter().enumerate() {
        let idx_col = idx.columns.get(i)?;
        let tbl_col = table.columns().get(idx_col.pos_in_table)?;
        let affinity = tbl_col.affinity();
        if !matches!(
            affinity,
            Affinity::Integer | Affinity::Real | Affinity::Text
        ) {
            return None;
        }
        let col_collation = idx_col.collation.unwrap_or_else(|| tbl_col.collation());
        if !matches!(col_collation, CollationSeq::Binary | CollationSeq::Unset) {
            return None;
        }
        let term = match expr {
            Expr::Variable(v) => {
                let idx_1based = std::num::NonZeroUsize::new(usize::try_from(v.index.get()).ok()?)?;
                MorselIndexKeyTerm::Parameter(idx_1based)
            }
            other => {
                let val = literal(other)?;
                let same_kind = matches!(
                    (&val, affinity),
                    (
                        Value::Numeric(crate::numeric::Numeric::Integer(_)),
                        Affinity::Integer
                    ) | (
                        Value::Numeric(crate::numeric::Numeric::Float(_)),
                        Affinity::Real
                    ) | (Value::Text(_), Affinity::Text)
                );
                if !same_kind {
                    return None;
                }
                MorselIndexKeyTerm::Literal(val)
            }
        };
        eq_terms.push(term);
        key_info.push(KeyInfo {
            sort_order: idx_col.order,
            collation: CollationSeq::Binary,
            nulls_order: None,
        });
        col_affinities.push(affinity);
    }
    Some(MorselIndexSeek {
        index_root_page: idx.root_page,
        eq_terms,
        key_info,
        col_affinities,
    })
}

/// Extracts a secondary-index equality prefix seek for sorted rowid-list morsel execution.
/// `allow_search_seek` is `false` for unordered row-returning `Search::Seek` plans where the
/// planner may have eliminated an `ORDER BY` satisfied by the index order.
fn extract_index_seek(
    op: &Operation,
    table: &BTreeTable,
    allow_search_seek: bool,
) -> Option<MorselIndexSeek> {
    match op {
        Operation::Search(Search::Seek {
            index: Some(idx),
            seek_def,
        }) if allow_search_seek => extract_single_index_eq_seek(idx, seek_def, table),
        Operation::MultiIndexScan(multi)
            if matches!(multi.set_op, SetOperation::Intersection { .. }) =>
        {
            for branch in &multi.branches {
                if let (Some(idx), MultiIndexBranchAccess::Seek { seek_def }) =
                    (&branch.index, &branch.access)
                {
                    if let Some(seek) = extract_single_index_eq_seek(idx, seek_def, table) {
                        return Some(seek);
                    }
                }
            }
            None
        }
        _ => None,
    }
}

/// A one-table scan's ORDER BY as its workers sort (or bound with per-worker Top-N heaps under
/// `LIMIT`/`OFFSET`): each key a column of INTEGER, REAL, or TEXT affinity (or rowid) with BINARY
/// collation, including explicit `NULLS FIRST` / `NULLS LAST`. Single-table forward scans break
/// ties by ascending rowid inside the Top-N heap, matching serial VDBE exactly even when the
/// `ORDER BY` keys do not contain the rowid.
fn scan_order<'p>(
    plan: &'p SelectPlan,
    id: TableInternalId,
    table: &BTreeTable,
    outs: &mut Vec<&'p Expr>,
) -> Option<(Option<MorselRows>, Vec<KeyInfo>)> {
    if plan.order_by.is_empty() {
        return Some((None, Vec::new()));
    }
    let width = outs.len();
    let mut order = Vec::new();
    let mut key_info = Vec::new();
    for (expr, sort, nulls) in &plan.order_by {
        let expr: &'p Expr = expr;
        let column = match expr {
            Expr::Column {
                table: t, column, ..
            } if *t == id => Some(*column),
            Expr::RowId { table: t, .. } if *t == id => None,
            _ => return None,
        };
        let plain = match column {
            None => true,
            Some(column) => table.columns().get(column).is_some_and(|col| {
                matches!(
                    col.affinity(),
                    Affinity::Integer | Affinity::Real | Affinity::Text
                ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset)
            }),
        };
        if !plain {
            return None;
        }
        order.push((outs.len(), matches!(sort, SortOrder::Desc)));
        key_info.push(KeyInfo {
            sort_order: *sort,
            collation: CollationSeq::Binary,
            nulls_order: *nulls,
        });
        outs.push(expr);
    }
    Some((Some(MorselRows { order, width }), key_info))
}

/// The rowids a one-table scan reads (lane qs6-17): the whole table read forward (`(None, None)`), or a
/// forward search of the table b-tree by rowid between integer literals, its least and greatest
/// rowid (each bound taken inclusively: the morsels are cut from the leaves that hold them, and
/// the terms the search was made from decide each row). None: another access, the serial loop's.
fn scanned_rowids(op: &Operation) -> Option<(Option<i64>, Option<i64>)> {
    match op {
        // Forward only: a backward scan may stand for an ORDER BY ... DESC the planner removed,
        // and the morsels' rows come out in rowid order.
        Operation::Scan(Scan::BTreeTable {
            index: None,
            iter_dir: IterationDirection::Forwards,
        }) => Some((None, None)),
        Operation::Search(Search::Seek {
            index: None,
            seek_def,
        }) if seek_def.prefix.is_empty()
            && seek_def.skip == 0
            && seek_def.iter_dir == IterationDirection::Forwards =>
        {
            let bound = |key: &SeekKeyComponent<Expr>| -> Option<Option<i64>> {
                match key {
                    SeekKeyComponent::None => Some(None),
                    SeekKeyComponent::Expr(expr) => integer(expr).map(Some),
                    SeekKeyComponent::Row(_) | SeekKeyComponent::Null => None,
                }
            };
            let lower = bound(&seek_def.start.last_component)?;
            let upper = bound(&seek_def.end.last_component)?;
            // An empty range is the serial loop's: it reads nothing.
            if let (Some(lower), Some(upper)) = (lower, upper) {
                if lower > upper {
                    return None;
                }
            }
            Some((lower, upper))
        }
        _ => None,
    }
}

/// A forward search of the table b-tree by a rowid range (lane R11), as terms on the rowid's
/// alias column, which the serial loop reads its rows by: `alias >= x` or `alias > x` from its
/// start, `alias <= y` or `alias < y` from its end (an end `GT` stops past `y`), each bound an
/// integer literal or a bound parameter. The pipelines test each row's rowid by them, and read
/// only the rowids they admit (`morsel::rowid_range`). None: another search, the serial loop's.
///
/// [`Predicate::bind`] converts a bound value as SQLite converts it, and [`Predicate::holds`]
/// compares it, so each type answers as in SQLite 3.54.0 (its source, `vdbe.c` and
/// `wherecode.c`):
/// - The start, `OP_SeekGE` or `OP_SeekGT` on the table cursor: an integer seeks itself; a real,
///   the rowids at or past it (`sqlite3IntFloatCompare` moves the seek past the integer it
///   truncates to); text that reads as a number, that number (`applyNumericAffinity`); other text,
///   a blob and NULL, no row (`jump_to_p2`).
/// - The end, `OP_Gt` or `OP_Ge` of the rowid with it under NUMERIC affinity, `SQLITE_JUMPIFNULL`
///   (`sqlite3WhereCodeOneLoopStart`, case 3): an integer, a real and text that reads as a number
///   compare by value; other text and a blob are above every rowid, so none is past them; NULL,
///   no row.
fn rowid_bounds(seek_def: &SeekDef, alias: usize) -> Option<Vec<Predicate>> {
    if !seek_def.prefix.is_empty()
        || seek_def.skip != 0
        || seek_def.iter_dir != IterationDirection::Forwards
    {
        return None;
    }
    let mut terms = Vec::new();
    for (key, op) in [
        (
            &seek_def.start,
            match seek_def.start.op {
                SeekOp::GE { eq_only: false } => Some(CmpOp::Ge),
                SeekOp::GT => Some(CmpOp::Gt),
                _ => None,
            },
        ),
        (
            &seek_def.end,
            match seek_def.end.op {
                SeekOp::GT => Some(CmpOp::Le),
                SeekOp::GE { eq_only: false } => Some(CmpOp::Lt),
                _ => None,
            },
        ),
    ] {
        match &key.last_component {
            SeekKeyComponent::None => {}
            SeekKeyComponent::Expr(Expr::Variable(variable)) => {
                terms.push(Predicate::Parameter {
                    column: alias,
                    op: op?,
                    index: std::num::NonZeroUsize::new(
                        usize::try_from(variable.index.get()).ok()?,
                    )?,
                    affinity: Affinity::Numeric,
                });
            }
            SeekKeyComponent::Expr(expr) => terms.push(Predicate::Compare {
                column: alias,
                op: op?,
                value: Value::from_i64(integer(expr)?),
            }),
            SeekKeyComponent::Row(_) | SeekKeyComponent::Null => return None,
        }
    }
    Some(terms)
}

/// How a GROUP BY's groups come out (`MorselAggregateData::group_order`); none when the planner
/// states no order for a key, the serial loop's.
fn group_order(plan: &SelectPlan) -> Option<Vec<KeyInfo>> {
    let Some(group) = &plan.group_by else {
        return Some(Vec::new());
    };
    (0..group.exprs.len())
        .map(|key| {
            Some(KeyInfo {
                sort_order: *group.sort_order.get(key)?,
                collation: CollationSeq::Binary,
                nulls_order: *group.nulls_order.get(key)?,
            })
        })
        .collect()
}

/// A GROUP BY's HAVING terms as the hook's row loop tests them (lane qs6-17): each aggregate in
/// them rewritten to the register its value is loaded into, `first + i` for the plan's aggregate
/// `i`. Only terms over the aggregates and
/// constants qualify: a group key or a bare column read through a register would lose the
/// column's affinity in a comparison, which the serial loop applies. None: the statement is the
/// serial loop's; an empty list: no HAVING.
fn having_terms(plan: &SelectPlan, first: usize) -> Option<Vec<Expr>> {
    let Some(having) = plan.group_by.as_ref().and_then(|g| g.having.as_ref()) else {
        return Some(Vec::new());
    };
    let mut terms = Vec::new();
    for term in having {
        let mut term = term.clone();
        let mut fine = true;
        walk_expr_mut(
            &mut term,
            &mut |e: &mut Expr| -> crate::Result<WalkControl> {
                if let Some(at) = plan.aggregates.iter().position(|a| a.original_expr == *e) {
                    match first.checked_add(at) {
                        Some(reg) => *e = Expr::Register(reg),
                        None => fine = false,
                    }
                    return Ok(WalkControl::SkipChildren);
                }
                match e {
                    Expr::Column { .. }
                    | Expr::RowId { .. }
                    | Expr::Collate(..)
                    | Expr::Exists(..)
                    | Expr::InSelect { .. }
                    | Expr::Subquery(..)
                    | Expr::TriggerRegister(..)
                    | Expr::Register(..) => fine = false,
                    _ => {}
                }
                Ok(WalkControl::Continue)
            },
        )
        .ok()?;
        if !fine {
            return None;
        }
        terms.push(term);
    }
    Some(terms)
}

/// Lowers simple aggregate-comparison `HAVING` terms (where `having_terms` already mapped
/// aggregate `i` to `Expr::Register(first + i)`) into [`Predicate`]s evaluated inside
/// `morsel_rows` strictly before `result_top_n` selection and `OFFSET`.
fn lower_having_predicates(terms: &[Expr], first: usize, keys: usize) -> Option<Vec<Predicate>> {
    let mut out = Vec::with_capacity(terms.len());
    for term in terms {
        match term {
            Expr::IsNull(inner) => {
                let Expr::Register(reg) = inner.as_ref() else {
                    return None;
                };
                let col = keys.checked_add(reg.checked_sub(first)?)?;
                out.push(Predicate::IsNull { column: col });
            }
            Expr::NotNull(inner) => {
                let Expr::Register(reg) = inner.as_ref() else {
                    return None;
                };
                let col = keys.checked_add(reg.checked_sub(first)?)?;
                out.push(Predicate::NotNull { column: col });
            }
            Expr::Binary(left, op, right) => {
                let cmp = match op {
                    Operator::Less => CmpOp::Lt,
                    Operator::LessEquals => CmpOp::Le,
                    Operator::Equals => CmpOp::Eq,
                    Operator::NotEquals => CmpOp::Ne,
                    Operator::Greater => CmpOp::Gt,
                    Operator::GreaterEquals => CmpOp::Ge,
                    _ => return None,
                };
                let flipped = match cmp {
                    CmpOp::Lt => CmpOp::Gt,
                    CmpOp::Le => CmpOp::Ge,
                    CmpOp::Eq => CmpOp::Eq,
                    CmpOp::Ne => CmpOp::Ne,
                    CmpOp::Gt => CmpOp::Lt,
                    CmpOp::Ge => CmpOp::Le,
                };
                let (reg, eff_op, rhs) = match (left.as_ref(), right.as_ref()) {
                    (Expr::Register(r), other) => (*r, cmp, other),
                    (other, Expr::Register(r)) => (*r, flipped, other),
                    _ => return None,
                };
                let col = keys.checked_add(reg.checked_sub(first)?)?;
                if let Expr::Variable(var) = rhs {
                    let index =
                        std::num::NonZeroUsize::new(usize::try_from(var.index.get()).ok()?)?;
                    out.push(Predicate::Parameter {
                        column: col,
                        op: eff_op,
                        index,
                        affinity: Affinity::None,
                    });
                } else {
                    let value = literal(rhs)?;
                    if matches!(value, Value::Null) {
                        return None;
                    }
                    out.push(Predicate::Compare {
                        column: col,
                        op: eff_op,
                        value,
                    });
                }
            }
            _ => return None,
        }
    }
    Some(out)
}

/// The FILTER expressions of `agg_filters`, for [`body_reads`] (lane qs6-17).
fn filter_exprs<'p>(agg_filters: &[(usize, &'p Expr)]) -> Vec<&'p Expr> {
    agg_filters.iter().map(|(_, filter)| *filter).collect()
}

/// Emits the body's copy after the hook's row loop, where the serial loop never reaches: each
/// column of the table read from its register (the worker writes the row there), each filter
/// term jumping to `skip` when it fails, each output into its register, then `keep`.
fn emit_body(
    program: &mut ProgramBuilder,
    resolver: &Resolver,
    plan: &SelectPlan,
    looped: &BodyPlan,
    body: &MorselBody,
) -> crate::Result<()> {
    let overflow = || crate::LimboError::InternalError("register overflow".into());
    // When every output is a direct stored column/rowid read with no residual body terms (including
    // fused CTE PK-join plans whose probe table lives in the CTE's own `TableReferences`), emit
    // direct `Insn::Copy` instructions without resolving against the outer `plan.table_references`.
    if let Some(direct) = body.direct.as_deref() {
        program.preassign_label_to_next_insn(body.start);
        for (at, slot_opt) in direct.iter().enumerate() {
            let dst_reg = body.out_start.checked_add(at).ok_or_else(overflow)?;
            let src_reg = match slot_opt {
                None => body.rowid,
                Some(col) => body.columns_start.checked_add(*col).ok_or_else(overflow)?,
            };
            program.emit_insn(Insn::Copy {
                src_reg,
                dst_reg,
                extra_amount: 0,
            });
        }
        program.emit_insn(Insn::Noop);
        program.preassign_label_to_next_insn(body.keep);
        program.emit_insn(Insn::Noop);
        program.preassign_label_to_next_insn(body.skip);
        program.emit_insn(Insn::Noop);
        return Ok(());
    }
    let mut resolver = resolver.fork();
    resolver.enable_expr_to_reg_cache();
    let mut reads = Vec::new();
    let place = |id: TableInternalId| looped.places.iter().find(|p| p.id == id);
    for expr in looped
        .links_on
        .iter()
        .flatten()
        .chain(looped.on.iter())
        .chain(looped.filter.iter())
        .chain(looped.outs.iter())
        .chain(looped.agg_filters.iter().map(|(_, filter)| filter))
    {
        walk_expr(expr, &mut |e: &Expr| -> crate::Result<WalkControl> {
            match e {
                Expr::Column { table, column, .. } => {
                    if let Some(p) = place(*table) {
                        let reg = body
                            .columns_start
                            .checked_add(p.offset)
                            .and_then(|reg| reg.checked_add(*column))
                            .ok_or_else(overflow)?;
                        reads.push((e.clone(), reg));
                    }
                }
                Expr::RowId { table, .. } => {
                    if let Some(p) = place(*table) {
                        let reg = match p.rowid {
                            RowidAt::Own => body.rowid,
                            RowidAt::Column(column) => body
                                .columns_start
                                .checked_add(p.offset)
                                .and_then(|reg| reg.checked_add(column))
                                .ok_or_else(overflow)?,
                            RowidAt::Nowhere => {
                                return Err(crate::LimboError::InternalError(
                                    "the loop body reads a rowid its row lacks".into(),
                                ))
                            }
                        };
                        reads.push((e.clone(), reg));
                    }
                }
                _ => {}
            }
            Ok(WalkControl::Continue)
        })?;
    }
    for (expr, reg) in reads {
        resolver.cache_scalar_expr_reg(
            std::borrow::Cow::Owned(expr),
            reg,
            false,
            &plan.table_references,
        )?;
    }
    // A chain's links' ON code (lane qs6-14), each its own block: a row up to the link that
    // reaches the block's end matched there.
    for (terms, labels) in looped.links_on.iter().zip(&body.links_on) {
        let Some((from, pass)) = labels else {
            continue;
        };
        program.preassign_label_to_next_insn(*from);
        for term in terms {
            let passed = program.allocate_label();
            translate_condition_expr(
                program,
                &plan.table_references,
                term,
                ConditionMetadata {
                    jump_if_condition_is_true: false,
                    jump_target_when_true: passed,
                    jump_target_when_false: body.skip,
                    jump_target_when_null: body.skip,
                },
                &resolver,
            )?;
            program.preassign_label_to_next_insn(passed);
        }
        program.preassign_label_to_next_insn(*pass);
        program.emit_insn(Insn::Noop);
    }
    // An outer join's ON terms come first: a row that reaches `start` matched (lane qs6-12).
    if let Some(on) = body.on {
        program.preassign_label_to_next_insn(on);
    }
    for term in &looped.on {
        let passed = program.allocate_label();
        translate_condition_expr(
            program,
            &plan.table_references,
            term,
            ConditionMetadata {
                jump_if_condition_is_true: false,
                jump_target_when_true: passed,
                jump_target_when_false: body.skip,
                jump_target_when_null: body.skip,
            },
            &resolver,
        )?;
        program.preassign_label_to_next_insn(passed);
    }
    program.preassign_label_to_next_insn(body.start);
    for term in &looped.filter {
        let passed = program.allocate_label();
        translate_condition_expr(
            program,
            &plan.table_references,
            term,
            ConditionMetadata {
                jump_if_condition_is_true: false,
                jump_target_when_true: passed,
                jump_target_when_false: body.skip,
                jump_target_when_null: body.skip,
            },
            &resolver,
        )?;
        program.preassign_label_to_next_insn(passed);
    }
    for (at, expr) in looped.outs.iter().enumerate() {
        let reg = body
            .out_start
            .checked_add(at)
            .ok_or_else(|| crate::LimboError::InternalError("register overflow".into()))?;
        let filtered = looped
            .agg_filters
            .iter()
            .find(|(place, _)| *place == at)
            .map(|(_, filter)| *filter);
        let Some(filter) = filtered else {
            translate_expr(program, Some(&plan.table_references), expr, reg, &resolver)?;
            continue;
        };
        // An aggregate's FILTER (lane qs6-17): a row that fails it gives its input NULL.
        let passed = program.allocate_label();
        let failed = program.allocate_label();
        let done = program.allocate_label();
        translate_condition_expr(
            program,
            &plan.table_references,
            filter,
            ConditionMetadata {
                jump_if_condition_is_true: false,
                jump_target_when_true: passed,
                jump_target_when_false: failed,
                jump_target_when_null: failed,
            },
            &resolver,
        )?;
        program.preassign_label_to_next_insn(passed);
        translate_expr(program, Some(&plan.table_references), expr, reg, &resolver)?;
        program.emit_insn(Insn::Goto { target_pc: done });
        program.preassign_label_to_next_insn(failed);
        program.emit_insn(Insn::Null {
            dest: reg,
            dest_end: None,
        });
        program.preassign_label_to_next_insn(done);
    }
    // A label lands after the instruction emitted before it, wherever that one moves, and an
    // output that is a constant moves to the program's end (lane R4): `keep` is placed after a
    // Noop of the body's own, so it stays on the body's next one.
    program.emit_insn(Insn::Noop);
    program.preassign_label_to_next_insn(body.keep);
    program.emit_insn(Insn::Noop);
    program.preassign_label_to_next_insn(body.skip);
    program.emit_insn(Insn::Noop);
    Ok(())
}

/// A statement's LIMIT and OFFSET as the hook's row loop counts them (QT.6, lane qs6-6).
struct Window {
    limit: Option<i64>,
    offset: i64,
}

/// An integer literal, or the negation of one.
fn integer(expr: &Expr) -> Option<i64> {
    match expr {
        Expr::Literal(Literal::Numeric(text)) => text.parse::<i64>().ok(),
        Expr::Unary(UnaryOperator::Negative, inner) => match inner.as_ref() {
            Expr::Literal(Literal::Numeric(text)) => {
                text.parse::<i64>().ok().and_then(i64::checked_neg)
            }
            _ => None,
        },
        _ => None,
    }
}

/// The LIMIT and OFFSET when each is absent or an integer literal, read as SQLite reads them: a
/// negative LIMIT is none, a negative OFFSET is none. LIMIT 0 and any other expression decline
/// the hook; the serial loop answers them.
/// Whether the table the hook reads, at `root`, is declared `COLUMNAR`.
fn declared(plan: &SelectPlan, root: i64) -> bool {
    plan.table_references
        .joined_tables()
        .iter()
        .any(|t| matches!(&t.table, Table::BTree(b) if b.root_page == root && b.columnar))
}

/// Whether `plan` is a single-table `COLUMNAR` aggregate shape that `emit_morsel_hook` +
/// `columns_sql::aggregate` can actually answer from a column copy (independent of the chosen
/// `Operation`, which the optimizer is selecting right now).
pub(crate) fn column_copy_eligible(plan: &SelectPlan) -> bool {
    if !plain(plan, true) {
        return false;
    }
    let [joined] = plan.table_references.joined_tables() else {
        return false;
    };
    let Some(table) = stored(joined) else {
        return false;
    };
    if !table.columnar || !defaults(table).is_empty() {
        return false;
    }
    let columns = table.columns();
    let id = joined.internal_id;
    let rowid_col = rowid_alias(table);
    let column = |expr: &Expr| -> Option<usize> {
        let col_idx = match expr {
            Expr::Column {
                table: t, column, ..
            } if *t == id => *column,
            Expr::RowId { table: t, .. } if *t == id => rowid_col?,
            _ => return None,
        };
        let col = columns.get(col_idx)?;
        let plain = matches!(
            col.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text | Affinity::Blob | Affinity::None
        ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset);
        if plain {
            Some(col_idx)
        } else {
            None
        }
    };
    let compared = |expr: &Expr| -> Option<usize> {
        let col_idx = match expr {
            Expr::Column {
                table: t, column, ..
            } if *t == id => *column,
            Expr::RowId { table: t, .. } if *t == id => rowid_col?,
            _ => return None,
        };
        let col = columns.get(col_idx)?;
        if matches!(
            col.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text
        ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset)
        {
            Some(col_idx)
        } else {
            None
        }
    };
    let mut scratch_preds = Vec::new();
    for term in &plan.where_clause {
        if term.consumed {
            continue;
        }
        if !push_where_predicates(
            &term.expr,
            &column,
            &compared,
            table,
            &plan.table_references,
            &mut scratch_preds,
        ) {
            return false;
        }
    }
    let summed = |expr: &Expr| -> Option<usize> {
        let Expr::Column {
            table: t, column, ..
        } = expr
        else {
            return None;
        };
        let col = columns.get(*column)?;
        if *t == id && matches!(col.affinity(), Affinity::Integer | Affinity::Real) {
            Some(*column)
        } else {
            None
        }
    };
    let arm = |expr: &Expr| {
        summed(expr)
            .map(Arm::Column)
            .or_else(|| integer(expr).map(Arm::Integer))
    };
    let case = |expr: &Expr| -> Option<Case> {
        let Expr::Case {
            base: None,
            when_then_pairs,
            else_expr: Some(otherwise),
        } = expr
        else {
            return None;
        };
        let [(when, then)] = when_then_pairs.as_slice() else {
            return None;
        };
        let when = match summed(when) {
            Some(at) => When::Truthy(at),
            None => match predicate(when, &column, table)? {
                Predicate::Compare {
                    column,
                    op,
                    value: Value::Numeric(crate::numeric::Numeric::Integer(value)),
                } if columns
                    .get(column)
                    .is_some_and(|c| c.affinity() == Affinity::Integer) =>
                {
                    When::Compare { column, op, value }
                }
                _ => return None,
            },
        };
        Some(Case {
            when,
            then: arm(then)?,
            otherwise: arm(otherwise)?,
        })
    };
    outputs(plan, &column, &summed, &case).is_some()
}

/// Extracts constant-literal column filters from `where_clause` on `table` for evaluating real
/// columnar zone-map granule skipping at plan time. Unbound parameters and non-literal predicates
/// are omitted so the caller never guesses skipped granules.
pub(crate) fn columnar_zone_filters(
    table: &BTreeTable,
    table_id: TableInternalId,
    where_clause: &[crate::translate::plan::WhereTerm],
) -> Vec<crate::storage::versioned::columns::scan::Filter> {
    use crate::storage::versioned::columns::scan::{Cell, Filter, Op};
    let columns = table.columns();
    let rowid_col = rowid_alias(table);
    let column = |expr: &Expr| -> Option<usize> {
        let col_idx = match expr {
            Expr::Column {
                table: t, column, ..
            } if *t == table_id => *column,
            Expr::RowId { table: t, .. } if *t == table_id => rowid_col?,
            _ => return None,
        };
        let col = columns.get(col_idx)?;
        let plain = matches!(
            col.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text | Affinity::Blob | Affinity::None
        ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset);
        if plain {
            Some(col_idx)
        } else {
            None
        }
    };
    let mut preds = Vec::new();
    for term in where_clause {
        if term.consumed {
            continue;
        }
        push_literal_predicates(&term.expr, &column, table, &mut preds);
    }
    let mut out = Vec::new();
    for pred in preds {
        match pred {
            Predicate::Compare { column, op, value } => {
                let lit = match value {
                    Value::Null => Cell::Null,
                    Value::Numeric(crate::numeric::Numeric::Integer(i)) => Cell::Int(i),
                    Value::Numeric(crate::numeric::Numeric::Float(f)) => Cell::Real(f64::from(f)),
                    Value::Text(t) => Cell::Text(t.as_str().as_bytes().to_vec()),
                    Value::Blob(b) => Cell::Blob(b.to_vec()),
                };
                let op = match op {
                    CmpOp::Lt => Op::Lt,
                    CmpOp::Le => Op::Le,
                    CmpOp::Eq => Op::Eq,
                    CmpOp::Ne => Op::Ne,
                    CmpOp::Gt => Op::Gt,
                    CmpOp::Ge => Op::Ge,
                };
                out.push(Filter::Cmp {
                    col: column,
                    op,
                    lit,
                });
            }
            Predicate::IsNull { column } => out.push(Filter::IsNull(column)),
            Predicate::NotNull { column } => out.push(Filter::NotNull(column)),
            Predicate::Truthy { .. } | Predicate::Parameter { .. } => {}
        }
    }
    out
}

/// Whether `plan` scans a single B-tree table declared `COLUMNAR`.
fn has_columnar_single_table(plan: &SelectPlan) -> bool {
    matches!(
        plan.table_references.joined_tables(),
        [joined] if matches!(&joined.table, Table::BTree(b) if b.columnar)
    )
}

fn window(plan: &SelectPlan) -> Option<Window> {
    let limit = match plan.limit.as_deref() {
        None => None,
        Some(expr) => match integer(expr)? {
            0 => return None,
            n if n < 0 => None,
            n => Some(n),
        },
    };
    let offset = match plan.offset.as_deref() {
        None => 0,
        Some(expr) => integer(expr)?.max(0),
    };
    Some(Window { limit, offset })
}

/// Matches `strftime('%Y' | '%Y-%m' | '%Y-%m-%d', col [/ positive_int_lit], 'unixepoch')`
/// against an INTEGER column of `table`, returning `(column_idx, DateBucketSpec)`.
fn date_bucket_expr(
    expr: &Expr,
    column: &impl Fn(&Expr) -> Option<usize>,
    table: &BTreeTable,
) -> Option<(usize, DateBucketSpec)> {
    let Expr::FunctionCall {
        name,
        distinctness: None,
        args,
        filter_over,
        ..
    } = expr
    else {
        return None;
    };
    if filter_over.filter_clause.is_some()
        || filter_over.over_clause.is_some()
        || !name.as_str().eq_ignore_ascii_case("strftime")
    {
        return None;
    }
    let [fmt_expr, ts_expr, mod_expr] = args.as_slice() else {
        return None;
    };
    let Value::Text(fmt_text) = literal(fmt_expr)? else {
        return None;
    };
    let format = match fmt_text.as_str() {
        "%Y" => DateBucketFormat::Year,
        "%Y-%m" => DateBucketFormat::YearMonth,
        "%Y-%m-%d" => DateBucketFormat::YearMonthDay,
        _ => return None,
    };
    let Value::Text(mod_text) = literal(mod_expr)? else {
        return None;
    };
    if !mod_text.as_str().eq_ignore_ascii_case("unixepoch") {
        return None;
    }
    let (col_idx, divisor) = match ts_expr.as_ref() {
        Expr::Binary(lhs, Operator::Divide, rhs) => {
            let d = integer(rhs)?;
            if d <= 0 {
                return None;
            }
            (column(lhs)?, d)
        }
        other => (column(other)?, 1),
    };
    let col = table.columns().get(col_idx)?;
    if col.affinity() != Affinity::Integer {
        return None;
    }
    Some((col_idx, DateBucketSpec { format, divisor }))
}

/// Computes post-aggregation `result_order` mapping each `plan.order_by` expression to its slot in
/// the pipeline's `(group_by..., aggregates...)` row. Returns `None` if any `ORDER BY` term cannot
/// be evaluated over those slots under BINARY collation.
fn agg_result_order(
    plan: &SelectPlan,
    group_exprs: &[&Expr],
    result_map: &[usize],
) -> Option<Vec<(usize, KeyInfo)>> {
    if plan.order_by.is_empty() {
        return Some(Vec::new());
    }
    let mut out = Vec::new();
    let keys = group_exprs.len();
    for (expr, sort, nulls) in &plan.order_by {
        if matches!(expr.as_ref(), Expr::Collate(..)) {
            return None;
        }
        let slot = if let Some(at) = group_exprs.iter().position(|g| **g == **expr) {
            at
        } else if let Some(at) = plan
            .aggregates
            .iter()
            .position(|a| a.original_expr == **expr)
        {
            keys.checked_add(at)?
        } else {
            let rc_idx = plan.result_columns.iter().position(|r| r.expr == **expr)?;
            *result_map.get(rc_idx)?
        };
        out.push((
            slot,
            KeyInfo {
                sort_order: *sort,
                collation: CollationSeq::Binary,
                nulls_order: *nulls,
            },
        ));
    }
    Some(out)
}

/// Extracts a `LikeOperand` from a string literal or bound `?` parameter.
fn like_operand(expr: &Expr) -> Option<LikeOperand> {
    match expr {
        Expr::Literal(Literal::String(quoted)) => {
            let inner = quoted.strip_prefix('\'')?.strip_suffix('\'')?;
            Some(LikeOperand::Literal(inner.replace("''", "'")))
        }
        Expr::Variable(v) => Some(LikeOperand::Parameter(std::num::NonZeroUsize::new(
            usize::try_from(v.index.get()).ok()?,
        )?)),
        _ => None,
    }
}

/// Extracts a raw-scan `LikeFilter` from `col [NOT] LIKE <lit|param> [ESCAPE <lit|param>]`.
/// Rejects REAL-affinity LHS columns (which widen integers to `"1.0"` before casting to TEXT).
fn like_filter_expr(
    expr: &Expr,
    table_id: TableInternalId,
    table: &BTreeTable,
) -> Option<LikeFilter> {
    let Expr::Like {
        lhs,
        not,
        op: LikeOperator::Like,
        rhs,
        escape,
    } = expr
    else {
        return None;
    };
    let column = match lhs.as_ref() {
        Expr::Column {
            table: t, column, ..
        } if *t == table_id => *column,
        _ => return None,
    };
    let col = table.columns().get(column)?;
    if matches!(col.affinity(), Affinity::Real)
        || !matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset)
    {
        return None;
    }
    let pattern = like_operand(rhs)?;
    let escape = match escape {
        None => None,
        Some(esc) => Some(like_operand(esc)?),
    };
    Some(LikeFilter {
        column,
        pattern,
        escape,
        negated: *not,
    })
}

/// Extracts a simple top-level JSON field integer equality filter:
/// - SQLite: `json_extract(col, '$.key') = <int_lit_or_param>`
/// - PostgreSQL: `CAST(col->>'key' AS BIGINT/INT/INTEGER/INT8) = <int_lit_or_param>`
fn json_int_filter_expr(
    expr: &Expr,
    table_id: TableInternalId,
    table: &BTreeTable,
) -> Option<JsonIntFilter> {
    let Expr::Binary(left, Operator::Equals, right) = expr else {
        return None;
    };
    let simple_key = |k: &str| -> bool {
        !k.is_empty()
            && k.bytes()
                .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    };
    let extract_lhs = |e: &Expr| -> Option<(usize, String)> {
        match e {
            Expr::FunctionCall {
                name,
                args,
                filter_over,
                distinctness: None,
                order_by,
                within_group,
            } if name.as_str().eq_ignore_ascii_case("json_extract")
                && filter_over.filter_clause.is_none()
                && filter_over.over_clause.is_none()
                && order_by.is_empty()
                && within_group.is_empty() =>
            {
                let [col_e, path_e] = args.as_slice() else {
                    return None;
                };
                let Expr::Column {
                    table: t, column, ..
                } = col_e.as_ref()
                else {
                    return None;
                };
                if *t != table_id || *column >= table.columns().len() {
                    return None;
                }
                let Value::Text(path) = literal(path_e)? else {
                    return None;
                };
                let key = path.as_str().strip_prefix("$.")?;
                simple_key(key).then(|| (*column, key.to_owned()))
            }
            Expr::Cast {
                expr: inner,
                type_name: Some(ty),
            } => {
                let ty_upper = ty.name.trim().to_ascii_uppercase();
                if !matches!(
                    ty_upper.as_str(),
                    "BIGINT" | "INT" | "INTEGER" | "INT8" | "INT4"
                ) {
                    return None;
                }
                let Expr::Binary(col_e, Operator::ArrowRightShift, key_e) = inner.as_ref() else {
                    return None;
                };
                let Expr::Column {
                    table: t, column, ..
                } = col_e.as_ref()
                else {
                    return None;
                };
                if *t != table_id || *column >= table.columns().len() {
                    return None;
                }
                let Value::Text(key) = literal(key_e)? else {
                    return None;
                };
                simple_key(key.as_str()).then(|| (*column, key.as_str().to_owned()))
            }
            _ => None,
        }
    };
    let extract_target = |e: &Expr| -> Option<JsonIntTarget> {
        match e {
            Expr::Variable(v) => {
                let idx = std::num::NonZeroUsize::new(usize::try_from(v.index.get()).ok()?)?;
                Some(JsonIntTarget::Parameter(idx))
            }
            other => integer(other).map(JsonIntTarget::Literal),
        }
    };
    let ((column, key), target) = match (extract_lhs(left), extract_lhs(right)) {
        (Some(l), None) => (l, extract_target(right)?),
        (None, Some(r)) => (r, extract_target(left)?),
        _ => return None,
    };
    Some(JsonIntFilter {
        column,
        key,
        target,
    })
}

/// Extracts an uncorrelated `col IN (SELECT key_col FROM sub_table WHERE ...)` filter backed by a
/// single-table integer subquery into a [`MorselInSubquery`].
fn extract_in_subquery(
    expr: &Expr,
    plan: &SelectPlan,
    table_id: TableInternalId,
    table: &BTreeTable,
) -> Option<(MorselInSubquery, TableInternalId)> {
    let Expr::SubqueryResult {
        subquery_id,
        lhs: Some(lhs),
        not_in: false,
        query_type: amphora_engine_parser::ast::SubqueryType::In { .. },
    } = expr
    else {
        return None;
    };
    let Expr::Column {
        table: t,
        column: probe_col,
        ..
    } = lhs.as_ref()
    else {
        return None;
    };
    if *t != table_id {
        return None;
    }
    let probe_meta = table.columns().get(*probe_col)?;
    if probe_meta.affinity() != Affinity::Integer
        || !matches!(
            probe_meta.collation(),
            CollationSeq::Binary | CollationSeq::Unset
        )
    {
        return None;
    }
    let subq = plan
        .non_from_clause_subqueries
        .iter()
        .find(|s| s.internal_id == *subquery_id)?;
    if subq.correlated {
        return None;
    }
    let crate::translate::plan::SubqueryState::Unevaluated {
        plan: Some(sub_plan_box),
    } = &subq.state
    else {
        return None;
    };
    let crate::translate::plan::Plan::Select(sub_plan) = sub_plan_box.as_ref() else {
        return None;
    };
    if !sub_plan.aggregates.is_empty()
        || sub_plan.group_by.is_some()
        || sub_plan.window.is_some()
        || !sub_plan.non_from_clause_subqueries.is_empty()
        || sub_plan.limit.is_some()
        || sub_plan.offset.is_some()
        || sub_plan.contains_constant_false_condition
        || !sub_plan.values.is_empty()
    {
        return None;
    }
    let [sub_joined] = sub_plan.table_references.joined_tables() else {
        return None;
    };
    let sub_table = stored(sub_joined)?;
    let [rc] = sub_plan.result_columns.as_slice() else {
        return None;
    };
    let sub_id = sub_joined.internal_id;
    let sub_rowid = rowid_alias(sub_table);
    let key_col = match &rc.expr {
        Expr::Column {
            table: st, column, ..
        } if *st == sub_id => *column,
        Expr::RowId { table: st, .. } if *st == sub_id => sub_rowid?,
        _ => return None,
    };
    let sub_key_meta = sub_table.columns().get(key_col)?;
    if sub_key_meta.affinity() != Affinity::Integer
        || !matches!(
            sub_key_meta.collation(),
            CollationSeq::Binary | CollationSeq::Unset
        )
    {
        return None;
    }
    let sub_index_seek = match &sub_joined.op {
        Operation::Scan(Scan::BTreeTable {
            index: None,
            iter_dir: IterationDirection::Forwards,
        }) => None,
        other => Some(extract_index_seek(other, sub_table, true)?),
    };
    let sub_col = |e: &Expr| -> Option<usize> {
        let c = match e {
            Expr::Column {
                table: st, column, ..
            } if *st == sub_id => *column,
            Expr::RowId { table: st, .. } if *st == sub_id => sub_rowid?,
            _ => return None,
        };
        let meta = sub_table.columns().get(c)?;
        (matches!(
            meta.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text
        ) && matches!(meta.collation(), CollationSeq::Binary | CollationSeq::Unset))
        .then_some(c)
    };
    let mut sub_filter = Vec::new();
    let mut all_consumed = sub_index_seek.is_some();
    for term in &sub_plan.where_clause {
        if !term.consumed {
            all_consumed = false;
        }
        if !push_where_predicates(
            &term.expr,
            &sub_col,
            &sub_col,
            sub_table,
            &sub_plan.table_references,
            &mut sub_filter,
        ) {
            return None;
        }
    }
    let index_covers_filter = sub_index_seek.is_some()
        && all_consumed
        && sub_rowid == Some(key_col)
        && sub_filter.len() == sub_index_seek.as_ref().map_or(0, |s| s.eq_terms.len());
    Some((
        MorselInSubquery {
            probe_col: *probe_col,
            root_page: sub_table.root_page,
            columns: sub_table.columns().len(),
            rowid_alias: sub_rowid,
            defaults: defaults(sub_table),
            key_col,
            filter: sub_filter,
            index_seek: sub_index_seek,
            index_covers_filter,
        },
        *subquery_id,
    ))
}

/// Zero-copy raw-payload row scan shape (`TableRawRows`): handles plain column projections with
/// simple predicates, `LIKE`, top-level JSON integer equality, uncorrelated integer `IN`
/// subqueries, secondary-index equality seeks, and plain-column `ORDER BY` (`[LIMIT N [OFFSET M]]`),
/// decoding only referenced columns without running VDBE opcodes.
fn shape_raw_rows(plan: &SelectPlan, window: &Window) -> Option<MorselAggregateData> {
    let basic_rows = plan.aggregates.is_empty()
        && plan.group_by.is_none()
        && plan.result_columns.iter().all(|r| !r.contains_aggregates)
        && matches!(plan.distinctness, Distinctness::NonDistinct)
        && !plan.contains_constant_false_condition
        && matches!(
            plan.query_destination,
            QueryDestination::ResultRows
                | QueryDestination::CoroutineYield { .. }
                | QueryDestination::EphemeralTable {
                    rowid_mode: EphemeralRowidMode::Auto,
                    ..
                }
        )
        && plan.values.is_empty()
        && plan.window.is_none()
        && plan.simple_aggregate.is_none()
        && plan.table_references.outer_query_refs().is_empty();
    if !basic_rows {
        return None;
    }
    let [joined] = plan.table_references.joined_tables() else {
        return None;
    };
    let table = stored(joined)?;
    let allow_search_seek = !plan.order_by.is_empty() || plan.loop_order.is_empty();
    let (mut filter, index_seek) = match &joined.op {
        Operation::Scan(Scan::BTreeTable {
            index: None,
            iter_dir: IterationDirection::Forwards,
        }) => (Vec::new(), None),
        Operation::Search(Search::Seek {
            index: None,
            seek_def,
        }) => (rowid_bounds(seek_def, rowid_alias(table)?)?, None),
        other => (
            Vec::new(),
            Some(extract_index_seek(other, table, allow_search_seek)?),
        ),
    };
    let columns = table.columns();
    let id = joined.internal_id;
    let rowid_col = rowid_alias(table);
    let column = |expr: &Expr| -> Option<usize> {
        let col_idx = match expr {
            Expr::Column {
                table: t, column, ..
            } if *t == id => *column,
            Expr::RowId { table: t, .. } if *t == id => rowid_col?,
            _ => return None,
        };
        let col = columns.get(col_idx)?;
        let plain = matches!(
            col.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text | Affinity::Blob | Affinity::None
        ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset);
        if plain {
            Some(col_idx)
        } else {
            None
        }
    };
    let compared = |expr: &Expr| -> Option<usize> {
        let col_idx = match expr {
            Expr::Column {
                table: t, column, ..
            } if *t == id => *column,
            Expr::RowId { table: t, .. } if *t == id => rowid_col?,
            _ => return None,
        };
        let col = columns.get(col_idx)?;
        if matches!(
            col.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text
        ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset)
        {
            Some(col_idx)
        } else {
            None
        }
    };
    let indexed = index_seek.is_some();
    let mut like_filters = Vec::new();
    let mut json_int_filters = Vec::new();
    let mut in_subqueries = Vec::new();
    let mut matched_subq_ids = Vec::new();
    for term in &plan.where_clause {
        if term.consumed && !indexed {
            continue;
        }
        if let Some(lf) = like_filter_expr(&term.expr, id, table) {
            like_filters.push(lf);
            continue;
        }
        if let Some(jf) = json_int_filter_expr(&term.expr, id, table) {
            json_int_filters.push(jf);
            continue;
        }
        if let Some((in_sub, sid)) = extract_in_subquery(&term.expr, plan, id, table) {
            in_subqueries.push(in_sub);
            matched_subq_ids.push(sid);
            continue;
        }
        if !push_where_predicates(
            &term.expr,
            &column,
            &compared,
            table,
            &plan.table_references,
            &mut filter,
        ) {
            return None;
        }
    }
    // Every non-FROM subquery on the plan must be accounted for by `in_subqueries`.
    if plan
        .non_from_clause_subqueries
        .iter()
        .any(|s| !matched_subq_ids.contains(&s.internal_id))
    {
        return None;
    }
    // Never intercept bare single-table point lookups (`WHERE indexed_col = ?`) with no residual
    // filter or ORDER BY: serial B-tree point seeks run in ~2 us.
    if let Some(seek) = &index_seek {
        if plan.order_by.is_empty()
            && like_filters.is_empty()
            && json_int_filters.is_empty()
            && in_subqueries.is_empty()
            && filter.len() <= seek.eq_terms.len()
        {
            return None;
        }
    }
    if like_filters.is_empty()
        && json_int_filters.is_empty()
        && in_subqueries.is_empty()
        && !indexed
        && plan.order_by.is_empty()
    {
        return None;
    }
    let mut proj_cols = Vec::new();
    for rc in &plan.result_columns {
        proj_cols.push(column(&rc.expr)?);
    }
    let width = proj_cols.len();
    let mut order = Vec::new();
    let mut order_key_info = Vec::new();
    for (expr, sort, nulls) in &plan.order_by {
        let col_idx = compared(expr)?;
        let slot = match proj_cols.iter().position(|&c| c == col_idx) {
            Some(existing) => existing,
            None => {
                let pos = proj_cols.len();
                proj_cols.push(col_idx);
                pos
            }
        };
        order.push((slot, matches!(sort, SortOrder::Desc)));
        order_key_info.push(KeyInfo {
            sort_order: *sort,
            collation: CollationSeq::Binary,
            nulls_order: *nulls,
        });
    }
    let want = window
        .limit
        .map(|limit| limit.saturating_add(window.offset))
        .and_then(|w| u64::try_from(w).ok());
    Some(MorselAggregateData {
        root_page: table.root_page,
        columns: columns.len(),
        rowid_alias: rowid_col,
        reals: reals(table),
        defaults: defaults(table),
        rowid_range: (None, None),
        filter,
        group_by: Vec::new(),
        group_order: Vec::new(),
        aggregates: Vec::new(),
        result_map: Vec::new(),
        joins: Vec::new(),
        joined_rows: None,
        body: None,
        outer: None,
        date_buckets: Vec::new(),
        result_order: Vec::new(),
        result_top_n: None,
        having_filters: Vec::new(),
        raw_rows: Some(MorselRawRows {
            columns: proj_cols,
            like_filters,
            json_int_filters,
            in_subqueries,
            want,
            order,
            order_key_info,
            width,
        }),
        semi_anti: None,
        index_seek,
        columnar_only: false,
        coroutine_slot: None,
        target_pc_serial: crate::vdbe::BranchOffset::Placeholder,
    })
}

/// Unified 2-table integer equi-key semi-join (`EXISTS` / `JoinType::Semi`) or anti-join
/// (`LEFT JOIN ... WHERE inner_not_null_col IS NULL` / `JoinType::Anti` / `NOT EXISTS`) shape.
fn shape_semi_anti(plan: &SelectPlan, window: &Window) -> Option<MorselAggregateData> {
    if !plan.aggregates.is_empty()
        || plan.group_by.is_some()
        || !plan.result_columns.iter().all(|r| !r.contains_aggregates)
        || !matches!(plan.distinctness, Distinctness::NonDistinct)
        || plan.contains_constant_false_condition
        || !matches!(plan.query_destination, QueryDestination::ResultRows)
        || !plan.values.is_empty()
        || plan.window.is_some()
        || plan.simple_aggregate.is_some()
        || !plan.table_references.outer_query_refs().is_empty()
        || !plan.order_by.is_empty()
        || !plan.loop_order.is_empty()
    {
        return None;
    }
    // Path 1: single outer table + one correlated `EXISTS` / `NOT EXISTS` non-FROM subquery.
    if let ([outer_j], [subq]) = (
        plan.table_references.joined_tables(),
        plan.non_from_clause_subqueries.as_slice(),
    ) {
        if !subq.correlated
            || !matches!(
                subq.query_type,
                amphora_engine_parser::ast::SubqueryType::Exists { .. }
            )
        {
            return None;
        }
        let crate::translate::plan::SubqueryState::Unevaluated {
            plan: Some(sub_plan_box),
        } = &subq.state
        else {
            return None;
        };
        let crate::translate::plan::Plan::Select(sub_plan) = sub_plan_box.as_ref() else {
            return None;
        };
        if !sub_plan.aggregates.is_empty()
            || sub_plan.group_by.is_some()
            || sub_plan.window.is_some()
            || !sub_plan.non_from_clause_subqueries.is_empty()
            || sub_plan.contains_constant_false_condition
            || !sub_plan.values.is_empty()
            || sub_plan.offset.is_some()
        {
            return None;
        }
        let [inner_j] = sub_plan.table_references.joined_tables() else {
            return None;
        };
        let outer_table = stored(outer_j)?;
        let inner_table = stored(inner_j)?;
        let outer_id = outer_j.internal_id;
        let inner_id = inner_j.internal_id;
        let outer_rowid = rowid_alias(outer_table);
        let inner_rowid = rowid_alias(inner_table);
        let outer_col = |expr: &Expr| -> Option<usize> {
            let col_idx = match expr {
                Expr::Column {
                    table: t, column, ..
                } if *t == outer_id => *column,
                Expr::RowId { table: t, .. } if *t == outer_id => outer_rowid?,
                _ => return None,
            };
            let col = outer_table.columns().get(col_idx)?;
            (matches!(
                col.affinity(),
                Affinity::Integer
                    | Affinity::Real
                    | Affinity::Text
                    | Affinity::Blob
                    | Affinity::None
            ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset))
            .then_some(col_idx)
        };
        let outer_cmp = |expr: &Expr| -> Option<usize> {
            let col_idx = outer_col(expr)?;
            let col = outer_table.columns().get(col_idx)?;
            matches!(
                col.affinity(),
                Affinity::Integer | Affinity::Real | Affinity::Text
            )
            .then_some(col_idx)
        };
        let inner_col = |expr: &Expr| -> Option<usize> {
            let col_idx = match expr {
                Expr::Column {
                    table: t, column, ..
                } if *t == inner_id => *column,
                Expr::RowId { table: t, .. } if *t == inner_id => inner_rowid?,
                _ => return None,
            };
            let col = inner_table.columns().get(col_idx)?;
            (matches!(
                col.affinity(),
                Affinity::Integer | Affinity::Real | Affinity::Text
            ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset))
            .then_some(col_idx)
        };
        let mut proj_cols = Vec::with_capacity(plan.result_columns.len());
        for rc in &plan.result_columns {
            proj_cols.push(outer_col(&rc.expr)?);
        }
        let outer_index_seek = match &outer_j.op {
            Operation::Scan(Scan::BTreeTable {
                index: None,
                iter_dir: IterationDirection::Forwards,
            }) => None,
            other => Some(extract_index_seek(other, outer_table, true)?),
        };
        let mut is_anti_opt: Option<bool> = None;
        let mut outer_filter = Vec::new();
        let mut outer_all_consumed = outer_index_seek.is_some();
        for term in &plan.where_clause {
            match &term.expr {
                Expr::SubqueryResult {
                    subquery_id,
                    lhs: None,
                    not_in: false,
                    query_type: amphora_engine_parser::ast::SubqueryType::Exists { .. },
                } if *subquery_id == subq.internal_id => {
                    if is_anti_opt.is_some() {
                        return None;
                    }
                    is_anti_opt = Some(false);
                    continue;
                }
                Expr::Unary(UnaryOperator::Not, inner_e) => {
                    if let Expr::SubqueryResult {
                        subquery_id,
                        lhs: None,
                        not_in: false,
                        query_type: amphora_engine_parser::ast::SubqueryType::Exists { .. },
                    } = inner_e.as_ref()
                    {
                        if *subquery_id == subq.internal_id {
                            if is_anti_opt.is_some() {
                                return None;
                            }
                            is_anti_opt = Some(true);
                            continue;
                        }
                    }
                }
                _ => {}
            }
            let mut tmp = Vec::new();
            if push_where_predicates(
                &term.expr,
                &outer_col,
                &outer_cmp,
                outer_table,
                &plan.table_references,
                &mut tmp,
            ) {
                if !term.consumed {
                    outer_all_consumed = false;
                }
                outer_filter.extend(tmp);
            } else {
                return None;
            }
        }
        let is_anti = is_anti_opt?;
        let mut equi_pair: Option<(usize, usize)> = None;
        let mut inner_filter = Vec::new();
        for term in &sub_plan.where_clause {
            if let Expr::Binary(left, Operator::Equals, right) = &term.expr {
                let pair = match (
                    outer_col(left),
                    inner_col(right),
                    inner_col(left),
                    outer_col(right),
                ) {
                    (Some(oc), Some(ic), _, _) => Some((oc, ic)),
                    (_, _, Some(ic), Some(oc)) => Some((oc, ic)),
                    _ => None,
                };
                if let Some((oc, ic)) = pair {
                    let oa = outer_table.columns().get(oc)?.affinity();
                    let ia = inner_table.columns().get(ic)?.affinity();
                    if oa != Affinity::Integer || ia != Affinity::Integer || equi_pair.is_some() {
                        return None;
                    }
                    equi_pair = Some((oc, ic));
                    continue;
                }
            }
            let mut tmp = Vec::new();
            if push_where_predicates(
                &term.expr,
                &inner_col,
                &inner_col,
                inner_table,
                &sub_plan.table_references,
                &mut tmp,
            ) {
                inner_filter.extend(tmp);
            } else {
                return None;
            }
        }
        let (outer_key_col, inner_key_col) = equi_pair?;
        let outer_index_covering = outer_index_seek.is_some()
            && outer_all_consumed
            && outer_rowid == Some(outer_key_col)
            && proj_cols.as_slice() == [outer_key_col]
            && outer_filter.len() == outer_index_seek.as_ref().map_or(0, |s| s.eq_terms.len());
        let want = window
            .limit
            .map(|limit| limit.saturating_add(window.offset))
            .and_then(|w| u64::try_from(w).ok());
        return Some(MorselAggregateData {
            root_page: outer_table.root_page,
            columns: outer_table.columns().len(),
            rowid_alias: outer_rowid,
            reals: reals(outer_table),
            defaults: defaults(outer_table),
            rowid_range: (None, None),
            filter: outer_filter,
            group_by: Vec::new(),
            group_order: Vec::new(),
            aggregates: Vec::new(),
            result_map: Vec::new(),
            joins: Vec::new(),
            joined_rows: None,
            body: None,
            outer: None,
            date_buckets: Vec::new(),
            result_order: Vec::new(),
            result_top_n: None,
            having_filters: Vec::new(),
            raw_rows: None,
            semi_anti: Some(Box::new(MorselSemiAnti {
                is_anti,
                outer_key_col,
                columns: proj_cols,
                want,
                outer_index_covering,
                inner_root_page: inner_table.root_page,
                inner_columns: inner_table.columns().len(),
                inner_rowid_alias: inner_rowid,
                inner_reals: reals(inner_table),
                inner_defaults: defaults(inner_table),
                inner_key_col,
                inner_filter,
                inner_filter_seek: None,
                inner_fk_index: None,
            })),
            index_seek: outer_index_seek,
            columnar_only: false,
            coroutine_slot: None,
            target_pc_serial: crate::vdbe::BranchOffset::Placeholder,
        });
    }
    if !plan.non_from_clause_subqueries.is_empty() {
        return None;
    }
    let [outer_j, inner_j] = plan.table_references.joined_tables() else {
        return None;
    };
    let join_type = inner_j.join_info.as_ref().map(|j| &j.join_type)?;
    let (is_anti, need_null_witness) = match join_type {
        JoinType::Semi => (false, false),
        JoinType::Anti => (true, false),
        JoinType::LeftOuter => (true, true),
        _ => return None,
    };
    let outer_table = stored(outer_j)?;
    let inner_table = stored(inner_j)?;
    let outer_id = outer_j.internal_id;
    let inner_id = inner_j.internal_id;
    let outer_rowid = rowid_alias(outer_table);
    let inner_rowid = rowid_alias(inner_table);

    let outer_col = |expr: &Expr| -> Option<usize> {
        let col_idx = match expr {
            Expr::Column {
                table: t, column, ..
            } if *t == outer_id => *column,
            Expr::RowId { table: t, .. } if *t == outer_id => outer_rowid?,
            _ => return None,
        };
        let col = outer_table.columns().get(col_idx)?;
        (matches!(
            col.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text | Affinity::Blob | Affinity::None
        ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset))
        .then_some(col_idx)
    };
    let outer_cmp = |expr: &Expr| -> Option<usize> {
        let col_idx = outer_col(expr)?;
        let col = outer_table.columns().get(col_idx)?;
        matches!(
            col.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text
        )
        .then_some(col_idx)
    };
    let inner_col = |expr: &Expr| -> Option<usize> {
        let col_idx = match expr {
            Expr::Column {
                table: t, column, ..
            } if *t == inner_id => *column,
            Expr::RowId { table: t, .. } if *t == inner_id => inner_rowid?,
            _ => return None,
        };
        let col = inner_table.columns().get(col_idx)?;
        (matches!(
            col.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text
        ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset))
        .then_some(col_idx)
    };

    // All projected columns must come strictly from `outer`.
    let mut proj_cols = Vec::with_capacity(plan.result_columns.len());
    for rc in &plan.result_columns {
        proj_cols.push(outer_col(&rc.expr)?);
    }

    let outer_index_seek = match &outer_j.op {
        Operation::Scan(Scan::BTreeTable {
            index: None,
            iter_dir: IterationDirection::Forwards,
        }) => None,
        other => Some(extract_index_seek(other, outer_table, true)?),
    };

    let mut outer_filter = Vec::new();
    let mut inner_filter = Vec::new();
    let mut equi_pair: Option<(usize, usize)> = None;
    let mut saw_null_witness = !need_null_witness;
    let mut outer_all_consumed = outer_index_seek.is_some();

    for term in &plan.where_clause {
        if matches!(term.origin, WhereTermOrigin::TableFunction(_)) {
            return None;
        }
        let is_on = term.origin.is_outer_join();
        // Check `inner_not_null_col IS NULL` in WHERE for LEFT JOIN anti-join.
        if need_null_witness && !is_on {
            let null_col = match &term.expr {
                Expr::IsNull(inner_e) => inner_col(inner_e),
                Expr::Binary(inner_e, Operator::Is, null_e)
                    if matches!(null_e.as_ref(), Expr::Literal(Literal::Null)) =>
                {
                    inner_col(inner_e)
                }
                _ => None,
            };
            if let Some(c) = null_col {
                let col_meta = inner_table.columns().get(c)?;
                if col_meta.notnull() || inner_rowid == Some(c) {
                    saw_null_witness = true;
                    continue;
                }
                return None;
            }
        }
        // Check integer equi-join edge between outer and inner (must be ON term for LEFT JOIN).
        if let Expr::Binary(left, Operator::Equals, right) = &term.expr {
            let pair = match (
                outer_col(left),
                inner_col(right),
                inner_col(left),
                outer_col(right),
            ) {
                (Some(oc), Some(ic), _, _) => Some((oc, ic)),
                (_, _, Some(ic), Some(oc)) => Some((oc, ic)),
                _ => None,
            };
            if let Some((oc, ic)) = pair {
                if need_null_witness && !is_on {
                    return None;
                }
                let oa = outer_table.columns().get(oc)?.affinity();
                let ia = inner_table.columns().get(ic)?.affinity();
                if oa != Affinity::Integer || ia != Affinity::Integer || equi_pair.is_some() {
                    return None;
                }
                equi_pair = Some((oc, ic));
                continue;
            }
        }
        // Single-table predicate on outer (must NOT be ON term for LEFT JOIN).
        if !(need_null_witness && is_on) {
            let mut tmp = Vec::new();
            if push_where_predicates(
                &term.expr,
                &outer_col,
                &outer_cmp,
                outer_table,
                &plan.table_references,
                &mut tmp,
            ) {
                if !term.consumed {
                    outer_all_consumed = false;
                }
                outer_filter.extend(tmp);
                continue;
            }
        }
        // Single-table predicate on inner (must be ON term for LEFT JOIN, any term for Semi/Anti).
        if !need_null_witness || is_on {
            let mut tmp = Vec::new();
            if push_where_predicates(
                &term.expr,
                &inner_col,
                &inner_col,
                inner_table,
                &plan.table_references,
                &mut tmp,
            ) {
                inner_filter.extend(tmp);
                continue;
            }
        }
        return None;
    }

    let (outer_key_col, inner_key_col) = equi_pair?;
    if !saw_null_witness {
        return None;
    }
    let outer_index_covering = outer_index_seek.is_some()
        && outer_all_consumed
        && outer_rowid == Some(outer_key_col)
        && proj_cols.as_slice() == [outer_key_col]
        && outer_filter.len() == outer_index_seek.as_ref().map_or(0, |s| s.eq_terms.len());
    let want = window
        .limit
        .map(|limit| limit.saturating_add(window.offset))
        .and_then(|w| u64::try_from(w).ok());

    Some(MorselAggregateData {
        root_page: outer_table.root_page,
        columns: outer_table.columns().len(),
        rowid_alias: outer_rowid,
        reals: reals(outer_table),
        defaults: defaults(outer_table),
        rowid_range: (None, None),
        filter: outer_filter,
        group_by: Vec::new(),
        group_order: Vec::new(),
        aggregates: Vec::new(),
        result_map: Vec::new(),
        joins: Vec::new(),
        joined_rows: None,
        body: None,
        outer: None,
        date_buckets: Vec::new(),
        result_order: Vec::new(),
        result_top_n: None,
        having_filters: Vec::new(),
        raw_rows: None,
        semi_anti: Some(Box::new(MorselSemiAnti {
            is_anti,
            outer_key_col,
            columns: proj_cols,
            want,
            outer_index_covering,
            inner_root_page: inner_table.root_page,
            inner_columns: inner_table.columns().len(),
            inner_rowid_alias: inner_rowid,
            inner_reals: reals(inner_table),
            inner_defaults: defaults(inner_table),
            inner_key_col,
            inner_filter,
            inner_filter_seek: None,
            inner_fk_index: None,
        })),
        index_seek: outer_index_seek,
        columnar_only: false,
        coroutine_slot: None,
        target_pc_serial: crate::vdbe::BranchOffset::Placeholder,
    })
}

/// The simple shape: one table's filter, groups (including `SELECT DISTINCT` and zero-alloc
/// `strftime(..., 'unixepoch')` date buckets) and aggregates, with optional `ORDER BY` + `LIMIT`.
/// `count`: a whole table's COUNT(*) qualifies too ([`plain`]).
fn shape(plan: &SelectPlan, count: bool, window: &Window) -> Option<MorselAggregateData> {
    let is_distinct = matches!(plan.distinctness, Distinctness::Distinct { .. })
        && plan.aggregates.is_empty()
        && plan.group_by.is_none()
        && !plan.result_columns.is_empty()
        && plan.result_columns.iter().all(|r| !r.contains_aggregates)
        && plain_any_allow_distinct(plan, false);
    if !is_distinct && !plain_agg_ordered(plan, count) {
        return None;
    }
    let [joined] = plan.table_references.joined_tables() else {
        return None;
    };
    let table = stored(joined)?;
    let (mut filter, index_seek, columnar_only) = match &joined.op {
        Operation::Scan(Scan::BTreeTable { index: None, .. }) => (Vec::new(), None, false),
        Operation::Scan(Scan::BTreeTable {
            index: Some(idx), ..
        }) if idx.where_clause.is_none()
            && idx.index_method.is_none()
            && (plan.where_clause.is_empty()
                || (count
                    && !is_distinct
                    && matches!(plan.simple_aggregate, Some(SimpleAggregate::Count)))) =>
        {
            (Vec::new(), None, false)
        }
        Operation::Search(Search::Seek {
            index: None,
            seek_def,
        }) => (rowid_bounds(seek_def, rowid_alias(table)?)?, None, false),
        Operation::Search(Search::Seek {
            index: Some(idx),
            seek_def,
        }) if seek_def.skip > 0 && idx.where_clause.is_none() && idx.index_method.is_none() => {
            (Vec::new(), None, true)
        }
        other => (
            Vec::new(),
            Some(extract_index_seek(other, table, true)?),
            false,
        ),
    };
    let columns = table.columns();
    let id = joined.internal_id;
    let rowid_col = rowid_alias(table);
    // A column the hook reads: of this table, stored as written (including REAL, whose stored
    // integers widen via `MorselAggregateData::reals`), compared bytewise/numerically.
    let column = |expr: &Expr| -> Option<usize> {
        let col_idx = match expr {
            Expr::Column {
                table: t, column, ..
            } if *t == id => *column,
            Expr::RowId { table: t, .. } if *t == id => rowid_col?,
            _ => return None,
        };
        let col = columns.get(col_idx)?;
        let plain = matches!(
            col.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text | Affinity::Blob | Affinity::None
        ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset);
        if plain {
            Some(col_idx)
        } else {
            None
        }
    };
    // A column a bound parameter is compared with: INTEGER, REAL, or TEXT (lane R10), which the
    // copy and the morsels read as the serial loop does (`MorselAggregateData::reals`), compared
    // bytewise under BINARY collation.
    let compared = |expr: &Expr| -> Option<usize> {
        let col_idx = match expr {
            Expr::Column {
                table: t, column, ..
            } if *t == id => *column,
            Expr::RowId { table: t, .. } if *t == id => rowid_col?,
            _ => return None,
        };
        let col = columns.get(col_idx)?;
        if matches!(
            col.affinity(),
            Affinity::Integer | Affinity::Real | Affinity::Text
        ) && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset)
        {
            Some(col_idx)
        } else {
            None
        }
    };
    let keep_consumed = index_seek.is_some() || columnar_only;
    for term in &plan.where_clause {
        if term.consumed && !keep_consumed {
            continue;
        }
        if !push_where_predicates(
            &term.expr,
            &column,
            &compared,
            table,
            &plan.table_references,
            &mut filter,
        ) {
            return None;
        }
    }
    // A column SUM and AVG take: INTEGER or REAL (lane R11), each value read as the serial loop
    // reads it; a REAL met is the serial loop's under `RealSums::Serial`, which the copy and the
    // morsels hand back.
    let summed = |expr: &Expr| -> Option<usize> {
        let Expr::Column {
            table: t, column, ..
        } = expr
        else {
            return None;
        };
        let col = columns.get(*column)?;
        if *t == id && matches!(col.affinity(), Affinity::Integer | Affinity::Real) {
            Some(*column)
        } else {
            None
        }
    };
    // A SUM's CASE (lane C3): one WHEN, either a column SUM could take, by its truth, or an
    // INTEGER column against an integer literal; each result such a column or an integer literal.
    let arm = |expr: &Expr| {
        summed(expr)
            .map(Arm::Column)
            .or_else(|| integer(expr).map(Arm::Integer))
    };
    let case = |expr: &Expr| -> Option<Case> {
        let Expr::Case {
            base: None,
            when_then_pairs,
            else_expr: Some(otherwise),
        } = expr
        else {
            return None;
        };
        let [(when, then)] = when_then_pairs.as_slice() else {
            return None;
        };
        let when = match summed(when) {
            Some(at) => When::Truthy(at),
            None => match predicate(when, &column, table)? {
                Predicate::Compare {
                    column,
                    op,
                    value: Value::Numeric(crate::numeric::Numeric::Integer(value)),
                } if columns
                    .get(column)
                    .is_some_and(|c| c.affinity() == Affinity::Integer) =>
                {
                    When::Compare { column, op, value }
                }
                _ => return None,
            },
        };
        Some(Case {
            when,
            then: arm(then)?,
            otherwise: arm(otherwise)?,
        })
    };
    let mut date_buckets = Vec::new();
    let (group_by, aggregates, result_map, group_exprs): (
        Vec<usize>,
        Vec<Aggregate>,
        Vec<usize>,
        Vec<&Expr>,
    ) = if is_distinct {
        let mut gb = Vec::new();
        let mut rmap = Vec::new();
        let mut gexprs = Vec::new();
        for (slot, rc) in plan.result_columns.iter().enumerate() {
            if let Some(col_idx) = column(&rc.expr) {
                gb.push(col_idx);
            } else if let Some((col_idx, spec)) = date_bucket_expr(&rc.expr, &column, table) {
                gb.push(col_idx);
                date_buckets.push((slot, spec));
            } else {
                return None;
            }
            rmap.push(slot);
            gexprs.push(&rc.expr);
        }
        (gb, Vec::new(), rmap, gexprs)
    } else {
        let (gb, aggs, rmap, gexprs) =
            outputs_with_buckets(plan, &column, &summed, &case, table, &mut date_buckets)?;
        (gb, aggs, rmap, gexprs)
    };
    let result_order = agg_result_order(plan, &group_exprs, &result_map)?;
    let has_having = plan.group_by.as_ref().is_some_and(|g| g.having.is_some());
    let result_top_n = if !result_order.is_empty() && !has_having {
        window
            .limit
            .map(|lim| lim.saturating_add(window.offset))
            .and_then(|n| usize::try_from(n).ok())
    } else {
        None
    };
    Some(MorselAggregateData {
        root_page: table.root_page,
        columns: columns.len(),
        rowid_alias: rowid_col,
        reals: reals(table),
        defaults: defaults(table),
        rowid_range: (None, None),
        filter,
        group_by,
        group_order: Vec::new(),
        aggregates,
        result_map,
        joins: Vec::new(),
        joined_rows: None,
        body: None,
        outer: None,
        date_buckets,
        result_order,
        result_top_n,
        having_filters: Vec::new(),
        raw_rows: None,
        semi_anti: None,
        index_seek,
        columnar_only,
        coroutine_slot: None,
        target_pc_serial: crate::vdbe::BranchOffset::Placeholder,
    })
}

fn rowid_alias(table: &BTreeTable) -> Option<usize> {
    table.get_rowid_alias_column().map(|(at, _)| at)
}

/// The table's columns of REAL affinity ([`MorselAggregateData::reals`]).
fn reals(table: &BTreeTable) -> Vec<usize> {
    table
        .columns()
        .iter()
        .enumerate()
        .filter(|(_, c)| c.affinity() == Affinity::Real)
        .map(|(at, _)| at)
        .collect()
}

fn predicate(
    expr: &Expr,
    column: &impl Fn(&Expr) -> Option<usize>,
    table: &BTreeTable,
) -> Option<Predicate> {
    match expr {
        Expr::IsNull(inner) => Some(Predicate::IsNull {
            column: column(inner)?,
        }),
        Expr::NotNull(inner) => Some(Predicate::NotNull {
            column: column(inner)?,
        }),
        // `x IS NULL` and `x IS NOT NULL` as the parser may give them (lane qs6-10).
        Expr::Binary(inner, Operator::Is, null)
            if matches!(null.as_ref(), Expr::Literal(Literal::Null)) =>
        {
            Some(Predicate::IsNull {
                column: column(inner)?,
            })
        }
        Expr::Binary(inner, Operator::IsNot, null)
            if matches!(null.as_ref(), Expr::Literal(Literal::Null)) =>
        {
            Some(Predicate::NotNull {
                column: column(inner)?,
            })
        }
        Expr::Binary(left, op, right) => {
            let (at, op, value) = match (column(left), column(right)) {
                (Some(at), None) => (at, *op, literal(right)?),
                (None, Some(at)) => (at, flip(*op)?, literal(left)?),
                _ => return None,
            };
            let op = match op {
                Operator::Less => CmpOp::Lt,
                Operator::LessEquals => CmpOp::Le,
                Operator::Equals => CmpOp::Eq,
                Operator::NotEquals => CmpOp::Ne,
                Operator::Greater => CmpOp::Gt,
                Operator::GreaterEquals => CmpOp::Ge,
                _ => return None,
            };
            // A literal matching the column's numeric or text kind needs no conversion before
            // exact SQLite/PG value comparison (`int_real` handles mixed INTEGER/REAL operands).
            let affinity = table.columns().get(at)?.affinity();
            let same_kind = match &value {
                Value::Text(_) => affinity == Affinity::Text,
                Value::Numeric(
                    crate::numeric::Numeric::Integer(_) | crate::numeric::Numeric::Float(_),
                ) => matches!(affinity, Affinity::Integer | Affinity::Real),
                _ => false,
            };
            if same_kind {
                Some(Predicate::Compare {
                    column: at,
                    op,
                    value,
                })
            } else {
                None
            }
        }
        other => {
            let at = column(other)?;
            let affinity = table.columns().get(at)?.affinity();
            if matches!(affinity, Affinity::Integer | Affinity::Real) {
                Some(Predicate::Truthy { column: at })
            } else {
                None
            }
        }
    }
}

/// Pushes one or two literal predicates extracted from `expr` (handling `BETWEEN` in addition to
/// binary comparisons and `IS [NOT] NULL`). Returns `true` if `expr` was fully represented.
fn push_literal_predicates(
    expr: &Expr,
    column: &impl Fn(&Expr) -> Option<usize>,
    table: &BTreeTable,
    out: &mut Vec<Predicate>,
) -> bool {
    if let Some(p) = predicate(expr, column, table) {
        out.push(p);
        return true;
    }
    if let Expr::Between {
        lhs,
        not: false,
        start,
        end,
    } = expr
    {
        let ge = Expr::Binary(lhs.clone(), Operator::GreaterEquals, start.clone());
        let le = Expr::Binary(lhs.clone(), Operator::LessEquals, end.clone());
        if let (Some(lo), Some(hi)) = (predicate(&ge, column, table), predicate(&le, column, table))
        {
            out.push(lo);
            out.push(hi);
            return true;
        }
    }
    false
}

/// Pushes one or two predicates (literal or bound parameter) extracted from `expr`, including
/// `col BETWEEN start AND end`.
fn push_where_predicates(
    expr: &Expr,
    column: &impl Fn(&Expr) -> Option<usize>,
    compared: &impl Fn(&Expr) -> Option<usize>,
    table: &BTreeTable,
    refs: &crate::translate::plan::TableReferences,
    out: &mut Vec<Predicate>,
) -> bool {
    if let Some(p) = predicate(expr, column, table).or_else(|| parameter(expr, compared, refs)) {
        out.push(p);
        return true;
    }
    if let Expr::Between {
        lhs,
        not: false,
        start,
        end,
    } = expr
    {
        let ge = Expr::Binary(lhs.clone(), Operator::GreaterEquals, start.clone());
        let le = Expr::Binary(lhs.clone(), Operator::LessEquals, end.clone());
        let lo = predicate(&ge, column, table).or_else(|| parameter(&ge, compared, refs));
        let hi = predicate(&le, column, table).or_else(|| parameter(&le, compared, refs));
        if let (Some(lo), Some(hi)) = (lo, hi) {
            out.push(lo);
            out.push(hi);
            return true;
        }
    }
    false
}

/// `column op ?` (lane R9), or `? op column`, against an INTEGER, REAL, or TEXT column (lane R10):
/// the parameter's value is read when the statement runs and converted as the serial loop's
/// comparison converts it, by the comparison's affinity (SQLite's datatype3 section 4.2: NUMERIC
/// or TEXT applied to the parameter, which has no affinity), so a row passes exactly where the
/// serial loop's term holds.
fn parameter(
    expr: &Expr,
    column: &impl Fn(&Expr) -> Option<usize>,
    refs: &crate::translate::plan::TableReferences,
) -> Option<Predicate> {
    let Expr::Binary(left, op, right) = expr else {
        return None;
    };
    let (at, op, variable) = match (column(left), column(right), left.as_ref(), right.as_ref()) {
        (Some(at), None, _, Expr::Variable(v)) => (at, *op, v),
        (None, Some(at), Expr::Variable(v), _) => (at, flip(*op)?, v),
        _ => return None,
    };
    let op = match op {
        Operator::Less => CmpOp::Lt,
        Operator::LessEquals => CmpOp::Le,
        Operator::Equals => CmpOp::Eq,
        Operator::NotEquals => CmpOp::Ne,
        Operator::Greater => CmpOp::Gt,
        Operator::GreaterEquals => CmpOp::Ge,
        _ => return None,
    };
    let affinity = crate::translate::expr::comparison_affinity(
        left.as_ref(),
        right.as_ref(),
        Some(refs),
        None,
    );
    if !matches!(affinity, Affinity::Numeric | Affinity::Text) {
        return None;
    }
    let index = std::num::NonZeroUsize::new(usize::try_from(variable.index.get()).ok()?)?;
    Some(Predicate::Parameter {
        column: at,
        op,
        index,
        affinity,
    })
}

fn flip(op: Operator) -> Option<Operator> {
    Some(match op {
        Operator::Less => Operator::Greater,
        Operator::LessEquals => Operator::GreaterEquals,
        Operator::Greater => Operator::Less,
        Operator::GreaterEquals => Operator::LessEquals,
        Operator::Equals => Operator::Equals,
        Operator::NotEquals => Operator::NotEquals,
        _ => return None,
    })
}

/// An integer, floating-point, or text literal's value; NaN or anything else declines the hook.
fn literal(expr: &Expr) -> Option<Value> {
    match expr {
        Expr::Literal(Literal::Numeric(text)) => {
            if let Ok(i) = text.parse::<i64>() {
                return Some(Value::from_i64(i));
            }
            let f = text.parse::<f64>().ok()?;
            if f.is_nan() {
                None
            } else {
                Some(Value::from_f64(f))
            }
        }
        Expr::Unary(UnaryOperator::Positive, inner) => match inner.as_ref() {
            Expr::Literal(Literal::Numeric(_)) => literal(inner),
            _ => None,
        },
        Expr::Unary(UnaryOperator::Negative, inner) => match inner.as_ref() {
            Expr::Literal(Literal::Numeric(text)) => {
                if let Some(i) = text.parse::<i64>().ok().and_then(i64::checked_neg) {
                    return Some(Value::from_i64(i));
                }
                if let Ok(i) = format!("-{text}").parse::<i64>() {
                    return Some(Value::from_i64(i));
                }
                let f = text.parse::<f64>().ok().map(|v| -v)?;
                if f.is_nan() {
                    None
                } else {
                    Some(Value::from_f64(f))
                }
            }
            _ => None,
        },
        Expr::Literal(Literal::String(quoted)) => {
            let inner = quoted.strip_prefix('\'')?.strip_suffix('\'')?;
            Some(Value::build_text(inner.replace("''", "'")))
        }
        _ => None,
    }
}

/// Like [`plain`], additionally permitting post-aggregation `ORDER BY` + `LIMIT`/`OFFSET`
/// handled in `morsel_rows` (`agg_result_order`) and the hook's `LIMIT`/`OFFSET` instructions.
fn plain_agg_ordered(plan: &SelectPlan, count: bool) -> bool {
    !plan.aggregates.is_empty() && plain_any(plan, count)
}

/// The checks every shape shares: a top-level SELECT whose rows are its aggregates' groups, with
/// none of what the pipelines don't run (ORDER BY, LIMIT, DISTINCT, windows, subqueries).
/// `count`: a whole table's COUNT(*) (`SimpleAggregate::Count`) qualifies, for the column copies,
/// which count it from their granules (lane C3); declined, its serial loop's `Insn::Count` counts
/// the B-tree, as it does where the hook is the pager's morsels.
fn plain(plan: &SelectPlan, count: bool) -> bool {
    !plan.aggregates.is_empty()
        && plan.order_by.is_empty()
        && plan.limit.is_none()
        && plan.offset.is_none()
        && plain_any(plan, count)
}

/// The checks a join's rows take (QT.6): no aggregates and no GROUP BY, an ORDER BY allowed, a
/// LIMIT and OFFSET allowed (`shape_join` asks the order that makes them exact), and the rest as
/// [`plain`].
fn plain_rows(plan: &SelectPlan) -> bool {
    plan.aggregates.is_empty()
        && plan.group_by.is_none()
        && plan.result_columns.iter().all(|r| !r.contains_aggregates)
        && plain_any(plan, false)
}

/// Like [`plain_any`], allowing `Distinctness::Distinct` when handled as zero-aggregate grouping.
fn plain_any_allow_distinct(plan: &SelectPlan, count: bool) -> bool {
    let simple = match &plan.simple_aggregate {
        None => false,
        Some(SimpleAggregate::Count) => !count,
        Some(SimpleAggregate::MinMax(_)) => true,
    };
    let supported_dest = matches!(
        plan.query_destination,
        QueryDestination::ResultRows
            | QueryDestination::CoroutineYield { .. }
            | QueryDestination::EphemeralTable {
                rowid_mode: EphemeralRowidMode::Auto,
                ..
            }
    );
    !(plan.contains_constant_false_condition
        || !supported_dest
        || !plan.values.is_empty()
        || plan.window.is_some()
        || !plan.non_from_clause_subqueries.is_empty()
        || simple
        || !plan.table_references.outer_query_refs().is_empty())
}

/// What every shape refuses: DISTINCT, windows, subqueries, rows not returned, and a simple
/// aggregate's own fast path, but for a COUNT(*) `count` takes.
fn plain_any(plan: &SelectPlan, count: bool) -> bool {
    matches!(plan.distinctness, Distinctness::NonDistinct) && plain_any_allow_distinct(plan, count)
}

/// A rowid table whose rows the morsels read directly as stored: no generated columns, no array
/// columns, and no STRICT custom types or domains (whose DECODE, ENCODE, or `<` operators must run
/// through the VDBE pipeline). A row written before a column was added (`ALTER TABLE ADD COLUMN`)
/// reads that column's folded default ([`defaults`], lane qs6-17).
fn stored(joined: &JoinedTable) -> Option<&BTreeTable> {
    let Table::BTree(table) = &joined.table else {
        return None;
    };
    let table: &BTreeTable = table;
    // A STRICT table's column names one of SQLite's six datatypes or a custom type (SQLite's
    // STRICT tables, section 2: INT, INTEGER, REAL, TEXT, BLOB, ANY).
    let custom = |ty: &str| {
        !["INT", "INTEGER", "REAL", "TEXT", "BLOB", "ANY"]
            .iter()
            .any(|builtin| ty.eq_ignore_ascii_case(builtin))
    };
    if !table.has_rowid
        || table.root_page <= 1
        || table.has_virtual_columns()
        || table
            .columns()
            .iter()
            .any(|c| c.is_generated() || c.is_array() || (table.is_strict && custom(&c.ty_str)))
    {
        return None;
    }
    Some(table)
}

/// Each column's value in a row written before the column was added: its DEFAULT folded with its
/// affinity, as the serial loop's Column has it (`folded_default`), NULL where it has none or
/// doesn't fold. Empty when every one is NULL, the common table, so its scans pad nothing.
fn defaults(table: &BTreeTable) -> Vec<Value> {
    let folded = |c: &crate::schema::Column| {
        c.default
            .as_ref()
            .and_then(|d| crate::vdbe::builder::folded_default(d, c.affinity()))
    };
    if table.columns().iter().all(|c| folded(c).is_none()) {
        return Vec::new();
    }
    table
        .columns()
        .iter()
        .map(|c| folded(c).unwrap_or(Value::Null))
        .collect()
}

type BucketedOutputs<'p> = (Vec<usize>, Vec<Aggregate>, Vec<usize>, Vec<&'p Expr>);

/// Like [`outputs`], also recognizing `strftime(..., 'unixepoch')` date-bucket group keys and
/// returning the resolved group expression slices for post-aggregation `ORDER BY` mapping.
fn outputs_with_buckets<'p>(
    plan: &'p SelectPlan,
    column: &impl Fn(&Expr) -> Option<usize>,
    summed: &impl Fn(&Expr) -> Option<usize>,
    case: &impl Fn(&Expr) -> Option<Case>,
    table: &BTreeTable,
    date_buckets: &mut Vec<(usize, DateBucketSpec)>,
) -> Option<BucketedOutputs<'p>> {
    let mut group_by = Vec::new();
    let mut group_exprs: Vec<&'p Expr> = Vec::new();
    if let Some(group) = &plan.group_by {
        if group.having.is_some() && having_terms(plan, 0).is_none() {
            return None;
        }
        for (slot, expr) in group.exprs.iter().enumerate() {
            if let Some(col_idx) = column(expr) {
                group_by.push(col_idx);
            } else if let Some((col_idx, spec)) = date_bucket_expr(expr, column, table) {
                group_by.push(col_idx);
                date_buckets.push((slot, spec));
            } else {
                return None;
            }
            group_exprs.push(expr);
        }
    }
    let mut aggregates = Vec::new();
    for aggregate in &plan.aggregates {
        let is_distinct = matches!(aggregate.distinctness, Distinctness::Distinct { .. });
        if aggregate.filter_expr.is_some()
            || (is_distinct
                && (!matches!(aggregate.func, AggFunc::Count) || aggregate.args.len() != 1))
        {
            return None;
        }
        aggregates.push(match (&aggregate.func, aggregate.args.as_slice()) {
            (AggFunc::Count0, []) => Aggregate::CountStar,
            (AggFunc::Count, [arg]) => {
                if is_distinct {
                    Aggregate::CountDistinct(column(arg)?)
                } else {
                    Aggregate::Count(column(arg)?)
                }
            }
            (AggFunc::Sum, [arg]) => match summed(arg) {
                Some(at) => Aggregate::Sum(at),
                None => Aggregate::SumCase(case(arg)?),
            },
            (AggFunc::Avg, [arg]) => Aggregate::Avg(summed(arg)?),
            (AggFunc::Min, [arg]) => Aggregate::Min(column(arg)?),
            (AggFunc::Max, [arg]) => Aggregate::Max(column(arg)?),
            _ => return None,
        });
    }
    let mut result_map = Vec::new();
    for result in &plan.result_columns {
        let at = if !result.contains_aggregates {
            group_exprs
                .iter()
                .position(|g| **g == result.expr)
                .or_else(|| {
                    group_by
                        .iter()
                        .position(|g| Some(*g) == column(&result.expr))
                        .filter(|slot| !date_buckets.iter().any(|(b, _)| b == slot))
                })
        } else {
            None
        };
        let at = match at {
            Some(at) => at,
            None => {
                let found = plan
                    .aggregates
                    .iter()
                    .position(|a| a.original_expr == result.expr)?;
                group_by.len().checked_add(found)?
            }
        };
        result_map.push(at);
    }
    Some((group_by, aggregates, result_map, group_exprs))
}

/// The GROUP BY keys, the aggregates and each result column's place in the pipeline's row (the
/// keys, then the aggregates), the columns read through `column`, those SUM and AVG take
/// through `summed`, and a SUM's CASE through `case`.
fn outputs(
    plan: &SelectPlan,
    column: &impl Fn(&Expr) -> Option<usize>,
    summed: &impl Fn(&Expr) -> Option<usize>,
    case: &impl Fn(&Expr) -> Option<Case>,
) -> Option<(Vec<usize>, Vec<Aggregate>, Vec<usize>)> {
    let mut group_by = Vec::new();
    if let Some(group) = &plan.group_by {
        if group.having.is_some() {
            return None;
        }
        for expr in &group.exprs {
            group_by.push(column(expr)?);
        }
    }
    let mut aggregates = Vec::new();
    for aggregate in &plan.aggregates {
        if aggregate.filter_expr.is_some()
            || !matches!(aggregate.distinctness, Distinctness::NonDistinct)
        {
            return None;
        }
        aggregates.push(match (&aggregate.func, aggregate.args.as_slice()) {
            (AggFunc::Count0, []) => Aggregate::CountStar,
            (AggFunc::Count, [arg]) => Aggregate::Count(column(arg)?),
            (AggFunc::Sum, [arg]) => match summed(arg) {
                Some(at) => Aggregate::Sum(at),
                None => Aggregate::SumCase(case(arg)?),
            },
            (AggFunc::Avg, [arg]) => Aggregate::Avg(summed(arg)?),
            (AggFunc::Min, [arg]) => Aggregate::Min(column(arg)?),
            (AggFunc::Max, [arg]) => Aggregate::Max(column(arg)?),
            _ => return None,
        });
    }
    let mut result_map = Vec::new();
    for result in &plan.result_columns {
        let at = match group_by
            .iter()
            .position(|g| Some(*g) == column(&result.expr))
        {
            Some(at) if !result.contains_aggregates => at,
            _ => {
                let found = plan
                    .aggregates
                    .iter()
                    .position(|a| a.original_expr == result.expr)?;
                group_by.len().checked_add(found)?
            }
        };
        result_map.push(at);
    }
    Some((group_by, aggregates, result_map))
}

/// Whether the planner reads the table at `at` in the join order by a seek the hook may replace
/// with a hash link read whole (lane qs6-16, `Connection::set_parallel_searched_links`): a rowid
/// lookup or a seek in one of the table's indexes, past the first table (a seek there has no row
/// before it to key it). The hook tests every WHERE and ON term, consumed or not, on the joined
/// row, so the rows a seek would have skipped fail the very terms the seek was made from (a
/// partial index's rows too: the planner takes one only when the terms imply its condition). A
/// link is still keyed only by an equality of one affinity with a table before it, else the
/// hook declines (`next` finds no link). An IN-list seek is not taken.
fn searched_by_seek(op: &Operation, at: usize, searched_links: bool) -> bool {
    searched_links
        && at > 0
        && matches!(
            op,
            Operation::Search(Search::RowidEq { .. } | Search::Seek { .. })
        )
}

/// A join's probe with the aggregates over its rows, or its rows (QT.6): two or more rowid tables,
/// each joined inner and read whole, by a scan of its own rows or the planner's hash join (at least
/// one hash join; a seek in an index the statement builds from the table, an ephemeral one, reads
/// it whole as well). The hook's probe is the first table in the join order that no hash join
/// builds from; every other table is a link of a chain of hash tables (lane qs6-10), keyed by its
/// equalities with the tables before it in the chain (columns of INTEGER or TEXT affinity, one
/// affinity on both sides, BINARY collation), and taken in the join order among the tables such an
/// equality links to the chain. Every such equality is a key of the link that joins the later of
/// its two tables. The pipeline's row is the probe table's columns, then each link's.
///
/// A term a table's own `Predicate` holds is tested on that table's rows, before the probe or the
/// build. Every other term, and the outputs, are the loop body's copy (lane qs6-12), run per
/// joined row: any expression the serial loop takes over the tables' columns. Which joined row a
/// MIN, a MAX or a group's key values take on a tie (the serial loop's order of a probe row's
/// matches is its hash tables') cannot change the answer, since only an INTEGER and a REAL can
/// compare equal and differ: a REAL in such a place sends the statement to the serial loop.
/// Whether the first table of an inner aggregate join is accessed via a non-unique secondary index
/// range/equality scan (never a 1-row PK `RowidEq` or unique-index `eq_only` lookup) that can be
/// inverted into a small dimension build table while streaming the larger fact table in parallel.
fn non_unique_outer_seek(op: &Operation, at: usize, rows_mode: bool, searched_links: bool) -> bool {
    if !searched_links || rows_mode || at != 0 {
        return false;
    }
    match op {
        Operation::Search(Search::Seek {
            index: Some(idx),
            seek_def,
        }) => !(idx.unique && matches!(seek_def.start.op, SeekOp::GE { eq_only: true })),
        _ => false,
    }
}

/// Fuses a grouped single-table CTE/subquery joined on an `INTEGER PRIMARY KEY` dimension table
/// with bounded `ORDER BY <cte_col> LIMIT N` (`WITH t AS (SELECT fk, AGG(v) FROM fact WHERE ...
/// GROUP BY fk) SELECT dim.col, t.agg FROM t JOIN dim ON dim.pk = t.fk ORDER BY t.agg DESC LIMIT
/// N`) into a unified 1-link PK star-join [`MorselAggregateData`], enabling resident columnar
/// dense/radix aggregation + lazy Top-N PK lookup (`pk_star_join_aggregate_resident`) without
/// materializing all `G` CTE rows through VDBE.
fn shape_cte_pk_join<'p>(
    plan: &'p SelectPlan,
    resolver: &Resolver,
    window: &Window,
) -> Option<(MorselAggregateData, BodyPlan<'p>)> {
    if !matches!(plan.query_destination, QueryDestination::ResultRows)
        || plan.group_by.is_some()
        || !plan.aggregates.is_empty()
        || plan.window.is_some()
        || !matches!(plan.distinctness, Distinctness::NonDistinct)
        || !plan.non_from_clause_subqueries.is_empty()
        || plan.order_by.is_empty()
    {
        return None;
    }
    let lim = window.limit?;
    let top_n = usize::try_from(lim.saturating_add(window.offset)).ok()?;
    let [t0, t1] = plan.table_references.joined_tables() else {
        return None;
    };
    let is_inner = |jt: &JoinedTable| {
        matches!(
            jt.join_info.as_ref().map(|j| &j.join_type),
            None | Some(JoinType::Inner)
        )
    };
    if !is_inner(t0) || !is_inner(t1) {
        return None;
    }
    let (sub_jt, sub_tbl, dim_jt) = match (&t0.table, &t1.table) {
        (Table::FromClauseSubquery(sub), Table::BTree(_)) => (t0, sub, t1),
        (Table::BTree(_), Table::FromClauseSubquery(sub)) => (t1, sub, t0),
        _ => return None,
    };
    if sub_jt.database_id != crate::MAIN_DB_ID || dim_jt.database_id != crate::MAIN_DB_ID {
        return None;
    }
    let dim_bt = stored(dim_jt)?;
    let dim_pk = rowid_alias(dim_bt)?;
    if dim_bt.root_page <= 1 || !defaults(dim_bt).is_empty() {
        return None;
    }
    let crate::translate::plan::Plan::Select(sub_plan) = sub_tbl.plan.as_ref() else {
        return None;
    };
    if sub_plan.limit.is_some()
        || sub_plan.offset.is_some()
        || sub_plan.window.is_some()
        || !matches!(sub_plan.distinctness, Distinctness::NonDistinct)
        || !sub_plan.non_from_clause_subqueries.is_empty()
        || sub_plan
            .group_by
            .as_ref()
            .is_none_or(|g| g.having.is_some() || g.exprs.len() != 1)
    {
        return None;
    }
    let [fact_jt] = sub_plan.table_references.joined_tables() else {
        return None;
    };
    if fact_jt.database_id != crate::MAIN_DB_ID || fact_jt.internal_id == dim_jt.internal_id {
        return None;
    }
    let fact_bt = stored(fact_jt)?;
    if fact_bt.root_page <= 1
        || !defaults(fact_bt).is_empty()
        || (!fact_bt.columnar && resolver.table_has_skipping(fact_bt.root_page))
    {
        return None;
    }
    let sub_data = shape(
        sub_plan,
        false,
        &Window {
            limit: None,
            offset: 0,
        },
    )?;
    if sub_data.group_by.len() != 1
        || sub_data.aggregates.len() != 1
        || !sub_data.date_buckets.is_empty()
        || !sub_data.having_filters.is_empty()
        || !sub_data.defaults.is_empty()
    {
        return None;
    }
    let fact_gb_col = *sub_data.group_by.first()?;
    if fact_bt.columns().get(fact_gb_col)?.affinity() != Affinity::Integer {
        return None;
    }
    let sub_agg = *sub_data.aggregates.first()?;
    if !matches!(
        sub_agg,
        Aggregate::CountStar | Aggregate::Count(_) | Aggregate::Sum(_) | Aggregate::Avg(_)
    ) {
        return None;
    }
    let sub_gb_expr = sub_plan.group_by.as_ref()?.exprs.first()?;
    let sub_agg_arg_expr: Option<&'p Expr> = match sub_agg {
        Aggregate::CountStar => None,
        Aggregate::Count(_) | Aggregate::Sum(_) | Aggregate::Avg(_) => {
            let agg_def = sub_plan.aggregates.first()?;
            if agg_def.distinctness.is_distinct() || agg_def.args.len() != 1 {
                return None;
            }
            agg_def.args.first()
        }
        _ => return None,
    };

    // Map each subquery output column index to either group key (0) or the single aggregate (1).
    let sub_col_kind = |col_idx: usize| -> Option<usize> {
        let mapped = *sub_data.result_map.get(col_idx)?;
        if mapped <= 1 {
            Some(mapped)
        } else {
            None
        }
    };

    // Outer WHERE clause must contain ONLY the single equi-join `dim.pk = sub.<group_key>`.
    let is_dim_pk = |e: &Expr| match e {
        Expr::RowId { table, .. } => *table == dim_jt.internal_id,
        Expr::Column { table, column, .. } => *table == dim_jt.internal_id && *column == dim_pk,
        _ => false,
    };
    let is_sub_gk = |e: &Expr| match e {
        Expr::Column { table, column, .. } => {
            *table == sub_jt.internal_id && sub_col_kind(*column) == Some(0)
        }
        _ => false,
    };
    if plan.where_clause.len() != 1 {
        return None;
    }
    let join_term = plan.where_clause.first()?;
    let Expr::Binary(lhs, amphora_engine_parser::ast::Operator::Equals, rhs) = &join_term.expr
    else {
        return None;
    };
    if !((is_dim_pk(lhs) && is_sub_gk(rhs)) || (is_sub_gk(lhs) && is_dim_pk(rhs))) {
        return None;
    }

    // Collect distinct referenced dimension columns and map outer `result_columns`.
    let mut dim_exprs: Vec<&'p Expr> = Vec::new();
    let mut dim_col_ids: Vec<usize> = Vec::new();
    enum OuterSrc {
        GroupKey,
        DimSlot(usize),
        Agg,
    }
    let mut outer_srcs: Vec<OuterSrc> = Vec::with_capacity(plan.result_columns.len());
    for rc in &plan.result_columns {
        match &rc.expr {
            Expr::Column { table, column, .. } if *table == sub_jt.internal_id => {
                match sub_col_kind(*column)? {
                    0 => outer_srcs.push(OuterSrc::GroupKey),
                    1 => outer_srcs.push(OuterSrc::Agg),
                    _ => return None,
                }
            }
            Expr::Column { table, column, .. } if *table == dim_jt.internal_id => {
                let slot = if let Some(pos) = dim_col_ids.iter().position(|&c| c == *column) {
                    pos
                } else {
                    let pos = dim_col_ids.len();
                    dim_col_ids.push(*column);
                    dim_exprs.push(&rc.expr);
                    pos
                };
                outer_srcs.push(OuterSrc::DimSlot(slot));
            }
            Expr::RowId { table, .. } if *table == dim_jt.internal_id => {
                let slot = if let Some(pos) = dim_col_ids.iter().position(|&c| c == dim_pk) {
                    pos
                } else {
                    let pos = dim_col_ids.len();
                    dim_col_ids.push(dim_pk);
                    dim_exprs.push(&rc.expr);
                    pos
                };
                outer_srcs.push(OuterSrc::DimSlot(slot));
            }
            _ => return None,
        }
    }

    // Build `outs`: `[fact_gb_expr, dim_exprs..., optional sub_agg_arg_expr]`.
    let group_count = 1usize.checked_add(dim_exprs.len())?;
    let mut outs: Vec<&'p Expr> = Vec::with_capacity(group_count.saturating_add(1));
    outs.push(sub_gb_expr);
    outs.extend(dim_exprs.iter().copied());
    let mut no_real = Vec::new();
    let body_agg = match sub_agg {
        Aggregate::CountStar => Aggregate::CountStar,
        Aggregate::Count(_) => {
            outs.push(sub_agg_arg_expr?);
            Aggregate::Count(group_count)
        }
        Aggregate::Sum(_) => {
            outs.push(sub_agg_arg_expr?);
            no_real.push(group_count);
            Aggregate::Sum(group_count)
        }
        Aggregate::Avg(_) => {
            outs.push(sub_agg_arg_expr?);
            no_real.push(group_count);
            Aggregate::Avg(group_count)
        }
        _ => return None,
    };

    let group_by: Vec<usize> = (0..group_count).collect();
    let aggregates = vec![body_agg];
    let agg_pipeline_slot = group_count;
    let mut result_map = Vec::with_capacity(outer_srcs.len());
    for src in outer_srcs {
        match src {
            OuterSrc::GroupKey => result_map.push(0),
            OuterSrc::DimSlot(s) => result_map.push(1usize.checked_add(s)?),
            OuterSrc::Agg => result_map.push(agg_pipeline_slot),
        }
    }

    // Every outer `ORDER BY` expression must reference a CTE column (group key or aggregate) with
    // binary/unset collation so lazy Top-N PK probing is order-exact.
    let mut result_order = Vec::with_capacity(plan.order_by.len());
    for (expr, sort, nulls) in &plan.order_by {
        let Expr::Column { table, column, .. } = expr.as_ref() else {
            return None;
        };
        if *table != sub_jt.internal_id {
            return None;
        }
        let slot = match sub_col_kind(*column)? {
            0 => 0,
            1 => agg_pipeline_slot,
            _ => return None,
        };
        result_order.push((
            slot,
            KeyInfo {
                sort_order: *sort,
                collation: CollationSeq::Binary,
                nulls_order: *nulls,
            },
        ));
    }

    let fact_cols = fact_bt.columns().len();
    let dim_cols = dim_bt.columns().len();
    let width = fact_cols.checked_add(dim_cols)?;
    let places = vec![
        BodyTable {
            id: fact_jt.internal_id,
            table: fact_bt,
            offset: 0,
            rowid: RowidAt::Own,
        },
        BodyTable {
            id: dim_jt.internal_id,
            table: dim_bt,
            offset: fact_cols,
            rowid: RowidAt::Column(dim_pk),
        },
    ];
    for (at, expr) in outs.iter().enumerate() {
        if no_real.contains(&at) {
            body_reads_numeric(&[*expr], &places, true)?;
        } else {
            body_reads(&[*expr], &places)?;
        }
    }

    let rowid_range = if sub_data.rowid_range != (None, None) {
        sub_data.rowid_range
    } else {
        (Some(i64::MIN), None)
    };
    let joins = vec![MorselJoinData {
        root_page: dim_bt.root_page,
        columns: dim_cols,
        rowid_alias: Some(dim_pk),
        defaults: Vec::new(),
        rowid_range: (None, None),
        filter: Vec::new(),
        probe_key: vec![fact_gb_col],
        build_key: vec![dim_pk],
        keeps: MorselKeeps::default(),
        searched: true,
    }];
    let data = MorselAggregateData {
        root_page: fact_bt.root_page,
        columns: fact_cols,
        rowid_alias: rowid_alias(fact_bt),
        reals: reals(fact_bt),
        defaults: Vec::new(),
        rowid_range,
        filter: sub_data.filter,
        group_by: group_by.clone(),
        group_order: Vec::new(),
        aggregates: aggregates.clone(),
        result_map: result_map.clone(),
        joins,
        joined_rows: None,
        body: None,
        outer: None,
        date_buckets: Vec::new(),
        result_order: result_order.clone(),
        result_top_n: Some(top_n),
        having_filters: Vec::new(),
        raw_rows: None,
        semi_anti: None,
        index_seek: None,
        columnar_only: false,
        coroutine_slot: None,
        target_pc_serial: crate::vdbe::BranchOffset::Placeholder,
    };
    let looped = BodyPlan {
        table: fact_bt,
        places,
        width,
        on: Vec::new(),
        links_on: Vec::new(),
        filter: Vec::new(),
        outs,
        group_by,
        aggregates,
        no_real,
        result_map,
        agg_filters: Vec::new(),
        rowid_range,
        sorted: None,
        order_key_info: Vec::new(),
        result_order,
        result_top_n: Some(top_n),
        index_seek: None,
        rows: false,
    };
    Some((data, looped))
}

fn shape_join<'p>(
    plan: &'p SelectPlan,
    probe: crate::OuterJoinProbe,
    searched_links: bool,
    window: &Window,
) -> Option<(MorselAggregateData, BodyPlan<'p>)> {
    // A join with no aggregates returns its rows (QT.6): the workers' runs merge in order.
    let rows_mode = plan.aggregates.is_empty();
    let joined = plan.table_references.joined_tables();
    if joined.len() < 2 {
        return None;
    }
    if joined.len() >= 3 && !plan.table_references.predicate_transfer().is_empty() {
        return None;
    }
    if !(if rows_mode {
        plain_rows(plan)
    } else if joined.len() == 2 {
        plain_agg_ordered(plan, false)
    } else {
        plain(plan, false)
    }) {
        return None;
    }
    let mut built = Vec::new();
    // The tables the planner reads by a seek, links read whole (lane qs6-16).
    let mut searched = Vec::new();
    let mut tables: Vec<&BTreeTable> = Vec::new();
    // Each table's rowid range, `(None, None)` where it is read whole (lane qs6-17).
    let mut ranges: Vec<(Option<i64>, Option<i64>)> = Vec::new();
    let mut param_rowid_filters: Vec<Vec<Predicate>> = Vec::new();
    // An outer join (lane qs6-12): its table and which rows it keeps that match nothing.
    let mut outer: Option<(usize, MorselOuter)> = None;
    let join_pos = |at: usize| -> usize {
        plan.join_order
            .iter()
            .position(|m| m.original_idx == at)
            .unwrap_or(at)
    };
    for (at, table) in joined.iter().enumerate() {
        let kind = match table.join_info.as_ref().map(|j| &j.join_type) {
            None | Some(JoinType::Inner) => None,
            Some(JoinType::LeftOuter) => Some(MorselOuter::Left),
            Some(JoinType::FullOuter) => Some(MorselOuter::Full),
            Some(_) => return None,
        };
        if let Some(kind) = kind {
            if outer.is_some() {
                return None;
            }
            outer = Some((at, kind));
        }
        let bt = stored(table)?;
        let pos = join_pos(at);
        let mut seek_preds = Vec::new();
        match &table.op {
            Operation::Scan(Scan::BTreeTable { index: None, .. }) => {}
            Operation::Scan(Scan::BTreeTable {
                index: Some(idx), ..
            }) if !rows_mode
                && outer.is_none()
                && idx.where_clause.is_none()
                && idx.index_method.is_none() => {}
            // A forward search by a rowid range between literals reads the leaves that hold it
            // (lane qs6-17); every term is tested on the joined row, the range's among them.
            op if scanned_rowids(op).is_some() => {}
            // Parameterized primary-key range seek on the driving inner-join aggregate table
            // (e.g. `WHERE i.id BETWEEN ? AND ?` on a PK star join) binds `rowid_range` at runtime.
            Operation::Search(Search::Seek {
                index: None,
                seek_def,
            }) if outer.is_none() && !rows_mode => {
                seek_preds = rowid_bounds(seek_def, rowid_alias(bt)?)?;
            }
            // A seek in an index the statement builds from the whole table reads it whole too.
            Operation::Search(Search::Seek {
                index: Some(index), ..
            }) if index.ephemeral => {}
            // An outer join's hash join keeps the build rows that match nothing (LEFT), and the
            // probe rows too (FULL); the probe is the table the join pads with NULLs. A sort-merge
            // join (QT.5 step 4, lane qs5-21) stays serial for now: its probe merges forward from
            // the previous probe row's run, which a worker's morsel would start over.
            Operation::HashJoin(op)
                if op.probe_table_idx != op.build_table_idx
                    && op.method == crate::translate::plan::HashJoinMethod::Hash
                    && matches!(
                        (&op.join_type, kind),
                        (HashJoinType::Inner, None)
                            | (HashJoinType::LeftOuter, Some(MorselOuter::Left))
                            | (HashJoinType::FullOuter, Some(MorselOuter::Full))
                    ) =>
            {
                built.push(op.build_table_idx)
            }
            op if searched_by_seek(op, pos, searched_links) => searched.push(at),
            op if joined.len() == 2
                && non_unique_outer_seek(op, pos, rows_mode, searched_links) => {}
            _ => return None,
        }
        tables.push(bt);
        ranges.push(scanned_rowids(&table.op).unwrap_or((None, None)));
        param_rowid_filters.push(seek_preds);
    }
    // A range's leaves drop the rows it leaves out before the join, right only where each would
    // fail a term of an inner join; in an outer join the range is read whole, and the terms decide
    // (a kept table's row outside an ON term's range is still kept).
    if outer.is_some() {
        ranges.fill((None, None));
    }
    // An outer join of two tables (lane qs6-12): the probe is the table the join pads, the
    // other the build, whatever loop the planner chose (it makes no FULL hash join); the hook keys
    // its hash table by the ON equalities. Under a LIMIT or OFFSET (lane qs6-13) its rows are cut
    // as an inner join's are, only when the ORDER BY holds every table's INTEGER PRIMARY KEY
    // (below): a padded row's NULL key still tells it apart, since a probe row is padded at most
    // once and a build row too, so the order is the serial loop's to the row.
    // The table an outer join pads with NULLs: the probe of two tables', the last link of more.
    let padded_at = outer.map(|(at, _)| at);
    let mut inverted_inner = false;
    let (mut probe_at, outer) = match outer {
        None => {
            if built.is_empty() && searched.is_empty() {
                return None;
            }
            (
                (0..tables.len()).find(|at| !built.contains(at) && !searched.contains(at))?,
                None,
            )
        }
        Some((at, kind)) if tables.len() == 2 => {
            // Probing the kept table instead is the chain's (lane qs6-15).
            if built.contains(&at) || probe == crate::OuterJoinProbe::Kept {
                return None;
            }
            (at, Some(kind))
        }
        // A LEFT join among more tables (lane qs6-13): the padded table is the chain's last link,
        // probed per joined row of the others; the probe is one of the tables it keeps.
        Some((at, MorselOuter::Left)) => {
            let probe = (0..tables.len())
                .find(|t| *t != at && !built.contains(t) && !searched.contains(t))
                .or_else(|| (0..tables.len()).find(|t| *t != at && !searched.contains(t)))?;
            (probe, Some(MorselOuter::LeftLink))
        }
        Some(_) => return None,
    };

    // A column the hook reads: its table's place in the join order, and its own place.
    let side = |expr: &Expr| -> Option<(usize, usize)> {
        let (id, column) = match expr {
            Expr::Column {
                table: t, column, ..
            } => (*t, Some(*column)),
            Expr::RowId { table: t, .. } => (*t, None),
            _ => return None,
        };
        let at = joined.iter().position(|t| t.internal_id == id)?;
        let table = tables.get(at)?;
        // A table's rowid is its INTEGER PRIMARY KEY column, where it has one (lane qs6-6).
        let column = match column {
            Some(column) => column,
            None => rowid_alias(table)?,
        };
        let col = table.columns().get(column)?;
        let plain = matches!(col.affinity(), Affinity::Integer | Affinity::Text)
            && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset);
        if plain {
            Some((at, column))
        } else {
            None
        }
    };
    let affinity = |(at, column): (usize, usize)| {
        tables
            .get(at)
            .and_then(|t| t.columns().get(column))
            .map(|c| c.affinity())
    };
    // Every term, consumed or not (one the planner made into a hash join's key still holds of
    // every row the join reads): an equality of two tables' columns, a filter on one table, or
    // a term the loop body tests on the joined row.
    let mut edges: Vec<((usize, usize), (usize, usize))> = Vec::new();
    let mut filters: Vec<Vec<Predicate>> = param_rowid_filters;
    let mut residual: Vec<&Expr> = Vec::new();
    let mut on_terms: Vec<&Expr> = Vec::new();
    for term in &plan.where_clause {
        if matches!(term.origin, WhereTermOrigin::TableFunction(_)) {
            return None;
        }
        // An outer join's ON terms decide which rows match; its WHERE terms test the joined row,
        // matched or padded (lane qs6-12). Only an ON equality keys an outer join.
        let on_term = outer.is_some() && term.origin.is_outer_join();
        if let Expr::Binary(left, Operator::Equals, right) = &term.expr {
            if let (Some(l), Some(r)) = (side(left), side(right)) {
                // Keys of one affinity compare with no conversion, as a hash table does; an
                // equality of two kinds is the body's to test.
                // An outer join's ON equality with its padded table keys that link; every other
                // equality with it (a WHERE term, or an ON term between the tables it keeps) is
                // the body's to test (lanes qs6-12 and qs6-13).
                let keys = padded_at.is_none_or(|p| on_term == (l.0 == p || r.0 == p));
                if l.0 != r.0 && affinity(l)? == affinity(r)? && keys {
                    edges.push((l, r));
                    continue;
                }
            }
        }
        // A table's own term is tested on its rows when that drops no row the join keeps: in a
        // LEFT join, an ON term on the probe (a probe row failing it matches nothing, and the
        // probe's unmatched rows don't appear) and a WHERE term on the build (a build row failing
        // it fails it padded too); in a FULL join, none.
        let can_push = |at: usize| match outer {
            None => true,
            Some(MorselOuter::Left | MorselOuter::LeftLink) => {
                padded_at.is_some_and(|padded| on_term == (at == padded))
            }
            Some(_) => false,
        };
        let pushed = (0..tables.len()).find_map(|at| {
            if !can_push(at) {
                return None;
            }
            let on = |expr: &Expr| side(expr).filter(|&(t, _)| t == at).map(|(_, c)| c);
            let table: &BTreeTable = tables.get(at)?;
            let mut preds = Vec::new();
            push_where_predicates(
                &term.expr,
                &on,
                &on,
                table,
                &plan.table_references,
                &mut preds,
            )
            .then_some((at, preds))
        });
        match pushed {
            Some((at, found)) => filters.get_mut(at)?.extend(found),
            None if on_term => on_terms.push(&term.expr),
            None => residual.push(&term.expr),
        }
    }
    // For an inner 2-table nested-loop index-searched aggregate join (`built.is_empty()`),
    // orient the probe on the foreign-key / unfiltered fact side and build the hash table on the
    // primary-key / filtered dimension side (e.g., build `owners WHERE region = ?`, probe `items`).
    if outer.is_none() && !rows_mode && built.is_empty() && tables.len() == 2 && !edges.is_empty() {
        let score = |at: usize| -> (bool, bool, usize) {
            let alias = tables.get(at).and_then(|t| rowid_alias(t));
            let joined_on_pk = alias.is_some_and(|pk| {
                edges
                    .iter()
                    .any(|&(l, r)| (l.0 == at && l.1 == pk) || (r.0 == at && r.1 == pk))
            });
            let unfiltered = filters.get(at).is_some_and(Vec::is_empty);
            (!joined_on_pk, unfiltered, at)
        };
        let best_probe = if score(1) > score(0) { 1 } else { 0 };
        if best_probe != probe_at {
            probe_at = best_probe;
            inverted_inner = true;
        }
    }
    // The chain: each table's place in the joined row once it is joined.
    let mut offsets: Vec<Option<usize>> = tables.iter().map(|_| None).collect();
    *offsets.get_mut(probe_at)? = Some(0);
    let probe_table: &BTreeTable = tables.get(probe_at)?;
    let mut width = probe_table.columns().len();
    let mut joins = Vec::new();
    while joins.len().saturating_add(1) < tables.len() {
        let joined_place = |at: usize| offsets.get(at).copied().flatten();
        // The next link: the first table in the join order an equality links to the chain; none
        // is a cross product, which the hook declines.
        // A LEFT join's padded table among more (lane qs6-13) links last.
        let last = joins.len().saturating_add(2) == tables.len();
        let next = (0..tables.len()).find(|at| {
            joined_place(*at).is_none()
                && (outer != Some(MorselOuter::LeftLink) || last || Some(*at) != padded_at)
                && edges.iter().any(|(l, r)| {
                    (l.0 == *at && joined_place(r.0).is_some())
                        || (r.0 == *at && joined_place(l.0).is_some())
                })
        })?;
        let mut probe_key = Vec::new();
        let mut build_key = Vec::new();
        for (l, r) in &edges {
            let (other, own) = if l.0 == next {
                (r, l)
            } else if r.0 == next {
                (l, r)
            } else {
                continue;
            };
            let Some(base) = joined_place(other.0) else {
                continue;
            };
            probe_key.push(base.checked_add(other.1)?);
            build_key.push(own.1);
        }
        let table: &BTreeTable = tables.get(next)?;
        *offsets.get_mut(next)? = Some(width);
        width = width.checked_add(table.columns().len())?;
        joins.push(MorselJoinData {
            root_page: table.root_page,
            columns: table.columns().len(),
            rowid_alias: rowid_alias(table),
            defaults: defaults(table),
            rowid_range: *ranges.get(next)?,
            filter: std::mem::take(filters.get_mut(next)?),
            probe_key,
            build_key,
            keeps: MorselKeeps::default(),
            searched: !inverted_inner && searched.contains(&next),
        });
    }
    // The body's row: each table's columns at its place in the chain, the probe's rowid its own,
    // a link's its INTEGER PRIMARY KEY (lane qs6-12).
    let mut places = Vec::new();
    for (at, table) in joined.iter().enumerate() {
        let own: &BTreeTable = tables.get(at)?;
        places.push(BodyTable {
            id: table.internal_id,
            table: own,
            offset: offsets.get(at).copied().flatten()?,
            rowid: if at == probe_at {
                RowidAt::Own
            } else {
                rowid_alias(own).map_or(RowidAt::Nowhere, RowidAt::Column)
            },
        });
    }
    let (
        BodyOutputs {
            outs,
            group_by,
            aggregates,
            sums,
            result_map,
            agg_filters,
        },
        no_real,
        joined_rows,
        order_key_info,
    ) = join_outputs(plan, &tables, &side)?;
    let result_order = if rows_mode {
        Vec::new()
    } else {
        let group_exprs: Vec<&Expr> = plan
            .group_by
            .as_ref()
            .map(|g| g.exprs.iter().collect())
            .unwrap_or_default();
        agg_result_order(plan, &group_exprs, &result_map)?
    };
    let has_having = plan.group_by.as_ref().is_some_and(|g| g.having.is_some());
    let result_top_n = if !rows_mode && !result_order.is_empty() && !has_having {
        window
            .limit
            .map(|lim| lim.saturating_add(window.offset))
            .and_then(|n| usize::try_from(n).ok())
    } else {
        None
    };
    body_reads(&on_terms, &places)?;
    body_reads(&residual, &places)?;
    // Allow REAL columns in SUM/AVG/TOTAL inputs (exact Shewchuk summation is order-independent
    // under RealSums::Exact, while RealSums::Serial falls back via `no_real`), keeping strict
    // `body_reads` for GROUP BY keys, MIN, MAX, and non-aggregate outputs.
    for (at, expr) in outs.iter().enumerate() {
        if sums.contains(&at) {
            body_reads_numeric(&[*expr], &places, true)?;
        } else {
            body_reads(&[*expr], &places)?;
        }
    }
    body_reads(&filter_exprs(&agg_filters), &places)?;
    let data = MorselAggregateData {
        root_page: probe_table.root_page,
        columns: probe_table.columns().len(),
        rowid_alias: rowid_alias(probe_table),
        reals: reals(probe_table),
        defaults: defaults(probe_table),
        rowid_range: *ranges.get(probe_at)?,
        filter: std::mem::take(filters.get_mut(probe_at)?),
        group_by: group_by.clone(),
        group_order: Vec::new(),
        aggregates: aggregates.clone(),
        result_map: result_map.clone(),
        joins,
        joined_rows,
        body: None,
        outer,
        date_buckets: Vec::new(),
        result_order,
        result_top_n,
        having_filters: Vec::new(),
        raw_rows: None,
        semi_anti: None,
        index_seek: None,
        columnar_only: false,
        coroutine_slot: None,
        target_pc_serial: crate::vdbe::BranchOffset::Placeholder,
    };
    let looped = BodyPlan {
        table: probe_table,
        places,
        width,
        on: on_terms,
        links_on: Vec::new(),
        filter: residual,
        outs,
        group_by,
        aggregates,
        no_real,
        result_map,
        agg_filters,
        rowid_range: (None, None),
        sorted: None,
        order_key_info,
        result_order: Vec::new(),
        result_top_n: None,
        index_seek: None,
        rows: rows_mode,
    };
    Some((data, looped))
}

type JoinOutputsResult<'p> = (
    BodyOutputs<'p>,
    Vec<usize>,
    Option<MorselRows>,
    Vec<KeyInfo>,
);

/// A join's outputs (QT.6): the body's, the ORDER BY keys after the result columns when it
/// returns rows; the places where a REAL sends the statement to the serial loop (where a REAL
/// could tie with an INTEGER and differ: a SUM's input, a group's key values, a MIN's or a MAX's
/// input); and how its rows come out. `side` places a column in the join: its table's place in
/// `tables` and its own.
fn join_outputs<'p>(
    plan: &'p SelectPlan,
    tables: &[&BTreeTable],
    side: &dyn Fn(&Expr) -> Option<(usize, usize)>,
) -> Option<JoinOutputsResult<'p>> {
    let rows_mode = plan.aggregates.is_empty();
    let mut outputs = body_outputs(plan, rows_mode)?;
    let mut no_real = outputs.sums.clone();
    no_real.extend(outputs.group_by.iter().copied());
    for aggregate in &outputs.aggregates {
        if let Aggregate::Min(at) | Aggregate::Max(at) = aggregate {
            no_real.push(*at);
        }
    }
    if !rows_mode {
        return Some((outputs, no_real, None, Vec::new()));
    }
    // The workers don't run the planner's loops, so an ORDER BY those give is the hook's to sort by.
    let order_by = if plan.order_by.is_empty() {
        &plan.loop_order
    } else {
        &plan.order_by
    };
    // A LIMIT or OFFSET cuts rows in order, so the hook takes one only when its rows' order is
    // the serial loop's to the row: the ORDER BY keys hold every table's INTEGER PRIMARY KEY,
    // which tell every joined row apart (QT.6, lanes qs6-6 and qs6-10), a padded row's NULL keys
    // too, since an outer join pads a row of the tables it keeps at most once (lane qs6-13).
    if plan.limit.is_some() || plan.offset.is_some() {
        let ordered = (0..tables.len()).all(|at| {
            tables
                .get(at)
                .and_then(|table| rowid_alias(table))
                .is_some_and(|alias| {
                    order_by
                        .iter()
                        .any(|(expr, _, _)| side(expr) == Some((at, alias)))
                })
        });
        if !ordered {
            return None;
        }
    }
    // The ORDER BY keys follow the result columns among the outputs, preserving explicit
    // `NULLS FIRST` / `NULLS LAST` via `order_key_info`.
    let width = outputs.outs.len();
    let mut order = Vec::new();
    let mut key_info = Vec::new();
    for (expr, sort, nulls) in order_by {
        side(expr)?;
        order.push((outputs.outs.len(), matches!(sort, SortOrder::Desc)));
        key_info.push(KeyInfo {
            sort_order: *sort,
            collation: CollationSeq::Binary,
            nulls_order: *nulls,
        });
        outputs.outs.push(expr);
    }
    Some((
        outputs,
        no_real,
        Some(MorselRows { order, width }),
        key_info,
    ))
}

/// A column a join's hook reads (QT.6): its table's place in the FROM clause and its own place,
/// a rowid read as its table's INTEGER PRIMARY KEY column; only a column of INTEGER or TEXT
/// affinity and BINARY collation.
fn join_side(
    joined: &[JoinedTable],
    tables: &[&BTreeTable],
    expr: &Expr,
) -> Option<(usize, usize)> {
    let (id, column) = match expr {
        Expr::Column {
            table: t, column, ..
        } => (*t, Some(*column)),
        Expr::RowId { table: t, .. } => (*t, None),
        _ => return None,
    };
    let at = joined.iter().position(|t| t.internal_id == id)?;
    let table = tables.get(at)?;
    let column = match column {
        Some(column) => column,
        None => rowid_alias(table)?,
    };
    let col = table.columns().get(column)?;
    let plain = matches!(col.affinity(), Affinity::Integer | Affinity::Text)
        && matches!(col.collation(), CollationSeq::Binary | CollationSeq::Unset);
    if plain {
        Some((at, column))
    } else {
        None
    }
}

/// The last place in the FROM clause among the tables `expr` reads (0 when it reads none); none
/// when it reads a table the join doesn't hold.
fn reach(joined: &[JoinedTable], expr: &Expr) -> Option<usize> {
    let mut last = 0usize;
    let mut known = true;
    walk_expr(expr, &mut |e: &Expr| -> crate::Result<WalkControl> {
        if let Expr::Column { table, .. } | Expr::RowId { table, .. } = e {
            match joined.iter().position(|t| t.internal_id == *table) {
                Some(at) => last = last.max(at),
                None => known = false,
            }
        }
        Ok(WalkControl::Continue)
    })
    .ok()?;
    if known {
        Some(last)
    } else {
        None
    }
}

/// Joins of three or more tables with a RIGHT or FULL JOIN among them, or with more than one outer
/// join (lane qs6-14, T-QT.6.24 and T-QT.6.25; [`MorselOuter::Chain`]), with their aggregates or
/// their rows. The tables are joined in the FROM clause's order, as SQL states the joins: the
/// probe is the first, each other a link keyed by its own ON equalities with the tables before it
/// (columns of one affinity), what it keeps the join's (LEFT the left rows, RIGHT the right rows,
/// FULL both). Each table is a rowid table read whole (a scan, the planner's hash join, or a seek
/// in an index the statement builds from it).
///
/// Where each term runs:
/// - a link's own ON term over its table alone filters its build rows, unless the link keeps its
///   right rows (those that fail it still appear, padded); any other ON term of the link runs in
///   its ON code (`MorselBody::links_on`), over the row up to the link, and decides whether a
///   match passed. An ON term reading a table after its link declines the hook.
/// - a WHERE term acts where it can't change the joined rows a link sees: at the probe or an
///   inner link with no link after it that keeps its right rows (such a link's padded rows skip
///   the earlier tests, and every row reaching it marks its build rows whatever the WHERE terms
///   later say). There a term over one table filters that table's rows and an equality with an
///   earlier table keys an inner link; every other WHERE term runs over the whole joined row.
/// - a link with no key is a cross product, which the hook declines.
///
/// With the switch at [`crate::OuterJoinProbe::Kept`] (lane qs6-15) it takes a LEFT or FULL JOIN
/// of two tables too: the left table probes, and its rows no match passed are padded during the
/// walk (a FULL join's right rows that nothing matched still come from the link's bitmap).
fn shape_chain(
    plan: &SelectPlan,
    probe: crate::OuterJoinProbe,
    searched_links: bool,
) -> Option<(MorselAggregateData, BodyPlan<'_>)> {
    let rows_mode = plan.aggregates.is_empty();
    if !(if rows_mode {
        plain_rows(plan)
    } else {
        plain(plan, false)
    }) {
        return None;
    }
    let joined = plan.table_references.joined_tables();
    let mut keeps = Vec::new();
    let mut tables: Vec<&BTreeTable> = Vec::new();
    // Each table's rowid range, `(None, None)` where it is read whole (lane qs6-17).
    let mut ranges: Vec<(Option<i64>, Option<i64>)> = Vec::new();
    // The tables the planner reads by a seek, links read whole (lane qs6-16).
    let mut searched = Vec::new();
    for (at, table) in joined.iter().enumerate() {
        let kept = match table.join_info.as_ref().map(|j| &j.join_type) {
            None | Some(JoinType::Inner) => MorselKeeps::default(),
            Some(JoinType::LeftOuter) => MorselKeeps {
                left: true,
                right: false,
            },
            Some(JoinType::RightOuter) => MorselKeeps {
                left: false,
                right: true,
            },
            Some(JoinType::FullOuter) => MorselKeeps {
                left: true,
                right: true,
            },
            Some(_) => return None,
        };
        // The first table joins nothing: it is the probe.
        if (at == 0 && kept != MorselKeeps::default())
            || table.join_info.as_ref().is_some_and(|j| j.lateral)
        {
            return None;
        }
        let pos = plan
            .join_order
            .iter()
            .position(|m| m.original_idx == at)
            .unwrap_or(at);
        match &table.op {
            Operation::Scan(Scan::BTreeTable { index: None, .. }) => {}
            Operation::HashJoin(op)
                if op.method == crate::translate::plan::HashJoinMethod::Hash => {}
            // As in `shape_join` (lane qs6-17).
            op if scanned_rowids(op).is_some() => {}
            Operation::Search(Search::Seek {
                index: Some(index), ..
            }) if index.ephemeral => {}
            op if searched_by_seek(op, pos, searched_links) => searched.push(at),
            _ => return None,
        }
        keeps.push(kept);
        tables.push(stored(table)?);
        ranges.push(scanned_rowids(&table.op).unwrap_or((None, None)));
    }
    // As in `shape_join`: in an outer join a range is read whole.
    if keeps.iter().any(|kept| *kept != MorselKeeps::default()) {
        ranges.fill((None, None));
    }
    // Only what the other join shapes don't take: two or more outer joins, or a RIGHT or FULL
    // JOIN among three or more tables; and a LEFT or FULL JOIN of two tables when the switch
    // says its kept table probes (lane qs6-15).
    let outer = keeps.iter().filter(|k| k.left || k.right).count();
    let right = keeps.iter().any(|k| k.right);
    let two_kept = probe == crate::OuterJoinProbe::Kept
        && tables.len() == 2
        && keeps.get(1).is_some_and(|k| k.left);
    if !(outer >= 2 || (right && tables.len() > 2) || two_kept) {
        return None;
    }
    let last_right = keeps.iter().rposition(|k| k.right);
    // Where a WHERE term may act: the probe or an inner link, with no link after it that keeps
    // its right rows.
    let where_at = |at: usize| {
        keeps.get(at).is_some_and(|k| !k.left && !k.right)
            && last_right.is_none_or(|last| at > last)
    };
    let side = |expr: &Expr| join_side(joined, &tables, expr);
    let affinity = |(at, column): (usize, usize)| {
        tables
            .get(at)
            .and_then(|t| t.columns().get(column))
            .map(|c| c.affinity())
    };
    // (the later table's column, the earlier table's) for each key.
    let mut edges: Vec<((usize, usize), (usize, usize))> = Vec::new();
    let mut filters: Vec<Vec<Predicate>> = tables.iter().map(|_| Vec::new()).collect();
    let mut links_on: Vec<Vec<&Expr>> = tables.iter().map(|_| Vec::new()).collect();
    let mut residual: Vec<&Expr> = Vec::new();
    for term in &plan.where_clause {
        if matches!(term.origin, WhereTermOrigin::TableFunction(_)) {
            return None;
        }
        // An inferred equality fails a row a later link padded (T-QT.6.24: `u.a = v.a` from
        // `u.a = t.a` and `v.a = t.a`, over a FULL JOIN's unmatched right row). The stated terms
        // it came from are tested where they hold.
        if term.origin == WhereTermOrigin::Implied {
            continue;
        }
        // An ON term's link: its join's right table; a WHERE term has none.
        let link = match term.origin.join_origin() {
            Some(origin) => {
                let at = joined
                    .iter()
                    .position(|t| t.internal_id == origin.right_table())?;
                if at == 0 || reach(joined, &term.expr)? > at {
                    return None;
                }
                Some(at)
            }
            None => None,
        };
        if let Expr::Binary(left, Operator::Equals, right) = &term.expr {
            if let (Some(l), Some(r)) = (side(left), side(right)) {
                let (later, earlier) = if l.0 > r.0 { (l, r) } else { (r, l) };
                let keys = match link {
                    Some(link) => link == later.0,
                    None => where_at(later.0),
                };
                if later.0 != earlier.0 && affinity(l)? == affinity(r)? && keys {
                    edges.push((later, earlier));
                    continue;
                }
            }
        }
        let can_push = |at: usize| match link {
            Some(link) => link == at && !keeps.get(at).is_some_and(|k| k.right),
            None => where_at(at),
        };
        let pushed = (0..tables.len()).find_map(|at| {
            if !can_push(at) {
                return None;
            }
            let on = |expr: &Expr| side(expr).filter(|&(t, _)| t == at).map(|(_, c)| c);
            let table: &BTreeTable = tables.get(at)?;
            let mut preds = Vec::new();
            push_where_predicates(
                &term.expr,
                &on,
                &on,
                table,
                &plan.table_references,
                &mut preds,
            )
            .then_some((at, preds))
        });
        match (pushed, link) {
            (Some((at, found)), _) => filters.get_mut(at)?.extend(found),
            (None, Some(link)) => links_on.get_mut(link)?.push(&term.expr),
            (None, None) => residual.push(&term.expr),
        }
    }
    // The chain: the tables in the FROM clause's order, each one's columns after the last's.
    let mut offsets = Vec::new();
    let mut width = 0usize;
    for table in &tables {
        offsets.push(width);
        width = width.checked_add(table.columns().len())?;
    }
    let mut joins = Vec::new();
    for (at, table) in tables.iter().enumerate().skip(1) {
        let mut probe_key = Vec::new();
        let mut build_key = Vec::new();
        for (later, earlier) in edges.iter().filter(|(later, _)| later.0 == at) {
            probe_key.push(offsets.get(earlier.0)?.checked_add(earlier.1)?);
            build_key.push(later.1);
        }
        if probe_key.is_empty() {
            return None;
        }
        joins.push(MorselJoinData {
            root_page: table.root_page,
            columns: table.columns().len(),
            rowid_alias: rowid_alias(table),
            defaults: defaults(table),
            rowid_range: *ranges.get(at)?,
            filter: std::mem::take(filters.get_mut(at)?),
            probe_key,
            build_key,
            keeps: *keeps.get(at)?,
            searched: searched.contains(&at),
        });
    }
    // The body's row: each table's columns at its place, the probe's rowid its own (NULL in a
    // row padded for it), a link's its INTEGER PRIMARY KEY.
    let mut places = Vec::new();
    for (at, table) in joined.iter().enumerate() {
        let own: &BTreeTable = tables.get(at)?;
        places.push(BodyTable {
            id: table.internal_id,
            table: own,
            offset: *offsets.get(at)?,
            rowid: if at == 0 {
                RowidAt::Own
            } else {
                rowid_alias(own).map_or(RowidAt::Nowhere, RowidAt::Column)
            },
        });
    }
    let (
        BodyOutputs {
            outs,
            group_by,
            aggregates,
            result_map,
            agg_filters,
            ..
        },
        no_real,
        joined_rows,
        order_key_info,
    ) = join_outputs(plan, &tables, &side)?;
    for on in &links_on {
        body_reads(on, &places)?;
    }
    body_reads(&residual, &places)?;
    body_reads(&outs, &places)?;
    body_reads(&filter_exprs(&agg_filters), &places)?;
    let probe_table: &BTreeTable = tables.first()?;
    let data = MorselAggregateData {
        root_page: probe_table.root_page,
        columns: probe_table.columns().len(),
        rowid_alias: rowid_alias(probe_table),
        reals: Vec::new(),
        defaults: defaults(probe_table),
        rowid_range: *ranges.first()?,
        filter: std::mem::take(filters.first_mut()?),
        group_by: group_by.clone(),
        group_order: Vec::new(),
        aggregates: aggregates.clone(),
        result_map: result_map.clone(),
        joins,
        joined_rows,
        body: None,
        outer: Some(MorselOuter::Chain),
        date_buckets: Vec::new(),
        result_order: Vec::new(),
        result_top_n: None,
        having_filters: Vec::new(),
        raw_rows: None,
        semi_anti: None,
        index_seek: None,
        columnar_only: false,
        coroutine_slot: None,
        target_pc_serial: crate::vdbe::BranchOffset::Placeholder,
    };
    let looped = BodyPlan {
        table: probe_table,
        places,
        width,
        on: Vec::new(),
        // A list per link: the probe's place holds none.
        links_on: links_on.into_iter().skip(1).collect(),
        filter: residual,
        outs,
        group_by,
        aggregates,
        no_real,
        result_map,
        agg_filters,
        rowid_range: (None, None),
        sorted: None,
        order_key_info,
        result_order: Vec::new(),
        result_top_n: None,
        index_seek: None,
        rows: rows_mode,
    };
    Some((data, looped))
}

#[cfg(test)]
mod tests {
    use crate::sync::Arc;
    use crate::{ConnectOpts, Database, MemoryIO, PostgresDialect, SqliteDialect, Value, IO};

    fn explains_morsel(conn: &Arc<crate::Connection>, sql: &str) -> bool {
        let mut stmt = conn.prepare(format!("EXPLAIN {sql}")).unwrap();
        let mut found = false;
        stmt.run_with_row_callback(|row| {
            if row
                .get_values()
                .any(|v| matches!(v, Value::Text(t) if t.as_str() == "MorselAggregate"))
            {
                found = true;
            }
            Ok(())
        })
        .unwrap();
        found
    }

    /// AC-T1.8 (lane C3): `shape()` accepts a non-partial covering secondary index for
    /// `SimpleAggregate::Count` when `count == true` (versioned storage column copies), and
    /// declines pager morsels (`count == false`), partial indexes, and PostgreSQL dialect.
    #[test]
    fn c3_shape_accepts_non_partial_covering_index_for_table_count_only_on_copies() {
        let ddl = "CREATE TABLE items (id INTEGER PRIMARY KEY, owner INTEGER NOT NULL, \
                   flag INTEGER NOT NULL) COLUMNAR";
        // Versioned storage (count == true): emits MorselAggregate with secondary index + ANALYZE.
        let io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let db = Database::open_file(io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let versioned = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        versioned.execute(ddl).unwrap();
        versioned
            .execute("INSERT INTO items SELECT value, value % 10, value % 2 FROM generate_series(1, 500)")
            .unwrap();
        versioned
            .execute("CREATE INDEX items_owner ON items (owner)")
            .unwrap();
        versioned.execute("ANALYZE").unwrap();
        assert!(explains_morsel(&versioned, "SELECT COUNT(*) FROM items"));

        // Pager storage (separate Database, count == false): Insn::Count stays unhooked even with
        // ParallelMode::On and secondary indexes.
        let pager_io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pager_db = Database::open_file(pager_io, ":memory:", Arc::new(SqliteDialect)).unwrap();
        let pager = pager_db.connect(ConnectOpts::new()).unwrap();
        pager.set_parallel_mode(crate::vdbe::morsel::ParallelMode::On);
        pager.execute(ddl).unwrap();
        pager
            .execute("INSERT INTO items SELECT value, value % 10, value % 2 FROM generate_series(1, 500)")
            .unwrap();
        pager
            .execute("CREATE INDEX items_owner ON items (owner)")
            .unwrap();
        pager.execute("ANALYZE").unwrap();
        assert!(!explains_morsel(&pager, "SELECT COUNT(*) FROM items"));

        // Partial index: filtered COUNT(*) using a covering partial index must be declined by
        // `shape()` (never miscounted as whole-table SimpleAggregate::Count) and answer exactly.
        versioned
            .execute("CREATE INDEX items_part ON items (owner) WHERE flag = 1")
            .unwrap();
        versioned.execute("ANALYZE").unwrap();
        assert!(!explains_morsel(
            &versioned,
            "SELECT COUNT(*) FROM items WHERE flag = 1"
        ));
        let mut stmt = versioned
            .prepare("SELECT COUNT(*) FROM items WHERE flag = 1")
            .unwrap();
        let mut out = Vec::new();
        stmt.run_with_row_callback(|row| {
            out.push(row.get_values().cloned().collect::<Vec<_>>());
            Ok(())
        })
        .unwrap();
        assert_eq!(out, vec![vec![Value::from_i64(250)]]);

        // PostgreSQL dialect: always declined even with secondary indexes.
        let pg_io: Arc<dyn IO> = Arc::new(MemoryIO::new());
        let pg_db =
            Database::open_file(pg_io, ":memory:", Arc::new(PostgresDialect::new())).unwrap();
        let pg = pg_db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        pg.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, owner BIGINT NOT NULL)")
            .unwrap();
        pg.execute("CREATE INDEX items_owner ON items (owner)")
            .unwrap();
        pg.execute("ANALYZE").unwrap();
        assert!(!explains_morsel(&pg, "SELECT COUNT(*) FROM items"));
    }
}
