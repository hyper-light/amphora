//! A session's prepared statements and portals, as 19's backend keeps them (REL_19_0
//! src/backend/tcop/postgres.c: `exec_parse_message`, `exec_bind_message`, `exec_describe_*_message`,
//! `exec_execute_message`; src/backend/tcop/pquery.c; src/backend/utils/mmgr/portalmem.c). A prepared statement
//! lasts as long as its session; a portal as long as its transaction.
//!
//! A SELECT's portal takes its snapshot at its Bind, as 19's does (`PortalStart`), so it runs there: what
//! it holds until its Executes are its rows, charged to the process's budget, and no reader
//! (docs/design/postgres.md section 2, "Portals and long reads hold no connection between fetches").

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::num::NonZero;
use std::rc::Rc;

use amphora_engine::dialect::postgres::to_engine;
use amphora_engine::{LimboError, Numeric, Statement, StepResult, Value as Stored, ValueRef};
use amphora_engine_parser::ast::{
    self as engine_ast, Expr as EngineExpr, Literal as EngineLiteral,
};
use amphora_pg_analysis::expr::{Series, Table};
use amphora_pg_analysis::stmt::Command;
use amphora_pg_analysis::{
    Array, Column, Expr, ExprKind, Field, Lowered, Query, Target, Value, analyze, binary, fields,
    input, lower,
};
use amphora_pg_catalog::data::type_oid;
use amphora_pg_parser::gram;
use amphora_pg_parser::tree::{Node, NodeId, TransactionStmtKind, Tree};

use super::execute::{Block, Executor, Stop, aborted, complete, engine, refusal, unparsed};
use super::extended::{Formats, Object, Paired, Values, text};
use super::wire::{self, PgError, SqlState};
use crate::memory::Charge;

/// Value source for one target column inside an eligible homogeneous `INSERT` pipeline.
pub(super) enum FusedCell {
    /// Zero-based index into `Prepared::params`.
    Param(usize),
    /// Pre-converted constant value (including `Stored::Null`).
    Const(Stored),
}

/// Pre-analyzed metadata for a plain single-row `INSERT INTO <table> (<cols>) VALUES (...)`
/// eligible for PG v3 pipeline fusion onto `Connection::bulk_insert_rows`.
pub(super) struct FusedInsertPlan {
    pub(super) table: String,
    pub(super) columns: Vec<String>,
    pub(super) cells: Vec<(u32, FusedCell)>,
    pub(super) insert_sql: String,
    pub(super) schema_version: u32,
    pub(super) table_col_count: usize,
    pub(super) index_count: usize,
    pub(super) tracks_raw_rowids: bool,
    pub(super) omitted_default_bytes: usize,
}

impl FusedInsertPlan {
    /// Transient heap bytes allocated per row inside `Connection::bulk_insert_rows`
    /// (`DirectRows` flat value copy + materialized full-table-width `values` and omitted defaults
    /// + optional `raw_rowids` + `rowids` + `table_order` + `index_orders`).
    pub(super) fn bulk_staging_row_bytes(&self, row_stored_bytes: usize) -> usize {
        let materialized_values = self
            .table_col_count
            .saturating_mul(std::mem::size_of::<Stored>())
            .saturating_add(self.omitted_default_bytes);
        let raw_rowid =
            usize::from(self.tracks_raw_rowids).saturating_mul(std::mem::size_of::<Stored>());
        let sort_orders = 1usize
            .saturating_add(self.index_count)
            .saturating_mul(std::mem::size_of::<usize>());
        row_stored_bytes
            .saturating_add(materialized_values)
            .saturating_add(raw_rowid)
            .saturating_add(std::mem::size_of::<i64>())
            .saturating_add(sort_orders)
    }

    pub(super) fn build_row(&self, params: &[Option<Value>]) -> Result<Vec<Stored>, LimboError> {
        let mut row = Vec::with_capacity(self.cells.len());
        for (type_oid, cell) in &self.cells {
            let stored = match cell {
                FusedCell::Const(val) => val.clone(),
                FusedCell::Param(idx) => match params.get(*idx) {
                    Some(Some(val)) => to_engine(*type_oid, val)?,
                    Some(None) => Stored::Null,
                    None => {
                        return Err(LimboError::InternalError(
                            "fused insert parameter index out of bounds".to_owned(),
                        ));
                    }
                },
            };
            row.push(stored);
        }
        Ok(row)
    }

    fn held_bytes(&self) -> usize {
        let cols_bytes = self
            .columns
            .iter()
            .map(|c| std::mem::size_of::<String>().saturating_add(c.len()))
            .fold(0, usize::saturating_add);
        let cells_bytes = self
            .cells
            .iter()
            .map(|(_, cell)| {
                let extra = match cell {
                    FusedCell::Param(_) => 0,
                    FusedCell::Const(Stored::Text(t)) => t.as_str().len(),
                    FusedCell::Const(Stored::Blob(b)) => b.len(),
                    FusedCell::Const(Stored::Null | Stored::Numeric(_)) => 0,
                };
                std::mem::size_of::<(u32, FusedCell)>().saturating_add(extra)
            })
            .fold(0, usize::saturating_add);
        std::mem::size_of::<Self>()
            .saturating_add(self.table.len())
            .saturating_add(self.insert_sql.len())
            .saturating_add(cols_bytes)
            .saturating_add(cells_bytes)
    }
}

/// A prepared statement (`CachedPlanSource`).
pub(super) struct Prepared {
    sql: String,
    tree: Tree,
    /// Its raw statement: none for an empty query string.
    statement: Option<NodeId>,
    what: What,
    /// `$n`'s types, `$1` first.
    params: Vec<u32>,
    /// Its result's columns: none where it gives no rows.
    fields: Option<Columns>,
    /// Eligible plain single-row `INSERT` plan for pipeline fusion, if any.
    pub(super) fused: Option<Rc<FusedInsertPlan>>,
    /// Its analysis, which each Bind reuses while the schema it was made against stands
    /// (`CachedPlanSource`'s query tree): none where it isn't an optimizable statement.
    analyzed: RefCell<Option<Analyzed>>,
    /// The engine program the last of its runs to end ran (`CachedPlan`): none until one ends.
    compiled: RefCell<Option<Compiled>>,
    _held: Option<Charge>,
}

/// A statement's analysis and the schema generation it was made at
/// ([`amphora_engine::Connection::schema_generation`], which changes with every change to the
/// schema and never repeats, so the analysis holds exactly while it is unchanged).
struct Analyzed {
    generation: u64,
    query: Rc<Query>,
    /// Its result's columns as that schema has them, which a portal's RowDescription sends.
    fields: Option<Columns>,
    /// Declared last so `query` and `fields` drop before their charge refunds to the budget.
    _held: Option<Charge>,
}

/// An engine program, ready to run, and what it was compiled from: the lowered text and the
/// schema generation. A Bind lowering to the same text at the same generation runs it rather
/// than compiling its own; the engine recompiles a program whose connection settings changed
/// (its `PrepareContext`).
pub(super) struct Compiled {
    statement: Statement,
    sql: String,
    generation: u64,
    held: Option<Charge>,
}

/// How a paired SELECT's run was answered ([`Executor::bind_paired`]).
enum Sent {
    /// Its rows and CommandComplete, or its refusal, answered at its Execute.
    Run(Result<(), PgError>),
    /// No room for the rows a portal would hold: refused `53200` at its Bind, as a Bind alone is.
    NoRoom(PgError),
}

/// Where a running program goes once its run ended ([`Keep::give_back`]), the generation it was
/// compiled at, and its charge, which it carries while it runs.
pub(super) struct Keep {
    home: Rc<Prepared>,
    generation: u64,
    held: Option<Charge>,
}

impl Keep {
    /// The statement it gives back to; its program's charge goes with the program.
    pub(super) fn into_home(self) -> Rc<Prepared> {
        self.home
    }

    /// Gives `statement`, compiled from `sql`, back to the statement it came from, in place of any
    /// program kept there; a program that can't be made ready again is let go.
    pub(super) fn give_back(self, mut statement: Statement, sql: String) {
        if statement.reset().is_err() {
            return;
        }
        statement.clear_bindings();
        if let Ok(mut kept) = self.home.compiled.try_borrow_mut() {
            *kept = Some(Compiled {
                statement,
                sql,
                generation: self.generation,
                held: self.held,
            });
        }
    }
}

impl Prepared {
    /// Its kept program, taken to run, where it was compiled from `sql` at `generation`. A kept
    /// program that wasn't is let go: the generation it was compiled at never comes back, and the
    /// program this run compiles takes its place.
    fn take_compiled(&self, sql: &str, generation: u64) -> Option<(Statement, Option<Charge>)> {
        let kept = self.compiled.try_borrow_mut().ok()?.take()?;
        if kept.generation == generation && kept.sql == sql {
            Some((kept.statement, kept.held))
        } else {
            None
        }
    }

    /// Its kept program, taken out: none where it keeps none.
    pub(super) fn take_kept(&self) -> Option<Compiled> {
        self.compiled.try_borrow_mut().ok()?.take()
    }

    /// Its statement where it is a SELECT, which a [`Paired`] Bind and Execute may run as one.
    pub(super) fn select(&self) -> Option<NodeId> {
        match (self.what, &self.fields) {
            (What::Optimizable, Some(_)) => self.statement,
            _ => None,
        }
    }
}

/// What a compiled program is charged with: what the engine counts the statement holding
/// (`Statement::memory_footprint_bytes`: itself, its program, registers, bound parameters and
/// cursors, at their allocated capacity), and the lowered text it was compiled from, which
/// [`Compiled`] keeps beside it. A program the engine shares between statements is charged to each.
fn compiled_bytes(statement: &Statement, lowered: &Lowered) -> usize {
    statement
        .memory_footprint_bytes()
        .saturating_add(lowered.sql.capacity())
}

/// The bytes `items`' buffer holds, used or not.
fn buffer_bytes<T>(items: &Vec<T>) -> usize {
    items.capacity().saturating_mul(std::mem::size_of::<T>())
}

/// Like [`buffer_bytes`], constrained to `Copy` elements so any future heap field fails compilation.
fn copy_buffer_bytes<T: Copy>(items: &Vec<T>) -> usize {
    items.capacity().saturating_mul(std::mem::size_of::<T>())
}

/// What a statement is, as the extended protocol tells them apart.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum What {
    Empty,
    /// SELECT, INSERT, UPDATE or DELETE, which analysis types.
    Optimizable,
    /// COMMIT or ROLLBACK, which a failed block takes (`IsTransactionExitStmt`).
    Exit,
    Show,
    Utility,
}

/// A result's columns, one allocation a statement, its kept analysis and its portals share.
type Columns = Rc<[Field]>;

/// A portal (src/include/utils/portal.h).
pub(super) struct Portal {
    fields: Option<Columns>,
    formats: Formats,
    run: Run,
    _held: Vec<Charge>,
}

/// What an Execute of a portal does.
enum Run {
    /// Answers EmptyQueryResponse.
    Empty,
    /// Sends the rows not sent yet, then what refused the next one.
    Rows {
        rows: std::vec::IntoIter<Vec<Stored>>,
        refused: Option<PgError>,
        tag: Tag,
    },
    Show(String),
    /// A statement that changes rows, and the prepared statement whose kept program runs it.
    Change(Command, Lowered, Rc<Prepared>),
    /// Materialized single-row fused `INSERT` portal (e.g., bound before a `Flush`/`Describe`).
    FusedInsert {
        plan: Rc<FusedInsertPlan>,
        values: Vec<Stored>,
    },
    /// Refuses what the planner leaves to the statement's run ([`amphora_pg_analysis::Error::runs`]).
    Refused(PgError),
    Utility(Rc<Prepared>),
    /// Nothing: it ran, or its transaction failed (`PORTAL_DONE`, `PORTAL_FAILED`).
    Done,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Tag {
    Select,
    Show,
}

/// What an optimizable statement's run is, before it runs ([`Executor::planned`]).
enum Planned {
    /// What the planner leaves to the run refuses it there.
    Refused(PgError),
    /// A SELECT, whose program [`Executor::compiled`] gives.
    Select(Lowered),
    Change(Command, Lowered),
}

/// A Bind's result formats, which name none, one for every column, or one each.
fn formats_fit(formats: &Formats, columns: usize) -> Result<(), PgError> {
    if formats.given() > 1 && formats.given() != columns {
        return Err(PgError::error(
            SqlState::PROTOCOL_VIOLATION,
            format!(
                "bind message has {} result formats but query has {columns} columns",
                formats.given()
            ),
        ));
    }
    Ok(())
}

/// Writes `value`, stored for a column of `type_oid`, in `format` as 19's output (`0`) or send
/// (`1`) function writes it, where that is the engine's value as it is: an `int4` in range, an
/// `int8`, a `bool`, a `text` (or, as text, a `varchar`), as `from_engine` and
/// [`Executor::column`] would write them. `false`, having written nothing, for any other.
fn write_direct(type_oid: u32, format: i16, value: ValueRef<'_>, out: &mut Vec<u8>) -> bool {
    use std::io::Write as _;
    let integer = match value {
        ValueRef::Numeric(Numeric::Integer(integer)) => Some(integer),
        _ => None,
    };
    match (type_oid, format, integer, value) {
        (type_oid::INT4, 0, Some(integer), _) => {
            i32::try_from(integer).is_ok_and(|integer| write!(out, "{integer}").is_ok())
        }
        (type_oid::INT4, 1, Some(integer), _) => match i32::try_from(integer) {
            Ok(integer) => {
                out.extend_from_slice(&integer.to_be_bytes());
                true
            }
            Err(_) => false,
        },
        (type_oid::INT8, 0, Some(integer), _) => write!(out, "{integer}").is_ok(),
        (type_oid::INT8, 1, Some(integer), _) => {
            out.extend_from_slice(&integer.to_be_bytes());
            true
        }
        (type_oid::BOOL, 0, Some(integer), _) => {
            out.push(if integer == 0 { b'f' } else { b't' });
            true
        }
        (type_oid::BOOL, 1, Some(integer), _) => {
            out.push(u8::from(integer != 0));
            true
        }
        (type_oid::TEXT | type_oid::VARCHAR, 0, _, ValueRef::Text(text))
        | (type_oid::TEXT, 1, _, ValueRef::Text(text)) => {
            out.extend_from_slice(text.as_str().as_bytes());
            true
        }
        _ => false,
    }
}

/// Frames the DataRow begun at `start` (its type, then room for its length and column count)
/// with `columns` columns written after it.
fn frame_row(out: &mut [u8], start: usize, columns: usize) -> Result<(), PgError> {
    let count = i16::try_from(columns)
        .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "a row has too many columns"))?;
    let length = out
        .len()
        .checked_sub(start)
        .and_then(|len| len.checked_sub(1))
        .and_then(|len| i32::try_from(len).ok())
        .ok_or_else(too_long)?;
    let length_at = start.checked_add(1).ok_or_else(too_long)?;
    let count_at = start.checked_add(5).ok_or_else(too_long)?;
    let end = start.checked_add(7).ok_or_else(too_long)?;
    if let Some(slot) = out.get_mut(length_at..count_at) {
        slot.copy_from_slice(&length.to_be_bytes());
    }
    if let Some(slot) = out.get_mut(count_at..end) {
        slot.copy_from_slice(&count.to_be_bytes());
    }
    Ok(())
}

/// A message past the protocol's length word (`pq_putmessage`'s `int32`).
fn too_long() -> PgError {
    PgError::error(
        SqlState::new("54000"),
        "out of memory: a message is longer than the protocol can frame",
    )
}

impl Portal {
    /// One being bound (`PORTAL_NEW`), or whose transaction failed.
    pub(super) fn undefined() -> Self {
        Self {
            fields: None,
            formats: Formats::default(),
            run: Run::Done,
            _held: Vec::new(),
        }
    }

    /// A completed fused `INSERT` portal (`PORTAL_DONE`) retaining its name charge until close or
    /// transaction end.
    pub(super) fn done_with_charge(charge: Option<Charge>) -> Self {
        Self {
            fields: None,
            formats: Formats::default(),
            run: Run::Done,
            _held: charge.into_iter().collect(),
        }
    }

    /// A materialized fused `INSERT` portal ready to execute via normal `Execute`.
    pub(super) fn fused_insert(
        plan: Rc<FusedInsertPlan>,
        values: Vec<Stored>,
        held: Vec<Charge>,
    ) -> Self {
        Self {
            fields: None,
            formats: Formats::default(),
            run: Run::FusedInsert { plan, values },
            _held: held,
        }
    }

    /// Whether it waits to be run, or to go on (`PORTAL_READY`).
    pub(super) fn is_ready(&self) -> bool {
        !matches!(self.run, Run::Done)
    }

    /// The program kept on the prepared statement it runs, taken out: none where it runs none.
    pub(super) fn take_kept(&self) -> Option<Compiled> {
        match &self.run {
            Run::Change(_, _, prepared) | Run::Utility(prepared) => prepared.take_kept(),
            Run::Empty
            | Run::Rows { .. }
            | Run::Show(_)
            | Run::FusedInsert { .. }
            | Run::Refused(_)
            | Run::Done => None,
        }
    }

    /// Its transaction failed (`AtAbort_Portals`): its rows go, its columns stay.
    pub(super) fn fail(&mut self) {
        self.run = Run::Done;
        self._held.clear();
    }
}

/// A session's portals (portalmem.c's `PortalHashTable`): the unnamed one, which nearly every
/// Bind names, in a slot of its own, so binding and running it allocates no name.
#[derive(Default)]
pub(super) struct Portals {
    unnamed: Option<Portal>,
    named: BTreeMap<String, Portal>,
}

impl Portals {
    pub(super) fn get(&self, name: &str) -> Option<&Portal> {
        if name.is_empty() {
            self.unnamed.as_ref()
        } else {
            self.named.get(name)
        }
    }

    pub(super) fn contains_key(&self, name: &str) -> bool {
        self.get(name).is_some()
    }

    /// Puts `portal` under `name`, in place of any portal there.
    pub(super) fn insert(&mut self, name: &str, portal: Portal) {
        if name.is_empty() {
            self.unnamed = Some(portal);
        } else if let Some(slot) = self.named.get_mut(name) {
            *slot = portal;
        } else {
            self.named.insert(name.to_owned(), portal);
        }
    }

    pub(super) fn remove(&mut self, name: &str) -> Option<Portal> {
        if name.is_empty() {
            self.unnamed.take()
        } else {
            self.named.remove(name)
        }
    }

    pub(super) fn clear(&mut self) {
        self.unnamed = None;
        self.named.clear();
    }

    pub(super) fn is_empty(&self) -> bool {
        self.unnamed.is_none() && self.named.is_empty()
    }

    pub(super) fn values(&self) -> impl Iterator<Item = &Portal> {
        self.unnamed.iter().chain(self.named.values())
    }

    pub(super) fn values_mut(&mut self) -> impl Iterator<Item = &mut Portal> {
        self.unnamed.iter_mut().chain(self.named.values_mut())
    }
}

/// Heap bytes owned by `root` (excluding `size_of::<Value>()`), walked iteratively with no
/// recursion (CLAUDE.md section 11).
fn value_heap_bytes(root: &Value) -> usize {
    match root {
        Value::Bool(_)
        | Value::Char(_)
        | Value::Int4(_)
        | Value::Int8(_)
        | Value::Oid(_)
        | Value::Timestamp(_) => 0,
        Value::Text(s) | Value::Numeric(s) | Value::Unknown(s) => s.capacity(),
        Value::Array(array) => {
            let mut bytes = 0usize;
            let mut stack = vec![array];
            while let Some(array) = stack.pop() {
                let Array {
                    element: _,
                    dimensions,
                    elements,
                } = array;
                bytes = bytes
                    .saturating_add(copy_buffer_bytes(dimensions))
                    .saturating_add(buffer_bytes(elements));
                for elem in elements.iter().flatten() {
                    match elem {
                        Value::Bool(_)
                        | Value::Char(_)
                        | Value::Int4(_)
                        | Value::Int8(_)
                        | Value::Oid(_)
                        | Value::Timestamp(_) => {}
                        Value::Text(s) | Value::Numeric(s) | Value::Unknown(s) => {
                            bytes = bytes.saturating_add(s.capacity());
                        }
                        Value::Array(inner) => stack.push(inner),
                    }
                }
            }
            bytes
        }
    }
}

/// Heap bytes retained inside `query`, summed iteratively with no recursion (CLAUDE.md section 11).
fn query_held_bytes(query: &Query) -> usize {
    let Query {
        command: _,
        exprs,
        tables,
        joins,
        from: _,
        targets,
        filter: _,
        group,
        sort,
        limit: _,
        locking: _,
        params,
    } = query;

    let mut bytes = std::mem::size_of::<Query>()
        .saturating_add(buffer_bytes(tables))
        .saturating_add(copy_buffer_bytes(joins))
        .saturating_add(buffer_bytes(targets))
        .saturating_add(copy_buffer_bytes(group))
        .saturating_add(copy_buffer_bytes(sort))
        .saturating_add(copy_buffer_bytes(params));

    for expr in exprs.iter() {
        let Expr {
            kind,
            type_oid: _,
            typmod: _,
            location: _,
        } = expr;
        let kind_heap = match kind {
            ExprKind::Const(None)
            | ExprKind::Param(_)
            | ExprKind::Var { .. }
            | ExprKind::Relabel { .. }
            | ExprKind::ViaIo { .. }
            | ExprKind::NullTest { .. }
            | ExprKind::CurrentTimestamp => 0,
            ExprKind::Const(Some(value)) => value_heap_bytes(value),
            ExprKind::Agg { args, .. }
            | ExprKind::Op { args, .. }
            | ExprKind::Func { args, .. }
            | ExprKind::Bool { args, .. } => copy_buffer_bytes(args),
        };
        bytes = bytes
            .saturating_add(std::mem::size_of::<Expr>())
            .saturating_add(kind_heap);
    }

    for table in tables {
        let Table {
            oid: _,
            refname,
            aliased: _,
            columns,
            series,
            outputs,
        } = table;
        if let Some(Series {
            start: _,
            stop: _,
            step: _,
            location: _,
        }) = series
        {}
        bytes = bytes
            .saturating_add(refname.capacity())
            .saturating_add(buffer_bytes(columns))
            .saturating_add(outputs.as_ref().map_or(0, copy_buffer_bytes));
        for column in columns {
            let Column {
                name,
                type_oid: _,
                typmod: _,
                not_null: _,
            } = column;
            bytes = bytes.saturating_add(name.capacity());
        }
    }

    for target in targets {
        let Target {
            name,
            attnum: _,
            expr: _,
            junk: _,
        } = target;
        bytes = bytes.saturating_add(name.capacity());
    }

    bytes
}

/// Heap bytes retained by a result's [`Columns`]: its two counts, its slots and each name's buffer.
fn fields_held_bytes(fields: &[Field]) -> usize {
    fields
        .iter()
        .map(|field| {
            let Field {
                name,
                table: _,
                attnum: _,
                type_oid: _,
                typmod: _,
            } = field;
            name.capacity()
        })
        .fold(
            std::mem::size_of::<usize>()
                .saturating_mul(2)
                .saturating_add(std::mem::size_of_val(fields)),
            usize::saturating_add,
        )
}

/// Heap bytes a kept [`Analyzed`] is charged: its `Rc<Query>` allocation (two refcounts + `Query`
/// and every heap buffer inside it) plus its result [`Columns`], which it shares with its statement
/// or a portal and is charged for again, so the charges never fall short of the heap.
fn analyzed_bytes(query: &Query, fields: Option<&[Field]>) -> usize {
    std::mem::size_of::<usize>()
        .saturating_mul(2)
        .saturating_add(query_held_bytes(query))
        .saturating_add(fields.map_or(0, fields_held_bytes))
}

/// Whether two results' columns are one row type (`equalRowTypes`, src/backend/access/common/
/// tupdesc.c): the same names, types and typmods in the same order, whichever table and column of
/// it each is read from, so a table made again with the same columns serves a kept statement.
fn same_row_type(given: Option<&[Field]>, now: Option<&[Field]>) -> bool {
    match (given, now) {
        (None, None) => true,
        (Some(given), Some(now)) => {
            given.len() == now.len()
                && given.iter().zip(now).all(|(given, now)| {
                    given.name == now.name
                        && given.type_oid == now.type_oid
                        && given.typmod == now.typmod
                })
        }
        (None, Some(_)) | (Some(_), None) => false,
    }
}

/// A result's columns' bytes as they are held.
fn field_bytes(fields: &[Field]) -> usize {
    fields
        .iter()
        .map(|field| std::mem::size_of::<Field>().saturating_add(field.name.len()))
        .fold(0, usize::saturating_add)
}

/// Binds `lowered`'s parameters' values to `statement`, `?1` first.
pub(super) fn bind_lowered(statement: &mut Statement, lowered: &Lowered) -> Result<(), LimboError> {
    for (at, (type_oid, value)) in lowered.binds.iter().enumerate() {
        let value = match value {
            None => Stored::Null,
            Some(value) => to_engine(*type_oid, value)?,
        };
        let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
            LimboError::InternalError("a statement has too many parameters".to_owned())
        })?;
        statement.bind_at(index, value)?;
    }
    Ok(())
}

/// A lowered INSERT's or UPDATE's bytes as they are held.
fn change_bytes(lowered: &Lowered) -> usize {
    lowered
        .binds
        .iter()
        .map(|(_, value)| {
            let text = match value {
                Some(Value::Text(text) | Value::Numeric(text) | Value::Unknown(text)) => text.len(),
                _ => 0,
            };
            std::mem::size_of::<(u32, Option<Value>)>().saturating_add(text)
        })
        .fold(lowered.sql.len(), usize::saturating_add)
}

/// A row's bytes as they are held.
pub(super) fn stored_row_bytes(row: &[Stored]) -> usize {
    row.iter()
        .map(|value| {
            let text = match value {
                Stored::Text(text) => text.as_str().len(),
                Stored::Blob(blob) => blob.len(),
                Stored::Null | Stored::Numeric(_) => 0,
            };
            std::mem::size_of::<Stored>().saturating_add(text)
        })
        .fold(0, usize::saturating_add)
}

/// Heap payload bytes cloned per row when `bulk_insert_rows` materializes a pure-constant
/// omitted-column `DEFAULT` expression.
fn default_payload_bytes(mut expr: &EngineExpr) -> usize {
    while let EngineExpr::Parenthesized(items) = expr {
        let [only] = items.as_slice() else {
            return 0;
        };
        expr = only;
    }
    match expr {
        EngineExpr::Literal(EngineLiteral::String(raw)) => raw
            .strip_prefix('\'')
            .and_then(|s| s.strip_suffix('\''))
            .map_or(raw.len(), str::len),
        EngineExpr::Literal(EngineLiteral::Blob(raw)) => {
            engine_ast::blob_literal_bytes(raw).count()
        }
        _ => 0,
    }
}

/// Scalar PG types whose bound values convert 1:1 into engine storage values without extra
/// coercion functions or typmod truncation.
fn is_direct_storable_type(oid: u32) -> bool {
    matches!(
        oid,
        type_oid::BOOL
            | type_oid::CHAR
            | type_oid::INT4
            | type_oid::INT8
            | type_oid::OID
            | type_oid::REGCLASS
            | type_oid::TEXT
            | type_oid::VARCHAR
            | type_oid::BPCHAR
            | type_oid::NAME
            | type_oid::TIMESTAMP
            | type_oid::TIMESTAMPTZ
    )
}

/// A statement's rows to its end, and what refused the next one.
pub(super) fn collect(statement: &mut Statement) -> (Vec<Vec<Stored>>, Option<LimboError>) {
    let mut rows = Vec::new();
    loop {
        let refused = match statement.step() {
            Ok(StepResult::Done) => return (rows, None),
            Ok(StepResult::Row) => match statement.row() {
                Some(row) => {
                    rows.push(row.get_values().cloned().collect());
                    continue;
                }
                None => LimboError::InternalError("a row is missing".to_owned()),
            },
            Ok(StepResult::IO | StepResult::Yield | StepResult::Sleep { .. }) => {
                match statement.get_pager().io.step() {
                    Ok(()) => continue,
                    Err(error) => error,
                }
            }
            Ok(StepResult::Interrupt) => LimboError::Interrupt,
            Ok(StepResult::Busy) => LimboError::Busy,
            Err(error) => error,
        };
        return (rows, Some(refused));
    }
}

fn no_portal(name: &str) -> PgError {
    PgError::error(
        SqlState::UNDEFINED_CURSOR,
        format!("portal \"{name}\" does not exist"),
    )
}

fn raw(tree: &Tree, id: NodeId) -> Result<&Node, PgError> {
    let missing = || PgError::error(SqlState::INTERNAL_ERROR, "a parse tree node is missing");
    let Node::RawStmt {
        stmt: Some(stmt), ..
    } = tree.get(id).map_err(|_| missing())?
    else {
        return Err(missing());
    };
    tree.get(*stmt).map_err(|_| missing())
}

impl What {
    fn of(node: &Node) -> Self {
        match node {
            Node::SelectStmt(_)
            | Node::InsertStmt { .. }
            | Node::UpdateStmt { .. }
            | Node::DeleteStmt { .. } => Self::Optimizable,
            Node::TransactionStmt {
                kind: TransactionStmtKind::Commit | TransactionStmtKind::Rollback,
                ..
            } => Self::Exit,
            Node::VariableShowStmt { .. } => Self::Show,
            _ => Self::Utility,
        }
    }
}

impl Executor {
    /// `exec_parse_message`.
    pub(super) fn parse(
        &mut self,
        name: &str,
        sql: &str,
        types: &[u32],
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        self.start_command()?;
        if name.is_empty() {
            self.unnamed = None;
        }
        let (tree, statements) = gram::parse(sql.as_bytes()).map_err(unparsed)?;
        let statement = match statements.as_slice() {
            [] => None,
            [one] => Some(*one),
            _ => {
                return Err(PgError::error(
                    SqlState::SYNTAX_ERROR,
                    "cannot insert multiple commands into a prepared statement",
                ));
            }
        };
        let prepared = Rc::new(self.analyzed(name, sql, tree, statement, types)?);
        if name.is_empty() {
            self.unnamed = Some(prepared);
        } else if self.named.contains_key(name) {
            return Err(PgError::error(
                SqlState::DUPLICATE_PREPARED_STATEMENT,
                format!("prepared statement \"{name}\" already exists"),
            ));
        } else {
            self.named.insert(name.to_owned(), prepared);
        }
        wire::message(out, b'1', |_| {})
    }

    fn analyzed(
        &mut self,
        name: &str,
        sql: &str,
        tree: Tree,
        statement: Option<NodeId>,
        types: &[u32],
    ) -> Result<Prepared, PgError> {
        let mut what = What::Empty;
        let mut params = types.to_vec();
        let mut columns = None;
        let mut fused = None;
        let mut pending_analyzed = None;
        if let Some(id) = statement {
            let node = raw(&tree, id)?;
            what = What::of(node);
            if self.block == Block::Failed && what != What::Exit {
                return Err(aborted());
            }
            match (what, node) {
                (What::Optimizable, _) => {
                    self.take_snapshot()?;
                    let generation = self.schema_generation_now()?;
                    self.analyses.set(self.analyses.get().saturating_add(1));
                    let query = analyze(&tree, id, &self.analysis(None), types)
                        .map_err(|e| refusal(e, sql))?;
                    if query.command == Command::Select {
                        columns = Some(Rc::from(fields(&query).map_err(|e| refusal(e, sql))?));
                    } else if query.command == Command::Insert {
                        fused = self.analyze_fused_insert(node, &query).map(Rc::new);
                    }
                    params.clone_from(&query.params);
                    // A Bind analyzes over the types analysis gave the parameters; this analysis
                    // is that one only where the client gave them all, and only while the schema
                    // it read stood until it ended.
                    let stood = self.schema_generation_now()? == generation;
                    if stood && types == query.params.as_slice() {
                        pending_analyzed = Some((generation, query));
                    }
                }
                (
                    _,
                    Node::VariableShowStmt {
                        name: Some(setting),
                    },
                ) => {
                    let (name, _) = self.shown(setting)?;
                    columns = Some(Rc::from([setting_field(name)]));
                }
                _ => {}
            }
            if let Some(at) = params
                .iter()
                .position(|t| matches!(*t, 0 | type_oid::UNKNOWN))
            {
                return Err(PgError::error(
                    SqlState::new(amphora_pg_analysis::sqlstate::INDETERMINATE_DATATYPE),
                    format!(
                        "could not determine data type of parameter ${}",
                        at.saturating_add(1)
                    ),
                ));
            }
        }
        // The statement under its name, its text, its tree, and the strings in that, which are the text's.
        let held = [
            std::mem::size_of::<Prepared>(),
            name.len(),
            sql.len().saturating_mul(2),
            tree.bytes(),
            std::mem::size_of_val(params.as_slice()),
            columns.as_deref().map_or(0, field_bytes),
            fused.as_deref().map_or(0, FusedInsertPlan::held_bytes),
        ];
        let held = self.charge(held.into_iter().fold(0, usize::saturating_add))?;
        let analyzed = match pending_analyzed {
            Some((generation, query)) => {
                let kept_fields = columns.clone();
                let analyzed_held = self.charge(analyzed_bytes(&query, kept_fields.as_deref()))?;
                Some(Analyzed {
                    generation,
                    query: Rc::new(query),
                    fields: kept_fields,
                    _held: analyzed_held,
                })
            }
            None => None,
        };
        Ok(Prepared {
            sql: sql.to_owned(),
            tree,
            statement,
            what,
            params,
            fields: columns,
            fused,
            analyzed: RefCell::new(analyzed),
            compiled: RefCell::new(None),
            _held: held,
        })
    }

    /// Fail-closed eligibility analysis at `Parse` time for PG v3 pipeline homogeneous `INSERT`
    /// fusion onto `Connection::bulk_insert_rows`.
    fn analyze_fused_insert(&self, node: &Node, query: &Query) -> Option<FusedInsertPlan> {
        let Node::InsertStmt {
            on_conflict_clause: None,
            returning_clause: None,
            with_clause: None,
            override_kind: 0,
            ..
        } = node
        else {
            return None;
        };
        if query.command != Command::Insert
            || query.from.is_some()
            || query.filter.is_some()
            || query.targets.is_empty()
        {
            return None;
        }
        let [table] = query.tables.as_slice() else {
            return None;
        };
        if table.oid == 0 || table.series.is_some() || table.outputs.is_some() {
            return None;
        }
        let relname = self.public_table_name(table.oid)?;
        let conn = self.conn_opt()?;
        conn.maybe_update_schema();
        let schema = conn.current_schema();
        let btree = schema.get_btree_table(&relname)?;
        if schema.get_triggers_for_table(&relname).next().is_some() {
            return None;
        }
        let schema_version = schema.schema_version;
        let table_col_count = btree.columns().len();
        let index_count = schema.get_indices(&relname).count();

        let mut columns = Vec::with_capacity(query.targets.len());
        let mut cells = Vec::with_capacity(query.targets.len());
        for target in &query.targets {
            if target.junk {
                return None;
            }
            let col = target
                .attnum
                .checked_sub(1)
                .and_then(|i| table.columns.get(i))?;
            let expr = query.exprs.get(target.expr).ok()?;
            if expr.type_oid != col.type_oid {
                return None;
            }
            let cell = match &expr.kind {
                ExprKind::Param(num) => {
                    if col.typmod >= 0 || !is_direct_storable_type(col.type_oid) {
                        return None;
                    }
                    let idx = usize::try_from(*num).ok()?.checked_sub(1)?;
                    if query.params.get(idx) != Some(&col.type_oid) {
                        return None;
                    }
                    FusedCell::Param(idx)
                }
                ExprKind::Const(opt_val) => {
                    let stored = match opt_val {
                        None => Stored::Null,
                        Some(val) => to_engine(col.type_oid, val).ok()?,
                    };
                    FusedCell::Const(stored)
                }
                _ => return None,
            };
            columns.push(col.name.clone());
            cells.push((col.type_oid, cell));
        }

        let tracks_raw_rowids = btree.get_rowid_alias_column().is_some()
            || columns.iter().any(|c| {
                c.eq_ignore_ascii_case("rowid")
                    || c.eq_ignore_ascii_case("_rowid_")
                    || c.eq_ignore_ascii_case("oid")
            });
        let omitted_default_bytes = btree
            .columns()
            .iter()
            .filter(|col| {
                !col.is_rowid_alias()
                    && col
                        .name
                        .as_deref()
                        .is_none_or(|name| !columns.iter().any(|c| c.eq_ignore_ascii_case(name)))
            })
            .filter_map(|col| col.default.as_deref())
            .map(default_payload_bytes)
            .fold(0usize, usize::saturating_add);

        let quote = |ident: &str| format!("\"{}\"", ident.replace('"', "\"\""));
        let col_list: Vec<String> = columns.iter().map(|c| quote(c)).collect();
        let binds: Vec<String> = (1..=columns.len()).map(|n| format!("?{n}")).collect();
        let insert_sql = format!(
            "INSERT INTO {} ({}) VALUES ({})",
            quote(&relname),
            col_list.join(", "),
            binds.join(", ")
        );
        Some(FusedInsertPlan {
            table: relname,
            columns,
            cells,
            insert_sql,
            schema_version,
            table_col_count,
            index_count,
            tracks_raw_rowids,
            omitted_default_bytes,
        })
    }

    /// `FetchPreparedStatement` (src/backend/commands/prepare.c), and the unnamed statement.
    pub(super) fn fetched(&self, name: &str) -> Result<Rc<Prepared>, PgError> {
        let found = if name.is_empty() {
            self.unnamed.as_ref()
        } else {
            self.named.get(name)
        };
        found.map(Rc::clone).ok_or_else(|| {
            let what = if name.is_empty() {
                "unnamed prepared statement does not exist".to_owned()
            } else {
                format!("prepared statement \"{name}\" does not exist")
            };
            PgError::error(SqlState::UNDEFINED_PREPARED_STATEMENT, what)
        })
    }

    /// Decodes a `Bind` message's parameters into engine row values without mutating session
    /// portals or emitting wire output, using the exact same PG 19 decoding as [`Self::bind`].
    pub(super) fn decode_fused_bind(
        &self,
        prepared: &Prepared,
        plan: &FusedInsertPlan,
        portal: &str,
        mut values: Values<'_>,
    ) -> Result<Vec<Stored>, PgError> {
        let violation = |text: String| PgError::error(SqlState::PROTOCOL_VIOLATION, text);
        let formats = values.formats()?;
        let count = values.count()?;
        if formats.given() > 1 && formats.given() != count {
            return Err(violation(format!(
                "bind message has {} parameter formats but {count} parameters",
                formats.given()
            )));
        }
        if count != prepared.params.len() {
            return Err(violation(format!(
                "bind message supplies {count} parameters, but prepared statement requires {}",
                prepared.params.len()
            )));
        }
        let mut params = Vec::with_capacity(count);
        for (at, type_oid) in prepared.params.iter().enumerate() {
            let number = at.saturating_add(1);
            let mut shown = None;
            let value = self
                .parameter(*type_oid, formats.of(at), number, &mut values, &mut shown)
                .map_err(|error| error.with_context(parameter_context(portal, number, shown)))?;
            params.push(value);
        }
        let _result_formats = values.formats()?;
        values.end()?;
        plan.build_row(&params).map_err(engine)
    }

    /// `exec_bind_message`.
    pub(super) fn bind(
        &mut self,
        portal: &str,
        statement: &str,
        values: Values<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        let prepared = self.fetched(statement)?;
        let (params, result_formats) = self.bound(portal, statement, &prepared, values)?;
        let mut defined = self.define(portal, &prepared, &params)?;
        if let Some(columns) = &defined.fields {
            formats_fit(&result_formats, columns.len())?;
            defined.formats = result_formats;
        }
        self.portals.insert(portal, defined);
        wire::message(out, b'2', |_| {})
    }

    /// The Bind, Describe and Execute of `unit`, which binds `prepared`, a SELECT whose statement
    /// is `id`: their answers as [`Self::bind`], [`Self::describe`] and [`Self::execute`] give
    /// them, and the unnamed portal left as they leave it, but where `unit` ends it unseen, kept
    /// not at all, so neither its rows nor its charge are made (`docs/design/postgres.md` §13).
    pub(super) fn bind_paired(
        &mut self,
        prepared: &Rc<Prepared>,
        id: NodeId,
        unit: Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        let (params, formats) = self.bound("", unit.statement, prepared, unit.values)?;
        let (planned, fields) = self.planned(prepared, id, &params)?;
        // What the run refuses is answered at its Execute, as a portal's refusal is.
        let program = match planned {
            Planned::Select(lowered) => {
                let (statement, keep) = self.compiled(prepared, &lowered)?;
                Ok((statement, keep, lowered))
            }
            Planned::Refused(error) => Err(error),
            Planned::Change(..) => Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                "a statement that returns rows was planned as one that changes them",
            )),
        };
        let columns = fields.as_deref().unwrap_or_default();
        formats_fit(&formats, columns.len())?;
        let kept = !unit.portal_ends || self.block == Block::Explicit;
        let held: Vec<Charge> = if kept {
            let bytes = [std::mem::size_of::<Portal>(), field_bytes(columns)];
            self.charge(bytes.into_iter().fold(0, usize::saturating_add))?
                .into_iter()
                .collect()
        } else {
            Vec::new()
        };
        // A portal the unit ends unseen is not kept, but rows it collects are charged with the
        // portal they would be held in, as a Bind alone charges them ([`Self::define`]).
        let unkept = if kept {
            0
        } else {
            std::mem::size_of::<Portal>().saturating_add(field_bytes(columns))
        };
        let unit_start = out.len();
        wire::message(out, b'2', |_| {})?;
        if unit.describe {
            self.start_command()?;
            described(out, fields.as_deref(), &formats)?;
        }
        self.start_command()?;
        let sent = match program {
            Ok((mut statement, keep, lowered)) => {
                let sent = self.send_run(&mut statement, columns, &formats, unkept, out);
                if matches!(sent, Sent::Run(Ok(()))) {
                    keep.give_back(statement, lowered.sql);
                } else {
                    // The program and its text go before the charge they are counted in.
                    drop(statement);
                    drop(lowered);
                    drop(keep);
                }
                sent
            }
            Err(error) => Sent::Run(Err(error)),
        };
        let ran = match sent {
            Sent::Run(ran) => ran,
            Sent::NoRoom(error) => {
                out.truncate(unit_start);
                self.portals.remove("");
                return Err(error);
            }
        };
        if kept {
            self.portals.insert(
                "",
                Portal {
                    fields,
                    formats,
                    run: Run::Rows {
                        rows: Vec::new().into_iter(),
                        refused: None,
                        tag: Tag::Select,
                    },
                    _held: held,
                },
            );
        } else {
            self.portals.remove("");
        }
        if ran.is_ok() {
            self.pipelining = true;
        }
        ran
    }

    /// The Execute of a paired SELECT's program: its rows, then its CommandComplete, as
    /// [`collect`] and [`Self::send_rows`] give them. A row the engine's point lookup finds is
    /// written from its borrow of the row ([`Statement::try_stream_point_fast`]), each column as
    /// [`write_direct`] or else [`Executor::column`] writes it: no program runs, and no row is
    /// kept. Rows collected otherwise are charged while they are held, with `unkept` bytes of a
    /// portal not kept, as a Bind alone charges them: [`Sent::NoRoom`] where the budget has no
    /// room for them (AC-MB.1.2).
    fn send_run(
        &self,
        statement: &mut Statement,
        columns: &[Field],
        formats: &Formats,
        unkept: usize,
        out: &mut Vec<u8>,
    ) -> Sent {
        if (0..columns.len()).all(|at| matches!(formats.of(at), 0 | 1)) {
            let start = out.len();
            out.push(b'D');
            out.extend_from_slice(&[0; 6]);
            let session = self.analysis(None);
            let mut written = 0usize;
            let mut refused = None;
            let streamed = statement.try_stream_point_fast(|at, value| {
                let Some(field) = columns.get(at) else {
                    return Ok(());
                };
                let wrote = self.write_column(field, formats.of(at), value, &session, out);
                match wrote {
                    Ok(()) => {
                        written = written.saturating_add(1);
                        Ok(())
                    }
                    Err(error) => {
                        refused = Some(error);
                        Err(LimboError::InternalError("a column was refused".to_owned()))
                    }
                }
            });
            match (streamed, refused) {
                (_, Some(error)) => {
                    out.truncate(start);
                    return Sent::Run(Err(error));
                }
                (Err(error), None) => {
                    out.truncate(start);
                    return Sent::Run(Err(engine(error)));
                }
                (Ok(Some(true)), None) => {
                    if let Err(error) = frame_row(out, start, written) {
                        out.truncate(start);
                        return Sent::Run(Err(error));
                    }
                    return Sent::Run(complete(out, "SELECT 1"));
                }
                (Ok(Some(false)), None) => {
                    out.truncate(start);
                    return Sent::Run(complete(out, "SELECT 0"));
                }
                (Ok(None), None) => out.truncate(start),
            }
        }
        let (rows, refused) = collect(statement);
        let held = rows
            .iter()
            .map(|row| stored_row_bytes(row))
            .fold(unkept, usize::saturating_add);
        let _held = match self.charge(held) {
            Ok(held) => held,
            Err(error) => return Sent::NoRoom(error),
        };
        Sent::Run(self.send_collected(columns, formats, &rows, refused, out))
    }

    /// Rows a paired run collected, then its CommandComplete or the engine's refusal.
    fn send_collected(
        &self,
        columns: &[Field],
        formats: &Formats,
        rows: &[Vec<Stored>],
        refused: Option<LimboError>,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        for row in rows {
            self.data_row(columns, formats, row, out)?;
        }
        if let Some(error) = refused {
            return Err(engine(error));
        }
        complete(out, &format!("SELECT {}", rows.len()))
    }

    /// A column of a DataRow, its length then its bytes: `value`, of `field`'s type, in `format`.
    fn write_column(
        &self,
        field: &Field,
        format: i16,
        value: ValueRef<'_>,
        session: &amphora_pg_analysis::Session<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        if matches!(value, ValueRef::Null) {
            out.extend_from_slice(&(-1i32).to_be_bytes());
            return Ok(());
        }
        let at = out.len();
        let body = at.checked_add(4).ok_or_else(too_long)?;
        out.extend_from_slice(&[0; 4]);
        if write_direct(field.type_oid, format, value, out) {
            let len = out
                .len()
                .checked_sub(body)
                .and_then(|len| i32::try_from(len).ok())
                .ok_or_else(too_long)?;
            if let Some(slot) = out.get_mut(at..body) {
                slot.copy_from_slice(&len.to_be_bytes());
            }
            return Ok(());
        }
        out.truncate(at);
        let owned = Stored::try_from(value).map_err(|_| {
            PgError::error(SqlState::OUT_OF_MEMORY, "out of memory")
                .with_detail("Failed on request for a column's value.")
        })?;
        match self.column(field, format, &owned, session)? {
            None => out.extend_from_slice(&(-1i32).to_be_bytes()),
            Some(bytes) => {
                let len = i32::try_from(bytes.len()).map_err(|_| too_long())?;
                out.extend_from_slice(&len.to_be_bytes());
                out.extend_from_slice(&bytes);
            }
        }
        Ok(())
    }

    /// `exec_bind_message` up to `PortalStart` (postgres.c): the Bind's checks, the portal
    /// undefined under its name in place of any there, the statement's snapshot, and the
    /// parameters' values and the result's formats it gives.
    fn bound(
        &mut self,
        portal: &str,
        statement: &str,
        prepared: &Prepared,
        mut values: Values<'_>,
    ) -> Result<(Vec<Option<Value>>, Formats), PgError> {
        self.start_command()?;
        let violation = |text: String| PgError::error(SqlState::PROTOCOL_VIOLATION, text);
        let formats = values.formats()?;
        let count = values.count()?;
        if formats.given() > 1 && formats.given() != count {
            return Err(violation(format!(
                "bind message has {} parameter formats but {count} parameters",
                formats.given()
            )));
        }
        if count != prepared.params.len() {
            return Err(violation(format!(
                "bind message supplies {count} parameters, but prepared statement \"{statement}\" requires {}",
                prepared.params.len()
            )));
        }
        if self.block == Block::Failed && (prepared.what != What::Exit || count != 0) {
            return Err(aborted());
        }
        if !portal.is_empty() && self.portals.contains_key(portal) {
            return Err(PgError::error(
                SqlState::DUPLICATE_CURSOR,
                format!("cursor \"{portal}\" already exists"),
            ));
        }
        self.portals.insert(portal, Portal::undefined());
        if count > 0 || prepared.what == What::Optimizable {
            self.take_snapshot()?;
        }
        let mut params = Vec::new();
        for (at, type_oid) in prepared.params.iter().enumerate() {
            let number = at.saturating_add(1);
            let mut shown = None;
            let value = self
                .parameter(*type_oid, formats.of(at), number, &mut values, &mut shown)
                .map_err(|error| error.with_context(parameter_context(portal, number, shown)))?;
            params.push(value);
        }
        let result_formats = values.formats()?;
        values.end()?;
        Ok((params, result_formats))
    }

    /// A parameter's value: `shown` is its text as the error's context shows it, once it has one.
    fn parameter(
        &self,
        type_oid: u32,
        format: i16,
        number: usize,
        values: &mut Values<'_>,
        shown: &mut Option<String>,
    ) -> Result<Option<Value>, PgError> {
        let value = values.value()?;
        match (format, value) {
            (0, None) => Ok(None),
            (0, Some(bytes)) => {
                let given = text(bytes)?;
                *shown = Some(if given.is_empty() { "''" } else { "'...'" }.to_owned());
                let value =
                    input(type_oid, given, &self.analysis(None)).map_err(|e| refusal(e, ""))?;
                Ok(Some(value))
            }
            (1, None) => {
                binary::receivable(type_oid).map_err(|e| refusal(e, ""))?;
                Ok(None)
            }
            (1, Some(bytes)) => {
                let (value, read) = binary::receive(type_oid, bytes).map_err(|e| refusal(e, ""))?;
                if read != bytes.len() {
                    return Err(PgError::error(
                        SqlState::INVALID_BINARY_REPRESENTATION,
                        format!("incorrect binary data format in bind parameter {number}"),
                    ));
                }
                Ok(Some(value))
            }
            _ => Err(unsupported_format(format)),
        }
    }

    /// The connection's schema generation once it took up any schema another connection committed
    /// (`AcceptInvalidationMessages`, which `RevalidateCachedQuery` runs before it trusts a kept
    /// query tree): the schema an analysis or program made now is made against.
    fn schema_generation_now(&self) -> Result<u64, PgError> {
        let conn = self.conn()?;
        conn.maybe_update_schema();
        Ok(conn.schema_generation())
    }

    /// A statement's analysis at the schema's generation now (`RevalidateCachedQuery`,
    /// plancache.c): the one kept while the schema stands, else one made again, whose result's
    /// columns must be the statement's, and kept in its place.
    fn analysis_of(
        &self,
        prepared: &Prepared,
        id: NodeId,
        session: &amphora_pg_analysis::Session<'_>,
    ) -> Result<(Rc<Query>, Option<Columns>), PgError> {
        let generation = self.schema_generation_now()?;
        if let Ok(mut kept) = prepared.analyzed.try_borrow_mut() {
            if let Some(current) = kept.as_ref().filter(|kept| kept.generation == generation) {
                return Ok((Rc::clone(&current.query), current.fields.clone()));
            }
            // Schema moved (or nothing kept): drop stale analysis and refund its charge before
            // charging the replacement so old and new are never double-held and a refusal leaves
            // no stale entry cached.
            *kept = None;
        }
        if let Ok(mut kept) = prepared.compiled.try_borrow_mut()
            && kept.as_ref().is_some_and(|c| c.generation != generation)
        {
            *kept = None;
        }
        let sql = prepared.sql.as_str();
        self.analyses.set(self.analyses.get().saturating_add(1));
        let query =
            analyze(&prepared.tree, id, session, &prepared.params).map_err(|e| refusal(e, sql))?;
        let columns = match query.command {
            Command::Select => Some(Rc::from(fields(&query).map_err(|e| refusal(e, sql))?)),
            Command::Insert | Command::Update | Command::Delete => None,
        };
        if !same_row_type(columns.as_deref(), prepared.fields.as_deref()) {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "cached plan must not change result type",
            ));
        }
        if self.schema_generation_now()? == generation {
            let kept_fields = columns.clone();
            let held = self.charge(analyzed_bytes(&query, kept_fields.as_deref()))?;
            let query = Rc::new(query);
            if let Ok(mut kept) = prepared.analyzed.try_borrow_mut() {
                *kept = Some(Analyzed {
                    generation,
                    query: Rc::clone(&query),
                    fields: kept_fields,
                    _held: held,
                });
            }
            return Ok((query, columns));
        }
        Ok((Rc::new(query), columns))
    }

    /// `lowered`'s engine statement, its parameters bound (`GetCachedPlan`): `home`'s kept program
    /// where it was compiled from the same text at the schema's generation now, else one compiled
    /// now and charged, refused `53200` where the budget has no room for it. The [`Keep`] gives it
    /// back to `home` once its run ended.
    pub(super) fn compiled(
        &self,
        home: &Rc<Prepared>,
        lowered: &Lowered,
    ) -> Result<(Statement, Keep), PgError> {
        let now = self.schema_generation_now()?;
        let (mut statement, held, generation) = match home.take_compiled(&lowered.sql, now) {
            Some((statement, held)) => (statement, held, now),
            None => {
                self.compiles.set(self.compiles.get().saturating_add(1));
                let conn = self.conn()?;
                let statement = conn.prepare(&lowered.sql).map_err(engine)?;
                let held = self.charge(compiled_bytes(&statement, lowered))?;
                // The schema the program was compiled against: `prepare` takes up one another
                // connection committed since `now`.
                (statement, held, conn.schema_generation())
            }
        };
        if let Err(error) = bind_lowered(&mut statement, lowered) {
            // The program goes before the charge it is counted in.
            drop(statement);
            drop(held);
            return Err(engine(error));
        }
        let keep = Keep {
            home: Rc::clone(home),
            generation,
            held,
        };
        Ok((statement, keep))
    }

    /// What an optimizable statement, `id` of `prepared`, runs over its parameters' values
    /// (`GetCachedPlan`), with its result's columns as the schema now has them.
    fn planned(
        &self,
        prepared: &Rc<Prepared>,
        id: NodeId,
        params: &[Option<Value>],
    ) -> Result<(Planned, Option<Columns>), PgError> {
        let sql = prepared.sql.as_str();
        let session = self.analysis(Some(self.began));
        let (query, fields) = self.analysis_of(prepared, id, &session)?;
        self.may_run(&query)?;
        if query.locking.is_some() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "a SELECT that locks its rows is not supported through Bind",
            ));
        }
        let planned = match lower(&query, &session, params) {
            Err(error) if error.runs => Planned::Refused(refusal(error, sql)),
            Err(error) => return Err(refusal(error, sql)),
            Ok(lowered) if query.command == Command::Select => Planned::Select(lowered),
            Ok(lowered) => Planned::Change(query.command, lowered),
        };
        Ok((planned, fields))
    }

    /// The portal of a statement over its parameters' values (`GetCachedPlan`, `PortalStart`).
    fn define(
        &self,
        name: &str,
        prepared: &Rc<Prepared>,
        params: &[Option<Value>],
    ) -> Result<Portal, PgError> {
        let mut held = 0usize;
        let mut analyzed = None;
        let run = match (prepared.what, prepared.statement) {
            (What::Empty, _) | (_, None) => Run::Empty,
            (What::Show, Some(id)) => match raw(&prepared.tree, id)? {
                Node::VariableShowStmt { name: Some(name) } => Run::Show(name.clone()),
                _ => Run::Utility(Rc::clone(prepared)),
            },
            (What::Utility | What::Exit, Some(_)) => Run::Utility(Rc::clone(prepared)),
            (What::Optimizable, Some(id)) => {
                let (planned, fields) = self.planned(prepared, id, params)?;
                analyzed = Some(fields);
                match planned {
                    Planned::Refused(error) => Run::Refused(error),
                    Planned::Select(lowered) => {
                        let (mut statement, keep) = self.compiled(prepared, &lowered)?;
                        let (rows, refused) = collect(&mut statement);
                        if refused.is_none() {
                            keep.give_back(statement, lowered.sql);
                        } else {
                            // The program and its text go before the charge they are counted in.
                            drop(statement);
                            drop(lowered);
                            drop(keep);
                        }
                        held = rows
                            .iter()
                            .map(|row| stored_row_bytes(row))
                            .fold(0, usize::saturating_add);
                        Run::Rows {
                            rows: rows.into_iter(),
                            refused: refused.map(engine),
                            tag: Tag::Select,
                        }
                    }
                    Planned::Change(command, lowered) => {
                        held = change_bytes(&lowered);
                        Run::Change(command, lowered, Rc::clone(prepared))
                    }
                }
            }
        };
        let fields = analyzed.unwrap_or_else(|| prepared.fields.clone());
        // The portal under its name, its columns, and what it runs or sends.
        let held = [
            std::mem::size_of::<Portal>(),
            name.len(),
            fields.as_deref().map_or(0, field_bytes),
            held,
        ];
        Ok(Portal {
            fields,
            formats: Formats::default(),
            run,
            _held: self
                .charge(held.into_iter().fold(0, usize::saturating_add))?
                .into_iter()
                .collect(),
        })
    }

    /// `exec_describe_statement_message` and `exec_describe_portal_message`.
    pub(super) fn describe(
        &mut self,
        object: Object<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        self.start_command()?;
        match object {
            Object::Statement(name) => {
                let prepared = self.fetched(name)?;
                if self.block == Block::Failed && prepared.fields.is_some() {
                    return Err(aborted());
                }
                let count = u16::try_from(prepared.params.len()).map_err(|_| {
                    PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "a statement has too many parameters",
                    )
                })?;
                wire::message(out, b't', |out| {
                    out.extend_from_slice(&count.to_be_bytes());
                    for type_oid in &prepared.params {
                        out.extend_from_slice(&type_oid.to_be_bytes());
                    }
                })?;
                described(out, prepared.fields.as_deref(), &Formats::default())
            }
            Object::Portal(name) => {
                let portal = self.portals.get(name).ok_or_else(|| no_portal(name))?;
                if self.block == Block::Failed && portal.fields.is_some() {
                    return Err(aborted());
                }
                described(out, portal.fields.as_deref(), &portal.formats)
            }
        }
    }

    /// Close (postgres.c:5009-5046): of a statement or portal there isn't is none.
    pub(super) fn close(&mut self, object: Object<'_>, out: &mut Vec<u8>) -> Result<(), PgError> {
        match object {
            Object::Statement("") => self.unnamed = None,
            Object::Statement(name) => {
                self.named.remove(name);
            }
            Object::Portal(name) => {
                self.portals.remove(name);
            }
        }
        wire::message(out, b'3', |_| {})
    }

    /// `exec_execute_message`.
    pub(super) fn execute(
        &mut self,
        name: &str,
        max_rows: i32,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        let portal = self.portals.get(name).ok_or_else(|| no_portal(name))?;
        let exits = match &portal.run {
            Run::Empty => return Ok(wire::message(out, b'I', |_| {})?),
            Run::Utility(prepared) => prepared.what == What::Exit,
            _ => false,
        };
        self.start_command()?;
        if self.block == Block::Failed && !exits {
            return Err(aborted().into());
        }
        let Some(mut portal) = self.portals.remove(name) else {
            return Err(no_portal(name).into());
        };
        let ran = self.run_portal(name, &mut portal, max_rows, out);
        // A transaction's end takes its portals with it.
        if self.block != Block::None {
            self.portals.insert(name, portal);
        }
        if ran.is_ok() {
            self.pipelining = true;
        }
        ran
    }

    /// `PortalRun` (pquery.c): a SELECT's or SHOW's next rows, anything else once.
    fn run_portal(
        &mut self,
        name: &str,
        portal: &mut Portal,
        max_rows: i32,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        if let Run::Show(setting) = &portal.run {
            let (_, value) = self.shown(setting)?;
            portal.run = Run::Rows {
                rows: vec![vec![Stored::build_text(value)]].into_iter(),
                refused: None,
                tag: Tag::Show,
            };
        }
        if let Run::Rows { .. } = portal.run {
            return Ok(self.send_rows(portal, max_rows, out)?);
        }
        match std::mem::replace(&mut portal.run, Run::Done) {
            Run::Change(command, lowered, prepared) => {
                self.ensure_transaction()?;
                self.take_snapshot()?;
                let running = self.begin_change(command, lowered.clone(), Some(&prepared))?;
                let ran = self.change(running, out);
                if let Err(Stop::Wait { running: None, .. }) = &ran {
                    // Undone: to be run again, whole, once the wait has ended.
                    portal.run = Run::Change(command, lowered, prepared);
                }
                ran
            }
            Run::FusedInsert { plan, values } => {
                self.ensure_transaction()?;
                self.take_snapshot()?;
                let running = self.begin_fused_change(Rc::clone(&plan), values.clone())?;
                let ran = self.change(running, out);
                if let Err(Stop::Wait { running: None, .. }) = &ran {
                    portal.run = Run::FusedInsert { plan, values };
                }
                ran
            }
            Run::Refused(error) => Err(error.into()),
            Run::Utility(prepared) => match prepared.statement {
                Some(id) => self.statement(&prepared.sql, &prepared.tree, id, out),
                None => Ok(()),
            },
            Run::Empty | Run::Rows { .. } | Run::Show(_) | Run::Done => Err(PgError::error(
                SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE,
                format!("portal \"{name}\" cannot be run"),
            )
            .into()),
        }
    }

    /// `PortalRunSelect` forward: DataRows, at most `max_rows` of them, and CommandComplete once there are
    /// fewer, else PortalSuspended.
    fn send_rows(
        &self,
        portal: &mut Portal,
        max_rows: i32,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        let columns = portal.fields.as_deref().unwrap_or_default();
        let Run::Rows { rows, refused, tag } = &mut portal.run else {
            return Ok(());
        };
        let limit = usize::try_from(max_rows).ok().filter(|limit| *limit > 0);
        let mut sent = 0usize;
        while limit.is_none_or(|limit| sent < limit) {
            let Some(row) = rows.next() else {
                if let Some(error) = refused.take() {
                    return Err(error);
                }
                break;
            };
            self.data_row(columns, &portal.formats, &row, out)?;
            sent = sent.saturating_add(1);
        }
        match (limit, *tag) {
            (Some(limit), _) if sent == limit => wire::message(out, b's', |_| {}),
            (_, Tag::Select) => complete(out, &format!("SELECT {sent}")),
            (_, Tag::Show) => complete(out, "SHOW"),
        }
    }

    /// A DataRow of `row` in the columns' formats (`printtup`, src/backend/access/common/printtup.c).
    pub(super) fn data_row(
        &self,
        columns: &[Field],
        formats: &Formats,
        row: &[Stored],
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        for at in 0..columns.len() {
            if !matches!(formats.of(at), 0 | 1) {
                return Err(unsupported_format(formats.of(at)));
            }
        }
        let values = self.row(columns, formats, row)?;
        let count = i16::try_from(values.len())
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "a row has too many columns"))?;
        wire::message(out, b'D', |out| {
            out.extend_from_slice(&count.to_be_bytes());
            for value in &values {
                match value {
                    None => out.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(bytes) => {
                        let len = i32::try_from(bytes.len()).unwrap_or(i32::MAX);
                        out.extend_from_slice(&len.to_be_bytes());
                        out.extend_from_slice(bytes);
                    }
                }
            }
        })
    }
}

/// A SHOW's column (`GetPGVariableResultDesc`, src/backend/utils/misc/guc_funcs.c).
pub(super) fn setting_field(name: String) -> Field {
    Field {
        name,
        table: 0,
        attnum: 0,
        type_oid: type_oid::TEXT,
        typmod: -1,
    }
}

/// RowDescription, or NoData for what gives no rows.
fn described(
    out: &mut Vec<u8>,
    columns: Option<&[Field]>,
    formats: &Formats,
) -> Result<(), PgError> {
    match columns {
        Some(columns) => super::execute::row_description(out, columns, formats),
        None => wire::message(out, b'n', |_| {}),
    }
}

fn unsupported_format(format: i16) -> PgError {
    PgError::error(
        SqlState::INVALID_PARAMETER_VALUE,
        format!("unsupported format code: {format}"),
    )
}

/// `bind_param_error_callback` (postgres.c:2596), a value shown as `log_parameter_max_length_on_error` at
/// its default of 0 leaves it.
fn parameter_context(portal: &str, number: usize, shown: Option<String>) -> String {
    let portal = if portal.is_empty() {
        "unnamed portal".to_owned()
    } else {
        format!("portal \"{portal}\"")
    };
    match shown {
        Some(shown) => format!("{portal} parameter ${number} = {shown}"),
        None => format!("{portal} parameter ${number}"),
    }
}

#[cfg(test)]
mod tests {
    use super::super::execute::{Database, Executor, system_clock};
    use super::super::session::Statements;

    /// An executor on a database of its own that holds pgbench's accounts table.
    fn executor() -> (tempfile::TempDir, Executor) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("portal.db");
        let db = Database::open(
            path.to_str().unwrap(),
            amphora_engine::storage::versioned::memory::machine(),
        )
        .unwrap();
        let zone = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let mut executor =
            Executor::new(db.connect().unwrap(), "ada", zone, Box::new(system_clock));
        let mut out = Vec::new();
        executor
            .simple_query(
                "CREATE TABLE pgbench_accounts (aid int4, abalance int4)",
                &mut out,
            )
            .unwrap();
        (dir, executor)
    }

    /// T-PG.10.1, T-PG.6.3, T-PG.9.2: DELETE is a statement analysis types
    /// (`stmt_requires_parse_analysis`, analyze.c), so Parse takes it to analysis, which types its
    /// `$1` from the column it is compared with. Do: Parse TPC-B's keyed delete with its
    /// parameter's type not given, then given as 0 (unspecified), then a delete of every row, then
    /// one with RETURNING. Expect: ParseComplete for each DELETE analysis has (never 42P18 for its
    /// parameter), and RETURNING refused 0A000 at Parse with nothing sent.
    #[test]
    fn parse_takes_a_delete_to_analysis_which_types_its_parameter() {
        for (sql, types) in [
            ("DELETE FROM pgbench_accounts WHERE aid = $1", &[][..]),
            ("DELETE FROM pgbench_accounts WHERE aid = $1", &[0][..]),
            ("DELETE FROM pgbench_accounts", &[][..]),
        ] {
            let (_dir, mut executor) = executor();
            let mut out = Vec::new();
            let parsed = executor
                .parse("s", sql, types, &mut out)
                .map_err(|e| e.code.code());
            assert_eq!(parsed, Ok(()), "{sql} {types:?}");
            assert_eq!(out, [b'1', 0, 0, 0, 4], "{sql} {types:?}");
        }
        let (_dir, mut executor) = executor();
        let mut out = Vec::new();
        let parsed = executor
            .parse(
                "s",
                "DELETE FROM pgbench_accounts RETURNING aid",
                &[],
                &mut out,
            )
            .map_err(|e| e.code.code());
        assert_eq!(parsed, Err("0A000"));
        assert!(out.is_empty());
    }
}
