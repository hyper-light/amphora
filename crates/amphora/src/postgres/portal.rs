//! A session's prepared statements and portals, as 19's backend keeps them (REL_19_0
//! src/backend/tcop/postgres.c: `exec_parse_message`, `exec_bind_message`, `exec_describe_*_message`,
//! `exec_execute_message`; src/backend/tcop/pquery.c; src/backend/utils/mmgr/portalmem.c). A prepared statement
//! lasts as long as its session; a portal as long as its transaction.
//!
//! A SELECT's portal takes its snapshot at its Bind, as 19's does (`PortalStart`), so it runs there: what
//! it holds until its Executes are its rows, charged to the process's budget, and no reader
//! (docs/design/postgres.md section 2, "Portals and long reads hold no connection between fetches").

use std::cell::{Cell, RefCell};
use std::collections::BTreeMap;
use std::num::NonZero;
use std::rc::Rc;
use std::sync::Arc;

use amphora_engine::dialect::postgres::to_engine;
use amphora_engine::storage::versioned::switch::Level;
use amphora_engine::{
    Connection, LimboError, Numeric, Statement, StepResult, Value as Stored, ValueRef,
};
use amphora_engine_parser::ast::{
    self as engine_ast, Expr as EngineExpr, Literal as EngineLiteral,
};
use amphora_pg_analysis::datetime::{self, TimeZone};
use amphora_pg_analysis::expr::{ExprId, Exprs, Series, Table};
use amphora_pg_analysis::lower::ir::{
    self, IrExpr, IrInsert, IrInsertSource, IrStmt, any_point_select_ir, lower_ir,
    lower_ir_without_fields,
};
use amphora_pg_analysis::stmt::Command;
use amphora_pg_analysis::{
    Array, Column, Expr, ExprKind, Field, Query, Target, Value, analyze, binary, fields, input,
    lower, lower_without_fields,
};
use amphora_pg_catalog::data::type_oid;
use amphora_pg_parser::gram;
use amphora_pg_parser::tree::{LockWait, Node, NodeId, TransactionStmtKind, Tree};

use super::execute::{
    Block, ChangeSource, Executor, LeasedCharge, Ran, ScratchCharge, Stop, Undone, aborted,
    complete, engine, refusal, refuse_reserved_amphora_names, unparsed,
};
use super::extended::{FormatSpec, Object, Paired, Values, text};
use super::session::{Flow, whole};
use super::wire::{self, PgError, SqlState};
use crate::memory::Charge;

/// PostgreSQL 19 built-in integer array type OIDs (`src/include/catalog/pg_type.dat`,
/// `crates/pg-catalog/src/data.rs`).
const INT4ARRAY_OID: u32 = 1007;
const INT8ARRAY_OID: u32 = 1016;
/// `MaxArraySize` (`src/include/utils/array.h:82`, `MaxAllocSize / sizeof(Datum)`).
const PG_MAX_ARRAY_SIZE: i32 = 0x3fff_ffff / 8;

/// Rows collected by `try_collect_any_point_values`, any deferred refusal, and the incremental
/// session charge already covering those materialized rows.
type AnyCollectedRows = (Vec<Vec<Stored>>, Option<PgError>, Option<LeasedCharge>);

/// Value source for one target column inside an eligible homogeneous `INSERT` pipeline.
pub(super) enum FusedCell {
    /// Zero-based index into `Prepared::params`.
    Param(usize),
    /// Pre-converted constant value (including `Stored::Null`).
    Const(Stored),
}

/// Engine statement representation produced by direct typed `pg_bridge` (zero SQL-string
/// round-trip) or the SQL-string `lower()` fallback.
#[derive(Clone)]
pub(super) enum StmtSource {
    Bridged {
        stmt: Arc<engine_ast::Stmt>,
        heap_bytes: usize,
    },
    Sql(Arc<str>),
}

impl StmtSource {
    pub(super) fn bridged(stmt: engine_ast::Stmt) -> Self {
        let heap_bytes = Connection::pg_stmt_heap_bytes(&stmt);
        Self::Bridged {
            stmt: Arc::new(stmt),
            heap_bytes,
        }
    }

    pub(super) fn held_bytes(&self) -> usize {
        match self {
            Self::Bridged { heap_bytes, .. } => std::mem::size_of::<usize>()
                .saturating_mul(2)
                .saturating_add(*heap_bytes),
            Self::Sql(sql) => std::mem::size_of::<usize>()
                .saturating_mul(2)
                .saturating_add(sql.len()),
        }
    }

    pub(super) fn prepare(&self, conn: &Arc<Connection>) -> Result<Statement, LimboError> {
        match self {
            Self::Bridged { stmt, .. } => conn.prepare_pg_ast_shared(Arc::clone(stmt)),
            Self::Sql(sql) => conn.prepare(sql),
        }
    }

    fn key(&self) -> CompiledKey {
        match self {
            Self::Bridged { stmt, .. } => CompiledKey::Bridged(Arc::clone(stmt)),
            Self::Sql(sql) => CompiledKey::Sql(Arc::clone(sql)),
        }
    }
}

/// A `SELECT ... FOR UPDATE` row-locking sub-statement lowered either directly into typed AST or
/// via SQL fallback.
#[derive(Clone)]
pub(super) struct RowLockStmt {
    pub(super) source: StmtSource,
    pub(super) binds: Vec<(u32, Option<Value>)>,
    pub(super) relation: String,
    pub(super) wait: LockWait,
    pub(super) limit: Option<i64>,
}

/// A lowered PG statement ready to compile and bind on an engine [`Connection`].
#[derive(Clone)]
pub(super) struct LoweredStmt {
    pub(super) source: StmtSource,
    pub(super) binds: Vec<(u32, Option<Value>)>,
    pub(super) fields: Vec<Field>,
    pub(super) lock: Option<Box<RowLockStmt>>,
}

/// Pre-analyzed metadata for a plain single-row `INSERT INTO <table> (<cols>) VALUES (...)`
/// eligible for PG v3 pipeline fusion onto `Connection::bulk_insert_rows`.
pub(super) struct FusedInsertPlan {
    pub(super) table: String,
    pub(super) columns: Vec<String>,
    pub(super) cells: Vec<(u32, FusedCell)>,
    pub(super) insert_source: StmtSource,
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
            .saturating_add(self.insert_source.held_bytes())
            .saturating_add(cols_bytes)
            .saturating_add(cells_bytes)
    }
}

/// Pre-encoded result column metadata shared by a [`Prepared`], its cached [`Analyzed`], and its
/// portals. Pre-encoding both homogeneous `AllText` (`0`) and `AllBinary` (`1`) `RowDescription`
/// wire frames once per schema generation eliminates per-`Describe`/per-`Execute` wire encoding
/// while preserving exact fallback encoding for mixed or custom [`FormatSpec`]s.
pub(super) struct WireResultMeta {
    fields: Columns,
    row_desc_text: Box<[u8]>,
    row_desc_binary: Box<[u8]>,
}

impl WireResultMeta {
    fn from_fields(fields: Columns) -> Result<Self, PgError> {
        let mut text_buf = Vec::new();
        super::execute::row_description(&mut text_buf, &fields, &FormatSpec::AllText { given: 0 })?;
        let mut binary_buf = Vec::new();
        super::execute::row_description(
            &mut binary_buf,
            &fields,
            &FormatSpec::AllBinary { given: 1 },
        )?;
        Ok(Self {
            fields,
            row_desc_text: text_buf.into_boxed_slice(),
            row_desc_binary: binary_buf.into_boxed_slice(),
        })
    }

    pub(super) fn fields(&self) -> &[Field] {
        &self.fields
    }

    /// Emits `RowDescription` using pre-encoded bytes for homogeneous text/binary formats, falling
    /// back to live encoding for mixed or custom format lists.
    fn write_row_description(
        &self,
        executor: &Executor,
        out: &mut Vec<u8>,
        formats: &FormatSpec,
    ) -> Result<(), PgError> {
        if formats.is_all_text() {
            out.extend_from_slice(&self.row_desc_text);
            Ok(())
        } else if formats.is_all_binary() {
            out.extend_from_slice(&self.row_desc_binary);
            Ok(())
        } else {
            executor.write_row_description(out, &self.fields, formats)
        }
    }

    fn held_bytes(&self) -> usize {
        std::mem::size_of::<usize>()
            .saturating_mul(2)
            .saturating_add(std::mem::size_of::<Self>())
            .saturating_add(fields_held_bytes(&self.fields))
            .saturating_add(self.row_desc_text.len())
            .saturating_add(self.row_desc_binary.len())
    }
}

/// Plain transaction-control command with no extra transaction modes (`BEGIN`, `START TRANSACTION`,
/// `COMMIT`, `ROLLBACK`), pre-classified once at `Parse` for zero-parse execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum TxnControl {
    Begin { start_tag: bool },
    Commit,
    Rollback,
}

/// Statement category eligible for unified `Bind + [Describe] + Execute` execution on the unnamed
/// portal (`Statements::bind_execute`).
pub(super) enum PairedKind {
    Select(NodeId),
    Dml(Command, NodeId),
    Txn(TxnControl),
}

/// Value source for one engine `?k` parameter slot in a pre-lowered [`WireTemplatePlan`].
enum ParamBinding {
    /// Zero-based wire parameter index `$wire_idx + 1`, directly convertible to engine [`Stored`].
    DirectWire { wire_idx: usize, type_oid: u32 },
    /// Immutable constant value folded once when building the template.
    Const(Stored),
    /// Transaction timestamp (`CURRENT_TIMESTAMP` -> `TIMESTAMPTZ`), bound from UTC `Executor::began`.
    CurrentTimestamp,
    /// Transaction timestamp coerced to `TIMESTAMP` without time zone, converted via
    /// [`datetime::to_timestamp`] against the session's active `TimeZone`.
    CurrentTimestampLocal,
}

/// Pre-lowered engine statement source and bind-slot mapping compiled once per schema generation on
/// [`Analyzed`]. Eliminates per-`Bind` lowering calls and SQL-string round-trips across steady-state
/// prepared `SELECT`, `UPDATE`, `INSERT`, and `DELETE`.
struct WireTemplatePlan {
    source: StmtSource,
    bindings: Box<[ParamBinding]>,
    /// True when `NULL` wire values preserve exact PostgreSQL strict-NULL evaluation semantics
    /// without needing plan-time lowering folding.
    null_safe: bool,
    /// True when every wire parameter can decode straight from PG wire bytes into engine `Stored`
    /// with zero intermediate `PgValue` / `Vec<Option<Value>>` allocation.
    direct_wire_decode: bool,
}

impl WireTemplatePlan {
    fn held_bytes(&self) -> usize {
        let bindings_extra = self
            .bindings
            .iter()
            .map(|binding| match binding {
                ParamBinding::Const(Stored::Text(t)) => t.as_str().len(),
                ParamBinding::Const(Stored::Blob(b)) => b.len(),
                ParamBinding::Const(Stored::Null | Stored::Numeric(_))
                | ParamBinding::DirectWire { .. }
                | ParamBinding::CurrentTimestamp
                | ParamBinding::CurrentTimestampLocal => 0,
            })
            .fold(0usize, usize::saturating_add);
        std::mem::size_of::<usize>()
            .saturating_mul(2)
            .saturating_add(std::mem::size_of::<Self>())
            .saturating_add(self.source.held_bytes())
            .saturating_add(std::mem::size_of_val(self.bindings.as_ref()))
            .saturating_add(bindings_extra)
    }

    /// Binds `?1..=?k` directly onto `statement` from pre-decoded wire `Stored` values.
    fn bind_from_stored(
        &self,
        statement: &mut Statement,
        wire: &[Stored],
        began: i64,
        time_zone: &TimeZone,
    ) -> Result<(), PgError> {
        for (at, binding) in self.bindings.iter().enumerate() {
            let value = match binding {
                ParamBinding::DirectWire { wire_idx, .. } => {
                    wire.get(*wire_idx).cloned().ok_or_else(|| {
                        engine(LimboError::InternalError(
                            "wire parameter out of bounds".to_owned(),
                        ))
                    })?
                }
                ParamBinding::Const(val) => val.clone(),
                ParamBinding::CurrentTimestamp => Stored::from_i64(began),
                ParamBinding::CurrentTimestampLocal => {
                    let local =
                        datetime::to_timestamp(began, time_zone).map_err(|e| refusal(e, ""))?;
                    Stored::from_i64(local)
                }
            };
            let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
                engine(LimboError::InternalError(
                    "a statement has too many parameters".to_owned(),
                ))
            })?;
            statement.bind_at(index, value).map_err(engine)?;
        }
        Ok(())
    }

    /// Materializes engine bind values from pre-decoded wire `Stored` values (for non-paired
    /// portals or rare lock-wait/EPQ retries).
    fn materialize_from_stored(
        &self,
        wire: &[Stored],
        began: i64,
        time_zone: &TimeZone,
    ) -> Result<Vec<Stored>, PgError> {
        let mut out = Vec::with_capacity(self.bindings.len());
        for binding in &self.bindings {
            let value = match binding {
                ParamBinding::DirectWire { wire_idx, .. } => {
                    wire.get(*wire_idx).cloned().ok_or_else(|| {
                        engine(LimboError::InternalError(
                            "wire parameter out of bounds".to_owned(),
                        ))
                    })?
                }
                ParamBinding::Const(val) => val.clone(),
                ParamBinding::CurrentTimestamp => Stored::from_i64(began),
                ParamBinding::CurrentTimestampLocal => {
                    let local =
                        datetime::to_timestamp(began, time_zone).map_err(|e| refusal(e, ""))?;
                    Stored::from_i64(local)
                }
            };
            out.push(value);
        }
        Ok(out)
    }

    /// Binds `?1..=?k` directly onto `statement` from decoded `Option<Value>` parameters.
    fn bind_from_values(
        &self,
        statement: &mut Statement,
        params: &[Option<Value>],
        began: i64,
        time_zone: &TimeZone,
    ) -> Result<(), PgError> {
        for (at, binding) in self.bindings.iter().enumerate() {
            let value = match binding {
                ParamBinding::DirectWire { wire_idx, type_oid } => match params.get(*wire_idx) {
                    Some(Some(val)) => to_engine(*type_oid, val).map_err(engine)?,
                    Some(None) => Stored::Null,
                    None => {
                        return Err(engine(LimboError::InternalError(
                            "wire parameter out of bounds".to_owned(),
                        )));
                    }
                },
                ParamBinding::Const(val) => val.clone(),
                ParamBinding::CurrentTimestamp => Stored::from_i64(began),
                ParamBinding::CurrentTimestampLocal => {
                    let local =
                        datetime::to_timestamp(began, time_zone).map_err(|e| refusal(e, ""))?;
                    Stored::from_i64(local)
                }
            };
            let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
                engine(LimboError::InternalError(
                    "a statement has too many parameters".to_owned(),
                ))
            })?;
            statement.bind_at(index, value).map_err(engine)?;
        }
        Ok(())
    }

    /// Materializes engine bind values from decoded `Option<Value>` parameters.
    fn materialize_from_values(
        &self,
        params: &[Option<Value>],
        began: i64,
        time_zone: &TimeZone,
    ) -> Result<Vec<Stored>, PgError> {
        let mut out = Vec::with_capacity(self.bindings.len());
        for binding in &self.bindings {
            let value = match binding {
                ParamBinding::DirectWire { wire_idx, type_oid } => match params.get(*wire_idx) {
                    Some(Some(val)) => to_engine(*type_oid, val).map_err(engine)?,
                    Some(None) => Stored::Null,
                    None => {
                        return Err(engine(LimboError::InternalError(
                            "wire parameter out of bounds".to_owned(),
                        )));
                    }
                },
                ParamBinding::Const(val) => val.clone(),
                ParamBinding::CurrentTimestamp => Stored::from_i64(began),
                ParamBinding::CurrentTimestampLocal => {
                    let local =
                        datetime::to_timestamp(began, time_zone).map_err(|e| refusal(e, ""))?;
                    Stored::from_i64(local)
                }
            };
            out.push(value);
        }
        Ok(out)
    }
}

/// Per-operation wire framing metadata for one point-`SELECT` inside an AMAC pipeline batch.
pub(super) struct SelectBatchItem {
    describe: bool,
    formats: FormatSpec,
    has_sync: bool,
}

/// Reusable scratch owned by [`Executor`] for per-session buffered point-`SELECT` AMAC batching.
///
/// Embeds its own persistent [`ScratchCharge`] covering exact `Vec` capacity plus `FormatSpec`
/// heap bytes at all times (`AC-MB.1.2`): capacity grows only after charging the delta, and
/// `held` drops only after `.clear()` + `.shrink_to_fit()` reduces capacity to zero.
#[derive(Default)]
pub(super) struct SelectBatchScratch {
    keys: Vec<i64>,
    items: Vec<SelectBatchItem>,
    fmt_heap_bytes: usize,
    held: ScratchCharge,
}

impl SelectBatchScratch {
    pub(super) fn is_empty(&self) -> bool {
        self.keys.is_empty() && self.items.is_empty()
    }

    pub(super) fn has_allocation(&self) -> bool {
        self.exact_heap_bytes() > 0 || self.held.charged_bytes() > 0
    }

    fn exact_heap_bytes(&self) -> usize {
        self.keys
            .capacity()
            .saturating_mul(std::mem::size_of::<i64>())
            .saturating_add(
                self.items
                    .capacity()
                    .saturating_mul(std::mem::size_of::<SelectBatchItem>()),
            )
            .saturating_add(self.fmt_heap_bytes)
    }

    fn clear_items(&mut self) {
        self.keys.clear();
        self.items.clear();
        self.fmt_heap_bytes = 0;
        self.held.release_down_to(self.exact_heap_bytes());
    }

    pub(super) fn clear_and_shrink(&mut self) {
        self.keys.clear();
        self.items.clear();
        self.fmt_heap_bytes = 0;
        self.keys.shrink_to_fit();
        self.items.shrink_to_fit();
        self.held.release_down_to(self.exact_heap_bytes());
    }

    /// Charges capacity + `item.formats` heap delta BEFORE growing, never dropping prior coverage.
    fn push_charged(
        &mut self,
        exec: &Executor,
        key: i64,
        item: SelectBatchItem,
    ) -> Result<(), PgError> {
        let next_keys_cap = if self.keys.len() == self.keys.capacity() {
            self.keys.capacity().saturating_mul(2).max(4)
        } else {
            self.keys.capacity()
        };
        let next_items_cap = if self.items.len() == self.items.capacity() {
            self.items.capacity().saturating_mul(2).max(4)
        } else {
            self.items.capacity()
        };
        let item_fmt_bytes = item.formats.heap_bytes();
        let next_fmt_heap = self.fmt_heap_bytes.saturating_add(item_fmt_bytes);
        let needed = next_keys_cap
            .saturating_mul(std::mem::size_of::<i64>())
            .saturating_add(next_items_cap.saturating_mul(std::mem::size_of::<SelectBatchItem>()))
            .saturating_add(next_fmt_heap);
        exec.ensure_scratch_charge(&mut self.held, needed)?;
        if next_keys_cap > self.keys.capacity() {
            let add = next_keys_cap.saturating_sub(self.keys.len());
            self.keys.reserve_exact(add);
        }
        if next_items_cap > self.items.capacity() {
            let add = next_items_cap.saturating_sub(self.items.len());
            self.items.reserve_exact(add);
        }
        let actual = self.exact_heap_bytes().saturating_add(item_fmt_bytes);
        if actual > self.held.charged_bytes()
            && let Err(err) = exec.ensure_scratch_charge(&mut self.held, actual)
        {
            self.clear_and_shrink();
            return Err(err);
        }
        self.keys.push(key);
        self.items.push(item);
        self.fmt_heap_bytes = next_fmt_heap;
        Ok(())
    }
}

/// Byte offsets of one buffered step inside a complete-buffered `BEGIN..COMMIT` `TxnPlan`.
#[derive(Clone, Copy)]
pub(super) struct TxnStepRange {
    bind_start: usize,
    exec_end: usize,
    step_end: usize,
    describe: bool,
    has_sync: bool,
}

/// Reusable scratch owned by [`Executor`] for complete-buffered `TxnPlan` step offsets,
/// persistently charged for its exact backing capacity (`AC-MB.1.2`).
#[derive(Default)]
pub(super) struct TxnPlanScratch {
    steps: Vec<TxnStepRange>,
    held: ScratchCharge,
}

impl TxnPlanScratch {
    pub(super) fn is_empty(&self) -> bool {
        self.steps.is_empty()
    }

    pub(super) fn has_allocation(&self) -> bool {
        self.exact_heap_bytes() > 0 || self.held.charged_bytes() > 0
    }

    fn exact_heap_bytes(&self) -> usize {
        self.steps
            .capacity()
            .saturating_mul(std::mem::size_of::<TxnStepRange>())
    }

    fn clear_items(&mut self) {
        self.steps.clear();
    }

    pub(super) fn clear_and_shrink(&mut self) {
        self.steps.clear();
        self.steps.shrink_to_fit();
        self.held.release_down_to(self.exact_heap_bytes());
    }

    fn push_charged(&mut self, exec: &Executor, step: TxnStepRange) -> Result<(), PgError> {
        if self.steps.len() == self.steps.capacity() {
            let next_cap = self.steps.capacity().saturating_mul(2).max(4);
            let needed = next_cap.saturating_mul(std::mem::size_of::<TxnStepRange>());
            exec.ensure_scratch_charge(&mut self.held, needed)?;
            let add = next_cap.saturating_sub(self.steps.len());
            self.steps.reserve_exact(add);
            let actual = self.exact_heap_bytes();
            if actual > self.held.charged_bytes()
                && let Err(err) = exec.ensure_scratch_charge(&mut self.held, actual)
            {
                self.clear_and_shrink();
                return Err(err);
            }
        }
        self.steps.push(step);
        Ok(())
    }
}

/// Reusable scratch owned by [`Executor`] for `WHERE pk = ANY($1)` deduplicated integer keys,
/// persistently charged for its exact backing capacity (`AC-MB.1.2`).
#[derive(Default)]
pub(super) struct AnyKeysScratch {
    keys: Vec<i64>,
    held: ScratchCharge,
}

impl AnyKeysScratch {
    pub(super) fn is_empty(&self) -> bool {
        self.keys.is_empty()
    }

    pub(super) fn has_allocation(&self) -> bool {
        self.exact_heap_bytes() > 0 || self.held.charged_bytes() > 0
    }

    fn exact_heap_bytes(&self) -> usize {
        self.keys
            .capacity()
            .saturating_mul(std::mem::size_of::<i64>())
    }

    fn clear_items(&mut self) {
        self.keys.clear();
    }

    pub(super) fn clear_and_shrink(&mut self) {
        self.keys.clear();
        self.keys.shrink_to_fit();
        self.held.release_down_to(self.exact_heap_bytes());
    }

    fn push_charged_capped(
        &mut self,
        exec: &Executor,
        key: i64,
        max_cap: Option<usize>,
    ) -> Result<(), PgError> {
        if self.keys.len() == self.keys.capacity() {
            let mut next_cap = self.keys.capacity().saturating_mul(2).max(4);
            if let Some(cap_limit) = max_cap {
                next_cap = next_cap.min(cap_limit.max(self.keys.len().saturating_add(1)));
            }
            let needed = next_cap.saturating_mul(std::mem::size_of::<i64>());
            exec.ensure_scratch_charge(&mut self.held, needed)?;
            let add = next_cap.saturating_sub(self.keys.len());
            self.keys.reserve_exact(add);
            let actual = self.exact_heap_bytes();
            if actual > self.held.charged_bytes()
                && let Err(err) = exec.ensure_scratch_charge(&mut self.held, actual)
            {
                self.clear_and_shrink();
                return Err(err);
            }
        }
        self.keys.push(key);
        Ok(())
    }
}

/// Pre-lowered point-`SELECT` template for `SELECT <cols> FROM <t> WHERE <pk> = ANY($1)`.
///
/// Compiles once per schema generation directly via typed `pg_bridge` AST (`WHERE (<pk> = ?1)`);
/// runtime binds decode the array parameter into deduplicated sorted `i64` keys and execute ONE
/// AMAC batch via `Statement::try_stream_point_batch_fast[_in_burst]` with zero per-bind `lower()`.
pub(super) struct AnyPointPlan {
    point_source: StmtSource,
    array_oid: u32,
    elem_oid: u32,
    /// Cached `Statement::is_point_select_batch_eligible()` verdict for this schema generation.
    eligible: Cell<Option<bool>>,
}

impl AnyPointPlan {
    fn held_bytes(&self) -> usize {
        std::mem::size_of::<usize>()
            .saturating_mul(2)
            .saturating_add(std::mem::size_of::<Self>())
            .saturating_add(self.point_source.held_bytes())
    }
}

/// RAII guard that clears `Executor::stored_scratch` on every exit path (normal return, fallback,
/// or error) so decoded `Stored::Text`/`Stored::Blob` parameter payloads are never retained past
/// binding.
struct ClearScratchOnDrop {
    scratch: Rc<RefCell<Vec<Stored>>>,
}

impl ClearScratchOnDrop {
    fn new(scratch: &Rc<RefCell<Vec<Stored>>>) -> Self {
        Self {
            scratch: Rc::clone(scratch),
        }
    }
}

impl Drop for ClearScratchOnDrop {
    fn drop(&mut self) {
        if let Ok(mut scratch) = self.scratch.try_borrow_mut() {
            scratch.clear();
        }
    }
}

/// RAII guard that clears `Executor::select_batch_scratch` items on every exit path while keeping
/// retained `Vec` capacity persistently charged until shrunk.
struct ClearSelectBatchOnDrop {
    scratch: Rc<RefCell<SelectBatchScratch>>,
}

impl ClearSelectBatchOnDrop {
    fn new(scratch: &Rc<RefCell<SelectBatchScratch>>) -> Self {
        Self {
            scratch: Rc::clone(scratch),
        }
    }
}

impl Drop for ClearSelectBatchOnDrop {
    fn drop(&mut self) {
        if let Ok(mut scratch) = self.scratch.try_borrow_mut() {
            scratch.clear_items();
        }
    }
}

/// RAII guard that clears `Executor::txn_plan_scratch` items on every exit path while keeping
/// retained `Vec` capacity persistently charged until shrunk.
struct ClearTxnPlanOnDrop {
    scratch: Rc<RefCell<TxnPlanScratch>>,
}

impl ClearTxnPlanOnDrop {
    fn new(scratch: &Rc<RefCell<TxnPlanScratch>>) -> Self {
        Self {
            scratch: Rc::clone(scratch),
        }
    }
}

impl Drop for ClearTxnPlanOnDrop {
    fn drop(&mut self) {
        if let Ok(mut scratch) = self.scratch.try_borrow_mut() {
            scratch.clear_items();
        }
    }
}

/// RAII guard that clears `Executor::any_keys_scratch` items on every exit path while keeping
/// retained `Vec` capacity persistently charged until shrunk.
struct ClearKeysOnDrop {
    scratch: Rc<RefCell<AnyKeysScratch>>,
}

impl ClearKeysOnDrop {
    fn new(scratch: &Rc<RefCell<AnyKeysScratch>>) -> Self {
        Self {
            scratch: Rc::clone(scratch),
        }
    }
}

impl Drop for ClearKeysOnDrop {
    fn drop(&mut self) {
        if let Ok(mut scratch) = self.scratch.try_borrow_mut() {
            scratch.clear_items();
        }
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
    /// Its result's columns and pre-encoded `RowDescription` bytes: none where it gives no rows.
    meta: Option<Rc<WireResultMeta>>,
    /// Eligible plain single-row `INSERT` plan for pipeline fusion, if any.
    pub(super) fused: Option<Rc<FusedInsertPlan>>,
    /// Its analysis, which each Bind reuses while the schema it was made against stands
    /// (`CachedPlanSource`'s query tree): none where it isn't an optimizable statement.
    analyzed: RefCell<Option<Analyzed>>,
    /// The engine program the last of its runs to end ran (`CachedPlan`): none until one ends.
    compiled: RefCell<Option<Compiled>>,
    _held: Option<LeasedCharge>,
}

/// A statement's analysis and the schema generation it was made at
/// ([`amphora_engine::Connection::schema_generation`], which changes with every change to the
/// schema and never repeats, so the analysis holds exactly while it is unchanged).
struct Analyzed {
    generation: u64,
    query: Rc<Query>,
    /// Its result's columns and pre-encoded `RowDescription` bytes as that schema has them.
    meta: Option<Rc<WireResultMeta>>,
    /// Pre-lowered zero-alloc parameter template for steady-state Bind/Execute, when eligible.
    template: Option<Rc<WireTemplatePlan>>,
    /// Pre-lowered single-key point-`SELECT` template for `WHERE pk = ANY($1)` AMAC batching.
    any_point: Option<Rc<AnyPointPlan>>,
    /// Declared last so `query`, `meta`, `template`, and `any_point` drop before refunding.
    _held: Option<LeasedCharge>,
}

/// Cache identity of a compiled [`Prepared`] program.
#[derive(PartialEq)]
enum CompiledKey {
    Template,
    Bridged(Arc<engine_ast::Stmt>),
    Sql(Arc<str>),
}

/// An engine program, ready to run, and what it was compiled from: its typed bridged AST, lowered
/// SQL fallback, or `CompiledKey::Template` for `Analyzed::template` at `generation`. A Bind
/// matching the same key at the same generation runs it rather than compiling its own; the engine
/// recompiles a program whose connection settings changed (its `PrepareContext`).
pub(super) struct Compiled {
    statement: Box<Statement>,
    key: CompiledKey,
    generation: u64,
    held: Option<Charge>,
}

/// How a paired SELECT's run was answered ([`Executor::bind_paired_select`]).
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

    /// Gives `statement`, compiled from `source`, back to the statement it came from, in place of
    /// any program kept there; a program that can't be made ready again is let go.
    pub(super) fn give_back(self, statement: Statement, source: &StmtSource) {
        self.give_back_boxed(Box::new(statement), source);
    }

    fn give_back_boxed(self, mut statement: Box<Statement>, source: &StmtSource) {
        if statement.reset().is_err() {
            return;
        }
        statement.clear_bindings();
        if let Ok(mut kept) = self.home.compiled.try_borrow_mut() {
            *kept = Some(Compiled {
                statement,
                key: source.key(),
                generation: self.generation,
                held: self.held,
            });
        }
    }

    /// Gives `statement`, compiled from the prepared statement's [`WireTemplatePlan`], back with
    /// zero `String` allocation.
    pub(super) fn give_back_template(self, statement: Statement) {
        self.give_back_template_boxed(Box::new(statement));
    }

    fn give_back_template_boxed(self, mut statement: Box<Statement>) {
        if statement.reset().is_err() {
            return;
        }
        statement.clear_bindings();
        if let Ok(mut kept) = self.home.compiled.try_borrow_mut() {
            *kept = Some(Compiled {
                statement,
                key: CompiledKey::Template,
                generation: self.generation,
                held: self.held,
            });
        }
    }
}

impl Prepared {
    /// Its kept program, taken to run, where it was compiled from `source` at `generation`. A kept
    /// program that wasn't is let go: the generation it was compiled at never comes back, and the
    /// program this run compiles takes its place.
    fn take_compiled_boxed(
        &self,
        source: &StmtSource,
        generation: u64,
    ) -> Option<(Box<Statement>, Option<Charge>)> {
        let kept = self.compiled.try_borrow_mut().ok()?.take()?;
        let matches = kept.generation == generation
            && match (&kept.key, source) {
                (CompiledKey::Bridged(a), StmtSource::Bridged { stmt: b, .. }) => {
                    Arc::ptr_eq(a, b) || a == b
                }
                (CompiledKey::Sql(a), StmtSource::Sql(b)) => a.as_ref() == b.as_ref(),
                _ => false,
            };
        if matches {
            Some((kept.statement, kept.held))
        } else {
            None
        }
    }

    /// Its kept template program, taken to run as an 8-byte `Box<Statement>` move (zero multi-KiB
    /// `Statement` `memmove`), where it was compiled from [`WireTemplatePlan`] at `generation`.
    fn take_template_compiled_boxed(
        &self,
        generation: u64,
    ) -> Option<(Box<Statement>, Option<Charge>)> {
        let kept = self.compiled.try_borrow_mut().ok()?.take()?;
        if kept.generation == generation && kept.key == CompiledKey::Template {
            Some((kept.statement, kept.held))
        } else {
            None
        }
    }

    fn take_template_compiled(&self, generation: u64) -> Option<(Statement, Option<Charge>)> {
        self.take_template_compiled_boxed(generation)
            .map(|(stmt, held)| (*stmt, held))
    }

    /// Its kept program, taken out: none where it keeps none.
    pub(super) fn take_kept(&self) -> Option<Compiled> {
        self.compiled.try_borrow_mut().ok()?.take()
    }

    /// Drops cached analysis (`WireTemplatePlan`, `AnyPointPlan`, `Query`) and compiled engine
    /// `Statement` / `BridgedAst` on replicated DDL, snapshot install, or leader change (`S2b`).
    pub(super) fn invalidate_cached(&self) {
        if let Ok(mut analyzed) = self.analyzed.try_borrow_mut() {
            let _ = analyzed.take();
        }
        if let Ok(mut compiled) = self.compiled.try_borrow_mut() {
            let _ = compiled.take();
        }
    }

    /// Classification for unified `Bind + [Describe] + Execute` execution on the unnamed portal.
    pub(super) fn paired_kind(&self) -> Option<PairedKind> {
        match (self.what, self.statement) {
            (What::Optimizable(Command::Select), Some(id)) if self.meta.is_some() => {
                Some(PairedKind::Select(id))
            }
            (
                What::Optimizable(cmd @ (Command::Insert | Command::Update | Command::Delete)),
                Some(id),
            ) => Some(PairedKind::Dml(cmd, id)),
            (What::Txn(control), Some(_)) if self.params.is_empty() => {
                Some(PairedKind::Txn(control))
            }
            _ => None,
        }
    }
}

/// What a compiled program is charged with: what the engine counts the statement holding
/// (`Statement::memory_footprint_bytes`: itself, its program, registers, bound parameters,
/// cursors, and any owned `BridgedAst`), plus the SQL key buffer when `StmtSource::Sql` keeps a
/// separate `Arc<str>`. `StmtSource::Bridged` shares the exact same `Arc<ast::Stmt>` already
/// counted inside `PreparedProgram::bridged_ast`, so it is not charged twice.
fn compiled_bytes(statement: &Statement, lowered: &LoweredStmt) -> usize {
    let extra_key_bytes = match &lowered.source {
        StmtSource::Bridged { .. } => 0,
        StmtSource::Sql(_) => lowered.source.held_bytes(),
    };
    statement
        .memory_footprint_bytes()
        .saturating_add(extra_key_bytes)
}

/// Charge for a compiled template program (`WireTemplatePlan` / `AnyPointPlan` /
/// `FusedInsertPlan`) whose `StmtSource` is already charged inside [`Analyzed`]. For
/// `StmtSource::Bridged`, `PreparedProgram::bridged_ast` shares the same `Arc<ast::Stmt>` via
/// `Arc::clone`, so its `heap_bytes` are deducted to avoid double-charging `Use::Sessions`.
fn compiled_template_bytes(statement: &Statement, source: &StmtSource) -> usize {
    let shared_ast_bytes = match source {
        StmtSource::Bridged { heap_bytes, .. } => *heap_bytes,
        StmtSource::Sql(_) => 0,
    };
    statement
        .memory_footprint_bytes()
        .saturating_sub(shared_ast_bytes)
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
    Optimizable(Command),
    /// Plain `BEGIN` / `START TRANSACTION` / `COMMIT` / `ROLLBACK` with no transaction options.
    Txn(TxnControl),
    /// COMMIT or ROLLBACK with extra options, which a failed block still takes (`IsTransactionExitStmt`).
    Exit,
    Show,
    Utility,
}

impl What {
    fn is_optimizable(self) -> bool {
        matches!(self, Self::Optimizable(_))
    }

    fn is_exit(self) -> bool {
        matches!(
            self,
            Self::Exit | Self::Txn(TxnControl::Commit | TxnControl::Rollback)
        )
    }
}

/// A result's columns, one allocation a statement, its kept analysis and its portals share.
type Columns = Rc<[Field]>;

/// Cached analysis view returned by [`Executor::analysis_of`].
struct AnalyzedRef {
    query: Rc<Query>,
    meta: Option<Rc<WireResultMeta>>,
    template: Option<Rc<WireTemplatePlan>>,
    any_point: Option<Rc<AnyPointPlan>>,
}

/// A portal (src/include/utils/portal.h).
pub(super) struct Portal {
    meta: Option<Rc<WireResultMeta>>,
    formats: FormatSpec,
    run: Run,
    _held: Vec<LeasedCharge>,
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
    /// A statement that changes rows, lowered dynamically, and its prepared statement.
    Change(Command, LoweredStmt, Rc<Prepared>),
    /// A pre-bound `WireTemplatePlan` DML statement ready to execute without lowering.
    ChangeTemplate {
        command: Command,
        source: StmtSource,
        values: Vec<Stored>,
        prepared: Rc<Prepared>,
    },
    /// Materialized single-row fused `INSERT` portal (e.g., bound before a `Flush`/`Describe`).
    FusedInsert {
        plan: Rc<FusedInsertPlan>,
        values: Vec<Stored>,
    },
    /// Plain transaction-control command (`BEGIN`/`COMMIT`/`ROLLBACK`) with zero SQL parsing.
    Txn(TxnControl),
    /// Refuses what the planner leaves to the statement's run ([`amphora_pg_analysis::Error::runs`]).
    Refused(PgError),
    Utility(Rc<Prepared>),
    /// Nothing: it ran, or its transaction failed (`PORTAL_DONE`, `PORTAL_FAILED`).
    Done,
    /// A change that ran, kept as it was for its transaction's commit to be tried again
    /// ([`Executor::try_again`]).
    Ran(Box<Run>),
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
    Select(LoweredStmt),
    Change(Command, LoweredStmt),
}

/// A Bind's result formats, which name none, one for every column, or one each.
fn formats_fit(formats: &FormatSpec, columns: usize) -> Result<(), PgError> {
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
    let integer = match value {
        ValueRef::Numeric(Numeric::Integer(integer)) => Some(integer),
        _ => None,
    };
    match (type_oid, format, integer, value) {
        (type_oid::INT4, 0, Some(integer), _) => match i32::try_from(integer) {
            Ok(integer) => {
                wire::write_i64_decimal(out, i64::from(integer));
                true
            }
            Err(_) => false,
        },
        (type_oid::INT4, 1, Some(integer), _) => match i32::try_from(integer) {
            Ok(integer) => {
                out.extend_from_slice(&integer.to_be_bytes());
                true
            }
            Err(_) => false,
        },
        (type_oid::INT8, 0, Some(integer), _) => {
            wire::write_i64_decimal(out, integer);
            true
        }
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
            meta: None,
            formats: FormatSpec::default(),
            run: Run::Done,
            _held: Vec::new(),
        }
    }

    /// A completed portal (`PORTAL_DONE`) retaining its charge until close or transaction end.
    pub(super) fn done_with_charge(charge: Option<LeasedCharge>) -> Self {
        Self {
            meta: None,
            formats: FormatSpec::default(),
            run: Run::Done,
            _held: charge.into_iter().collect(),
        }
    }

    /// A materialized fused `INSERT` portal ready to execute via normal `Execute`.
    pub(super) fn fused_insert(
        plan: Rc<FusedInsertPlan>,
        values: Vec<Stored>,
        held: Vec<LeasedCharge>,
    ) -> Self {
        Self {
            meta: None,
            formats: FormatSpec::default(),
            run: Run::FusedInsert { plan, values },
            _held: held,
        }
    }

    /// Whether it waits to be run, or to go on (`PORTAL_READY`).
    pub(super) fn is_ready(&self) -> bool {
        !matches!(self.run, Run::Done | Run::Ran(_))
    }

    /// Whether it runs a statement when it is executed, not when it was bound: no transaction's end.
    pub(super) fn runs_at_execute(&self) -> bool {
        match &self.run {
            Run::Change(..) | Run::ChangeTemplate { .. } | Run::FusedInsert { .. } => true,
            Run::Utility(prepared) => !prepared.what.is_exit(),
            Run::Empty
            | Run::Rows { .. }
            | Run::Show(_)
            | Run::Txn(_)
            | Run::Refused(_)
            | Run::Done
            | Run::Ran(_) => false,
        }
    }

    /// Makes a change that ran one to run again; whether it was one.
    pub(super) fn rewind(&mut self) -> bool {
        match std::mem::replace(&mut self.run, Run::Done) {
            Run::Ran(run) => {
                self.run = *run;
                true
            }
            run => {
                self.run = run;
                false
            }
        }
    }

    /// The program kept on the prepared statement it runs, taken out: none where it runs none.
    pub(super) fn take_kept(&self) -> Option<Compiled> {
        match &self.run {
            Run::Change(_, _, prepared)
            | Run::ChangeTemplate { prepared, .. }
            | Run::Utility(prepared) => prepared.take_kept(),
            Run::Empty
            | Run::Rows { .. }
            | Run::Show(_)
            | Run::FusedInsert { .. }
            | Run::Txn(_)
            | Run::Refused(_)
            | Run::Done
            | Run::Ran(_) => None,
        }
    }

    /// Its transaction failed (`AtAbort_Portals`): its rows go, its columns stay.
    pub(super) fn fail(&mut self) {
        self.run = Run::Done;
        self.formats = FormatSpec::default();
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
            | ExprKind::ScalarArrayOp { .. }
            | ExprKind::CurrentTimestamp => 0,
            ExprKind::Const(Some(value)) => value_heap_bytes(value),
            ExprKind::Agg { args, .. }
            | ExprKind::Op { args, .. }
            | ExprKind::Func { args, .. }
            | ExprKind::Bool { args, .. }
            | ExprKind::Array { elements: args } => copy_buffer_bytes(args),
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
/// and every heap buffer inside it), its [`WireResultMeta`], its [`WireTemplatePlan`], and its
/// [`AnyPointPlan`].
fn analyzed_bytes(
    query: &Query,
    meta: Option<&WireResultMeta>,
    template: Option<&WireTemplatePlan>,
    any_point: Option<&AnyPointPlan>,
) -> usize {
    std::mem::size_of::<usize>()
        .saturating_mul(2)
        .saturating_add(query_held_bytes(query))
        .saturating_add(meta.map_or(0, WireResultMeta::held_bytes))
        .saturating_add(template.map_or(0, WireTemplatePlan::held_bytes))
        .saturating_add(any_point.map_or(0, AnyPointPlan::held_bytes))
}

/// CommandComplete tag prefix for an optimizable command (`INSERT 0 `, `UPDATE `, `DELETE `,
/// `SELECT `), avoiding per-`Execute` `format!` string allocation.
const fn command_prefix(command: Command) -> &'static [u8] {
    match command {
        Command::Insert => b"INSERT 0 ",
        Command::Delete => b"DELETE ",
        Command::Update => b"UPDATE ",
        Command::Select => b"SELECT ",
    }
}

/// Two distinct valid non-NULL sentinel values per `type_oid` used strictly as bind-slot
/// identification markers when matching engine `?k` parameters to `$j` wire parameters.
/// Because [`build_wire_template`] structurally rejects every non-leaf parameter-bearing
/// expression lacking a runtime node (`Var` or `Agg`), `lower_without_fields` cannot
/// constant-fold any parameter-bearing subtree under these markers.
fn probe_pair(type_oid: u32) -> Option<(Value, Value)> {
    Some(match type_oid {
        type_oid::INT4 => (Value::Int4(101), Value::Int4(202)),
        type_oid::INT8 => (Value::Int8(1001), Value::Int8(2002)),
        type_oid::BOOL => (Value::Bool(true), Value::Bool(false)),
        type_oid::TEXT | type_oid::VARCHAR | type_oid::BPCHAR | type_oid::NAME => {
            (Value::Text("a".to_owned()), Value::Text("b".to_owned()))
        }
        type_oid::OID | type_oid::REGCLASS => (Value::Oid(101), Value::Oid(202)),
        type_oid::CHAR => (Value::Char(b'a'), Value::Char(b'b')),
        type_oid::TIMESTAMP | type_oid::TIMESTAMPTZ => (Value::Timestamp(0), Value::Timestamp(1)),
        _ => return None,
    })
}

/// Scalar PG types whose text and binary wire representations decode directly into engine
/// [`Stored`] without timezone/session dependencies or intermediate `PgValue` allocations.
fn is_direct_wire_decode_type(oid: u32) -> bool {
    matches!(
        oid,
        type_oid::INT4 | type_oid::INT8 | type_oid::BOOL | type_oid::TEXT | type_oid::VARCHAR
    )
}

/// Whether `id` resolves to a bare column reference (`Var` or `Relabel(Var)`), which can never
/// raise a runtime error (unlike e.g. `1 / col`) when paired with a `NULL` parameter.
fn is_bare_var(exprs: &Exprs, id: ExprId) -> bool {
    match exprs.get(id).map(|e| &e.kind) {
        Ok(ExprKind::Var { .. }) => true,
        Ok(ExprKind::Relabel { arg, .. }) => {
            matches!(exprs.get(*arg).map(|e| &e.kind), Ok(ExprKind::Var { .. }))
        }
        _ => false,
    }
}

/// Structural shape of a `CURRENT_TIMESTAMP` expression inside a [`WireTemplatePlan`] candidate.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NowShape {
    None,
    /// Bare `CURRENT_TIMESTAMP` (`TIMESTAMPTZ`).
    Tz,
    /// Direct `timestamptz_timestamp(CURRENT_TIMESTAMP)` (`TIMESTAMP` without time zone).
    Local,
}

/// Builds a fail-closed, structurally verified [`WireTemplatePlan`] once per schema generation.
///
/// Any statement with CTEs, subqueries, set operations, row locking, dynamic SQL, volatile
/// functions, `CASE`/`COALESCE`/sublinks, `LIMIT` referencing parameters/timestamps,
/// `bpchar`/`varchar(n)` or other function coercions over parameters, or unsupported
/// `CURRENT_TIMESTAMP` wrappers returns `None` and falls back to `lower_without_fields` cleanly.
/// Strict-`NULL` safety (`null_safe`) propagates bottom-up across the expression arena so nested
/// parameter-bearing expressions never lose strict-`NULL` short-circuiting.
fn build_wire_template(
    tree: &Tree,
    query: &Query,
    node: &Node,
    session_a: &amphora_pg_analysis::Session<'_>,
    session_b: &amphora_pg_analysis::Session<'_>,
) -> Option<WireTemplatePlan> {
    if query.locking.is_some() {
        return None;
    }
    let mut null_safe = true;
    match node {
        Node::SelectStmt(select) => {
            if select.with_clause.is_some() || select.op != 0 || select.limit_offset.is_some() {
                return None;
            }
            // A strict-NULL `HAVING` predicate or multi-table `JOIN` predicate (`where_empty`,
            // `on_empty`, `mark_null_extended`) can fold to constant NULL and short-circuit
            // cross-clause evaluation (avoiding e.g. `22012` in `ON` or `WHERE`), so `NULL`
            // parameters must fall back to `lower_without_fields`.
            if select.having_clause.is_some() || query.tables.len() > 1 {
                null_safe = false;
            }
        }
        Node::InsertStmt {
            with_clause: None,
            select_stmt,
            ..
        } => {
            if let Some(sel_id) = select_stmt {
                let Ok(Node::SelectStmt(select)) = tree.get(*sel_id) else {
                    return None;
                };
                if select.with_clause.is_some()
                    || select.op != 0
                    || select.limit_count.is_some()
                    || select.limit_offset.is_some()
                {
                    return None;
                }
                if select.having_clause.is_some() {
                    null_safe = false;
                }
            }
        }
        Node::UpdateStmt {
            with_clause: None, ..
        }
        | Node::DeleteStmt {
            with_clause: None, ..
        } => {}
        _ => return None,
    }
    if query.tables.len() > 1 {
        null_safe = false;
    }
    // Reject CTE references, FROM-subqueries (`outputs`), `generate_series`, and `excluded`.
    if query
        .tables
        .iter()
        .any(|t| t.oid == 0 || t.series.is_some() || t.outputs.is_some())
    {
        return None;
    }

    let mut has_current_timestamp = false;
    let mut param_referenced = vec![false; query.params.len()];
    let mut addr_to_idx: BTreeMap<usize, usize> = BTreeMap::new();
    let mut has_param: Vec<bool> = Vec::new();
    let mut has_runtime: Vec<bool> = Vec::new();
    let mut now_shape: Vec<NowShape> = Vec::new();
    let is_direct_param =
        |id: ExprId| matches!(query.exprs.get(id).map(|e| &e.kind), Ok(ExprKind::Param(_)));

    for (idx, expr) in query.exprs.iter().enumerate() {
        let resolve_child = |id: ExprId| -> Option<usize> {
            let child = query.exprs.get(id).ok()?;
            let &child_idx = addr_to_idx.get(&std::ptr::from_ref(child).addr())?;
            if child_idx < idx {
                Some(child_idx)
            } else {
                None
            }
        };
        let child_has_param = |id: ExprId| -> Option<bool> {
            let child_idx = resolve_child(id)?;
            has_param.get(child_idx).copied()
        };
        let child_has_runtime = |id: ExprId| -> Option<bool> {
            let child_idx = resolve_child(id)?;
            has_runtime.get(child_idx).copied()
        };
        let child_now = |id: ExprId| -> Option<NowShape> {
            let child_idx = resolve_child(id)?;
            now_shape.get(child_idx).copied()
        };

        let mut node_has_param = false;
        let mut node_has_runtime = false;
        let mut node_now = NowShape::None;

        match &expr.kind {
            ExprKind::Param(num) => {
                let slot_idx = usize::try_from(*num).ok()?.checked_sub(1)?;
                let slot = param_referenced.get_mut(slot_idx)?;
                *slot = true;
                node_has_param = true;
            }
            ExprKind::CurrentTimestamp => {
                if expr.type_oid != type_oid::TIMESTAMPTZ {
                    return None;
                }
                has_current_timestamp = true;
                node_now = NowShape::Tz;
            }
            ExprKind::Const(_) => {}
            ExprKind::Var { .. } => {
                node_has_runtime = true;
            }
            ExprKind::Func { function, args, .. } => {
                if function.volatile == b'v' || function.src.starts_with("__pg_") {
                    return None;
                }
                let mut any_now = false;
                for &arg in args {
                    if child_has_param(arg)? {
                        return None;
                    }
                    if child_has_runtime(arg)? {
                        node_has_runtime = true;
                    }
                    if child_now(arg)? != NowShape::None {
                        any_now = true;
                    }
                }
                if any_now {
                    let [only] = args.as_slice() else {
                        return None;
                    };
                    if function.src == "timestamptz_timestamp"
                        && expr.type_oid == type_oid::TIMESTAMP
                        && child_now(*only)? == NowShape::Tz
                    {
                        node_now = NowShape::Local;
                    } else {
                        return None;
                    }
                }
            }
            ExprKind::Op { function, args, .. } => {
                let mut any_param = false;
                let mut any_direct = false;
                for &arg in args {
                    if child_now(arg)? != NowShape::None {
                        return None;
                    }
                    if child_has_runtime(arg)? {
                        node_has_runtime = true;
                    }
                    if child_has_param(arg)? {
                        any_param = true;
                    }
                    if is_direct_param(arg) {
                        any_direct = true;
                    }
                }
                if any_param {
                    if !function.strict {
                        return None;
                    }
                    node_has_param = true;
                    if any_direct {
                        let [left, right] = args.as_slice() else {
                            return None;
                        };
                        let other = if is_direct_param(*left) && !is_direct_param(*right) {
                            *right
                        } else if is_direct_param(*right) && !is_direct_param(*left) {
                            *left
                        } else {
                            return None;
                        };
                        if child_has_param(other)? {
                            return None;
                        }
                        match query.exprs.get(other).map(|e| &e.kind) {
                            Ok(
                                ExprKind::Param(_)
                                | ExprKind::Const(_)
                                | ExprKind::CurrentTimestamp,
                            )
                            | Err(_) => return None,
                            Ok(_) if is_bare_var(&query.exprs, other) => {}
                            Ok(_) => {
                                null_safe = false;
                            }
                        }
                    } else {
                        // Any strict op over a descendant parameter-bearing expression (e.g.
                        // `(10 / denom) + (amt + $1)`) can fold to NULL when `$1 IS NULL`,
                        // short-circuiting sibling evaluation in `lower_without_fields`.
                        null_safe = false;
                    }
                }
            }
            ExprKind::Relabel { arg, .. }
            | ExprKind::ViaIo { arg, .. }
            | ExprKind::NullTest { arg, .. } => {
                if child_now(*arg)? != NowShape::None || is_direct_param(*arg) {
                    return None;
                }
                node_has_runtime = child_has_runtime(*arg)?;
                if child_has_param(*arg)? {
                    if matches!(&expr.kind, ExprKind::ViaIo { .. }) {
                        return None;
                    }
                    node_has_param = true;
                    null_safe = false;
                }
            }
            ExprKind::ScalarArrayOp { left, right, .. } => {
                if child_now(*left)? != NowShape::None
                    || child_now(*right)? != NowShape::None
                    || is_direct_param(*left)
                    || is_direct_param(*right)
                {
                    return None;
                }
                node_has_runtime = child_has_runtime(*left)? || child_has_runtime(*right)?;
                if child_has_param(*left)? || child_has_param(*right)? {
                    node_has_param = true;
                    null_safe = false;
                }
            }
            ExprKind::Agg { args, .. } => {
                node_has_runtime = true;
                let mut any_param = false;
                for &arg in args {
                    if child_now(arg)? != NowShape::None || is_direct_param(arg) {
                        return None;
                    }
                    if child_has_param(arg)? {
                        any_param = true;
                    }
                }
                if any_param {
                    node_has_param = true;
                    null_safe = false;
                }
            }
            ExprKind::Bool { args, .. } | ExprKind::Array { elements: args } => {
                let mut any_param = false;
                for &arg in args {
                    if child_now(arg)? != NowShape::None || is_direct_param(arg) {
                        return None;
                    }
                    if child_has_runtime(arg)? {
                        node_has_runtime = true;
                    }
                    if child_has_param(arg)? {
                        any_param = true;
                    }
                }
                if any_param {
                    node_has_param = true;
                    null_safe = false;
                }
            }
        }

        // Exact dual of `Exprs::constant()`: any non-`Param` node containing a parameter and no
        // runtime node (`Var` / `Agg`) is constant-folded by `lower_without_fields`, so reject it.
        if !matches!(expr.kind, ExprKind::Param(_)) && node_has_param && !node_has_runtime {
            return None;
        }

        addr_to_idx.insert(std::ptr::from_ref(expr).addr(), idx);
        has_param.push(node_has_param);
        has_runtime.push(node_has_runtime);
        now_shape.push(node_now);
    }

    if let Some(limit_id) = query.limit {
        let limit_expr = query.exprs.get(limit_id).ok()?;
        let &limit_idx = addr_to_idx.get(&std::ptr::from_ref(limit_expr).addr())?;
        if has_param.get(limit_idx).copied().unwrap_or(true)
            || now_shape.get(limit_idx).copied().unwrap_or(NowShape::Tz) != NowShape::None
        {
            return None;
        }
    }

    let mut probe_a: Vec<Option<Value>> = Vec::with_capacity(query.params.len());
    let mut probe_b: Vec<Option<Value>> = Vec::with_capacity(query.params.len());
    for &oid in &query.params {
        let (a, b) = probe_pair(oid)?;
        probe_a.push(Some(a));
        probe_b.push(Some(b));
    }

    let base = lower_ir_without_fields(query, session_a, &probe_a).ok()?;
    let ast = Connection::pg_ir_to_ast(&base.stmt).ok()?;
    let mut slots: Vec<Option<ParamBinding>> = std::iter::repeat_with(|| None)
        .take(base.binds.len())
        .collect();
    let mut perturbed = probe_a.clone();

    for (j, &param_oid) in query.params.iter().enumerate() {
        let b_val = probe_b.get(j).cloned()?;
        let a_val = probe_a.get(j).cloned()?;
        if let Some(slot) = perturbed.get_mut(j) {
            *slot = b_val.clone();
        }
        let next = lower_ir_without_fields(query, session_a, &perturbed).ok()?;
        if let Some(slot) = perturbed.get_mut(j) {
            *slot = a_val.clone();
        }
        if next.stmt != base.stmt || next.binds.len() != base.binds.len() {
            return None;
        }
        let mut matched_any = false;
        for (k, (base_bind, next_bind)) in base.binds.iter().zip(&next.binds).enumerate() {
            if base_bind != next_bind {
                if base_bind.0 != param_oid
                    || next_bind.0 != param_oid
                    || base_bind.1 != a_val
                    || next_bind.1 != b_val
                {
                    return None;
                }
                let target = slots.get_mut(k)?;
                if target.is_some() {
                    return None;
                }
                *target = Some(ParamBinding::DirectWire {
                    wire_idx: j,
                    type_oid: param_oid,
                });
                matched_any = true;
            }
        }
        if param_referenced.get(j).copied().unwrap_or(false) && !matched_any {
            return None;
        }
    }

    if has_current_timestamp {
        let ts_next = lower_ir_without_fields(query, session_b, &probe_a).ok()?;
        if ts_next.stmt != base.stmt || ts_next.binds.len() != base.binds.len() {
            return None;
        }
        let now_a = session_a.now?;
        let now_b = session_b.now?;
        let local_a = datetime::to_timestamp(now_a, session_a.time_zone).ok()?;
        let local_b = datetime::to_timestamp(now_b, session_b.time_zone).ok()?;
        let mut matched_ts = false;
        for (k, (base_bind, next_bind)) in base.binds.iter().zip(&ts_next.binds).enumerate() {
            if base_bind != next_bind {
                let binding = if base_bind.0 == type_oid::TIMESTAMPTZ
                    && next_bind.0 == type_oid::TIMESTAMPTZ
                    && base_bind.1 == Some(Value::Timestamp(now_a))
                    && next_bind.1 == Some(Value::Timestamp(now_b))
                {
                    ParamBinding::CurrentTimestamp
                } else if base_bind.0 == type_oid::TIMESTAMP
                    && next_bind.0 == type_oid::TIMESTAMP
                    && base_bind.1 == Some(Value::Timestamp(local_a))
                    && next_bind.1 == Some(Value::Timestamp(local_b))
                {
                    ParamBinding::CurrentTimestampLocal
                } else {
                    return None;
                };
                let target = slots.get_mut(k)?;
                if target.is_some() {
                    return None;
                }
                *target = Some(binding);
                matched_ts = true;
            }
        }
        if !matched_ts {
            return None;
        }
    }

    let mut bindings = Vec::with_capacity(base.binds.len());
    for (k, slot) in slots.into_iter().enumerate() {
        if let Some(binding) = slot {
            bindings.push(binding);
        } else {
            let (type_oid, val) = base.binds.get(k)?;
            let stored = match val {
                None => Stored::Null,
                Some(v) => to_engine(*type_oid, v).ok()?,
            };
            bindings.push(ParamBinding::Const(stored));
        }
    }

    let direct_wire_decode = query
        .params
        .iter()
        .all(|oid| is_direct_wire_decode_type(*oid));
    Some(WireTemplatePlan {
        source: StmtSource::bridged(ast),
        bindings: bindings.into_boxed_slice(),
        null_safe,
        direct_wire_decode,
    })
}

/// Builds a fail-closed [`AnyPointPlan`] for single-table `SELECT <cols> FROM <t> WHERE <pk> = ANY($1)`
/// over `int4[]` or `int8[]`, lowering directly via `any_point_select_ir` into a `WHERE <pk> = ?1`
/// bridged AST so the engine's existing `DirectPlan::PointSelect` and
/// `Statement::try_stream_point_batch_fast[_in_burst]` execute an array of `K` keys in ONE AMAC
/// batch with zero per-bind `lower()` calls or SQL string rewriting.
fn build_any_point_plan(
    query: &Query,
    node: &Node,
    session_a: &amphora_pg_analysis::Session<'_>,
) -> Option<AnyPointPlan> {
    if query.command != Command::Select
        || query.locking.is_some()
        || !query.group.is_empty()
        || !query.sort.is_empty()
        || query.limit.is_some()
        || query.targets.is_empty()
    {
        return None;
    }
    let Node::SelectStmt(select) = node else {
        return None;
    };
    if select.with_clause.is_some()
        || select.op != 0
        || !select.distinct_clause.is_empty()
        || select.into_clause.is_some()
        || !select.group_clause.is_empty()
        || select.having_clause.is_some()
        || !select.window_clause.is_empty()
        || !select.values_lists.is_empty()
        || !select.sort_clause.is_empty()
        || select.limit_count.is_some()
        || select.limit_offset.is_some()
        || !select.locking_clause.is_empty()
    {
        return None;
    }
    let [table] = query.tables.as_slice() else {
        return None;
    };
    if table.oid == 0 || table.series.is_some() || table.outputs.is_some() {
        return None;
    }
    let [array_oid] = query.params.as_slice() else {
        return None;
    };
    let (elem_oid, expected_op) = match *array_oid {
        INT4ARRAY_OID => (type_oid::INT4, "int4eq"),
        INT8ARRAY_OID => (type_oid::INT8, "int8eq"),
        _ => return None,
    };
    let filter_id = query.filter?;
    let filter_expr = query.exprs.get(filter_id).ok()?;
    let ExprKind::ScalarArrayOp {
        operator: _,
        function,
        use_or: true,
        left,
        right,
    } = &filter_expr.kind
    else {
        return None;
    };
    if function.src != expected_op {
        return None;
    }
    let left_expr = query.exprs.get(*left).ok()?;
    if left_expr.type_oid != elem_oid || !matches!(left_expr.kind, ExprKind::Var { table: 0, .. }) {
        return None;
    }
    let mut right_id = *right;
    if let Ok(Expr {
        kind: ExprKind::Relabel { arg, .. },
        type_oid,
        ..
    }) = query.exprs.get(right_id)
        && *type_oid == *array_oid
    {
        right_id = *arg;
    }
    let right_expr = query.exprs.get(right_id).ok()?;
    if right_expr.type_oid != *array_oid || !matches!(right_expr.kind, ExprKind::Param(1)) {
        return None;
    }
    // Every projected target must be a bare column reference on table 0 with no junk targets.
    for target in &query.targets {
        if target.junk || !is_bare_var(&query.exprs, target.expr) {
            return None;
        }
    }
    // Verify no unexpected parameter, timestamp, volatile function, or aggregate exists anywhere.
    let mut param_count = 0usize;
    for expr in query.exprs.iter() {
        match &expr.kind {
            ExprKind::Param(1) => param_count = param_count.saturating_add(1),
            ExprKind::Param(_) | ExprKind::CurrentTimestamp | ExprKind::Agg { .. } => {
                return None;
            }
            ExprKind::Func { function, .. }
                if function.volatile == b'v' || function.src.starts_with("__pg_") =>
            {
                return None;
            }
            _ => {}
        }
    }
    if param_count != 1 {
        return None;
    }
    let point_ir = any_point_select_ir(query, session_a)?;
    let point_ast = Connection::pg_ir_to_ast(&point_ir).ok()?;
    Some(AnyPointPlan {
        point_source: StmtSource::bridged(point_ast),
        array_oid: *array_oid,
        elem_oid,
        eligible: Cell::new(None),
    })
}

/// Validates a 0-parameter `Bind` payload (`BEGIN`/`COMMIT`) without mutating session state.
fn validate_zero_param_bind(mut values: Values<'_>) -> bool {
    let Ok(param_formats) = values.formats() else {
        return false;
    };
    let Ok(count) = values.count() else {
        return false;
    };
    if count != 0 || param_formats.given() > 1 {
        return false;
    }
    let Ok(_result_formats) = values.formats() else {
        return false;
    };
    values.end().is_ok()
}

/// Decodes a single non-NULL `INT4` or `INT8` Bind parameter plus result formats without mutating
/// session state or allocating, returning `None` on NULL, invalid format/count, or malformed input
/// so single-operation execution produces exact PG 19 semantics and errors.
fn decode_single_int_bind(
    key_oid: u32,
    columns_len: usize,
    mut values: Values<'_>,
) -> Option<(i64, FormatSpec)> {
    let param_formats = values.formats().ok()?;
    let count = values.count().ok()?;
    if count != 1 || param_formats.given() > 1 {
        return None;
    }
    let raw = values.value().ok()??;
    let key = match (param_formats.of(0), key_oid) {
        (0, type_oid::INT4) => {
            let s = text(raw).ok()?;
            let trimmed =
                s.trim_matches(|c: char| matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c'));
            i64::from(trimmed.parse::<i32>().ok()?)
        }
        (0, type_oid::INT8) => {
            let s = text(raw).ok()?;
            let trimmed =
                s.trim_matches(|c: char| matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c'));
            trimmed.parse::<i64>().ok()?
        }
        (1, type_oid::INT4) if raw.len() == 4 => {
            let arr: [u8; 4] = raw.try_into().ok()?;
            i64::from(i32::from_be_bytes(arr))
        }
        (1, type_oid::INT8) if raw.len() == 8 => {
            let arr: [u8; 8] = raw.try_into().ok()?;
            i64::from_be_bytes(arr)
        }
        _ => return None,
    };
    let result_formats = values.formats().ok()?;
    values.end().ok()?;
    if formats_fit(&result_formats, columns_len).is_err()
        || !result_formats.is_all_valid(columns_len)
    {
        return None;
    }
    Some((key, result_formats))
}

/// Reads a big-endian `i32` from the head of `bytes`, returning `(word, rest)`.
fn be_i32(bytes: &[u8]) -> Option<(i32, &[u8])> {
    let (head, rest) = bytes.split_at_checked(4)?;
    let arr: [u8; 4] = head.try_into().ok()?;
    Some((i32::from_be_bytes(arr), rest))
}

/// Binds a pre-materialized slice of engine [`Stored`] values to `statement`, `?1` first.
fn bind_stored_slice(statement: &mut Statement, values: &[Stored]) -> Result<(), LimboError> {
    for (at, value) in values.iter().enumerate() {
        let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
            LimboError::InternalError("a statement has too many parameters".to_owned())
        })?;
        statement.bind_at(index, value.clone())?;
    }
    Ok(())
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

/// Binds `lowered`'s parameters' values to `statement`, `?1` first.
pub(super) fn bind_lowered(
    statement: &mut Statement,
    lowered: &LoweredStmt,
) -> Result<(), LimboError> {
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
fn change_bytes(lowered: &LoweredStmt) -> usize {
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
        .fold(lowered.source.held_bytes(), usize::saturating_add)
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
            Node::SelectStmt(_) => Self::Optimizable(Command::Select),
            Node::InsertStmt { .. } => Self::Optimizable(Command::Insert),
            Node::UpdateStmt { .. } => Self::Optimizable(Command::Update),
            Node::DeleteStmt { .. } => Self::Optimizable(Command::Delete),
            Node::TransactionStmt {
                kind,
                options,
                chain: false,
                savepoint_name: None,
                gid: None,
                ..
            } if options.is_empty() => match kind {
                TransactionStmtKind::Begin => Self::Txn(TxnControl::Begin { start_tag: false }),
                TransactionStmtKind::Start => Self::Txn(TxnControl::Begin { start_tag: true }),
                TransactionStmtKind::Commit => Self::Txn(TxnControl::Commit),
                TransactionStmtKind::Rollback => Self::Txn(TxnControl::Rollback),
            },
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
        self.release_idle_lease();
        out.extend_from_slice(&wire::PARSE_COMPLETE);
        Ok(())
    }

    fn build_analyzed(
        &self,
        generation: u64,
        tree: &Tree,
        query: Query,
        node: &Node,
        meta: Option<Rc<WireResultMeta>>,
    ) -> Result<Analyzed, PgError> {
        let session_a = self.analysis(Some(0));
        let session_b = self.analysis(Some(1));
        let template = build_wire_template(tree, &query, node, &session_a, &session_b).map(Rc::new);
        let any_point = if template.is_none() {
            build_any_point_plan(&query, node, &session_a).map(Rc::new)
        } else {
            None
        };
        let held = self.lease_charge(analyzed_bytes(
            &query,
            meta.as_deref(),
            template.as_deref(),
            any_point.as_deref(),
        ))?;
        Ok(Analyzed {
            generation,
            query: Rc::new(query),
            meta,
            template,
            any_point,
            _held: held,
        })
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
        let mut meta = None;
        let mut fused = None;
        let mut pending_analyzed = None;
        if let Some(id) = statement {
            let node = raw(&tree, id)?;
            what = What::of(node);
            if self.block == Block::Failed && !what.is_exit() {
                return Err(aborted());
            }
            refuse_reserved_amphora_names(&tree, id)?;
            match (what, node) {
                (What::Optimizable(_), _) => {
                    self.take_snapshot()?;
                    let generation = self.schema_generation_now()?;
                    self.analyses.set(self.analyses.get().saturating_add(1));
                    let query = analyze(&tree, id, &self.analysis(None), types)
                        .map_err(|e| refusal(e, sql))?;
                    if query.command == Command::Select {
                        let cols = Rc::from(fields(&query).map_err(|e| refusal(e, sql))?);
                        meta = Some(Rc::new(WireResultMeta::from_fields(cols)?));
                    } else if query.command == Command::Insert {
                        fused = self.analyze_fused_insert(node, &query).map(Rc::new);
                    }
                    params.clone_from(&query.params);
                    // A Bind analyzes over the types analysis gave the parameters; this analysis
                    // is that one only where the client gave them all, and only while the schema
                    // it read stood until it ended.
                    let stood = self.schema_generation_now()? == generation;
                    if stood && types == query.params.as_slice() {
                        pending_analyzed = Some((generation, query, id));
                    }
                }
                (
                    _,
                    Node::VariableShowStmt {
                        name: Some(setting),
                    },
                ) => {
                    let (name, _) = self.shown(setting)?;
                    let cols = Rc::from([setting_field(name)]);
                    meta = Some(Rc::new(WireResultMeta::from_fields(cols)?));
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
            meta.as_deref().map_or(0, WireResultMeta::held_bytes),
            fused.as_deref().map_or(0, FusedInsertPlan::held_bytes),
        ];
        let held = self.lease_charge(held.into_iter().fold(0, usize::saturating_add))?;
        let analyzed = match pending_analyzed {
            Some((generation, query, id)) => {
                let node = raw(&tree, id)?;
                Some(self.build_analyzed(generation, &tree, query, node, meta.clone())?)
            }
            None => None,
        };
        Ok(Prepared {
            sql: sql.to_owned(),
            tree,
            statement,
            what,
            params,
            meta,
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

        let mut row_params = Vec::with_capacity(columns.len());
        for idx in 0..columns.len() {
            let num = u32::try_from(idx.checked_add(1)?).ok()?;
            row_params.push(IrExpr::Param(num));
        }
        let insert_ir = IrStmt::Insert(IrInsert {
            with: None,
            table: relname.clone(),
            alias: None,
            columns: columns.clone(),
            source: IrInsertSource::Values(vec![row_params]),
            on_conflict: None,
        });
        let insert_ast = Connection::pg_ir_to_ast(&insert_ir).ok()?;
        Some(FusedInsertPlan {
            table: relname,
            columns,
            cells,
            insert_source: StmtSource::bridged(insert_ast),
            schema_version,
            table_col_count,
            index_count,
            tracks_raw_rowids,
            omitted_default_bytes,
        })
    }

    /// `FetchPreparedStatement` (src/backend/commands/prepare.c), and the unnamed statement.
    pub(super) fn is_select(&self, name: &str) -> bool {
        self.fetched(name)
            .is_ok_and(|prepared| matches!(prepared.what, What::Optimizable(Command::Select)))
    }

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
        if let Some(meta) = &defined.meta {
            formats_fit(&result_formats, meta.fields().len())?;
            let fmt_bytes = result_formats.heap_bytes();
            if fmt_bytes > 0
                && let Some(charge) = self.lease_charge(fmt_bytes)?
            {
                defined._held.push(charge);
            }
            defined.formats = result_formats;
        }
        self.portals.insert(portal, defined);
        out.extend_from_slice(&wire::BIND_COMPLETE);
        Ok(())
    }

    /// Validates a `Bind` message's parameter format list and parameter count header against
    /// `prepared`, returning `(param_formats, count)` with zero heap allocation.
    fn bind_header(
        &mut self,
        statement: &str,
        prepared: &Prepared,
        values: &mut Values<'_>,
    ) -> Result<(FormatSpec, usize), PgError> {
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
        Ok((formats, count))
    }

    /// Decodes a `Bind` message's parameters directly into `self.stored_scratch` when every
    /// parameter type supports zero-intermediate wire decoding, returning `(result_formats, saw_null)`.
    fn decode_wire_into_scratch(
        &self,
        portal: &str,
        prepared: &Prepared,
        param_formats: &FormatSpec,
        values: &mut Values<'_>,
    ) -> Result<(FormatSpec, bool), PgError> {
        let mut scratch = self.stored_scratch.try_borrow_mut().map_err(|_| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "parameter scratch buffer already borrowed",
            )
        })?;
        scratch.clear();
        if scratch.capacity() < prepared.params.len() {
            scratch.reserve_exact(prepared.params.len());
        }
        let mut saw_null = false;
        for (at, type_oid) in prepared.params.iter().enumerate() {
            let number = at.saturating_add(1);
            let mut shown = None;
            let stored = match self
                .decode_wire_stored(*type_oid, param_formats.of(at), number, values, &mut shown)
                .map_err(|error| error.with_context(parameter_context(portal, number, shown)))
            {
                Ok(stored) => stored,
                Err(error) => {
                    scratch.clear();
                    return Err(error);
                }
            };
            if matches!(stored, Stored::Null) {
                saw_null = true;
            }
            scratch.push(stored);
        }
        let result_formats = match values.formats() {
            Ok(formats) => formats,
            Err(error) => {
                scratch.clear();
                return Err(error);
            }
        };
        if let Err(error) = values.end() {
            scratch.clear();
            return Err(error);
        }
        Ok((result_formats, saw_null))
    }

    /// Decodes a `Bind` message's parameters into `Vec<Option<Value>>` after `bind_header`.
    fn decode_values_after_header(
        &self,
        portal: &str,
        prepared: &Prepared,
        param_formats: &FormatSpec,
        values: &mut Values<'_>,
    ) -> Result<(Vec<Option<Value>>, FormatSpec), PgError> {
        let mut params = Vec::with_capacity(prepared.params.len());
        for (at, type_oid) in prepared.params.iter().enumerate() {
            let number = at.saturating_add(1);
            let mut shown = None;
            let value = self
                .parameter(*type_oid, param_formats.of(at), number, values, &mut shown)
                .map_err(|error| error.with_context(parameter_context(portal, number, shown)))?;
            params.push(value);
        }
        let result_formats = values.formats()?;
        values.end()?;
        Ok((params, result_formats))
    }

    /// Unified `Bind + [Describe] + Execute` of a prepared `SELECT` on the unnamed portal
    /// (`docs/design/postgres.md` §13–§14): uses pre-compiled [`WireTemplatePlan`] and
    /// [`WireResultMeta`] when eligible so steady-state runs allocate zero SQL strings, zero
    /// `Formats` vectors, zero `PgValue` vectors, and zero `RowDescription` re-encodes.
    pub(super) fn bind_paired_select(
        &mut self,
        prepared: &Rc<Prepared>,
        id: NodeId,
        mut unit: Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        let (param_formats, _count) =
            self.bind_header(unit.statement, prepared, &mut unit.values)?;
        if self.block == Block::Failed {
            return Err(aborted());
        }
        let values_after_header = unit.values;
        let kept = !unit.portal_ends || self.block == Block::Explicit;
        // Drop any prior unnamed portal first so its charge refunds into the session's `Lease`
        // spare before any new portal charge is taken.
        if kept {
            self.portals.insert("", Portal::undefined());
        } else {
            self.portals.remove("");
        }
        self.take_snapshot()?;

        let generation = self.schema_generation_now()?;
        let AnalyzedRef {
            query,
            meta,
            template,
            any_point,
        } = {
            let session = self.analysis(Some(self.began));
            self.analysis_of_at_gen(prepared, id, &session, generation)?
        };
        self.may_run(&query)?;
        if query.locking.is_some() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "a SELECT that locks its rows is not supported through Bind",
            ));
        }

        if let Some(any) = any_point
            .as_ref()
            .filter(|a| a.eligible.get() != Some(false))
            && self.try_bind_paired_any_select(
                AnySelectCtx {
                    prepared,
                    any,
                    meta: &meta,
                    param_formats: &param_formats,
                    values: values_after_header,
                    describe: unit.describe,
                    portal_ends: unit.portal_ends,
                    keep_portal: true,
                    schema_gen: Some(generation),
                },
                out,
            )?
        {
            return Ok(());
        }

        enum SelectProgram {
            Template(Box<Statement>, Keep),
            Lowered(Box<Statement>, Keep, StmtSource),
            Refused(PgError),
        }

        let mut fast_result: Option<(SelectProgram, FormatSpec)> = None;
        if let Some(tpl) = template.as_ref().filter(|t| t.direct_wire_decode) {
            let _clear_scratch = ClearScratchOnDrop::new(&self.stored_scratch);
            let mut vals = values_after_header;
            let (result_formats, saw_null) =
                self.decode_wire_into_scratch("", prepared, &param_formats, &mut vals)?;
            if !saw_null || tpl.null_safe {
                let (statement, keep) =
                    self.compiled_template_from_scratch_boxed_at_gen(prepared, tpl, generation)?;
                fast_result = Some((SelectProgram::Template(statement, keep), result_formats));
            }
        }

        let (program, formats) = match fast_result {
            Some(ready) => ready,
            None => {
                let mut vals = values_after_header;
                let (params, result_formats) =
                    self.decode_values_after_header("", prepared, &param_formats, &mut vals)?;
                let program = if let Some(tpl) = template
                    .as_ref()
                    .filter(|t| t.null_safe || params.iter().all(Option::is_some))
                {
                    let (statement, keep) = self.compiled_template_from_values_boxed_at_gen(
                        prepared, tpl, &params, generation,
                    )?;
                    SelectProgram::Template(statement, keep)
                } else {
                    self.lowerings.set(self.lowerings.get().saturating_add(1));
                    let sql = prepared.sql.as_str();
                    let session = self.analysis(Some(self.began));
                    match self.lower_direct(&query, &session, &params, false) {
                        Err(error) if error.runs => SelectProgram::Refused(refusal(error, sql)),
                        Err(error) => return Err(refusal(error, sql)),
                        Ok(lowered) => {
                            let (statement, keep) = self.compiled_boxed(prepared, &lowered)?;
                            SelectProgram::Lowered(statement, keep, lowered.source)
                        }
                    }
                };
                (program, result_formats)
            }
        };

        let columns = meta.as_deref().map_or(&[][..], WireResultMeta::fields);
        formats_fit(&formats, columns.len())?;
        let meta_bytes = meta.as_deref().map_or(0, WireResultMeta::held_bytes);
        let fmt_bytes = formats.heap_bytes();
        let held: Vec<LeasedCharge> = if kept {
            let bytes = std::mem::size_of::<Portal>()
                .saturating_add(meta_bytes)
                .saturating_add(fmt_bytes);
            self.lease_charge(bytes)?.into_iter().collect()
        } else {
            Vec::new()
        };
        // A portal the unit ends unseen is not kept, but rows it collects are charged with the
        // portal they would be held in, as a Bind alone charges them ([`Self::define`]).
        let unkept = if kept {
            0
        } else {
            std::mem::size_of::<Portal>()
                .saturating_add(meta_bytes)
                .saturating_add(fmt_bytes)
        };
        let unit_start = out.len();
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if unit.describe {
            self.start_command()?;
            self.describe_meta(out, meta.as_deref(), &formats)?;
        }
        self.start_command()?;
        let sent = match program {
            SelectProgram::Template(mut statement, keep) => {
                let sent = self.send_run(&mut statement, columns, &formats, unkept, out);
                if matches!(sent, Sent::Run(Ok(()))) {
                    keep.give_back_template_boxed(statement);
                } else {
                    drop(statement);
                    drop(keep);
                }
                sent
            }
            SelectProgram::Lowered(mut statement, keep, source) => {
                let sent = self.send_run(&mut statement, columns, &formats, unkept, out);
                if matches!(sent, Sent::Run(Ok(()))) {
                    keep.give_back_boxed(statement, &source);
                } else {
                    drop(statement);
                    drop(source);
                    drop(keep);
                }
                sent
            }
            SelectProgram::Refused(error) => Sent::Run(Err(error)),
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
                    meta,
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

    /// Unified `Bind + [Describe] + Execute` of a prepared DML statement (`UPDATE`, `INSERT`, or
    /// `DELETE`) on the unnamed portal, sharing the same [`WireTemplatePlan`] cache as
    /// [`Self::bind_paired_select`].
    pub(super) fn bind_paired_dml(
        &mut self,
        prepared: &Rc<Prepared>,
        command: Command,
        id: NodeId,
        mut unit: Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        let (param_formats, _count) =
            self.bind_header(unit.statement, prepared, &mut unit.values)?;
        if self.block == Block::Failed {
            return Err(aborted().into());
        }
        let values_after_header = unit.values;
        self.portals.insert("", Portal::undefined());
        self.take_snapshot()?;

        let AnalyzedRef {
            query, template, ..
        } = {
            let session = self.analysis(Some(self.began));
            self.analysis_of(prepared, id, &session)?
        };

        let kept = !unit.portal_ends || self.block == Block::Explicit;

        // Fast zero-alloc path: direct wire decode into `stored_scratch` + cached `WireTemplatePlan`.
        if let Some(tpl) = template.as_ref().filter(|t| t.direct_wire_decode) {
            let _clear_scratch = ClearScratchOnDrop::new(&self.stored_scratch);
            let mut vals = values_after_header;
            let (_result_formats, saw_null) =
                self.decode_wire_into_scratch("", prepared, &param_formats, &mut vals)?;
            if !saw_null || tpl.null_safe {
                self.may_run_command(command)?;
                let portal_charge = if kept {
                    self.lease_charge(std::mem::size_of::<Portal>())?
                } else {
                    None
                };
                out.extend_from_slice(&wire::BIND_COMPLETE);
                if unit.describe {
                    self.start_command()?;
                    out.extend_from_slice(&wire::NO_DATA);
                }
                self.start_command()?;
                self.ensure_transaction()?;
                self.take_snapshot()?;

                let (mut statement, keep) = self.compiled_template_from_scratch(prepared, tpl)?;
                let conn = self.conn()?;
                let in_block = !conn.get_auto_commit();
                if in_block && let Err(err) = conn.open_statement() {
                    drop(statement);
                    drop(keep);
                    return Err(engine(err).into());
                }
                match self.step(&mut statement) {
                    Ok(Ran::Done(changed)) => {
                        if in_block {
                            conn.close_statement(false).map_err(engine)?;
                        }
                        keep.give_back_template(statement);
                        wire::complete_count(out, command_prefix(command), changed)?;
                        if kept {
                            self.portals
                                .insert("", Portal::done_with_charge(portal_charge));
                        } else {
                            self.portals.remove("");
                        }
                        self.pipelining = true;
                        return Ok(());
                    }
                    Ok(Ran::Waits(holder)) => {
                        let values = match self.materialize_template_from_scratch(tpl) {
                            Ok(values) => values,
                            Err(err) => {
                                drop(statement);
                                drop(keep);
                                if in_block {
                                    let _ = conn.close_statement(true);
                                }
                                return Err(err.into());
                            }
                        };
                        let running = Self::suspended_template_change(
                            statement,
                            command,
                            tpl.source.clone(),
                            values,
                            in_block,
                            keep,
                        );
                        if kept {
                            self.portals
                                .insert("", Portal::done_with_charge(portal_charge));
                        }
                        return Err(Stop::Wait {
                            holder,
                            running: Some(running),
                            undone: None,
                        });
                    }
                    Err(error) => {
                        drop(statement);
                        drop(keep);
                        if in_block {
                            conn.close_statement(true).map_err(engine)?;
                        }
                        let retry_values = match error {
                            LimboError::RowTaken(Some(holder)) => {
                                drop(portal_charge);
                                let values = self.materialize_template_from_scratch(tpl)?;
                                self.insert_retry_template_portal(
                                    "",
                                    command,
                                    tpl.source.clone(),
                                    values,
                                    prepared,
                                )?;
                                return Err(Stop::Wait {
                                    holder,
                                    running: None,
                                    undone: None,
                                });
                            }
                            LimboError::RowTaken(None) if self.needs_epq() => {
                                Some(self.materialize_template_from_scratch(tpl)?)
                            }
                            other => return Err(engine(other).into()),
                        };
                        if let Some(values) = retry_values {
                            conn.renew_snapshot().map_err(engine)?;
                            let source = tpl.source.clone();
                            let running = self.begin_template_change(
                                command,
                                source.clone(),
                                values.clone(),
                                prepared,
                            )?;
                            let ran = self.change(running, out);
                            match &ran {
                                Err(Stop::Wait { running: None, .. }) => {
                                    drop(portal_charge);
                                    self.insert_retry_template_portal(
                                        "", command, source, values, prepared,
                                    )?;
                                }
                                Err(Stop::Wait {
                                    running: Some(_), ..
                                }) => {
                                    if kept {
                                        self.portals
                                            .insert("", Portal::done_with_charge(portal_charge));
                                    }
                                }
                                _ => {
                                    if kept {
                                        self.portals
                                            .insert("", Portal::done_with_charge(portal_charge));
                                    } else {
                                        self.portals.remove("");
                                    }
                                }
                            }
                            if ran.is_ok() {
                                self.pipelining = true;
                            }
                            return ran;
                        }
                    }
                }
            }
        }

        // General fallback (non-direct-decode types, NULL on `!null_safe`, or non-templated DML).
        let mut vals = values_after_header;
        let (params, _result_formats) =
            self.decode_values_after_header("", prepared, &param_formats, &mut vals)?;
        self.may_run(&query)?;
        let portal_charge = if kept {
            self.lease_charge(std::mem::size_of::<Portal>())?
        } else {
            None
        };

        if let Some(tpl) = template
            .as_ref()
            .filter(|t| t.null_safe || params.iter().all(Option::is_some))
        {
            let source = tpl.source.clone();
            let values = tpl.materialize_from_values(&params, self.began, &self.time_zone)?;
            out.extend_from_slice(&wire::BIND_COMPLETE);
            if unit.describe {
                self.start_command()?;
                out.extend_from_slice(&wire::NO_DATA);
            }
            self.start_command()?;
            self.ensure_transaction()?;
            self.take_snapshot()?;
            let running =
                self.begin_template_change(command, source.clone(), values.clone(), prepared)?;
            let ran = self.change(running, out);
            match &ran {
                Err(Stop::Wait { running: None, .. }) => {
                    drop(portal_charge);
                    self.insert_retry_template_portal("", command, source, values, prepared)?;
                }
                Err(Stop::Wait {
                    running: Some(_), ..
                }) => {
                    if kept {
                        self.portals
                            .insert("", Portal::done_with_charge(portal_charge));
                    }
                }
                _ => {
                    if kept {
                        self.portals
                            .insert("", Portal::done_with_charge(portal_charge));
                    } else {
                        self.portals.remove("");
                    }
                }
            }
            if ran.is_ok() {
                self.pipelining = true;
            }
            return ran;
        }

        self.lowerings.set(self.lowerings.get().saturating_add(1));
        let sql_str = prepared.sql.as_str();
        let lowered = {
            let session = self.analysis(Some(self.began));
            match self.lower_direct(&query, &session, &params, false) {
                Err(error) if error.runs => {
                    out.extend_from_slice(&wire::BIND_COMPLETE);
                    if unit.describe {
                        self.start_command()?;
                        out.extend_from_slice(&wire::NO_DATA);
                    }
                    self.start_command()?;
                    return Err(refusal(error, sql_str).into());
                }
                Err(error) => return Err(refusal(error, sql_str).into()),
                Ok(lowered) => lowered,
            }
        };
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if unit.describe {
            self.start_command()?;
            out.extend_from_slice(&wire::NO_DATA);
        }
        self.start_command()?;
        self.ensure_transaction()?;
        self.take_snapshot()?;
        let running = self.begin_change(command, lowered.clone(), Some(prepared))?;
        let ran = self.change(running, out);
        match &ran {
            Err(Stop::Wait { running: None, .. }) => {
                drop(portal_charge);
                let bytes = std::mem::size_of::<Portal>().saturating_add(change_bytes(&lowered));
                let held = self.lease_charge(bytes)?.into_iter().collect();
                self.portals.insert(
                    "",
                    Portal {
                        meta: None,
                        formats: FormatSpec::default(),
                        run: Run::Change(command, lowered, Rc::clone(prepared)),
                        _held: held,
                    },
                );
            }
            Err(Stop::Wait {
                running: Some(_), ..
            }) => {
                if kept {
                    self.portals
                        .insert("", Portal::done_with_charge(portal_charge));
                }
            }
            _ => {
                if kept {
                    self.portals
                        .insert("", Portal::done_with_charge(portal_charge));
                } else {
                    self.portals.remove("");
                }
            }
        }
        if ran.is_ok() {
            self.pipelining = true;
        }
        ran
    }

    fn materialize_template_from_scratch(
        &self,
        tpl: &WireTemplatePlan,
    ) -> Result<Vec<Stored>, PgError> {
        let scratch = self.stored_scratch.try_borrow().map_err(|_| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "parameter scratch buffer already borrowed",
            )
        })?;
        tpl.materialize_from_stored(&scratch, self.began, &self.time_zone)
    }

    fn insert_retry_template_portal(
        &mut self,
        name: &str,
        command: Command,
        source: StmtSource,
        values: Vec<Stored>,
        prepared: &Rc<Prepared>,
    ) -> Result<(), PgError> {
        let bytes = std::mem::size_of::<Portal>()
            .saturating_add(name.len())
            .saturating_add(source.held_bytes())
            .saturating_add(stored_row_bytes(&values));
        let held = self.lease_charge(bytes)?.into_iter().collect();
        self.portals.insert(
            name,
            Portal {
                meta: None,
                formats: FormatSpec::default(),
                run: Run::ChangeTemplate {
                    command,
                    source,
                    values,
                    prepared: Rc::clone(prepared),
                },
                _held: held,
            },
        );
        Ok(())
    }

    /// Restores a retryable portal entry after a resumed DML statement hit a subsequent row-lock
    /// conflict (`RowTaken(Some)` -> `Stop::Wait { running: None, undone: Some(..) }`), so the
    /// next `resume()` can re-execute the statement from scratch without `55000` or `34000`.
    pub(super) fn restore_undone_portal(
        &mut self,
        name: &str,
        undone: Undone,
    ) -> Result<(), PgError> {
        let Undone {
            command,
            source,
            home,
        } = undone;
        match source {
            ChangeSource::Template { source, values } => {
                let prepared = home.ok_or_else(|| {
                    PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "missing prepared statement for template retry",
                    )
                })?;
                self.insert_retry_template_portal(name, command, source, values, &prepared)
            }
            ChangeSource::Lowered(lowered) => {
                let prepared = home.ok_or_else(|| {
                    PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "missing prepared statement for lowered retry",
                    )
                })?;
                let bytes = std::mem::size_of::<Portal>()
                    .saturating_add(name.len())
                    .saturating_add(change_bytes(&lowered));
                let held = self.lease_charge(bytes)?.into_iter().collect();
                self.portals.insert(
                    name,
                    Portal {
                        meta: None,
                        formats: FormatSpec::default(),
                        run: Run::Change(command, lowered, prepared),
                        _held: held,
                    },
                );
                Ok(())
            }
            ChangeSource::Fused { plan, values } => {
                let bytes = std::mem::size_of::<Portal>()
                    .saturating_add(name.len())
                    .saturating_add(stored_row_bytes(&values));
                let held = self.lease_charge(bytes)?.into_iter().collect();
                self.portals.insert(
                    name,
                    Portal {
                        meta: None,
                        formats: FormatSpec::default(),
                        run: Run::FusedInsert { plan, values },
                        _held: held,
                    },
                );
                Ok(())
            }
        }
    }

    /// Unified `Bind + [Describe] + Execute` of a plain prepared `BEGIN` / `START TRANSACTION` /
    /// `COMMIT` / `ROLLBACK` on the unnamed portal with zero SQL parsing and zero heap allocation.
    pub(super) fn bind_paired_txn(
        &mut self,
        control: TxnControl,
        mut unit: Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        self.start_command()?;
        let violation = |text: String| PgError::error(SqlState::PROTOCOL_VIOLATION, text);
        let formats = unit.values.formats()?;
        let count = unit.values.count()?;
        if formats.given() > 1 && formats.given() != count {
            return Err(violation(format!(
                "bind message has {} parameter formats but {count} parameters",
                formats.given()
            ))
            .into());
        }
        if count != 0 {
            return Err(violation(format!(
                "bind message supplies {count} parameters, but prepared statement \"{}\" requires 0",
                unit.statement
            ))
            .into());
        }
        let _result_formats = unit.values.formats()?;
        unit.values.end()?;
        self.portals.insert("", Portal::undefined());
        let may_keep = !unit.portal_ends
            || matches!(control, TxnControl::Begin { .. })
            || self.block == Block::Explicit;
        let portal_charge = if may_keep {
            self.lease_charge(std::mem::size_of::<Portal>())?
        } else {
            None
        };
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if unit.describe {
            self.start_command()?;
            out.extend_from_slice(&wire::NO_DATA);
        }
        self.start_command()?;
        let ran = self.run_txn_control_stmt(control, out);
        if self.block != Block::None && (!unit.portal_ends || self.block == Block::Explicit) {
            self.portals
                .insert("", Portal::done_with_charge(portal_charge));
        } else {
            drop(portal_charge);
            self.portals.remove("");
            if self.block == Block::None {
                self.release_idle_lease();
            }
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
        formats: &FormatSpec,
        unkept: usize,
        out: &mut Vec<u8>,
    ) -> Sent {
        if formats.is_all_valid(columns.len()) {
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
                    out.extend_from_slice(&wire::COMPLETE_SELECT_1);
                    return Sent::Run(Ok(()));
                }
                (Ok(Some(false)), None) => {
                    out.truncate(start);
                    out.extend_from_slice(&wire::COMPLETE_SELECT_0);
                    return Sent::Run(Ok(()));
                }
                (Ok(None), None) => out.truncate(start),
            }
        }
        let (rows, refused) = collect(statement);
        let held = rows
            .iter()
            .map(|row| stored_row_bytes(row))
            .fold(unkept, usize::saturating_add);
        let _held = match self.lease_charge(held) {
            Ok(held) => held,
            Err(error) => return Sent::NoRoom(error),
        };
        Sent::Run(self.send_collected(columns, formats, &rows, refused, out))
    }

    /// Rows a paired run collected, then its CommandComplete or the engine's refusal.
    fn send_collected(
        &self,
        columns: &[Field],
        formats: &FormatSpec,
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
        wire::complete_count(
            out,
            b"SELECT ",
            i64::try_from(rows.len()).unwrap_or(i64::MAX),
        )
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
    ) -> Result<(Vec<Option<Value>>, FormatSpec), PgError> {
        let (formats, count) = self.bind_header(statement, prepared, &mut values)?;
        if self.block == Block::Failed && (!prepared.what.is_exit() || count != 0) {
            return Err(aborted());
        }
        if !portal.is_empty() && self.portals.contains_key(portal) {
            return Err(PgError::error(
                SqlState::DUPLICATE_CURSOR,
                format!("cursor \"{portal}\" already exists"),
            ));
        }
        self.portals.insert(portal, Portal::undefined());
        if count > 0 || prepared.what.is_optimizable() {
            self.take_snapshot()?;
        }
        self.decode_values_after_header(portal, prepared, &formats, &mut values)
    }

    /// Zero-intermediate scalar wire decoder for [`WireTemplatePlan`] direct-decode types
    /// (`INT4`, `INT8`, `BOOL`, `TEXT`, `VARCHAR`). Any malformed input falls back to PG 19's
    /// full `input` / `binary::receive` path so exact SQLSTATEs and error messages are preserved.
    fn decode_wire_stored(
        &self,
        type_oid: u32,
        format: i16,
        number: usize,
        values: &mut Values<'_>,
        shown: &mut Option<&'static str>,
    ) -> Result<Stored, PgError> {
        let raw = values.value()?;
        match (format, raw) {
            (0, None) => Ok(Stored::Null),
            (1, None) => {
                binary::receivable(type_oid).map_err(|e| refusal(e, ""))?;
                Ok(Stored::Null)
            }
            (0, Some(bytes)) => {
                let given = text(bytes)?;
                *shown = Some(if given.is_empty() { "''" } else { "'...'" });
                match type_oid {
                    type_oid::INT4 => {
                        let trimmed = given.trim_matches(|c: char| {
                            matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c')
                        });
                        if let Ok(n) = trimmed.parse::<i32>() {
                            return Ok(Stored::from_i64(i64::from(n)));
                        }
                    }
                    type_oid::INT8 => {
                        let trimmed = given.trim_matches(|c: char| {
                            matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c')
                        });
                        if let Ok(n) = trimmed.parse::<i64>() {
                            return Ok(Stored::from_i64(n));
                        }
                    }
                    type_oid::BOOL => match given {
                        "t" | "true" | "1" => return Ok(Stored::from_i64(1)),
                        "f" | "false" | "0" => return Ok(Stored::from_i64(0)),
                        _ => {}
                    },
                    type_oid::TEXT | type_oid::VARCHAR => {
                        return Ok(Stored::build_text(given.to_owned()));
                    }
                    _ => {}
                }
                let val =
                    input(type_oid, given, &self.analysis(None)).map_err(|e| refusal(e, ""))?;
                to_engine(type_oid, &val).map_err(engine)
            }
            (1, Some(bytes)) => {
                match type_oid {
                    type_oid::INT4 if bytes.len() == 4 => {
                        if let Ok(arr) = <[u8; 4]>::try_from(bytes) {
                            return Ok(Stored::from_i64(i64::from(i32::from_be_bytes(arr))));
                        }
                    }
                    type_oid::INT8 if bytes.len() == 8 => {
                        if let Ok(arr) = <[u8; 8]>::try_from(bytes) {
                            return Ok(Stored::from_i64(i64::from_be_bytes(arr)));
                        }
                    }
                    type_oid::BOOL if bytes.len() == 1 => {
                        if let Some(&b) = bytes.first() {
                            return Ok(Stored::from_i64(i64::from(b != 0)));
                        }
                    }
                    type_oid::TEXT | type_oid::VARCHAR => {
                        let given = text(bytes)?;
                        return Ok(Stored::build_text(given.to_owned()));
                    }
                    _ => {}
                }
                let (val, read) = binary::receive(type_oid, bytes).map_err(|e| refusal(e, ""))?;
                if read != bytes.len() {
                    return Err(PgError::error(
                        SqlState::INVALID_BINARY_REPRESENTATION,
                        format!("incorrect binary data format in bind parameter {number}"),
                    ));
                }
                to_engine(type_oid, &val).map_err(engine)
            }
            _ => Err(unsupported_format(format)),
        }
    }

    /// A parameter's value: `shown` is its static placeholder as the error's context shows it.
    fn parameter(
        &self,
        type_oid: u32,
        format: i16,
        number: usize,
        values: &mut Values<'_>,
        shown: &mut Option<&'static str>,
    ) -> Result<Option<Value>, PgError> {
        let value = values.value()?;
        match (format, value) {
            (0, None) => Ok(None),
            (0, Some(bytes)) => {
                let given = text(bytes)?;
                *shown = Some(if given.is_empty() { "''" } else { "'...'" });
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
    ) -> Result<AnalyzedRef, PgError> {
        let generation = self.schema_generation_now()?;
        self.analysis_of_at_gen(prepared, id, session, generation)
    }

    fn analysis_of_at_gen(
        &self,
        prepared: &Prepared,
        id: NodeId,
        session: &amphora_pg_analysis::Session<'_>,
        generation: u64,
    ) -> Result<AnalyzedRef, PgError> {
        if let Ok(mut kept) = prepared.analyzed.try_borrow_mut() {
            if let Some(current) = kept.as_ref().filter(|kept| kept.generation == generation) {
                return Ok(AnalyzedRef {
                    query: Rc::clone(&current.query),
                    meta: current.meta.clone(),
                    template: current.template.clone(),
                    any_point: current.any_point.clone(),
                });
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
        let meta = match query.command {
            Command::Select => {
                let cols = Rc::from(fields(&query).map_err(|e| refusal(e, sql))?);
                Some(Rc::new(WireResultMeta::from_fields(cols)?))
            }
            Command::Insert | Command::Update | Command::Delete => None,
        };
        if !same_row_type(
            meta.as_deref().map(WireResultMeta::fields),
            prepared.meta.as_deref().map(WireResultMeta::fields),
        ) {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "cached plan must not change result type",
            ));
        }
        let node = raw(&prepared.tree, id)?;
        if self.schema_generation_now()? == generation {
            let built =
                self.build_analyzed(generation, &prepared.tree, query, node, meta.clone())?;
            let out = AnalyzedRef {
                query: Rc::clone(&built.query),
                meta,
                template: built.template.clone(),
                any_point: built.any_point.clone(),
            };
            if let Ok(mut kept) = prepared.analyzed.try_borrow_mut() {
                *kept = Some(built);
            }
            return Ok(out);
        }
        let session_a = self.analysis(Some(0));
        let session_b = self.analysis(Some(1));
        let template =
            build_wire_template(&prepared.tree, &query, node, &session_a, &session_b).map(Rc::new);
        let any_point = if template.is_none() {
            build_any_point_plan(&query, node, &session_a).map(Rc::new)
        } else {
            None
        };
        Ok(AnalyzedRef {
            query: Rc::new(query),
            meta,
            template,
            any_point,
        })
    }

    /// Lowers `query` directly into a typed [`LoweredStmt`] via `pg_bridge` (zero SQL-string
    /// round-trip), falling back cleanly to SQL-string `lower()` only if AST conversion declines.
    pub(super) fn lower_direct(
        &self,
        query: &Query,
        session: &amphora_pg_analysis::Session<'_>,
        params: &[Option<Value>],
        include_fields: bool,
    ) -> Result<LoweredStmt, amphora_pg_analysis::Error> {
        let ir_lowered = if include_fields {
            lower_ir(query, session, params)?
        } else {
            lower_ir_without_fields(query, session, params)?
        };
        if u32::try_from(ir_lowered.binds.len()).is_ok() {
            match Connection::pg_ir_to_ast(&ir_lowered.stmt) {
                Ok(ast) => {
                    let lock = match ir_lowered.lock {
                        None => Ok(None),
                        Some(lock) => {
                            let ir::IrRowLock {
                                stmt,
                                binds,
                                relation,
                                wait,
                                limit,
                                ..
                            } = *lock;
                            Connection::pg_ir_to_ast(&stmt).map(|lock_ast| {
                                Some(Box::new(RowLockStmt {
                                    source: StmtSource::bridged(lock_ast),
                                    binds,
                                    relation,
                                    wait,
                                    limit,
                                }))
                            })
                        }
                    };
                    match lock {
                        Ok(lock) => {
                            return Ok(LoweredStmt {
                                source: StmtSource::bridged(ast),
                                binds: ir_lowered.binds,
                                fields: ir_lowered.fields,
                                lock,
                            });
                        }
                        Err(LimboError::ParseError(msg)) => {
                            return Err(amphora_pg_analysis::Error::new(
                                amphora_pg_analysis::sqlstate::PROGRAM_LIMIT_EXCEEDED,
                                msg,
                            ));
                        }
                        Err(_) => {}
                    }
                }
                Err(LimboError::ParseError(msg)) => {
                    return Err(amphora_pg_analysis::Error::new(
                        amphora_pg_analysis::sqlstate::PROGRAM_LIMIT_EXCEEDED,
                        msg,
                    ));
                }
                Err(_) => {}
            }
        }
        if let Some(conn) = self.conn_opt() {
            conn.record_pg_bridge_fallback();
        }
        let lowered = if include_fields {
            lower(query, session, params)?
        } else {
            lower_without_fields(query, session, params)?
        };
        let lock = lowered.lock.map(|lock| {
            Box::new(RowLockStmt {
                source: StmtSource::Sql(Arc::from(lock.sql)),
                binds: lock.binds,
                relation: lock.relation,
                wait: lock.wait,
                limit: lock.limit,
            })
        });
        Ok(LoweredStmt {
            source: StmtSource::Sql(Arc::from(lowered.sql)),
            binds: lowered.binds,
            fields: lowered.fields,
            lock,
        })
    }

    /// `lowered`'s engine statement, its parameters bound (`GetCachedPlan`): `home`'s kept program
    /// where it was compiled from the same source at the schema's generation now, else one compiled
    /// now and charged, refused `53200` where the budget has no room for it. The [`Keep`] gives it
    /// back to `home` once its run ended.
    pub(super) fn compiled(
        &self,
        home: &Rc<Prepared>,
        lowered: &LoweredStmt,
    ) -> Result<(Statement, Keep), PgError> {
        let (statement, keep) = self.compiled_boxed(home, lowered)?;
        Ok((*statement, keep))
    }

    fn compiled_boxed(
        &self,
        home: &Rc<Prepared>,
        lowered: &LoweredStmt,
    ) -> Result<(Box<Statement>, Keep), PgError> {
        let now = self.schema_generation_now()?;
        let (mut statement, held, generation) = match home.take_compiled_boxed(&lowered.source, now)
        {
            Some((statement, held)) => (statement, held, now),
            None => {
                self.compiles.set(self.compiles.get().saturating_add(1));
                let conn = self.conn()?;
                let statement = Box::new(lowered.source.prepare(conn).map_err(engine)?);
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

    fn take_or_prepare_template(
        &self,
        home: &Rc<Prepared>,
        source: &StmtSource,
    ) -> Result<(Statement, Option<Charge>, u64), PgError> {
        let now = self.schema_generation_now()?;
        self.take_or_prepare_template_at_gen(home, source, now)
    }

    fn take_or_prepare_template_boxed_at_gen(
        &self,
        home: &Rc<Prepared>,
        source: &StmtSource,
        now: u64,
    ) -> Result<(Box<Statement>, Option<Charge>, u64), PgError> {
        match home.take_template_compiled_boxed(now) {
            Some((statement, held)) => Ok((statement, held, now)),
            None => {
                self.compiles.set(self.compiles.get().saturating_add(1));
                let conn = self.conn()?;
                let statement = Box::new(source.prepare(conn).map_err(engine)?);
                let held = self.charge(compiled_template_bytes(&statement, source))?;
                Ok((statement, held, conn.schema_generation()))
            }
        }
    }

    fn take_or_prepare_template_at_gen(
        &self,
        home: &Rc<Prepared>,
        source: &StmtSource,
        now: u64,
    ) -> Result<(Statement, Option<Charge>, u64), PgError> {
        match home.take_template_compiled(now) {
            Some((statement, held)) => Ok((statement, held, now)),
            None => {
                self.compiles.set(self.compiles.get().saturating_add(1));
                let conn = self.conn()?;
                let statement = source.prepare(conn).map_err(engine)?;
                let held = self.charge(compiled_template_bytes(&statement, source))?;
                Ok((statement, held, conn.schema_generation()))
            }
        }
    }

    fn compiled_template_from_scratch_boxed_at_gen(
        &self,
        home: &Rc<Prepared>,
        tpl: &WireTemplatePlan,
        now: u64,
    ) -> Result<(Box<Statement>, Keep), PgError> {
        let (mut statement, held, generation) =
            self.take_or_prepare_template_boxed_at_gen(home, &tpl.source, now)?;
        let bound = {
            let scratch = self.stored_scratch.try_borrow().map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "parameter scratch buffer already borrowed",
                )
            })?;
            tpl.bind_from_stored(&mut statement, &scratch, self.began, &self.time_zone)
        };
        if let Err(error) = bound {
            drop(statement);
            drop(held);
            return Err(error);
        }
        Ok((
            statement,
            Keep {
                home: Rc::clone(home),
                generation,
                held,
            },
        ))
    }

    fn compiled_template_from_values_boxed_at_gen(
        &self,
        home: &Rc<Prepared>,
        tpl: &WireTemplatePlan,
        params: &[Option<Value>],
        now: u64,
    ) -> Result<(Box<Statement>, Keep), PgError> {
        let (mut statement, held, generation) =
            self.take_or_prepare_template_boxed_at_gen(home, &tpl.source, now)?;
        if let Err(error) =
            tpl.bind_from_values(&mut statement, params, self.began, &self.time_zone)
        {
            drop(statement);
            drop(held);
            return Err(error);
        }
        Ok((
            statement,
            Keep {
                home: Rc::clone(home),
                generation,
                held,
            },
        ))
    }

    fn compiled_template_from_scratch_at_gen(
        &self,
        home: &Rc<Prepared>,
        tpl: &WireTemplatePlan,
        now: u64,
    ) -> Result<(Statement, Keep), PgError> {
        let (mut statement, held, generation) =
            self.take_or_prepare_template_at_gen(home, &tpl.source, now)?;
        let bound = {
            let scratch = self.stored_scratch.try_borrow().map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "parameter scratch buffer already borrowed",
                )
            })?;
            tpl.bind_from_stored(&mut statement, &scratch, self.began, &self.time_zone)
        };
        if let Err(error) = bound {
            drop(statement);
            drop(held);
            return Err(error);
        }
        Ok((
            statement,
            Keep {
                home: Rc::clone(home),
                generation,
                held,
            },
        ))
    }

    fn compiled_template_from_scratch(
        &self,
        home: &Rc<Prepared>,
        tpl: &WireTemplatePlan,
    ) -> Result<(Statement, Keep), PgError> {
        let (mut statement, held, generation) = self.take_or_prepare_template(home, &tpl.source)?;
        let bound = {
            let scratch = self.stored_scratch.try_borrow().map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "parameter scratch buffer already borrowed",
                )
            })?;
            tpl.bind_from_stored(&mut statement, &scratch, self.began, &self.time_zone)
        };
        if let Err(error) = bound {
            drop(statement);
            drop(held);
            return Err(error);
        }
        Ok((
            statement,
            Keep {
                home: Rc::clone(home),
                generation,
                held,
            },
        ))
    }

    fn compiled_template_from_values(
        &self,
        home: &Rc<Prepared>,
        tpl: &WireTemplatePlan,
        params: &[Option<Value>],
    ) -> Result<(Statement, Keep), PgError> {
        let (mut statement, held, generation) = self.take_or_prepare_template(home, &tpl.source)?;
        if let Err(error) =
            tpl.bind_from_values(&mut statement, params, self.began, &self.time_zone)
        {
            drop(statement);
            drop(held);
            return Err(error);
        }
        Ok((
            statement,
            Keep {
                home: Rc::clone(home),
                generation,
                held,
            },
        ))
    }

    /// Reuses or compiles `home`'s cached [`WireTemplatePlan`] engine program and binds
    /// pre-materialized `values`.
    pub(super) fn compiled_template_values(
        &self,
        home: &Rc<Prepared>,
        source: &StmtSource,
        values: &[Stored],
    ) -> Result<(Statement, Keep), PgError> {
        let (mut statement, held, generation) = self.take_or_prepare_template(home, source)?;
        if let Err(error) = bind_stored_slice(&mut statement, values) {
            drop(statement);
            drop(held);
            return Err(engine(error));
        }
        Ok((
            statement,
            Keep {
                home: Rc::clone(home),
                generation,
                held,
            },
        ))
    }

    /// What an optimizable statement, `id` of `prepared`, runs over its parameters' values
    /// (`GetCachedPlan`), with its result's metadata as the schema now has it.
    fn planned(
        &self,
        prepared: &Rc<Prepared>,
        id: NodeId,
        params: &[Option<Value>],
    ) -> Result<(Planned, Option<Rc<WireResultMeta>>), PgError> {
        let sql = prepared.sql.as_str();
        let session = self.analysis(Some(self.began));
        let AnalyzedRef { query, meta, .. } = self.analysis_of(prepared, id, &session)?;
        self.may_run(&query)?;
        if query.locking.is_some() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "a SELECT that locks its rows is not supported through Bind",
            ));
        }
        self.lowerings.set(self.lowerings.get().saturating_add(1));
        let planned = match self.lower_direct(&query, &session, params, false) {
            Err(error) if error.runs => Planned::Refused(refusal(error, sql)),
            Err(error) => return Err(refusal(error, sql)),
            Ok(lowered) if query.command == Command::Select => Planned::Select(lowered),
            Ok(lowered) => Planned::Change(query.command, lowered),
        };
        Ok((planned, meta))
    }

    /// The portal of a statement over its parameters' values (`GetCachedPlan`, `PortalStart`).
    fn define(
        &self,
        name: &str,
        prepared: &Rc<Prepared>,
        params: &[Option<Value>],
    ) -> Result<Portal, PgError> {
        let mut held = 0usize;
        let mut pre_charged: Option<LeasedCharge> = None;
        let mut analyzed = None;
        let run = match (prepared.what, prepared.statement) {
            (What::Empty, _) | (_, None) => Run::Empty,
            (What::Show, Some(id)) => match raw(&prepared.tree, id)? {
                Node::VariableShowStmt { name: Some(name) } => Run::Show(name.clone()),
                _ => Run::Utility(Rc::clone(prepared)),
            },
            (What::Txn(control), Some(_)) => Run::Txn(control),
            (What::Utility | What::Exit, Some(_)) => Run::Utility(Rc::clone(prepared)),
            (What::Optimizable(_), Some(id)) => {
                let session = self.analysis(Some(self.began));
                let AnalyzedRef {
                    query,
                    meta,
                    template,
                    any_point,
                } = self.analysis_of(prepared, id, &session)?;
                self.may_run(&query)?;
                if query.locking.is_some() {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        "a SELECT that locks its rows is not supported through Bind",
                    ));
                }
                analyzed = Some(meta.clone());
                if !self.is_replicated()
                    && let Some(any) = any_point
                        .as_ref()
                        .filter(|a| a.eligible.get() != Some(false))
                    && let Some((rows, refused, rows_charge)) =
                        self.try_collect_any_point_values(prepared, any, &meta, params)?
                {
                    pre_charged = rows_charge;
                    Run::Rows {
                        rows: rows.into_iter(),
                        refused,
                        tag: Tag::Select,
                    }
                } else if let Some(tpl) = template
                    .as_ref()
                    .filter(|t| t.null_safe || params.iter().all(Option::is_some))
                {
                    if query.command == Command::Select {
                        let (mut statement, keep) =
                            self.compiled_template_from_values(prepared, tpl, params)?;
                        let (rows, refused) = self.collect_select(&mut statement);
                        if refused.is_none() {
                            keep.give_back_template(statement);
                        } else {
                            drop(statement);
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
                    } else {
                        let source = tpl.source.clone();
                        let values =
                            tpl.materialize_from_values(params, self.began, &self.time_zone)?;
                        held = source
                            .held_bytes()
                            .saturating_add(stored_row_bytes(&values));
                        Run::ChangeTemplate {
                            command: query.command,
                            source,
                            values,
                            prepared: Rc::clone(prepared),
                        }
                    }
                } else {
                    let (planned, _) = self.planned(prepared, id, params)?;
                    match planned {
                        Planned::Refused(error) => Run::Refused(error),
                        Planned::Select(lowered) => {
                            let (mut statement, keep) = self.compiled(prepared, &lowered)?;
                            let (rows, refused) = self.collect_select(&mut statement);
                            if refused.is_none() {
                                keep.give_back(statement, &lowered.source);
                            } else {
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
            }
        };
        let meta = analyzed.unwrap_or_else(|| prepared.meta.clone());
        // The portal under its name, its columns, and what it runs or sends.
        let held = [
            std::mem::size_of::<Portal>(),
            name.len(),
            meta.as_deref().map_or(0, WireResultMeta::held_bytes),
            held,
        ];
        let mut portal_held: Vec<LeasedCharge> = pre_charged.into_iter().collect();
        if let Some(charge) = self.lease_charge(held.into_iter().fold(0, usize::saturating_add))? {
            portal_held.push(charge);
        }
        Ok(Portal {
            meta,
            formats: FormatSpec::default(),
            run,
            _held: portal_held,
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
                if self.block == Block::Failed && prepared.meta.is_some() {
                    return Err(aborted());
                }
                let meta = if let (What::Optimizable(Command::Select), Some(id)) =
                    (prepared.what, prepared.statement)
                {
                    if let Ok(generation) = self.schema_generation_now() {
                        let cached = prepared.analyzed.try_borrow().ok().and_then(|kept| {
                            kept.as_ref()
                                .filter(|a| a.generation == generation)
                                .and_then(|a| a.meta.clone())
                        });
                        match cached {
                            Some(m) => Some(m),
                            None if self.block != Block::Failed => {
                                let session = self.analysis(Some(self.began));
                                self.analysis_of(&prepared, id, &session)?.meta
                            }
                            None => prepared.meta.clone(),
                        }
                    } else {
                        prepared.meta.clone()
                    }
                } else {
                    prepared.meta.clone()
                };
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
                self.describe_meta(out, meta.as_deref(), &FormatSpec::default())
            }
            Object::Portal(name) => {
                let portal = self.portals.get(name).ok_or_else(|| no_portal(name))?;
                if self.block == Block::Failed && portal.meta.is_some() {
                    return Err(aborted());
                }
                let meta = portal.meta.clone();
                let formats = portal.formats.clone();
                self.describe_meta(out, meta.as_deref(), &formats)
            }
        }
    }

    fn describe_meta(
        &self,
        out: &mut Vec<u8>,
        meta: Option<&WireResultMeta>,
        formats: &FormatSpec,
    ) -> Result<(), PgError> {
        match meta {
            Some(meta) => meta.write_row_description(self, out, formats),
            None => {
                out.extend_from_slice(&wire::NO_DATA);
                Ok(())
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
        self.release_idle_lease();
        out.extend_from_slice(&wire::CLOSE_COMPLETE);
        Ok(())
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
            Run::Empty => {
                out.extend_from_slice(&wire::EMPTY_QUERY_RESPONSE);
                return Ok(());
            }
            Run::Txn(TxnControl::Commit | TxnControl::Rollback) => true,
            Run::Utility(prepared) => prepared.what.is_exit(),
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
        // A transaction's end takes its portals with it; drop the portal before releasing idle
        // lease spare bytes so its charge does not remain stuck in `Lease::spare`.
        if self.block != Block::None {
            self.portals.insert(name, portal);
        } else {
            drop(portal);
            self.release_idle_lease();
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
                } else if ran.is_ok() && self.may_try_again() {
                    portal.run = Run::Ran(Box::new(Run::Change(command, lowered, prepared)));
                }
                ran
            }
            Run::ChangeTemplate {
                command,
                source,
                values,
                prepared,
            } => {
                self.ensure_transaction()?;
                self.take_snapshot()?;
                let running =
                    self.begin_template_change(command, source.clone(), values.clone(), &prepared)?;
                let ran = self.change(running, out);
                if let Err(Stop::Wait { running: None, .. }) = &ran {
                    portal.run = Run::ChangeTemplate {
                        command,
                        source,
                        values,
                        prepared,
                    };
                } else if ran.is_ok() && self.may_try_again() {
                    portal.run = Run::Ran(Box::new(Run::ChangeTemplate {
                        command,
                        source,
                        values,
                        prepared,
                    }));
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
            Run::Txn(control) => self.run_txn_control_stmt(control, out),
            Run::Refused(error) => Err(error.into()),
            Run::Utility(prepared) => match prepared.statement {
                Some(id) => self.statement(&prepared.sql, &prepared.tree, id, out),
                None => Ok(()),
            },
            Run::Empty | Run::Rows { .. } | Run::Show(_) | Run::Done | Run::Ran(_) => {
                Err(PgError::error(
                    SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE,
                    format!("portal \"{name}\" cannot be run"),
                )
                .into())
            }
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
        let columns = portal
            .meta
            .as_deref()
            .map_or(&[][..], WireResultMeta::fields);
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
            (Some(limit), _) if sent == limit => {
                out.extend_from_slice(&wire::PORTAL_SUSPENDED);
                Ok(())
            }
            (_, Tag::Select) => {
                wire::complete_count(out, b"SELECT ", i64::try_from(sent).unwrap_or(i64::MAX))
            }
            (_, Tag::Show) => complete(out, "SHOW"),
        }
    }

    /// A DataRow of `row` in the columns' formats (`printtup`, src/backend/access/common/printtup.c).
    pub(super) fn data_row(
        &self,
        columns: &[Field],
        formats: &FormatSpec,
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

    /// Decodes a single `int4[]` or `int8[]` Bind parameter into sorted, deduplicated `i64` keys
    /// inside `self.any_keys_scratch` (zero `lower()`, fast 1D text/binary paths with full PG 19
    /// fallback for multi-dim, quoted, truncated, or malformed payloads).
    fn decode_int_array_wire_into_scratch(
        &self,
        any: &AnyPointPlan,
        param_formats: &FormatSpec,
        values_after_header: Values<'_>,
    ) -> Result<FormatSpec, PgError> {
        let mut keys = self.any_keys_scratch.try_borrow_mut().map_err(|_| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "array key scratch buffer already borrowed",
            )
        })?;
        keys.clear_items();

        let mut fast_vals = values_after_header;
        let fmt = param_formats.of(0);
        let raw = fast_vals.value()?;
        let mut fast_done = false;
        match (fmt, raw) {
            (0, None) => {
                fast_done = true;
            }
            (1, None) => {
                binary::receivable(any.array_oid).map_err(|e| refusal(e, ""))?;
                fast_done = true;
            }
            (0, Some(bytes)) => {
                if let Ok(given) = text(bytes) {
                    let trimmed = given.trim_matches(|c: char| {
                        matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c')
                    });
                    if let Some(inner) = trimmed.strip_prefix('{').and_then(|s| s.strip_suffix('}'))
                    {
                        let inner_trim = inner.trim_matches(|c: char| {
                            matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c')
                        });
                        if inner_trim.is_empty() {
                            fast_done = true;
                        } else if !inner_trim
                            .bytes()
                            .any(|b| matches!(b, b'{' | b'}' | b'"' | b'\\'))
                        {
                            let mut ok = true;
                            for part in inner_trim.split(',') {
                                let item = part.trim_matches(|c: char| {
                                    matches!(c, ' ' | '\t' | '\n' | '\r' | '\x0b' | '\x0c')
                                });
                                if item.is_empty() {
                                    ok = false;
                                    break;
                                }
                                if item.eq_ignore_ascii_case("NULL") {
                                    continue;
                                }
                                let parsed = match any.elem_oid {
                                    type_oid::INT4 => item.parse::<i32>().ok().map(i64::from),
                                    type_oid::INT8 => item.parse::<i64>().ok(),
                                    _ => None,
                                };
                                match parsed {
                                    Some(k) => {
                                        if let Err(err) = keys.push_charged_capped(self, k, None) {
                                            keys.clear_and_shrink();
                                            return Err(err);
                                        }
                                    }
                                    None => {
                                        ok = false;
                                        break;
                                    }
                                }
                            }
                            if ok {
                                fast_done = true;
                            } else {
                                keys.clear_and_shrink();
                            }
                        }
                    }
                }
            }
            (1, Some(bytes)) => {
                if let Some((ndim, rest)) = be_i32(bytes)
                    && let Some((flags, rest)) = be_i32(rest)
                    && matches!(flags, 0 | 1)
                    && let Some((elem_raw, rest)) = be_i32(rest)
                    && elem_raw.cast_unsigned() == any.elem_oid
                {
                    if ndim == 0 && rest.is_empty() {
                        fast_done = true;
                    } else if ndim == 1
                        && let Some((length, rest)) = be_i32(rest)
                        && let Some((lower, mut rest)) = be_i32(rest)
                        && (0..=PG_MAX_ARRAY_SIZE).contains(&length)
                        && lower.checked_add(length).is_some()
                        && let Ok(count) = usize::try_from(length)
                        && count
                            .checked_mul(4)
                            .is_some_and(|min_bytes| min_bytes <= rest.len())
                    {
                        let expected_elem_len = if any.elem_oid == type_oid::INT4 { 4 } else { 8 };
                        let mut ok = true;
                        for _ in 0..count {
                            let Some((elem_len, after_len)) = be_i32(rest) else {
                                ok = false;
                                break;
                            };
                            if elem_len == -1 {
                                rest = after_len;
                                continue;
                            }
                            if elem_len != expected_elem_len {
                                ok = false;
                                break;
                            }
                            let Some((elem_bytes, after_elem)) =
                                after_len.split_at_checked(usize::try_from(elem_len).unwrap_or(0))
                            else {
                                ok = false;
                                break;
                            };
                            let val = if any.elem_oid == type_oid::INT4 {
                                <[u8; 4]>::try_from(elem_bytes)
                                    .ok()
                                    .map(|a| i64::from(i32::from_be_bytes(a)))
                            } else {
                                <[u8; 8]>::try_from(elem_bytes).ok().map(i64::from_be_bytes)
                            };
                            match val {
                                Some(k) => {
                                    if let Err(err) = keys.push_charged_capped(self, k, Some(count))
                                    {
                                        keys.clear_and_shrink();
                                        return Err(err);
                                    }
                                }
                                None => {
                                    ok = false;
                                    break;
                                }
                            }
                            rest = after_elem;
                        }
                        if ok && rest.is_empty() {
                            fast_done = true;
                        } else {
                            keys.clear_and_shrink();
                        }
                    }
                }
            }
            _ => {}
        }

        let result_formats = if fast_done {
            let fmts = fast_vals.formats()?;
            fast_vals.end()?;
            fmts
        } else {
            let mut fallback_vals = values_after_header;
            let mut shown = None;
            let value = self
                .parameter(any.array_oid, fmt, 1, &mut fallback_vals, &mut shown)
                .map_err(|error| error.with_context(parameter_context("", 1, shown)))?;
            let fmts = fallback_vals.formats()?;
            fallback_vals.end()?;
            if let Some(Value::Array(arr)) = value {
                let max_cap = arr.elements.len();
                for elem in arr.elements.into_iter().flatten() {
                    let k = match elem {
                        Value::Int4(v) => i64::from(v),
                        Value::Int8(v) => v,
                        _ => {
                            keys.clear_and_shrink();
                            return Err(PgError::error(
                                SqlState::INTERNAL_ERROR,
                                "unexpected array element type in ANY($1) batch",
                            ));
                        }
                    };
                    if let Err(err) = keys.push_charged_capped(self, k, Some(max_cap)) {
                        keys.clear_and_shrink();
                        return Err(err);
                    }
                }
            }
            fmts
        };

        keys.keys.sort_unstable();
        keys.keys.dedup();
        Ok(result_formats)
    }

    /// Streams rows returned by a `Statement::try_stream_point_batch_fast[_in_burst]` AMAC batch
    /// for `WHERE pk = ANY($1)` directly into `out`, returning `Ok(Some(rows_sent))` on success,
    /// `Ok(None)` when the engine declined the fast batch (leaving `out` truncated back to
    /// `rows_start`), or `Err` on error.
    fn stream_any_batch_rows(
        &self,
        statement: &mut Statement,
        keys: &[i64],
        columns: &[Field],
        formats: &FormatSpec,
        out: &mut Vec<u8>,
    ) -> Result<Option<usize>, PgError> {
        let conn = self.conn()?;
        let rows_start = out.len();
        let session = self.analysis(None);
        let mut current_row: Option<(usize, usize, usize)> = None;
        let mut rows_sent = 0usize;
        let mut refused: Option<PgError> = None;

        let mut visit =
            |key_idx: usize, col_idx: usize, val: ValueRef<'_>| -> Result<(), LimboError> {
                if let Some((prev_key, row_start, written)) = current_row
                    && prev_key != key_idx
                {
                    if let Err(err) = frame_row(out, row_start, written) {
                        refused = Some(err);
                        return Err(LimboError::InternalError("row framing refused".to_owned()));
                    }
                    rows_sent = rows_sent.saturating_add(1);
                    current_row = None;
                }
                if current_row.is_none() {
                    let row_start = out.len();
                    out.push(b'D');
                    out.extend_from_slice(&[0; 6]);
                    current_row = Some((key_idx, row_start, 0));
                }
                let Some(field) = columns.get(col_idx) else {
                    return Ok(());
                };
                if let Err(err) = self.write_column(field, formats.of(col_idx), val, &session, out)
                {
                    refused = Some(err);
                    return Err(LimboError::InternalError("a column was refused".to_owned()));
                }
                if let Some((_, _, written)) = current_row.as_mut() {
                    *written = written.saturating_add(1);
                }
                Ok(())
            };

        let autocommit =
            matches!(self.block, Block::None | Block::Started) && conn.get_auto_commit();
        let outcome = if autocommit {
            match conn.begin_read_burst().map_err(engine)? {
                Some(burst) => {
                    let res =
                        statement.try_stream_point_batch_fast_in_burst(&burst, keys, &mut visit);
                    match (res, refused.take()) {
                        (_, Some(err)) => {
                            let _ = burst.finish();
                            out.truncate(rows_start);
                            return Err(err);
                        }
                        (Err(err), None) => {
                            let _ = burst.finish();
                            out.truncate(rows_start);
                            return Err(engine(err));
                        }
                        (Ok(Some(found)), None) => {
                            if let Err(err) = burst.finish() {
                                out.truncate(rows_start);
                                return Err(engine(err));
                            }
                            Some(found)
                        }
                        (Ok(None), None) => {
                            let _ = burst.finish();
                            out.truncate(rows_start);
                            None
                        }
                    }
                }
                None => match (
                    statement.try_stream_point_batch_fast(keys, &mut visit),
                    refused.take(),
                ) {
                    (_, Some(err)) => {
                        out.truncate(rows_start);
                        return Err(err);
                    }
                    (Err(err), None) => {
                        out.truncate(rows_start);
                        return Err(engine(err));
                    }
                    (Ok(opt), None) => opt,
                },
            }
        } else {
            match (
                statement.try_stream_point_batch_fast(keys, &mut visit),
                refused.take(),
            ) {
                (_, Some(err)) => {
                    out.truncate(rows_start);
                    return Err(err);
                }
                (Err(err), None) => {
                    out.truncate(rows_start);
                    return Err(engine(err));
                }
                (Ok(opt), None) => opt,
            }
        };

        let Some(_found) = outcome else {
            out.truncate(rows_start);
            return Ok(None);
        };
        if let Some((_, row_start, written)) = current_row {
            if let Err(err) = frame_row(out, row_start, written) {
                out.truncate(rows_start);
                return Err(err);
            }
            rows_sent = rows_sent.saturating_add(1);
        }
        Ok(Some(rows_sent))
    }

    /// Executes `WHERE pk = ANY($1)` via ONE AMAC batch lookup on `bind_paired_select` (or inside
    /// a fused `TxnPlan`), returning `Ok(true)` if handled or `Ok(false)` to fall back cleanly to
    /// `lower_without_fields`.
    fn try_bind_paired_any_select(
        &mut self,
        ctx: AnySelectCtx<'_>,
        out: &mut Vec<u8>,
    ) -> Result<bool, PgError> {
        let _clear_keys = ClearKeysOnDrop::new(&self.any_keys_scratch);
        let columns = ctx.meta.as_deref().map_or(&[][..], WireResultMeta::fields);
        if columns.is_empty() {
            return Ok(false);
        }
        let (mut statement, held, generation) = match ctx.schema_gen {
            Some(schema_gen) => self.take_or_prepare_template_at_gen(
                ctx.prepared,
                &ctx.any.point_source,
                schema_gen,
            )?,
            None => self.take_or_prepare_template(ctx.prepared, &ctx.any.point_source)?,
        };
        let keep = Keep {
            home: Rc::clone(ctx.prepared),
            generation,
            held,
        };
        if ctx.any.eligible.get().is_none() {
            ctx.any
                .eligible
                .set(Some(statement.is_point_select_batch_eligible()));
        }
        if ctx.any.eligible.get() != Some(true) {
            drop(statement);
            drop(keep);
            return Ok(false);
        }

        let formats =
            match self.decode_int_array_wire_into_scratch(ctx.any, ctx.param_formats, ctx.values) {
                Ok(decoded) => decoded,
                Err(err) => {
                    keep.give_back_template(statement);
                    return Err(err);
                }
            };
        if let Err(err) = formats_fit(&formats, columns.len()) {
            keep.give_back_template(statement);
            return Err(err);
        }
        if !formats.is_all_valid(columns.len()) {
            keep.give_back_template(statement);
            return Ok(false);
        }

        let meta_bytes = ctx.meta.as_deref().map_or(0, WireResultMeta::held_bytes);
        let fmt_bytes = formats.heap_bytes();
        let kept = ctx.keep_portal && (!ctx.portal_ends || self.block == Block::Explicit);
        let portal_held: Vec<LeasedCharge> = if kept {
            let bytes = std::mem::size_of::<Portal>()
                .saturating_add(meta_bytes)
                .saturating_add(fmt_bytes);
            match self.lease_charge(bytes) {
                Ok(charge) => charge.into_iter().collect(),
                Err(err) => {
                    keep.give_back_template(statement);
                    return Err(err);
                }
            }
        } else {
            Vec::new()
        };

        let unit_start = out.len();
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if ctx.describe {
            self.start_command()?;
            self.describe_meta(out, ctx.meta.as_deref(), &formats)?;
        }
        self.start_command()?;

        let keys_len;
        let streamed = {
            let keys = self.any_keys_scratch.try_borrow().map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "array key scratch buffer already borrowed",
                )
            })?;
            keys_len = keys.keys.len();
            if keys.keys.is_empty() {
                if self.conn()?.is_interrupted() {
                    Err(engine(LimboError::Interrupt))
                } else {
                    Ok(Some(0usize))
                }
            } else {
                self.stream_any_batch_rows(&mut statement, &keys.keys, columns, &formats, out)
            }
        };

        match streamed {
            Ok(Some(rows_sent)) => {
                keep.give_back_template(statement);
                wire::complete_count(
                    out,
                    b"SELECT ",
                    i64::try_from(rows_sent).unwrap_or(i64::MAX),
                )?;
                self.amac_any_batches
                    .set(self.amac_any_batches.get().saturating_add(1));
                self.amac_any_keys.set(
                    self.amac_any_keys
                        .get()
                        .saturating_add(u64::try_from(keys_len).unwrap_or(u64::MAX)),
                );
                if kept {
                    self.portals.insert(
                        "",
                        Portal {
                            meta: ctx.meta.clone(),
                            formats,
                            run: Run::Rows {
                                rows: Vec::new().into_iter(),
                                refused: None,
                                tag: Tag::Select,
                            },
                            _held: portal_held,
                        },
                    );
                } else if ctx.keep_portal {
                    self.portals.remove("");
                }
                self.pipelining = true;
                Ok(true)
            }
            Ok(None) => {
                out.truncate(unit_start);
                keep.give_back_template(statement);
                Ok(false)
            }
            Err(err) => {
                drop(statement);
                drop(keep);
                Err(err)
            }
        }
    }

    /// Collects `WHERE pk = ANY($1)` rows via ONE AMAC batch lookup for non-paired `Bind` +
    /// `Execute` (including `max_rows > 0` portals), returning `Ok(None)` to fall back cleanly to
    /// `lower_without_fields` if not eligible.
    fn try_collect_any_point_values(
        &self,
        prepared: &Rc<Prepared>,
        any: &AnyPointPlan,
        meta: &Option<Rc<WireResultMeta>>,
        params: &[Option<Value>],
    ) -> Result<Option<AnyCollectedRows>, PgError> {
        let columns = meta.as_deref().map_or(&[][..], WireResultMeta::fields);
        if columns.is_empty() {
            return Ok(None);
        }
        let (mut statement, held, generation) =
            self.take_or_prepare_template(prepared, &any.point_source)?;
        let keep = Keep {
            home: Rc::clone(prepared),
            generation,
            held,
        };
        if any.eligible.get().is_none() {
            any.eligible
                .set(Some(statement.is_point_select_batch_eligible()));
        }
        if any.eligible.get() != Some(true) {
            drop(statement);
            drop(keep);
            return Ok(None);
        }

        let _clear_keys = ClearKeysOnDrop::new(&self.any_keys_scratch);
        let keys_len = {
            let mut keys = self.any_keys_scratch.try_borrow_mut().map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "array key scratch buffer already borrowed",
                )
            })?;
            keys.clear_items();
            if let Some(Some(Value::Array(arr))) = params.first() {
                let max_cap = arr.elements.len();
                for elem in arr.elements.iter().flatten() {
                    let k = match elem {
                        Value::Int4(v) => i64::from(*v),
                        Value::Int8(v) => *v,
                        _ => {
                            keys.clear_and_shrink();
                            keep.give_back_template(statement);
                            return Ok(None);
                        }
                    };
                    if let Err(err) = keys.push_charged_capped(self, k, Some(max_cap)) {
                        keys.clear_and_shrink();
                        keep.give_back_template(statement);
                        return Err(err);
                    }
                }
                keys.keys.sort_unstable();
                keys.keys.dedup();
            }
            keys.keys.len()
        };

        if keys_len == 0 {
            if self.conn()?.is_interrupted() {
                drop(statement);
                drop(keep);
                return Ok(Some((
                    Vec::new(),
                    Some(engine(LimboError::Interrupt)),
                    None,
                )));
            }
            keep.give_back_template(statement);
            self.amac_any_batches
                .set(self.amac_any_batches.get().saturating_add(1));
            return Ok(Some((Vec::new(), None, None)));
        }

        let mut rows: Vec<Vec<Stored>> = Vec::new();
        let mut rows_charge = ScratchCharge::default();
        let mut rows_bytes = 0usize;
        let mut current_key: Option<usize> = None;
        let mut oom_err: Option<PgError> = None;
        let col_count = columns.len();
        let res = {
            let keys = self.any_keys_scratch.try_borrow().map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "array key scratch buffer already borrowed",
                )
            })?;
            statement.try_stream_point_batch_fast(&keys.keys, |key_idx, _col_idx, val| {
                let val_extra = match &val {
                    ValueRef::Text(text) => text.as_str().len(),
                    ValueRef::Blob(blob) => blob.len(),
                    ValueRef::Null | ValueRef::Numeric(_) => 0,
                };
                let added = std::mem::size_of::<Stored>().saturating_add(val_extra);
                let next_bytes = rows_bytes.saturating_add(added);
                if let Err(err) = self.ensure_scratch_charge(&mut rows_charge, next_bytes) {
                    oom_err = Some(err);
                    return Err(LimboError::InternalError("row budget exceeded".to_owned()));
                }
                if current_key != Some(key_idx) {
                    rows.push(Vec::with_capacity(col_count));
                    current_key = Some(key_idx);
                }
                let owned = Stored::try_from(val).map_err(|_| {
                    oom_err = Some(
                        PgError::error(SqlState::OUT_OF_MEMORY, "out of memory")
                            .with_detail("Failed on request for a column's value."),
                    );
                    LimboError::InternalError("column copy OOM".to_owned())
                })?;
                rows_bytes = next_bytes;
                if let Some(last) = rows.last_mut() {
                    last.push(owned);
                }
                Ok(())
            })
        };
        match (res, oom_err) {
            (_, Some(err)) => {
                drop(rows);
                drop(rows_charge);
                drop(statement);
                drop(keep);
                Err(err)
            }
            (Err(err), None) => {
                drop(statement);
                drop(keep);
                Ok(Some((rows, Some(engine(err)), rows_charge.into_leased())))
            }
            (Ok(Some(_)), None) => {
                keep.give_back_template(statement);
                self.amac_any_batches
                    .set(self.amac_any_batches.get().saturating_add(1));
                self.amac_any_keys.set(
                    self.amac_any_keys
                        .get()
                        .saturating_add(u64::try_from(keys_len).unwrap_or(u64::MAX)),
                );
                Ok(Some((rows, None, rows_charge.into_leased())))
            }
            (Ok(None), None) => {
                drop(rows);
                drop(rows_charge);
                keep.give_back_template(statement);
                Ok(None)
            }
        }
    }

    /// Executes a run of `>= 2` consecutive already-buffered autocommit point-`SELECT` `Paired`
    /// units for the same prepared statement inside ONE lock-free `ReadBurstGuard` +
    /// `Statement::try_stream_point_batch_fast_in_burst` AMAC batch (`docs/design/postgres.md` §15).
    ///
    /// Supports both per-op `Sync` (`[Bind, [Desc], Exec, Sync]` × N) and libpq pipeline mode
    /// (`[Bind, [Desc], Exec]` × N `[+ Sync]`), strictly preserving wire framing, error-to-`Sync`,
    /// SSI/linearizability, `PendingAck` durability fencing, and `Budget::lease` accounting.
    pub(super) fn try_bind_paired_select_amac_batch(
        &mut self,
        prepared: &Rc<Prepared>,
        id: NodeId,
        unit: &Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Option<Flow>, PgError> {
        let Some(pipeline) = unit.pipeline.as_ref() else {
            return Ok(None);
        };
        let rest = pipeline.rest;
        if rest.is_empty() || self.block != Block::None {
            return Ok(None);
        }
        // Reject single-query `Bind + Execute + Sync` immediately before acquiring schema locks,
        // analyzing, or charging `SelectBatchScratch`: an AMAC batch requires >= 2 consecutive
        // `Bind` frames targeting the same prepared statement.
        let (first_has_sync, mut cursor) = match whole(rest) {
            Some((b'S', [], slen)) => (true, slen),
            _ => (false, 0),
        };
        let Some((b'B', second_body, second_len)) = whole(rest.get(cursor..).unwrap_or_default())
        else {
            return Ok(None);
        };
        let Some(second_after_bind) = cursor.checked_add(second_len) else {
            return Ok(None);
        };
        let Some(second_unit) = Paired::read(
            second_body,
            rest.get(second_after_bind..).unwrap_or_default(),
            whole,
        ) else {
            return Ok(None);
        };
        if second_unit.statement != unit.statement {
            return Ok(None);
        }
        let conn = self.conn()?;
        if !conn.get_auto_commit() {
            return Ok(None);
        }
        let [key_oid] = prepared.params.as_slice() else {
            return Ok(None);
        };
        if !matches!(*key_oid, type_oid::INT4 | type_oid::INT8) {
            return Ok(None);
        }
        let generation = self.schema_generation_now()?;
        let AnalyzedRef {
            query,
            meta,
            template,
            ..
        } = {
            let session = self.analysis(Some(self.began));
            match self.analysis_of_at_gen(prepared, id, &session, generation) {
                Ok(analyzed) => analyzed,
                Err(_) => return Ok(None),
            }
        };
        if query.locking.is_some() || self.may_run(&query).is_err() {
            return Ok(None);
        }
        let Some(meta) = meta else {
            return Ok(None);
        };
        let columns = meta.fields();
        if columns.is_empty() {
            return Ok(None);
        }
        let Some(tpl) = template.as_ref() else {
            return Ok(None);
        };
        if !tpl.direct_wire_decode
            || tpl.bindings.len() != 1
            || !matches!(
                tpl.bindings.first(),
                Some(ParamBinding::DirectWire {
                    wire_idx: 0,
                    type_oid,
                }) if *type_oid == *key_oid
            )
        {
            return Ok(None);
        }

        let Some((first_key, first_formats)) =
            decode_single_int_bind(*key_oid, columns.len(), unit.values)
        else {
            return Ok(None);
        };

        let _clear_batch = ClearSelectBatchOnDrop::new(&self.select_batch_scratch);
        let sync_per_op = first_has_sync;
        let mut last_portal_ends = unit.portal_ends;
        let mut ended_with_sync = first_has_sync;

        {
            let mut scratch = self.select_batch_scratch.try_borrow_mut().map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "select batch scratch already borrowed",
                )
            })?;
            scratch.clear_items();
            if scratch
                .push_charged(
                    self,
                    first_key,
                    SelectBatchItem {
                        describe: unit.describe,
                        formats: first_formats,
                        has_sync: first_has_sync,
                    },
                )
                .is_err()
            {
                return Ok(None);
            }

            while let Some((tag, body, len)) = whole(rest.get(cursor..).unwrap_or_default()) {
                if !sync_per_op && tag == b'S' && body.is_empty() {
                    if let Some(next_cursor) = cursor.checked_add(len) {
                        if let Some(last) = scratch.items.last_mut() {
                            last.has_sync = true;
                        }
                        cursor = next_cursor;
                        ended_with_sync = true;
                        last_portal_ends = true;
                    }
                    break;
                }
                if tag != b'B' {
                    break;
                }
                let Some(after_bind) = cursor.checked_add(len) else {
                    break;
                };
                let Some(next_unit) =
                    Paired::read(body, rest.get(after_bind..).unwrap_or_default(), whole)
                else {
                    break;
                };
                if next_unit.statement != unit.statement {
                    break;
                }
                let Some(exec_end) = after_bind.checked_add(next_unit.then) else {
                    break;
                };
                let (item_has_sync, item_end) = if sync_per_op {
                    match whole(rest.get(exec_end..).unwrap_or_default()) {
                        Some((b'S', [], slen)) => {
                            let Some(end) = exec_end.checked_add(slen) else {
                                break;
                            };
                            (true, end)
                        }
                        // Keep per-op Sync mode strictly homogeneous; stop cleanly before a
                        // trailing non-Sync op so it runs on the next step.
                        _ => break,
                    }
                } else {
                    (false, exec_end)
                };
                let Some((key, formats)) =
                    decode_single_int_bind(*key_oid, columns.len(), next_unit.values)
                else {
                    break;
                };
                // Bound scratch growth strictly by live `Budget::lease` room (zero picked cap).
                if scratch
                    .push_charged(
                        self,
                        key,
                        SelectBatchItem {
                            describe: next_unit.describe,
                            formats,
                            has_sync: item_has_sync,
                        },
                    )
                    .is_err()
                {
                    if scratch.items.len() < 2 {
                        return Ok(None);
                    }
                    break;
                }
                cursor = item_end;
                last_portal_ends = next_unit.portal_ends || item_has_sync;
                ended_with_sync = item_has_sync;
            }
            if scratch.items.len() < 2 {
                return Ok(None);
            }
        }

        // Under REPEATABLE READ / SERIALIZABLE, an unsynced pipeline prefix may be followed by a
        // write that must share the same transaction snapshot and SSI read-set; only run an
        // autocommit ReadBurstGuard when the pipeline ends at Sync or under READ COMMITTED.
        if !ended_with_sync && self.level != Level::ReadCommitted {
            return Ok(None);
        }

        // Pre-charge the kept unnamed portal if the unsynced pipeline leaves it observable.
        let need_kept_portal = !ended_with_sync && !last_portal_ends;
        let last_portal_charge: Option<Vec<LeasedCharge>> = if need_kept_portal {
            let last_fmt_bytes = self
                .select_batch_scratch
                .try_borrow()
                .ok()
                .and_then(|s| s.items.last().map(|it| it.formats.heap_bytes()))
                .unwrap_or(0);
            let bytes = std::mem::size_of::<Portal>()
                .saturating_add(meta.held_bytes())
                .saturating_add(last_fmt_bytes);
            match self.lease_charge(bytes) {
                Ok(charge) => Some(charge.into_iter().collect()),
                Err(_) => return Ok(None),
            }
        } else {
            None
        };

        let Ok((mut statement, held, compiled_gen)) =
            self.take_or_prepare_template_boxed_at_gen(prepared, &tpl.source, generation)
        else {
            return Ok(None);
        };
        let keep = Keep {
            home: Rc::clone(prepared),
            generation: compiled_gen,
            held,
        };
        if !statement.is_point_select_batch_eligible() {
            keep.give_back_template_boxed(statement);
            return Ok(None);
        }

        let Some(burst) = conn.begin_read_burst().map_err(engine)? else {
            keep.give_back_template_boxed(statement);
            return Ok(None);
        };

        let batch_start = out.len();
        let session = self.analysis(None);
        let mut batch_len = 0usize;
        let mut last_formats_kept = FormatSpec::default();
        let stream_outcome: Result<Option<usize>, (Option<PgError>, Option<LimboError>)> =
            match self.select_batch_scratch.try_borrow() {
                Err(_) => Err((
                    Some(PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "select batch scratch already borrowed",
                    )),
                    None,
                )),
                Ok(scratch) => {
                    batch_len = scratch.items.len();
                    if need_kept_portal && let Some(last) = scratch.items.last() {
                        last_formats_kept = last.formats.clone();
                    }
                    let mut emitted = 0usize;
                    let mut open_row: Option<(usize, usize, usize)> = None;
                    let mut refused: Option<PgError> = None;

                    let res = statement.try_stream_point_batch_fast_in_burst(
                        &burst,
                        &scratch.keys,
                        |key_idx, col_idx, val| {
                            if let Some((prev_idx, row_start, written)) = open_row
                                && prev_idx != key_idx
                            {
                                if let Err(err) = frame_row(out, row_start, written) {
                                    refused = Some(err);
                                    return Err(LimboError::InternalError(
                                        "batch row framing refused".to_owned(),
                                    ));
                                }
                                out.extend_from_slice(&wire::COMPLETE_SELECT_1);
                                if scratch.items.get(prev_idx).is_some_and(|it| it.has_sync) {
                                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                }
                                open_row = None;
                                emitted = prev_idx.saturating_add(1);
                            }
                            while emitted < key_idx {
                                let Some(miss) = scratch.items.get(emitted) else {
                                    break;
                                };
                                out.extend_from_slice(&wire::BIND_COMPLETE);
                                if miss.describe
                                    && let Err(err) =
                                        meta.write_row_description(self, out, &miss.formats)
                                {
                                    refused = Some(err);
                                    return Err(LimboError::InternalError(
                                        "row description refused".to_owned(),
                                    ));
                                }
                                out.extend_from_slice(&wire::COMPLETE_SELECT_0);
                                if miss.has_sync {
                                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                }
                                emitted = emitted.saturating_add(1);
                            }
                            let Some(item) = scratch.items.get(key_idx) else {
                                return Ok(());
                            };
                            if open_row.is_none() {
                                out.extend_from_slice(&wire::BIND_COMPLETE);
                                if item.describe
                                    && let Err(err) =
                                        meta.write_row_description(self, out, &item.formats)
                                {
                                    refused = Some(err);
                                    return Err(LimboError::InternalError(
                                        "row description refused".to_owned(),
                                    ));
                                }
                                let row_start = out.len();
                                out.push(b'D');
                                out.extend_from_slice(&[0; 6]);
                                open_row = Some((key_idx, row_start, 0));
                            }
                            let Some(field) = columns.get(col_idx) else {
                                return Ok(());
                            };
                            if let Err(err) = self.write_column(
                                field,
                                item.formats.of(col_idx),
                                val,
                                &session,
                                out,
                            ) {
                                refused = Some(err);
                                return Err(LimboError::InternalError(
                                    "a column was refused".to_owned(),
                                ));
                            }
                            if let Some((_, _, written)) = open_row.as_mut() {
                                *written = written.saturating_add(1);
                            }
                            Ok(())
                        },
                    );

                    match (res, refused) {
                        (_, Some(pg_err)) => Err((Some(pg_err), None)),
                        (Err(err), None) => Err((None, Some(err))),
                        (Ok(None), None) => Ok(None),
                        (Ok(Some(found)), None) => {
                            let mut flush_err: Option<PgError> = None;
                            if let Some((prev_idx, row_start, written)) = open_row {
                                if let Err(err) = frame_row(out, row_start, written) {
                                    flush_err = Some(err);
                                } else {
                                    out.extend_from_slice(&wire::COMPLETE_SELECT_1);
                                    if scratch.items.get(prev_idx).is_some_and(|it| it.has_sync) {
                                        out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                    }
                                    emitted = prev_idx.saturating_add(1);
                                }
                            }
                            if flush_err.is_none() {
                                while emitted < scratch.items.len() {
                                    let Some(miss) = scratch.items.get(emitted) else {
                                        break;
                                    };
                                    out.extend_from_slice(&wire::BIND_COMPLETE);
                                    if miss.describe
                                        && let Err(err) =
                                            meta.write_row_description(self, out, &miss.formats)
                                    {
                                        flush_err = Some(err);
                                        break;
                                    }
                                    out.extend_from_slice(&wire::COMPLETE_SELECT_0);
                                    if miss.has_sync {
                                        out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                    }
                                    emitted = emitted.saturating_add(1);
                                }
                            }
                            match flush_err {
                                Some(err) => Err((Some(err), None)),
                                None => Ok(Some(found)),
                            }
                        }
                    }
                }
            };

        match stream_outcome {
            Ok(Some(_found)) => {
                if let Err(err) = burst.finish() {
                    out.truncate(batch_start);
                    keep.give_back_template_boxed(statement);
                    if matches!(err, LimboError::SerializationFailure) {
                        return Ok(None);
                    }
                    return self.finish_extended_unit(Err(engine(err)), out).map(Some);
                }
                keep.give_back_template_boxed(statement);
                pipeline.extra_consumed.set(cursor);
                self.amac_select_batches
                    .set(self.amac_select_batches.get().saturating_add(1));
                self.amac_select_ops.set(
                    self.amac_select_ops
                        .get()
                        .saturating_add(u64::try_from(batch_len).unwrap_or(u64::MAX)),
                );
                if ended_with_sync {
                    self.block = Block::None;
                    self.pipelining = false;
                    self.queried = false;
                    self.portals.clear();
                    drop(_clear_batch);
                    self.release_idle_lease();
                } else {
                    self.block = Block::Started;
                    self.pipelining = true;
                    self.queried = true;
                    self.began = (self.clock)();
                    if let Some(held) = last_portal_charge {
                        self.portals.insert(
                            "",
                            Portal {
                                meta: Some(meta),
                                formats: last_formats_kept,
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
                }
                Ok(Some(Flow::Done))
            }
            Ok(None) => {
                out.truncate(batch_start);
                let _ = burst.finish();
                keep.give_back_template_boxed(statement);
                Ok(None)
            }
            Err((_pg_err, Some(LimboError::Interrupt))) => {
                out.truncate(batch_start);
                let _ = burst.finish();
                drop(statement);
                drop(keep);
                self.finish_extended_unit(Err(engine(LimboError::Interrupt)), out)
                    .map(Some)
            }
            Err(_) => {
                out.truncate(batch_start);
                let _ = burst.finish();
                drop(statement);
                drop(keep);
                Ok(None)
            }
        }
    }

    /// Executes a complete already-buffered explicit transaction (`BEGIN; <DML/SELECT...>; COMMIT;`)
    /// inside ONE direct engine transaction (`begin_deferred_txn` -> zero-redundant-parse steps ->
    /// `commit_txn`) with ONE durability fence at `COMMIT` (`docs/design/postgres.md` §15).
    ///
    /// Refreshes the statement snapshot (`take_snapshot`) before every inner step under
    /// `READ COMMITTED` (pinning it at step 0 under `REPEATABLE READ` / `SERIALIZABLE`), and
    /// refreshes schema generation (`schema_generation_now`) before every inner step so concurrent
    /// DDL after a table-less step 0 (e.g. `SELECT 1`) revalidates cached analyses while staying a
    /// lock-free early return once an engine transaction is open.
    ///
    /// Strictly `pgbench.c:3918`-safe: looks ahead ONLY across complete frames already present in
    /// `unit.pipeline.rest` and returns `Ok(None)` immediately whenever `COMMIT` is not already
    /// buffered, so non-pipelined clients never stall waiting for another round trip.
    pub(super) fn try_bind_paired_txn_plan(
        &mut self,
        start_tag: bool,
        unit: &Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Option<Flow>, PgError> {
        let Some(pipeline) = unit.pipeline.as_ref() else {
            return Ok(None);
        };
        if pipeline.rest.is_empty() || self.block != Block::None {
            return Ok(None);
        }
        if !validate_zero_param_bind(unit.values) {
            return Ok(None);
        }

        let rest = pipeline.rest;
        let (begin_has_sync, mut cursor) = match whole(rest) {
            Some((b'S', [], slen)) => (true, slen),
            _ => (false, 0),
        };
        let begin_end = cursor;

        let _clear_plan = ClearTxnPlanOnDrop::new(&self.txn_plan_scratch);
        let mut commit_step: Option<TxnStepRange> = None;
        let step_count: usize;

        {
            let mut steps = self.txn_plan_scratch.try_borrow_mut().map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "txn plan scratch already borrowed",
                )
            })?;
            steps.clear_items();
            while let Some((tag, body, len)) = whole(rest.get(cursor..).unwrap_or_default()) {
                if tag != b'B' {
                    return Ok(None);
                }
                let Some(after_bind) = cursor.checked_add(len) else {
                    return Ok(None);
                };
                let Some(next_unit) =
                    Paired::read(body, rest.get(after_bind..).unwrap_or_default(), whole)
                else {
                    return Ok(None);
                };
                let Some(exec_end) = after_bind.checked_add(next_unit.then) else {
                    return Ok(None);
                };
                let (has_sync, step_end) = match whole(rest.get(exec_end..).unwrap_or_default()) {
                    Some((b'S', [], slen)) => {
                        let Some(end) = exec_end.checked_add(slen) else {
                            return Ok(None);
                        };
                        (true, end)
                    }
                    _ => (false, exec_end),
                };
                let Ok(prep) = self.fetched(next_unit.statement) else {
                    return Ok(None);
                };
                match prep.paired_kind() {
                    Some(PairedKind::Txn(TxnControl::Commit)) => {
                        if !validate_zero_param_bind(next_unit.values) || steps.is_empty() {
                            return Ok(None);
                        }
                        commit_step = Some(TxnStepRange {
                            bind_start: cursor,
                            exec_end,
                            step_end,
                            describe: next_unit.describe,
                            has_sync,
                        });
                        break;
                    }
                    Some(PairedKind::Select(_)) => {}
                    Some(PairedKind::Dml(_, _))
                        if !(prep.fused.is_some() && !next_unit.describe) => {}
                    _ => return Ok(None),
                }
                if steps
                    .push_charged(
                        self,
                        TxnStepRange {
                            bind_start: cursor,
                            exec_end,
                            step_end,
                            describe: next_unit.describe,
                            has_sync,
                        },
                    )
                    .is_err()
                {
                    return Ok(None);
                }
                cursor = step_end;
            }
            step_count = steps.steps.len();
        }

        let Some(commit_step) = commit_step else {
            return Ok(None);
        };

        // 1. Execute `BEGIN` directly (0 SQL parses, 0 portal lease churn).
        if let Err(err) = self.start_command() {
            return self.finish_extended_unit(Err(err), out).map(Some);
        }
        self.portals.remove("");
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if unit.describe {
            out.extend_from_slice(&wire::NO_DATA);
        }
        let begin_ran = self.run_txn_control_stmt(TxnControl::Begin { start_tag }, out);
        if let Err(stop) = begin_ran {
            let flow = self.executed("", Err(stop), out)?;
            return self.launch_commit(flow, out).map(Some);
        }
        if begin_has_sync {
            out.extend_from_slice(&wire::READY_FOR_QUERY_TX);
        }
        pipeline.extra_consumed.set(begin_end);

        // 2. Execute each inner buffered statement inside the same explicit engine transaction.
        // Under READ COMMITTED, renew the statement snapshot before every inner step; under
        // REPEATABLE READ / SERIALIZABLE, pin the snapshot at step 0. Refresh schema generation
        // before every inner step so table-less step 0s (e.g. `SELECT 1`) still observe concurrent
        // DDL before step 1 opens a snapshot (`maybe_update_schema` is a lock-free early return
        // once an engine transaction is open).
        for idx in 0..step_count {
            let step = {
                let steps = self.txn_plan_scratch.try_borrow().map_err(|_| {
                    PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "txn plan scratch already borrowed",
                    )
                })?;
                let Some(step) = steps.steps.get(idx).copied() else {
                    break;
                };
                step
            };
            let Some((_, body, len)) = whole(rest.get(step.bind_start..).unwrap_or_default())
            else {
                break;
            };
            let after_bind = step.bind_start.saturating_add(len);
            let Some(step_unit) =
                Paired::read(body, rest.get(after_bind..).unwrap_or_default(), whole)
            else {
                break;
            };
            let prepared = match self.fetched(step_unit.statement) {
                Ok(p) => p,
                Err(err) => {
                    pipeline.extra_consumed.set(step.exec_end);
                    return self.finish_extended_unit(Err(err), out).map(Some);
                }
            };
            if (idx == 0 || self.level == Level::ReadCommitted)
                && let Err(err) = self.take_snapshot()
            {
                pipeline.extra_consumed.set(step.exec_end);
                return self.finish_extended_unit(Err(err), out).map(Some);
            }
            let step_schema_gen = match self.schema_generation_now() {
                Ok(schema_gen) => schema_gen,
                Err(err) => {
                    pipeline.extra_consumed.set(step.exec_end);
                    return self.finish_extended_unit(Err(err), out).map(Some);
                }
            };
            match prepared.paired_kind() {
                Some(PairedKind::Select(id)) => {
                    match self.run_txn_plan_select(&prepared, id, step_unit, step_schema_gen, out) {
                        Ok(()) => {
                            if step.has_sync {
                                out.extend_from_slice(&wire::READY_FOR_QUERY_TX);
                            }
                            pipeline.extra_consumed.set(step.step_end);
                        }
                        Err(err) => {
                            pipeline.extra_consumed.set(step.exec_end);
                            return self.finish_extended_unit(Err(err), out).map(Some);
                        }
                    }
                }
                Some(PairedKind::Dml(command, id)) => {
                    match self.run_txn_plan_dml(
                        &prepared,
                        command,
                        id,
                        step_unit,
                        step_schema_gen,
                        out,
                    ) {
                        Ok(()) => {
                            if step.has_sync {
                                out.extend_from_slice(&wire::READY_FOR_QUERY_TX);
                            }
                            pipeline.extra_consumed.set(step.step_end);
                        }
                        Err(stop) => {
                            pipeline.extra_consumed.set(step.exec_end);
                            let flow = self.executed("", Err(stop), out)?;
                            return self.launch_commit(flow, out).map(Some);
                        }
                    }
                }
                _ => {
                    pipeline.extra_consumed.set(step.exec_end);
                    return self
                        .finish_extended_unit(
                            Err(PgError::error(
                                SqlState::INTERNAL_ERROR,
                                "unexpected statement kind inside fused transaction plan",
                            )),
                            out,
                        )
                        .map(Some);
                }
            }
        }

        // Clear and shrink plan scratch BEFORE releasing its charge and running `COMMIT`.
        drop(_clear_plan);
        if let Ok(mut steps) = self.txn_plan_scratch.try_borrow_mut() {
            steps.clear_and_shrink();
        }

        // 3. Execute `COMMIT` directly with ONE durability fence.
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if commit_step.describe {
            out.extend_from_slice(&wire::NO_DATA);
        }
        match self.run_txn_control_stmt(TxnControl::Commit, out) {
            Ok(()) => {
                self.portals.remove("");
                self.release_idle_lease();
                if commit_step.has_sync {
                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                    self.pipelining = false;
                } else {
                    self.pipelining = true;
                }
                pipeline.extra_consumed.set(commit_step.step_end);
                self.txn_plan_commits
                    .set(self.txn_plan_commits.get().saturating_add(1));
                Ok(Some(Flow::Done))
            }
            Err(stop) => {
                if matches!(stop, Stop::Commit { .. }) {
                    self.txn_plan_commits
                        .set(self.txn_plan_commits.get().saturating_add(1));
                }
                pipeline.extra_consumed.set(commit_step.exec_end);
                let flow = self.executed("", Err(stop), out)?;
                self.launch_commit(flow, out).map(Some)
            }
        }
    }

    /// Runs one buffered `SELECT` step inside a fused explicit `TxnPlan` at `schema_gen`
    /// (refreshed before every inner step), avoiding intermediate portal allocation
    /// because the immediately following buffered step overwrites or closes `""`.
    fn run_txn_plan_select(
        &mut self,
        prepared: &Rc<Prepared>,
        id: NodeId,
        mut unit: Paired<'_>,
        schema_gen: u64,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        let (param_formats, _count) =
            self.bind_header(unit.statement, prepared, &mut unit.values)?;
        let values_after_header = unit.values;
        let AnalyzedRef {
            query,
            meta,
            template,
            any_point,
        } = {
            let session = self.analysis(Some(self.began));
            self.analysis_of_at_gen(prepared, id, &session, schema_gen)?
        };
        self.may_run(&query)?;
        if query.locking.is_some() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "a SELECT that locks its rows is not supported through Bind",
            ));
        }
        if let Some(any) = any_point
            .as_ref()
            .filter(|a| a.eligible.get() != Some(false))
            && self.try_bind_paired_any_select(
                AnySelectCtx {
                    prepared,
                    any,
                    meta: &meta,
                    param_formats: &param_formats,
                    values: values_after_header,
                    describe: unit.describe,
                    portal_ends: true,
                    keep_portal: false,
                    schema_gen: Some(schema_gen),
                },
                out,
            )?
        {
            return Ok(());
        }

        enum SelectProgram {
            Template(Statement, Keep),
            Lowered(Statement, Keep, StmtSource),
            Refused(PgError),
        }

        let mut fast_result: Option<(SelectProgram, FormatSpec)> = None;
        if let Some(tpl) = template.as_ref().filter(|t| t.direct_wire_decode) {
            let _clear_scratch = ClearScratchOnDrop::new(&self.stored_scratch);
            let mut vals = values_after_header;
            let (result_formats, saw_null) =
                self.decode_wire_into_scratch("", prepared, &param_formats, &mut vals)?;
            if !saw_null || tpl.null_safe {
                let (statement, keep) =
                    self.compiled_template_from_scratch_at_gen(prepared, tpl, schema_gen)?;
                fast_result = Some((SelectProgram::Template(statement, keep), result_formats));
            }
        }

        let (program, formats) = match fast_result {
            Some(ready) => ready,
            None => {
                let mut vals = values_after_header;
                let (params, result_formats) =
                    self.decode_values_after_header("", prepared, &param_formats, &mut vals)?;
                let program = if let Some(tpl) = template
                    .as_ref()
                    .filter(|t| t.null_safe || params.iter().all(Option::is_some))
                {
                    let (statement, keep) =
                        self.compiled_template_from_values(prepared, tpl, &params)?;
                    SelectProgram::Template(statement, keep)
                } else {
                    self.lowerings.set(self.lowerings.get().saturating_add(1));
                    let sql = prepared.sql.as_str();
                    let session = self.analysis(Some(self.began));
                    match self.lower_direct(&query, &session, &params, false) {
                        Err(error) if error.runs => SelectProgram::Refused(refusal(error, sql)),
                        Err(error) => return Err(refusal(error, sql)),
                        Ok(lowered) => {
                            let (statement, keep) = self.compiled(prepared, &lowered)?;
                            SelectProgram::Lowered(statement, keep, lowered.source)
                        }
                    }
                };
                (program, result_formats)
            }
        };

        let columns = meta.as_deref().map_or(&[][..], WireResultMeta::fields);
        formats_fit(&formats, columns.len())?;
        let unkept = std::mem::size_of::<Portal>()
            .saturating_add(meta.as_deref().map_or(0, WireResultMeta::held_bytes))
            .saturating_add(formats.heap_bytes());
        let unit_start = out.len();
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if unit.describe {
            self.describe_meta(out, meta.as_deref(), &formats)?;
        }
        let sent = match program {
            SelectProgram::Template(mut statement, keep) => {
                let sent = self.send_run(&mut statement, columns, &formats, unkept, out);
                if matches!(sent, Sent::Run(Ok(()))) {
                    keep.give_back_template(statement);
                } else {
                    drop(statement);
                    drop(keep);
                }
                sent
            }
            SelectProgram::Lowered(mut statement, keep, source) => {
                let sent = self.send_run(&mut statement, columns, &formats, unkept, out);
                if matches!(sent, Sent::Run(Ok(()))) {
                    keep.give_back(statement, &source);
                } else {
                    drop(statement);
                    drop(source);
                    drop(keep);
                }
                sent
            }
            SelectProgram::Refused(error) => Sent::Run(Err(error)),
        };
        match sent {
            Sent::Run(ran) => ran,
            Sent::NoRoom(error) => {
                out.truncate(unit_start);
                Err(error)
            }
        }
    }

    /// Runs one buffered DML step inside a fused explicit `TxnPlan` at `schema_gen` (refreshed
    /// before every inner step), preserving exact statement savepoints, `RowTaken`/EPQ
    /// retries, row-lock `Stop::Wait` suspension, and `25P02` error rollbacks without per-step
    /// `Portal` churn.
    fn run_txn_plan_dml(
        &mut self,
        prepared: &Rc<Prepared>,
        command: Command,
        id: NodeId,
        mut unit: Paired<'_>,
        schema_gen: u64,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        let (param_formats, _count) =
            self.bind_header(unit.statement, prepared, &mut unit.values)?;
        let values_after_header = unit.values;
        let AnalyzedRef {
            query, template, ..
        } = {
            let session = self.analysis(Some(self.began));
            self.analysis_of_at_gen(prepared, id, &session, schema_gen)?
        };

        if let Some(tpl) = template.as_ref().filter(|t| t.direct_wire_decode) {
            let _clear_scratch = ClearScratchOnDrop::new(&self.stored_scratch);
            let mut vals = values_after_header;
            let (_result_formats, saw_null) =
                self.decode_wire_into_scratch("", prepared, &param_formats, &mut vals)?;
            if !saw_null || tpl.null_safe {
                self.may_run_command(command)?;
                out.extend_from_slice(&wire::BIND_COMPLETE);
                if unit.describe {
                    out.extend_from_slice(&wire::NO_DATA);
                }
                let (mut statement, keep) =
                    self.compiled_template_from_scratch_at_gen(prepared, tpl, schema_gen)?;
                let conn = self.conn()?;
                let in_block = !conn.get_auto_commit();
                if in_block && let Err(err) = conn.open_statement() {
                    drop(statement);
                    drop(keep);
                    return Err(engine(err).into());
                }
                match self.step(&mut statement) {
                    Ok(Ran::Done(changed)) => {
                        if in_block {
                            conn.close_statement(false).map_err(engine)?;
                        }
                        keep.give_back_template(statement);
                        wire::complete_count(out, command_prefix(command), changed)?;
                        return Ok(());
                    }
                    Ok(Ran::Waits(holder)) => {
                        let values = match self.materialize_template_from_scratch(tpl) {
                            Ok(values) => values,
                            Err(err) => {
                                drop(statement);
                                drop(keep);
                                if in_block {
                                    let _ = conn.close_statement(true);
                                }
                                return Err(err.into());
                            }
                        };
                        let running = Self::suspended_template_change(
                            statement,
                            command,
                            tpl.source.clone(),
                            values,
                            in_block,
                            keep,
                        );
                        return Err(Stop::Wait {
                            holder,
                            running: Some(running),
                            undone: None,
                        });
                    }
                    Err(error) => {
                        drop(statement);
                        drop(keep);
                        if in_block {
                            conn.close_statement(true).map_err(engine)?;
                        }
                        match error {
                            LimboError::RowTaken(Some(holder)) => {
                                let values = self.materialize_template_from_scratch(tpl)?;
                                self.insert_retry_template_portal(
                                    "",
                                    command,
                                    tpl.source.clone(),
                                    values,
                                    prepared,
                                )?;
                                return Err(Stop::Wait {
                                    holder,
                                    running: None,
                                    undone: None,
                                });
                            }
                            LimboError::RowTaken(None) if self.needs_epq() => {
                                let values = self.materialize_template_from_scratch(tpl)?;
                                conn.renew_snapshot().map_err(engine)?;
                                let source = tpl.source.clone();
                                let running = self.begin_template_change(
                                    command,
                                    source.clone(),
                                    values.clone(),
                                    prepared,
                                )?;
                                let ran = self.change(running, out);
                                if let Err(Stop::Wait { running: None, .. }) = &ran {
                                    self.insert_retry_template_portal(
                                        "", command, source, values, prepared,
                                    )?;
                                }
                                return ran;
                            }
                            other => return Err(engine(other).into()),
                        }
                    }
                }
            }
        }

        // General fallback inside `TxnPlan` (non-direct-decode types, NULL on `!null_safe`, or
        // non-templated DML).
        let mut vals = values_after_header;
        let (params, _result_formats) =
            self.decode_values_after_header("", prepared, &param_formats, &mut vals)?;
        self.may_run(&query)?;
        if let Some(tpl) = template
            .as_ref()
            .filter(|t| t.null_safe || params.iter().all(Option::is_some))
        {
            let source = tpl.source.clone();
            let values = tpl.materialize_from_values(&params, self.began, &self.time_zone)?;
            out.extend_from_slice(&wire::BIND_COMPLETE);
            if unit.describe {
                out.extend_from_slice(&wire::NO_DATA);
            }
            let running =
                self.begin_template_change(command, source.clone(), values.clone(), prepared)?;
            let ran = self.change(running, out);
            if let Err(Stop::Wait { running: None, .. }) = &ran {
                self.insert_retry_template_portal("", command, source, values, prepared)?;
            }
            return ran;
        }

        self.lowerings.set(self.lowerings.get().saturating_add(1));
        let sql_str = prepared.sql.as_str();
        let lowered = {
            let session = self.analysis(Some(self.began));
            match self.lower_direct(&query, &session, &params, false) {
                Err(error) if error.runs => {
                    out.extend_from_slice(&wire::BIND_COMPLETE);
                    if unit.describe {
                        out.extend_from_slice(&wire::NO_DATA);
                    }
                    return Err(refusal(error, sql_str).into());
                }
                Err(error) => return Err(refusal(error, sql_str).into()),
                Ok(lowered) => lowered,
            }
        };
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if unit.describe {
            out.extend_from_slice(&wire::NO_DATA);
        }
        let running = self.begin_change(command, lowered.clone(), Some(prepared))?;
        let ran = self.change(running, out);
        if let Err(Stop::Wait { running: None, .. }) = &ran {
            let bytes = std::mem::size_of::<Portal>().saturating_add(change_bytes(&lowered));
            let held = self.lease_charge(bytes)?.into_iter().collect();
            self.portals.insert(
                "",
                Portal {
                    meta: None,
                    formats: FormatSpec::default(),
                    run: Run::Change(command, lowered, Rc::clone(prepared)),
                    _held: held,
                },
            );
        }
        ran
    }
}

/// Parameters for [`Executor::try_bind_paired_any_select`].
struct AnySelectCtx<'a> {
    prepared: &'a Rc<Prepared>,
    any: &'a AnyPointPlan,
    meta: &'a Option<Rc<WireResultMeta>>,
    param_formats: &'a FormatSpec,
    values: Values<'a>,
    describe: bool,
    portal_ends: bool,
    keep_portal: bool,
    schema_gen: Option<u64>,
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

fn unsupported_format(format: i16) -> PgError {
    PgError::error(
        SqlState::INVALID_PARAMETER_VALUE,
        format!("unsupported format code: {format}"),
    )
}

/// `bind_param_error_callback` (postgres.c:2596), a value shown as `log_parameter_max_length_on_error` at
/// its default of 0 leaves it.
fn parameter_context(portal: &str, number: usize, shown: Option<&'static str>) -> String {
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
