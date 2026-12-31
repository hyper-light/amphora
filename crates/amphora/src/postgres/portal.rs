//! A session's prepared statements and portals, as 19's backend keeps them (REL_19_0
//! src/backend/tcop/postgres.c: `exec_parse_message`, `exec_bind_message`, `exec_describe_*_message`,
//! `exec_execute_message`; src/backend/tcop/pquery.c; src/backend/utils/mmgr/portalmem.c). A prepared statement
//! lasts as long as its session; a portal as long as its transaction.
//!
//! A SELECT's portal takes its snapshot at its Bind, as 19's does (`PortalStart`), so it runs there: what
//! it holds until its Executes are its rows, charged to the process's budget, and no reader
//! (docs/design/postgres.md section 2, "Portals and long reads hold no connection between fetches").

use std::cell::{Cell, Ref, RefCell};
use std::collections::{BTreeMap, HashMap};
use std::num::NonZero;
use std::ops::{Deref, DerefMut};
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
    Block, ChangeSource, Executor, HeldBytes, Running, ScopedLease, ScopedScratch, ScratchCharge,
    StepOutcome, Stop, Undone, aborted, complete, engine, refusal, refuse_reserved_amphora_names,
    unparsed,
};
use super::extended::{FormatSpec, Object, Paired, Values, text};
use super::ranges::{RangePlan, StatementKeyExtractor};
use super::session::{Flow, whole};
use super::wire::{self, PgError, SqlState};
use crate::memory::{Charge, Lease};

/// PostgreSQL 19 built-in integer array type OIDs (`src/include/catalog/pg_type.dat`,
/// `crates/pg-catalog/src/data.rs`).
const INT4ARRAY_OID: u32 = 1007;
const INT8ARRAY_OID: u32 = 1016;
/// `MaxArraySize` (`src/include/utils/array.h:82`, `MaxAllocSize / sizeof(Datum)`).
const PG_MAX_ARRAY_SIZE: i32 = 0x3fff_ffff / 8;

/// Rows collected by `try_collect_any_point_values`, any deferred refusal, and the incremental
/// session charge already covering those materialized rows.
type AnyCollectedRows = (Vec<Vec<Stored>>, Option<PgError>, HeldBytes);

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
    pub(super) table_oid: u32,
    pub(super) columns: Vec<String>,
    pub(super) col_attnums: Vec<u16>,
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

    pub(super) fn build_row(&self, params: &[Option<Value>]) -> Result<Vec<Stored>, PgError> {
        let mut row = Vec::with_capacity(self.cells.len());
        for (type_oid, cell) in &self.cells {
            let stored = match cell {
                FusedCell::Const(val) => val.clone(),
                FusedCell::Param(idx) => match params.get(*idx) {
                    Some(Some(val)) => to_engine(*type_oid, val).map_err(engine)?,
                    Some(None) => Stored::Null,
                    None => {
                        return Err(PgError::error(
                            SqlState::INTERNAL_ERROR,
                            "fused insert parameter index out of bounds",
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
            .saturating_add(copy_buffer_bytes(&self.col_attnums))
            .saturating_add(cells_bytes)
    }
}

/// Pre-encoded result column metadata shared by a [`Prepared`], its cached [`Analyzed`], and its
/// portals. Pre-encoding both homogeneous `AllText` (`0`) and `AllBinary` (`1`) `RowDescription`
/// wire frames once per schema generation eliminates per-`Describe`/per-`Execute` wire encoding
/// while preserving exact fallback encoding for mixed or custom [`FormatSpec`]s.
pub(super) struct WireResultMeta {
    fields: Columns,
    /// `wire::BIND_COMPLETE` followed immediately by pre-encoded text `RowDescription` bytes,
    /// allowing `Bind + Describe` to emit both frames in one slice copy while standalone
    /// `Describe` slices past `wire::BIND_COMPLETE.len()`.
    bind_and_row_desc_text: Box<[u8]>,
    row_desc_binary: Box<[u8]>,
}

impl WireResultMeta {
    fn from_fields(fields: Columns) -> Result<Self, PgError> {
        let mut text_buf = Vec::from(wire::BIND_COMPLETE);
        super::execute::row_description(&mut text_buf, &fields, &FormatSpec::AllText { given: 0 })?;
        let mut binary_buf = Vec::new();
        super::execute::row_description(
            &mut binary_buf,
            &fields,
            &FormatSpec::AllBinary { given: 1 },
        )?;
        Ok(Self {
            fields,
            bind_and_row_desc_text: text_buf.into_boxed_slice(),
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
            if let Some(desc) = self.bind_and_row_desc_text.get(wire::BIND_COMPLETE.len()..) {
                out.extend_from_slice(desc);
            }
            Ok(())
        } else if formats.is_all_binary() {
            out.extend_from_slice(&self.row_desc_binary);
            Ok(())
        } else {
            executor.write_row_description(out, &self.fields, formats)
        }
    }

    /// Emits `BindComplete` followed immediately by `RowDescription` (one slice copy for
    /// homogeneous text results).
    #[inline]
    fn write_bind_and_row_description(
        &self,
        executor: &Executor,
        out: &mut Vec<u8>,
        formats: &FormatSpec,
    ) -> Result<(), PgError> {
        if formats.is_all_text() {
            out.extend_from_slice(&self.bind_and_row_desc_text);
            Ok(())
        } else {
            out.extend_from_slice(&wire::BIND_COMPLETE);
            self.write_row_description(executor, out, formats)
        }
    }

    fn held_bytes(&self) -> usize {
        std::mem::size_of::<usize>()
            .saturating_mul(2)
            .saturating_add(std::mem::size_of::<Self>())
            .saturating_add(fields_held_bytes(&self.fields))
            .saturating_add(self.bind_and_row_desc_text.len())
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
        std::mem::size_of::<Self>()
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

    fn clear_items(&mut self, lease: Option<&Lease>) {
        self.keys.clear();
        self.items.clear();
        self.fmt_heap_bytes = 0;
        self.held.release_down_to(lease, self.exact_heap_bytes());
    }

    pub(super) fn clear_and_shrink(&mut self, lease: Option<&Lease>) {
        self.keys.clear();
        self.items.clear();
        self.fmt_heap_bytes = 0;
        self.keys.shrink_to_fit();
        self.items.shrink_to_fit();
        self.held.release_down_to(lease, self.exact_heap_bytes());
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
            self.clear_and_shrink(exec.lease.as_ref());
            return Err(err);
        }
        self.keys.push(key);
        self.items.push(item);
        self.fmt_heap_bytes = next_fmt_heap;
        Ok(())
    }
}

/// Byte offsets of one buffered step inside a complete-buffered `BEGIN..COMMIT` `TxnPlan`,
/// capturing the already-parsed statement name and `Bind` values slice from the lookahead pass so
/// execution never re-parses frames or re-validates UTF-8.
#[derive(Clone, Copy)]
pub(super) struct TxnStepRange {
    stmt_start: usize,
    stmt_end: usize,
    values_start: usize,
    values_end: usize,
    exec_end: usize,
    step_end: usize,
    prep_id: PreparedId,
    describe: bool,
    has_sync: bool,
}

/// Borrowed pre-parsed `Bind` payload for one inner step of a buffered `TxnPlan`.
struct TxnStepBind<'a> {
    stmt_bytes: &'a [u8],
    values: Values<'a>,
    describe: bool,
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

    pub(super) fn clear_and_shrink(&mut self, lease: Option<&Lease>) {
        self.steps.clear();
        self.steps.shrink_to_fit();
        self.held.release_down_to(lease, self.exact_heap_bytes());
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
                self.clear_and_shrink(exec.lease.as_ref());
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

    pub(super) fn clear_and_shrink(&mut self, lease: Option<&Lease>) {
        self.keys.clear();
        self.keys.shrink_to_fit();
        self.held.release_down_to(lease, self.exact_heap_bytes());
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
                self.clear_and_shrink(exec.lease.as_ref());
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
        std::mem::size_of::<Self>().saturating_add(self.point_source.held_bytes())
    }
}

/// Borrowed RAII guard clearing `Executor::stored_scratch` inside `&self` scopes.
struct StoredScratchRefGuard<'a>(&'a RefCell<Vec<Stored>>);

impl Drop for StoredScratchRefGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut scratch) = self.0.try_borrow_mut() {
            scratch.clear();
        }
    }
}

/// Zero-overhead RAII guard clearing `Executor::stored_scratch` on every exit path without `Rc`.
struct StoredScratchGuard<'a>(&'a mut Executor);

impl Deref for StoredScratchGuard<'_> {
    type Target = Executor;
    fn deref(&self) -> &Executor {
        self.0
    }
}

impl DerefMut for StoredScratchGuard<'_> {
    fn deref_mut(&mut self) -> &mut Executor {
        self.0
    }
}

impl Drop for StoredScratchGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut scratch) = self.0.stored_scratch.try_borrow_mut() {
            scratch.clear();
        }
    }
}

/// Zero-overhead RAII guard clearing `Executor::select_batch_scratch` items on every exit path.
struct SelectBatchGuard<'a>(&'a mut Executor);

impl Deref for SelectBatchGuard<'_> {
    type Target = Executor;
    fn deref(&self) -> &Executor {
        self.0
    }
}

impl DerefMut for SelectBatchGuard<'_> {
    fn deref_mut(&mut self) -> &mut Executor {
        self.0
    }
}

impl Drop for SelectBatchGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut scratch) = self.0.select_batch_scratch.try_borrow_mut() {
            scratch.clear_items(self.0.lease.as_ref());
        }
    }
}

/// Zero-overhead RAII guard clearing `Executor::txn_plan_scratch` items on every exit path.
struct TxnPlanGuard<'a>(&'a mut Executor);

impl Deref for TxnPlanGuard<'_> {
    type Target = Executor;
    fn deref(&self) -> &Executor {
        self.0
    }
}

impl DerefMut for TxnPlanGuard<'_> {
    fn deref_mut(&mut self) -> &mut Executor {
        self.0
    }
}

impl Drop for TxnPlanGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut scratch) = self.0.txn_plan_scratch.try_borrow_mut() {
            scratch.clear_items();
        }
    }
}

/// Zero-overhead RAII guard clearing `Executor::any_keys_scratch` items on every exit path.
struct AnyKeysGuard<'a>(&'a mut Executor);

impl Deref for AnyKeysGuard<'_> {
    type Target = Executor;
    fn deref(&self) -> &Executor {
        self.0
    }
}

impl DerefMut for AnyKeysGuard<'_> {
    fn deref_mut(&mut self) -> &mut Executor {
        self.0
    }
}

impl Drop for AnyKeysGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut scratch) = self.0.any_keys_scratch.try_borrow_mut() {
            scratch.clear_items();
        }
    }
}

/// Borrowed RAII guard clearing `Executor::any_keys_scratch` items inside `&self` methods.
struct AnyKeysRefGuard<'a>(&'a RefCell<AnyKeysScratch>);

impl Drop for AnyKeysRefGuard<'_> {
    fn drop(&mut self) {
        if let Ok(mut scratch) = self.0.try_borrow_mut() {
            scratch.clear_items();
        }
    }
}

/// Generation-checked handle to a [`Prepared`] statement inside [`PreparedStore`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub(super) struct PreparedId {
    index: u32,
    generation: u32,
}

#[inline]
fn spec_hash_sql(sql: &str) -> u64 {
    let mut hash = 0xcbf2_9ce4_8422_2325u64;
    for &byte in sql.as_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash ^= 0xff;
    hash.wrapping_mul(0x0100_0000_01b3)
}

#[inline]
fn spec_hash_oid(mut hash: u64, oid: u32) -> u64 {
    for byte in oid.to_le_bytes() {
        hash ^= u64::from(byte);
        hash = hash.wrapping_mul(0x0100_0000_01b3);
    }
    hash
}

/// Deterministic FNV-1a 64-bit hash over `(sql, requested_types)` for per-session deduplication
/// lookup in [`PreparedStore::by_spec`]. Lookups always verify exact `(sql, requested_types)`
/// equality on the resolved [`Prepared`].
fn spec_hash(sql: &str, types: &[u32]) -> u64 {
    let mut hash = spec_hash_sql(sql);
    for &oid in types {
        hash = spec_hash_oid(hash, oid);
    }
    hash
}

/// Parameter OIDs supplied in a client's `Parse` message (before type inference), stored inline as
/// a 64-bit mask whenever `types.len() <= 64`, `types.len() <= params.len()`, and every supplied
/// OID is either `0` or equal to the resolved `params[i]`. Keeps typed and untyped `Parse`
/// charges identical (`AC-MB.1.1`) with zero extra heap allocation on the common path.
enum RequestedTypes {
    Inline { len: u8, given_mask: u64 },
    Boxed(Box<[u32]>),
}

impl RequestedTypes {
    fn from_parse(types: &[u32], params: &[u32]) -> Self {
        if let Ok(len) = u8::try_from(types.len())
            && types.len() <= 64
            && types.len() <= params.len()
        {
            let mut given_mask = 0u64;
            let mut fits_inline = true;
            for (idx, (&req, &resolved)) in types.iter().zip(params.iter()).enumerate() {
                if req == 0 {
                    continue;
                }
                if req == resolved
                    && let Ok(shift) = u32::try_from(idx)
                    && let Some(bit) = 1u64.checked_shl(shift)
                {
                    given_mask |= bit;
                } else {
                    fits_inline = false;
                    break;
                }
            }
            if fits_inline {
                return Self::Inline { len, given_mask };
            }
        }
        Self::Boxed(types.into())
    }

    fn matches(&self, params: &[u32], types: &[u32]) -> bool {
        match self {
            Self::Inline { len, given_mask } => {
                if types.len() != usize::from(*len) || types.len() > params.len() {
                    return false;
                }
                for (idx, (&req, &resolved)) in types.iter().zip(params.iter()).enumerate() {
                    let given = u32::try_from(idx)
                        .ok()
                        .and_then(|shift| 1u64.checked_shl(shift))
                        .is_some_and(|bit| (*given_mask & bit) != 0);
                    let expected = if given { resolved } else { 0 };
                    if req != expected {
                        return false;
                    }
                }
                true
            }
            Self::Boxed(stored) => stored.as_ref() == types,
        }
    }

    fn spec_hash(&self, sql: &str, params: &[u32]) -> u64 {
        match self {
            Self::Inline { len, given_mask } => {
                let mut hash = spec_hash_sql(sql);
                for (idx, &resolved) in params.iter().take(usize::from(*len)).enumerate() {
                    let given = u32::try_from(idx)
                        .ok()
                        .and_then(|shift| 1u64.checked_shl(shift))
                        .is_some_and(|bit| (*given_mask & bit) != 0);
                    let oid = if given { resolved } else { 0 };
                    hash = spec_hash_oid(hash, oid);
                }
                hash
            }
            Self::Boxed(stored) => spec_hash(sql, stored),
        }
    }

    fn heap_bytes(&self) -> usize {
        match self {
            Self::Inline { .. } => 0,
            Self::Boxed(stored) => std::mem::size_of_val(stored.as_ref()),
        }
    }
}

/// Exact session memory charge for one named-statement alias entry in [`PreparedStore::named`].
fn named_alias_bytes(name: &str) -> usize {
    std::mem::size_of::<(String, NamedPrepared)>().saturating_add(name.len())
}

struct NamedPrepared {
    id: PreparedId,
    held: HeldBytes,
}

struct PreparedSlot {
    generation: u32,
    entry: Option<PreparedEntry>,
}

struct PreparedEntry {
    prepared: Prepared,
    /// Persistent owner count (`named`/`unnamed` table + open `Portal`s + `FusedBatch` +
    /// suspended `Stopped` wait). Hot-path stack execution does not touch `pins`.
    pins: Cell<u32>,
    /// Schema generation at `Parse` time (`None` for schema-independent statements).
    parsed_generation: Option<u64>,
    /// Hash key in [`PreparedStore::by_spec`].
    spec_hash: u64,
}

/// Single-owner `Send` arena storing all [`Prepared`] statements for one [`Executor`] with zero
/// `Arc`/`Mutex` overhead and zero hot-path refcount traffic. Identical `(sql, requested_types)`
/// prepared statements at the same schema generation share one [`Prepared`] slot (including its
/// parse tree, cached analysis, and compiled engine [`Statement`] + B-link cursor caches) so deep
/// pipelines with hundreds of repeated named statements keep O(distinct templates) memory.
#[derive(Default)]
pub(super) struct PreparedStore {
    slots: Vec<PreparedSlot>,
    free: Vec<u32>,
    unnamed: Option<PreparedId>,
    named: HashMap<String, NamedPrepared>,
    by_spec: HashMap<u64, PreparedId>,
}

impl PreparedStore {
    pub(super) fn get(&self, id: PreparedId) -> Option<&Prepared> {
        let idx = usize::try_from(id.index).ok()?;
        let slot = self.slots.get(idx)?;
        if slot.generation != id.generation {
            return None;
        }
        slot.entry.as_ref().map(|entry| &entry.prepared)
    }

    pub(super) fn lookup(&self, name: &str) -> Option<PreparedId> {
        if name.is_empty() {
            self.unnamed
        } else {
            self.named.get(name).map(|alias| alias.id)
        }
    }

    #[inline]
    pub(super) fn lookup_cached(&mut self, name: &str) -> Option<PreparedId> {
        self.lookup(name)
    }

    pub(super) fn contains_named(&self, name: &str) -> bool {
        self.named.contains_key(name)
    }

    /// Looks up an already-parsed live statement with identical `(sql, types)`, returning its
    /// [`PreparedId`], classification, and `Parse`-time schema generation.
    fn lookup_spec(&self, sql: &str, types: &[u32]) -> Option<(PreparedId, What, Option<u64>)> {
        let hash = spec_hash(sql, types);
        let id = *self.by_spec.get(&hash)?;
        let idx = usize::try_from(id.index).ok()?;
        let slot = self.slots.get(idx)?;
        if slot.generation != id.generation {
            return None;
        }
        let entry = slot.entry.as_ref()?;
        if entry.prepared.sql.as_ref() == sql
            && entry
                .prepared
                .requested_types
                .matches(&entry.prepared.params, types)
        {
            Some((id, entry.prepared.what, entry.parsed_generation))
        } else {
            None
        }
    }

    fn alloc(
        &mut self,
        prepared: Prepared,
        parsed_generation: Option<u64>,
        lease: Option<&Lease>,
    ) -> Result<PreparedId, PgError> {
        let hash = prepared
            .requested_types
            .spec_hash(&prepared.sql, &prepared.params);
        if let Some(index) = self.free.pop()
            && let Ok(idx) = usize::try_from(index)
            && let Some(slot) = self.slots.get_mut(idx)
        {
            let generation = slot.generation;
            slot.entry = Some(PreparedEntry {
                prepared,
                pins: Cell::new(1),
                parsed_generation,
                spec_hash: hash,
            });
            let id = PreparedId { index, generation };
            self.by_spec.insert(hash, id);
            return Ok(id);
        }
        let Ok(index) = u32::try_from(self.slots.len()) else {
            prepared.drop_and_refund(lease);
            return Err(PgError::error(
                SqlState::OUT_OF_MEMORY,
                "too many prepared statements in session",
            ));
        };
        self.slots.push(PreparedSlot {
            generation: 1,
            entry: Some(PreparedEntry {
                prepared,
                pins: Cell::new(1),
                parsed_generation,
                spec_hash: hash,
            }),
        });
        let id = PreparedId {
            index,
            generation: 1,
        };
        self.by_spec.insert(hash, id);
        Ok(id)
    }

    pub(super) fn set_unnamed(
        &mut self,
        prepared: Prepared,
        parsed_generation: Option<u64>,
        lease: Option<&Lease>,
    ) -> Result<PreparedId, PgError> {
        self.clear_unnamed(lease);
        let id = self.alloc(prepared, parsed_generation, lease)?;
        self.unnamed = Some(id);
        Ok(id)
    }

    pub(super) fn set_unnamed_alias(&mut self, id: PreparedId, lease: Option<&Lease>) {
        self.clear_unnamed(lease);
        self.pin(id);
        self.unnamed = Some(id);
    }

    pub(super) fn insert_named(
        &mut self,
        name: String,
        prepared: Prepared,
        parsed_generation: Option<u64>,
        alias_held: HeldBytes,
        lease: Option<&Lease>,
    ) -> Result<PreparedId, PgError> {
        let id = match self.alloc(prepared, parsed_generation, lease) {
            Ok(id) => id,
            Err(err) => {
                alias_held.refund(lease);
                return Err(err);
            }
        };
        self.insert_named_entry(name, id, alias_held, lease);
        Ok(id)
    }

    pub(super) fn insert_named_alias(
        &mut self,
        name: String,
        id: PreparedId,
        alias_held: HeldBytes,
        lease: Option<&Lease>,
    ) {
        self.pin(id);
        self.insert_named_entry(name, id, alias_held, lease);
    }

    fn insert_named_entry(
        &mut self,
        name: String,
        id: PreparedId,
        alias_held: HeldBytes,
        lease: Option<&Lease>,
    ) {
        if let Some(old) = self.named.insert(
            name,
            NamedPrepared {
                id,
                held: alias_held,
            },
        ) {
            old.held.refund(lease);
            self.unpin(old.id, lease);
        }
    }

    pub(super) fn clear_unnamed(&mut self, lease: Option<&Lease>) {
        if let Some(old) = self.unnamed.take() {
            self.unpin(old, lease);
        }
    }

    pub(super) fn remove_named(&mut self, name: &str, lease: Option<&Lease>) {
        if let Some(old) = self.named.remove(name) {
            old.held.refund(lease);
            self.unpin(old.id, lease);
        }
    }

    pub(super) fn pin(&self, id: PreparedId) {
        if let Ok(idx) = usize::try_from(id.index)
            && let Some(slot) = self.slots.get(idx)
            && slot.generation == id.generation
            && let Some(entry) = slot.entry.as_ref()
        {
            entry.pins.set(entry.pins.get().saturating_add(1));
        }
    }

    pub(super) fn unpin(&mut self, id: PreparedId, lease: Option<&Lease>) {
        let Ok(idx) = usize::try_from(id.index) else {
            return;
        };
        let Some(slot) = self.slots.get_mut(idx) else {
            return;
        };
        if slot.generation != id.generation {
            return;
        }
        let drop_now = match slot.entry.as_ref() {
            Some(entry) => {
                let next = entry.pins.get().saturating_sub(1);
                entry.pins.set(next);
                next == 0
            }
            None => false,
        };
        if drop_now {
            let entry = slot.entry.take();
            let next_gen = slot.generation.wrapping_add(1);
            slot.generation = if next_gen == 0 { 1 } else { next_gen };
            self.free.push(id.index);
            if let Some(entry) = entry {
                if self.by_spec.get(&entry.spec_hash) == Some(&id) {
                    self.by_spec.remove(&entry.spec_hash);
                }
                entry.prepared.drop_and_refund(lease);
            }
        }
    }

    pub(super) fn take_all_kept(&self) -> Vec<Compiled> {
        let mut out = Vec::new();
        for slot in &self.slots {
            if let Some(entry) = slot.entry.as_ref()
                && let Some(compiled) = entry.prepared.take_kept()
            {
                out.push(compiled);
            }
        }
        out
    }

    pub(super) fn invalidate_all_cached(&mut self, lease: Option<&Lease>) {
        self.by_spec.clear();
        for slot in &self.slots {
            if let Some(entry) = slot.entry.as_ref() {
                entry.prepared.invalidate_cached(lease);
            }
        }
    }
}

/// A prepared statement (`CachedPlanSource`).
pub(super) struct Prepared {
    sql: Arc<str>,
    /// Parameter OIDs supplied in the client's `Parse` message (before type inference), used to
    /// verify exact `(sql, requested_types)` matches in [`PreparedStore::by_spec`].
    requested_types: RequestedTypes,
    /// Parse tree retained only when execution or re-analysis reads it (`None` for `Empty`/`Txn`).
    /// For `catalog_dependent` statements this retains the pre-rewrite tree so re-analysis on a
    /// newer [`PgCatalog::epoch`] re-rewrites cleanly from scratch.
    tree: Option<Arc<Tree>>,
    /// Its raw statement: none for an empty query string.
    statement: Option<NodeId>,
    /// True when `may_need_catalog_rewrite(sql)` matched at `Parse` time so cached analysis and
    /// compiled programs invalidate whenever [`PgCatalog::epoch`] advances.
    catalog_dependent: bool,
    what: What,
    /// `$n`'s resolved types, `$1` first.
    params: Box<[u32]>,
    /// Its result's columns and pre-encoded `RowDescription` bytes: none where it gives no rows.
    meta: Option<Arc<WireResultMeta>>,
    /// Eligible plain single-row `INSERT` plan for pipeline fusion, if any.
    pub(super) fused: Option<Arc<FusedInsertPlan>>,
    /// Its analysis, which each Bind reuses while the schema it was made against stands
    /// (`CachedPlanSource`'s query tree): none where it isn't an optimizable statement.
    analyzed: RefCell<Option<Analyzed>>,
    /// The engine program the last of its runs to end ran (`CachedPlan`): none until one ends.
    compiled: RefCell<Option<Compiled>>,
    /// Live database `range_epoch` observed when `range_plan` was stamped (`0` when unsplit).
    pub(super) range_epoch: Cell<u64>,
    /// Extracted pure [`RangePlan`] cached for live routing (`None` while `range_epoch == 0`).
    pub(super) range_plan: RefCell<Option<Arc<RangePlan>>>,
    held: HeldBytes,
}

/// Pre-validated metadata on [`Analyzed`] for single-parameter integer point-`SELECT` queries
/// (`WHERE pk = $1`, `INT4`/`INT8`, non-locking, no `CURRENT_TIMESTAMP` bindings), computed once
/// per schema generation so steady-state autocommit `Bind + [Describe] + Execute + Sync` skips
/// per-query query-tree inspection, scratch allocation, and `Statement::reset`.
#[derive(Clone, Copy)]
struct SingleIntSelectSpec {
    key_oid: u32,
    /// `Some(oid)` when the result has exactly one `INT4` or `INT8` column.
    single_int_col_oid: Option<u32>,
}

fn build_single_int_select_spec(
    query: &Query,
    meta: Option<&WireResultMeta>,
    template: Option<&WireTemplatePlan>,
    any_point: Option<&AnyPointPlan>,
) -> Option<SingleIntSelectSpec> {
    if query.command != Command::Select || query.locking.is_some() || any_point.is_some() {
        return None;
    }
    let meta = meta?;
    let fields = meta.fields();
    if fields.is_empty() {
        return None;
    }
    let tpl = template?;
    if !tpl.direct_wire_decode || tpl.bindings.len() != 1 {
        return None;
    }
    let Some(&ParamBinding::DirectWire {
        wire_idx: 0,
        type_oid: key_oid,
    }) = tpl.bindings.first()
    else {
        return None;
    };
    if !matches!(key_oid, type_oid::INT4 | type_oid::INT8) {
        return None;
    }
    let single_int_col_oid = match fields {
        [only] if matches!(only.type_oid, type_oid::INT4 | type_oid::INT8) => Some(only.type_oid),
        _ => None,
    };
    Some(SingleIntSelectSpec {
        key_oid,
        single_int_col_oid,
    })
}

/// A statement's analysis and the schema generation it was made at
/// ([`amphora_engine::Connection::schema_generation`], which changes with every change to the
/// schema and never repeats, so the analysis holds exactly while it is unchanged).
struct Analyzed {
    generation: u64,
    catalog_epoch: Option<u64>,
    query: Query,
    /// Its result's columns and pre-encoded `RowDescription` bytes as that schema has them.
    meta: Option<Arc<WireResultMeta>>,
    /// Pre-lowered zero-alloc parameter template for steady-state Bind/Execute, when eligible.
    template: Option<WireTemplatePlan>,
    /// Pre-lowered single-key point-`SELECT` template for `WHERE pk = ANY($1)` AMAC batching.
    any_point: Option<AnyPointPlan>,
    /// Pre-validated single-integer-parameter `SELECT` spec for zero-alloc single-shot reads.
    single_int_select: Option<SingleIntSelectSpec>,
    held: HeldBytes,
}

impl Analyzed {
    fn drop_and_refund(mut self, lease: Option<&Lease>) {
        let held = self.held.take();
        drop(self);
        held.refund(lease);
    }
}

/// Zero-clone borrow of a [`Prepared`]'s cached [`Analyzed`] (or a transient concurrent-DDL one).
enum AnalyzedBorrow<'a> {
    Cached(Ref<'a, Analyzed>),
    Transient(&'a Analyzed),
}

impl Deref for AnalyzedBorrow<'_> {
    type Target = Analyzed;
    fn deref(&self) -> &Analyzed {
        match self {
            Self::Cached(r) => r,
            Self::Transient(a) => a,
        }
    }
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
struct PreparedTemplate {
    statement: Box<Statement>,
    held: Option<Charge>,
    generation: u64,
    catalog_epoch: Option<u64>,
}

pub(super) struct Compiled {
    statement: Box<Statement>,
    key: CompiledKey,
    generation: u64,
    catalog_epoch: Option<u64>,
    held: Option<Charge>,
}

/// How a paired SELECT's run was answered ([`Executor::bind_paired_select`]).
enum Sent {
    /// Served directly by `Statement::try_stream_point_fast` (no VDBE state touched; statement is
    /// already clean for reuse without `Statement::reset`).
    RunFast,
    /// Its rows and CommandComplete, or its refusal, answered at its Execute.
    Run(Result<(), PgError>),
    /// No room for the rows a portal would hold: refused `53200` at its Bind, as a Bind alone is.
    NoRoom(PgError),
}

/// Where a running program goes once its run ended ([`Keep::give_back`]), the generation it was
/// compiled at, and its charge, which it carries while it runs.
pub(super) struct Keep {
    pub(super) home: PreparedId,
    generation: u64,
    catalog_epoch: Option<u64>,
    held: Option<Charge>,
}

impl Keep {
    /// The statement it gives back to; its program's charge goes with the program.
    pub(super) fn into_home(self) -> PreparedId {
        self.home
    }

    pub(super) fn catalog_epoch(&self) -> Option<u64> {
        self.catalog_epoch
    }

    /// Gives `statement`, compiled from `source`, back to the statement it came from, in place of
    /// any program kept there; a program that can't be made ready again is let go.
    pub(super) fn give_back(
        self,
        store: &PreparedStore,
        mut statement: Box<Statement>,
        source: &StmtSource,
    ) {
        if statement.reset().is_err() {
            return;
        }
        statement.clear_bindings();
        if let Some(home) = store.get(self.home)
            && let Ok(mut kept) = home.compiled.try_borrow_mut()
        {
            *kept = Some(Compiled {
                statement,
                key: source.key(),
                generation: self.generation,
                catalog_epoch: self.catalog_epoch,
                held: self.held,
            });
        }
    }

    /// Gives `statement`, compiled from the prepared statement's [`WireTemplatePlan`], back with
    /// zero `String` allocation.
    pub(super) fn give_back_template(self, store: &PreparedStore, mut statement: Box<Statement>) {
        if statement.reset().is_err() {
            return;
        }
        statement.clear_bindings();
        self.store_template(store, statement);
    }

    /// Gives `statement` back after a direct point-read (`try_stream_point_fast` /
    /// `try_stream_point_batch_fast_in_burst`) completed with `Ok(Some(_))`, skipping
    /// `Statement::reset()` because the VDBE never ran (`Statement::try_stream_point_fast` contract).
    fn give_back_template_after_fast(
        self,
        store: &PreparedStore,
        mut statement: Box<Statement>,
        clear_bindings: bool,
    ) {
        if clear_bindings {
            statement.clear_bindings();
        }
        self.store_template(store, statement);
    }

    fn store_template(self, store: &PreparedStore, statement: Box<Statement>) {
        if let Some(home) = store.get(self.home)
            && let Ok(mut kept) = home.compiled.try_borrow_mut()
        {
            *kept = Some(Compiled {
                statement,
                key: CompiledKey::Template,
                generation: self.generation,
                catalog_epoch: self.catalog_epoch,
                held: self.held,
            });
        }
    }
}

impl Prepared {
    fn drop_and_refund(mut self, lease: Option<&Lease>) {
        let mut total = self.held.take();
        if let Some(mut analyzed) = self.analyzed.into_inner() {
            total.add(analyzed.held.take());
            drop(analyzed);
        }
        drop(self.compiled);
        drop(self.range_plan);
        drop(self.tree);
        drop(self.sql);
        drop(self.requested_types);
        drop(self.params);
        drop(self.meta);
        drop(self.fused);
        total.refund(lease);
    }

    /// Its kept program, taken to run, where it was compiled from `source` at `generation`. A kept
    /// program that wasn't is let go: the generation it was compiled at never comes back, and the
    /// program this run compiles takes its place.
    fn take_compiled(
        &self,
        source: &StmtSource,
        generation: u64,
        catalog_epoch: Option<u64>,
    ) -> Option<(Box<Statement>, Option<Charge>)> {
        let kept = self.compiled.try_borrow_mut().ok()?.take()?;
        let matches = kept.generation == generation
            && kept.catalog_epoch == catalog_epoch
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
    fn take_template_compiled(
        &self,
        generation: u64,
        catalog_epoch: Option<u64>,
    ) -> Option<(Box<Statement>, Option<Charge>)> {
        let kept = self.compiled.try_borrow_mut().ok()?.take()?;
        if kept.generation == generation
            && kept.catalog_epoch == catalog_epoch
            && kept.key == CompiledKey::Template
        {
            Some((kept.statement, kept.held))
        } else {
            None
        }
    }

    /// Its kept program, taken out: none where it keeps none.
    pub(super) fn take_kept(&self) -> Option<Compiled> {
        self.compiled.try_borrow_mut().ok()?.take()
    }

    /// Drops cached analysis (`WireTemplatePlan`, `AnyPointPlan`, `Query`) and compiled engine
    /// `Statement` / `BridgedAst` on replicated DDL, snapshot install, or leader change (`S2b`).
    pub(super) fn invalidate_cached(&self, lease: Option<&Lease>) {
        if let Ok(mut analyzed) = self.analyzed.try_borrow_mut()
            && let Some(old) = analyzed.take()
        {
            old.drop_and_refund(lease);
        }
        if let Ok(mut compiled) = self.compiled.try_borrow_mut() {
            let _ = compiled.take();
        }
        self.range_epoch.set(0);
        if let Ok(mut rp) = self.range_plan.try_borrow_mut() {
            let _ = rp.take();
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
type Columns = Arc<[Field]>;

/// Bound parameter snapshot retained on a [`Portal`] bound to a live [`PgDatabase`] so an
/// `Execute` arriving after a concurrent split immediately re-derives and re-routes (`AC-T1.14.2`).
pub(super) struct PortalRouteParams {
    pub(super) prepared: PreparedId,
    pub(super) params: Box<[Option<Value>]>,
}

/// A portal (src/include/utils/portal.h).
pub(super) struct Portal {
    meta: Option<Arc<WireResultMeta>>,
    formats: FormatSpec,
    run: Run,
    /// Live database `range_epoch` observed when this portal was bound (`0` when unsplit).
    pub(super) range_epoch: u64,
    /// Cached [`RangePlan`] derived at `range_epoch` (`None` when unsplit).
    pub(super) range_plan: Option<Arc<RangePlan>>,
    /// Bound parameters retained for live re-routing if a split lands between `Bind` and `Execute`.
    pub(super) route_params: Option<Box<PortalRouteParams>>,
    held: HeldBytes,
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
        /// Pinned statement kept when bound to a live [`PgDatabase`] so a split between `Bind` and
        /// `Execute` re-routes before returning stale pre-split rows.
        prepared: Option<PreparedId>,
    },
    Show(String),
    /// A statement that changes rows, lowered dynamically, and its prepared statement.
    Change(Command, LoweredStmt, PreparedId, Option<u64>),
    /// A pre-bound `WireTemplatePlan` DML statement ready to execute without lowering.
    ChangeTemplate {
        command: Command,
        source: StmtSource,
        values: Vec<Stored>,
        prepared: PreparedId,
        catalog_epoch: Option<u64>,
    },
    /// Materialized single-row fused `INSERT` portal (e.g., bound before a `Flush`/`Describe`).
    FusedInsert {
        plan: Arc<FusedInsertPlan>,
        values: Vec<Stored>,
    },
    /// Plain transaction-control command (`BEGIN`/`COMMIT`/`ROLLBACK`) with zero SQL parsing.
    Txn(TxnControl),
    /// Refuses what the planner leaves to the statement's run ([`amphora_pg_analysis::Error::runs`]).
    Refused(PgError),
    Utility(PreparedId),
    /// Nothing: it ran, or its transaction failed (`PORTAL_DONE`, `PORTAL_FAILED`).
    Done,
    /// A change that ran, kept as it was for its transaction's commit to be tried again
    /// ([`Executor::try_again`]).
    Ran(Box<Run>),
}

impl Run {
    fn prepared_id(&self) -> Option<PreparedId> {
        let mut cur = self;
        loop {
            match cur {
                Self::Change(_, _, id, _)
                | Self::ChangeTemplate { prepared: id, .. }
                | Self::Utility(id) => return Some(*id),
                Self::Rows { prepared, .. } => return *prepared,
                Self::Ran(inner) => cur = inner,
                Self::Empty
                | Self::Show(_)
                | Self::FusedInsert { .. }
                | Self::Txn(_)
                | Self::Refused(_)
                | Self::Done => return None,
            }
        }
    }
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
            range_epoch: 0,
            range_plan: None,
            route_params: None,
            held: HeldBytes::ZERO,
        }
    }

    /// A completed portal (`PORTAL_DONE`) retaining its charge until close or transaction end.
    pub(super) fn done_with_charge(held: HeldBytes) -> Self {
        Self {
            meta: None,
            formats: FormatSpec::default(),
            run: Run::Done,
            range_epoch: 0,
            range_plan: None,
            route_params: None,
            held,
        }
    }

    /// A materialized fused `INSERT` portal stamped with `range_epoch` ready to execute via normal
    /// `Execute` (re-checking `range_epoch` before touching local storage; `AC-T1.14.2`).
    pub(super) fn fused_insert(
        plan: Arc<FusedInsertPlan>,
        values: Vec<Stored>,
        range_epoch: u64,
        range_plan: Option<Arc<RangePlan>>,
        held: HeldBytes,
    ) -> Self {
        Self {
            meta: None,
            formats: FormatSpec::default(),
            run: Run::FusedInsert { plan, values },
            range_epoch,
            range_plan,
            route_params: None,
            held,
        }
    }

    /// Frees the portal's owned buffers and returns its prepared pin (if any) and charged bytes
    /// so the caller refunds only after dropping heap memory (`AC-MB.1.2`).
    pub(super) fn into_release(self) -> (Option<PreparedId>, HeldBytes) {
        let Self {
            meta,
            formats,
            run,
            range_epoch: _,
            range_plan,
            route_params,
            held,
        } = self;
        let unpin = run.prepared_id();
        drop(route_params);
        drop(range_plan);
        drop(run);
        drop(formats);
        drop(meta);
        (unpin, held)
    }

    /// Whether it waits to be run, or to go on (`PORTAL_READY`).
    pub(super) fn is_ready(&self) -> bool {
        !matches!(self.run, Run::Done | Run::Ran(_))
    }

    /// Whether the portal has already finished with no unconsumed rows or prepared-statement pins.
    pub(super) fn is_completed(&self) -> bool {
        matches!(self.run, Run::Done)
            || matches!(
                &self.run,
                Run::Rows {
                    rows,
                    refused: None,
                    prepared: None,
                    ..
                } if rows.len() == 0
            )
    }

    /// Whether it runs a statement when it is executed, not when it was bound: no transaction's end.
    pub(super) fn runs_at_execute(&self, prepared: &PreparedStore) -> bool {
        match &self.run {
            Run::Change(..) | Run::ChangeTemplate { .. } | Run::FusedInsert { .. } => true,
            Run::Utility(id) => prepared.get(*id).is_none_or(|p| !p.what.is_exit()),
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

    /// Its transaction failed (`AtAbort_Portals`): its rows go, its columns stay.
    pub(super) fn fail(&mut self) -> (Option<PreparedId>, HeldBytes) {
        let old = std::mem::replace(&mut self.run, Run::Done);
        let unpin = old.prepared_id();
        drop(old);
        self.range_plan = None;
        self.route_params = None;
        self.formats = FormatSpec::default();
        let held = self.held.take();
        (unpin, held)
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

    /// Puts `portal` under `name`, returning any evicted portal so the caller frees and refunds it.
    pub(super) fn insert(&mut self, name: &str, portal: Portal) -> Option<Portal> {
        if name.is_empty() {
            self.unnamed.replace(portal)
        } else if let Some(slot) = self.named.get_mut(name) {
            Some(std::mem::replace(slot, portal))
        } else {
            self.named.insert(name.to_owned(), portal)
        }
    }

    pub(super) fn remove(&mut self, name: &str) -> Option<Portal> {
        if name.is_empty() {
            self.unnamed.take()
        } else {
            self.named.remove(name)
        }
    }

    pub(super) fn drain_into(&mut self, out: &mut Vec<Portal>) {
        if let Some(unnamed) = self.unnamed.take() {
            out.push(unnamed);
        }
        let named = std::mem::take(&mut self.named);
        out.extend(named.into_values());
    }

    pub(super) fn is_empty(&self) -> bool {
        self.unnamed.is_none() && self.named.is_empty()
    }

    pub(super) fn is_empty_or_unnamed_completed(&self) -> bool {
        self.named.is_empty() && self.unnamed.as_ref().is_none_or(Portal::is_completed)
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

/// Heap bytes a kept [`Analyzed`] is charged: `Query` and every heap buffer inside it, its
/// [`WireResultMeta`], its [`WireTemplatePlan`], and its [`AnyPointPlan`].
fn analyzed_bytes(
    query: &Query,
    meta: Option<&WireResultMeta>,
    template: Option<&WireTemplatePlan>,
    any_point: Option<&AnyPointPlan>,
) -> usize {
    query_held_bytes(query)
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

/// Parses a PostgreSQL text-format `int8` directly from raw ASCII wire bytes without calling
/// `binary::text` / `from_utf8` or allocating; returns `None` on empty, non-ASCII, malformed, or
/// out-of-range input so callers fall back to PG 19's full `input()` error path.
#[inline]
fn parse_wire_int8_text(bytes: &[u8]) -> Option<i64> {
    let mut start = 0usize;
    let mut end = bytes.len();
    while let Some(&b) = bytes.get(start) {
        if matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c) {
            start = start.checked_add(1)?;
        } else {
            break;
        }
    }
    while end > start {
        let prev = end.checked_sub(1)?;
        if bytes
            .get(prev)
            .is_some_and(|&b| matches!(b, b' ' | b'\t' | b'\n' | b'\r' | 0x0b | 0x0c))
        {
            end = prev;
        } else {
            break;
        }
    }
    let slice = bytes.get(start..end)?;
    let (&first, rest) = slice.split_first()?;
    let (neg, digits) = match first {
        b'-' => (true, rest),
        b'+' => (false, rest),
        _ => (false, slice),
    };
    if digits.is_empty() {
        return None;
    }
    let limit = if neg {
        i64::MIN.unsigned_abs()
    } else {
        i64::MAX.cast_unsigned()
    };
    let mut acc = 0u64;
    for &b in digits {
        let d = b.checked_sub(b'0')?;
        if d > 9 {
            return None;
        }
        acc = acc.checked_mul(10)?.checked_add(u64::from(d))?;
        if acc > limit {
            return None;
        }
    }
    if neg {
        Some(acc.wrapping_neg().cast_signed())
    } else {
        i64::try_from(acc).ok()
    }
}

/// Parses a PostgreSQL text-format `int4` directly from raw ASCII wire bytes.
#[inline]
fn parse_wire_int4_text(bytes: &[u8]) -> Option<i32> {
    i32::try_from(parse_wire_int8_text(bytes)?).ok()
}

/// Decodes a single non-NULL `INT4` or `INT8` Bind parameter plus result formats without mutating
/// session state or allocating, returning `None` on NULL, invalid format/count, or malformed input
/// so single-operation execution produces exact PG 19 semantics and errors.
#[inline]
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
        (0, type_oid::INT4) => i64::from(parse_wire_int4_text(raw)?),
        (0, type_oid::INT8) => parse_wire_int8_text(raw)?,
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
fn bind_stored_slice(statement: &mut Statement, values: &[Stored]) -> Result<(), PgError> {
    for (at, value) in values.iter().enumerate() {
        let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "a statement has too many parameters",
            )
        })?;
        statement.bind_at(index, value.clone()).map_err(engine)?;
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
) -> Result<(), PgError> {
    for (at, (type_oid, value)) in lowered.binds.iter().enumerate() {
        let value = match value {
            None => Stored::Null,
            Some(value) => to_engine(*type_oid, value).map_err(engine)?,
        };
        let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "a statement has too many parameters",
            )
        })?;
        statement.bind_at(index, value).map_err(engine)?;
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
            self.prepared.clear_unnamed(self.lease.as_ref());
        }
        if !super::catalog::may_need_catalog_rewrite(sql)
            && self.current_range_epoch() == 0
            && let Some((existing_id, what, parsed_gen)) = self.prepared.lookup_spec(sql, types)
        {
            if self.block == Block::Failed && !what.is_exit() {
                return Err(aborted());
            }
            let reusable = match parsed_gen {
                Some(gen_id) => {
                    self.take_snapshot()?;
                    self.schema_generation_now()? == gen_id
                }
                None => true,
            };
            if reusable {
                if name.is_empty() {
                    self.prepared
                        .set_unnamed_alias(existing_id, self.lease.as_ref());
                } else if self.prepared.contains_named(name) {
                    return Err(PgError::error(
                        SqlState::DUPLICATE_PREPARED_STATEMENT,
                        format!("prepared statement \"{name}\" already exists"),
                    ));
                } else {
                    let alias_held = self.lease_charge(named_alias_bytes(name))?;
                    self.prepared.insert_named_alias(
                        name.to_owned(),
                        existing_id,
                        alias_held,
                        self.lease.as_ref(),
                    );
                }
                self.release_idle_lease();
                out.extend_from_slice(&wire::PARSE_COMPLETE);
                return Ok(());
            }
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
        let (prepared, parsed_gen) = self.analyzed(sql, tree, statement, types)?;
        if name.is_empty() {
            self.prepared
                .set_unnamed(prepared, parsed_gen, self.lease.as_ref())?;
        } else if self.prepared.contains_named(name) {
            prepared.drop_and_refund(self.lease.as_ref());
            return Err(PgError::error(
                SqlState::DUPLICATE_PREPARED_STATEMENT,
                format!("prepared statement \"{name}\" already exists"),
            ));
        } else {
            let alias_held = match self.lease_charge(named_alias_bytes(name)) {
                Ok(held) => held,
                Err(err) => {
                    prepared.drop_and_refund(self.lease.as_ref());
                    return Err(err);
                }
            };
            self.prepared.insert_named(
                name.to_owned(),
                prepared,
                parsed_gen,
                alias_held,
                self.lease.as_ref(),
            )?;
        }
        self.release_idle_lease();
        out.extend_from_slice(&wire::PARSE_COMPLETE);
        Ok(())
    }

    fn build_analyzed(
        &self,
        generation: u64,
        catalog_epoch: Option<u64>,
        tree: &Tree,
        query: Query,
        node: &Node,
        meta: Option<Arc<WireResultMeta>>,
    ) -> Result<Analyzed, PgError> {
        let session_a = self.analysis(Some(0));
        let session_b = self.analysis(Some(1));
        let template = build_wire_template(tree, &query, node, &session_a, &session_b);
        let any_point = if template.is_none() {
            build_any_point_plan(&query, node, &session_a)
        } else {
            None
        };
        let single_int_select = build_single_int_select_spec(
            &query,
            meta.as_deref(),
            template.as_ref(),
            any_point.as_ref(),
        );
        let held = self.lease_charge(analyzed_bytes(
            &query,
            meta.as_deref(),
            template.as_ref(),
            any_point.as_ref(),
        ))?;
        Ok(Analyzed {
            generation,
            catalog_epoch,
            query,
            meta,
            template,
            any_point,
            single_int_select,
            held,
        })
    }

    fn analyzed(
        &mut self,
        sql: &str,
        tree: Tree,
        statement: Option<NodeId>,
        types: &[u32],
    ) -> Result<(Prepared, Option<u64>), PgError> {
        let mut what = What::Empty;
        let mut params = types.to_vec();
        let mut meta = None;
        let mut fused = None;
        let mut pending_analyzed = None;
        let mut parsed_generation = None;
        let catalog_dependent =
            statement.is_some() && super::catalog::may_need_catalog_rewrite(sql);
        let mut catalog_epoch = None;
        let mut rewritten_tree: Option<Tree> = None;
        if let Some(id) = statement {
            {
                let node = raw(&tree, id)?;
                what = What::of(node);
            }
            if self.block == Block::Failed && !what.is_exit() {
                return Err(aborted());
            }
            refuse_reserved_amphora_names(&tree, id)?;
            if catalog_dependent {
                let catalog = self.catalog_snapshot();
                catalog_epoch = Some(catalog.epoch);
                let mut cloned = tree.clone();
                self.rewrite_catalog_stmt_with(sql, &mut cloned, id, &catalog)?;
                rewritten_tree = Some(cloned);
            }
            let eval_tree: &Tree = rewritten_tree.as_ref().unwrap_or(&tree);
            let node = raw(eval_tree, id)?;
            match (what, node) {
                (What::Optimizable(_), _) => {
                    self.take_snapshot()?;
                    let generation = self.schema_generation_now()?;
                    self.analyses.set(self.analyses.get().saturating_add(1));
                    let query = analyze(eval_tree, id, &self.analysis(None), types)
                        .map_err(|e| refusal(e, sql))?;
                    if query.command == Command::Select {
                        let cols = Arc::from(fields(&query).map_err(|e| refusal(e, sql))?);
                        meta = Some(Arc::new(WireResultMeta::from_fields(cols)?));
                    } else if query.command == Command::Insert {
                        fused = self.analyze_fused_insert(node, &query).map(Arc::new);
                    }
                    params.clone_from(&query.params);
                    // A Bind analyzes over the types analysis gave the parameters; this analysis
                    // is that one only where the client gave them all, and only while the schema
                    // it read stood until it ended.
                    let stood = self.schema_generation_now()? == generation;
                    if stood {
                        parsed_generation = Some(generation);
                    }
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
                    let cols = Arc::from([setting_field(name)]);
                    meta = Some(Arc::new(WireResultMeta::from_fields(cols)?));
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
        let keep_tree = !matches!(what, What::Empty | What::Txn(_));
        let kept_tree_bytes = if keep_tree {
            sql.len().saturating_add(tree.bytes())
        } else {
            0
        };
        let params: Box<[u32]> = params.into_boxed_slice();
        let requested_types = RequestedTypes::from_parse(types, &params);
        // The statement's text, retained parse tree (when needed), type lists, and spec index slot.
        let held_bytes = [
            std::mem::size_of::<Prepared>(),
            std::mem::size_of::<(u64, PreparedId)>(),
            sql.len(),
            kept_tree_bytes,
            requested_types.heap_bytes(),
            std::mem::size_of_val(params.as_ref()),
            meta.as_deref().map_or(0, WireResultMeta::held_bytes),
            fused.as_deref().map_or(0, FusedInsertPlan::held_bytes),
        ];
        let held = self.lease_scoped(held_bytes.into_iter().fold(0, usize::saturating_add))?;
        let now_range_epoch = self.current_range_epoch();
        let initial_range_plan = if now_range_epoch != 0 {
            pending_analyzed
                .as_ref()
                .map(|(_, query, _)| Arc::new(StatementKeyExtractor::extract(query, &self.catalog)))
        } else {
            None
        };
        let analyzed = match pending_analyzed {
            Some((generation, query, id)) => {
                let eval_tree = rewritten_tree.as_ref().unwrap_or(&tree);
                let node = raw(eval_tree, id)?;
                Some(self.build_analyzed(
                    generation,
                    catalog_epoch,
                    eval_tree,
                    query,
                    node,
                    meta.clone(),
                )?)
            }
            None => None,
        };
        Ok((
            Prepared {
                sql: Arc::from(sql),
                requested_types,
                tree: keep_tree.then(|| Arc::new(tree)),
                statement,
                catalog_dependent,
                what,
                params,
                meta,
                fused,
                analyzed: RefCell::new(analyzed),
                compiled: RefCell::new(None),
                range_epoch: Cell::new(now_range_epoch),
                range_plan: RefCell::new(initial_range_plan),
                held: held.into_held(),
            },
            parsed_generation,
        ))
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
        let mut col_attnums = Vec::with_capacity(query.targets.len());
        let mut cells = Vec::with_capacity(query.targets.len());
        for target in &query.targets {
            if target.junk {
                return None;
            }
            let att_u16 = u16::try_from(target.attnum).ok()?;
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
            col_attnums.push(att_u16);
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
            table_oid: table.oid,
            columns,
            col_attnums,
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
        self.fetched_id(name)
            .ok()
            .and_then(|id| self.prepared.get(id))
            .is_some_and(|prepared| matches!(prepared.what, What::Optimizable(Command::Select)))
    }

    pub(super) fn fetched_id(&self, name: &str) -> Result<PreparedId, PgError> {
        self.prepared.lookup(name).ok_or_else(|| {
            let what = if name.is_empty() {
                "unnamed prepared statement does not exist".to_owned()
            } else {
                format!("prepared statement \"{name}\" does not exist")
            };
            PgError::error(SqlState::UNDEFINED_PREPARED_STATEMENT, what)
        })
    }

    fn prepared_entry(&self, id: PreparedId) -> Result<&Prepared, PgError> {
        self.prepared.get(id).ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "prepared statement handle is no longer valid",
            )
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
        plan.build_row(&params)
    }

    /// `exec_bind_message`.
    pub(super) fn bind(
        &mut self,
        portal: &str,
        statement: &str,
        values: Values<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        let prepared_id = self.fetched_id(statement)?;
        let (params, result_formats) = self.bound(portal, statement, prepared_id, values)?;
        let mut defined = self.define(portal, prepared_id, &params)?;
        if let Some(meta) = &defined.meta {
            if let Err(err) = formats_fit(&result_formats, meta.fields().len()) {
                self.drop_portal(defined);
                return Err(err);
            }
            let fmt_bytes = result_formats.heap_bytes();
            if fmt_bytes > 0 {
                match self.lease_charge(fmt_bytes) {
                    Ok(charge) => defined.held.add(charge),
                    Err(err) => {
                        self.drop_portal(defined);
                        return Err(err);
                    }
                }
            }
            defined.formats = result_formats;
        }
        self.insert_portal(portal, defined);
        out.extend_from_slice(&wire::BIND_COMPLETE);
        Ok(())
    }

    /// Validates a `Bind` message's parameter format list and parameter count header against
    /// `prepared`, returning `(param_formats, count)` with zero heap allocation.
    fn bind_header(
        &mut self,
        statement: &str,
        prepared_id: PreparedId,
        values: &mut Values<'_>,
    ) -> Result<(FormatSpec, usize), PgError> {
        self.bind_header_bytes(statement.as_bytes(), prepared_id, values)
    }

    fn bind_header_bytes(
        &mut self,
        statement_bytes: &[u8],
        prepared_id: PreparedId,
        values: &mut Values<'_>,
    ) -> Result<(FormatSpec, usize), PgError> {
        self.start_command()?;
        let expected = self.prepared_entry(prepared_id)?.params.len();
        let violation = |text: String| PgError::error(SqlState::PROTOCOL_VIOLATION, text);
        let formats = values.formats()?;
        let count = values.count()?;
        if formats.given() > 1 && formats.given() != count {
            return Err(violation(format!(
                "bind message has {} parameter formats but {count} parameters",
                formats.given()
            )));
        }
        if count != expected {
            let statement = std::str::from_utf8(statement_bytes).unwrap_or("");
            return Err(violation(format!(
                "bind message supplies {count} parameters, but prepared statement \"{statement}\" requires {expected}"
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

    /// Single-shot zero-alloc fast path for `Bind + [Describe] + Execute [+ Sync]` of a
    /// pre-analyzed, pre-compiled single-integer-parameter point `SELECT` (`docs/design/postgres.md`
    /// §13–§14): borrows the cached `Compiled` statement in-place, skips `stored_scratch` and
    /// `Statement::reset`, and supports both standalone synced autocommit (any isolation level,
    /// including leased replica reads) and unsynced `READ COMMITTED` pipeline frames (`Block::None`
    /// or `Block::Started`, `!in_active_txn`, empty or unnamed completed portal) while strictly
    /// bailing out for unsynced `REPEATABLE READ` / `SERIALIZABLE` pipelines.
    pub(super) fn try_bind_paired_select_single_fast(
        &mut self,
        prepared_id: PreparedId,
        unit: &Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Option<Flow>, PgError> {
        #[derive(Clone, Copy)]
        enum SingleFastMode {
            /// Standalone autocommit `Bind + [Describe] + Execute + Sync` from `Block::None`
            /// (valid at any isolation level and on leased replica reads).
            SyncedFromIdle,
            /// Standalone `READ COMMITTED` pipeline frame (`Block::None | Block::Started`,
            /// `!in_active_txn`, empty or unnamed completed portal) with or without trailing `Sync`.
            ReadCommittedPipeline { with_sync: bool },
        }

        if self.has_fused() || self.in_active_txn() {
            return Ok(None);
        }
        let mode = if self.block == Block::None && unit.sync_len > 0 && self.portals.is_empty() {
            SingleFastMode::SyncedFromIdle
        } else if self.is_standalone()
            && self.level == Level::ReadCommitted
            && matches!(self.block, Block::None | Block::Started)
            && self.portals.is_empty_or_unnamed_completed()
        {
            SingleFastMode::ReadCommittedPipeline {
                with_sync: unit.sync_len > 0,
            }
        } else {
            return Ok(None);
        };
        let with_sync = match mode {
            SingleFastMode::SyncedFromIdle => true,
            SingleFastMode::ReadCommittedPipeline { with_sync } => with_sync,
        };
        let need_kept_portal = !with_sync && !unit.portal_ends;
        let Some(pipeline) = unit.pipeline.as_ref() else {
            return Ok(None);
        };
        {
            let conn = self.conn()?;
            if !conn.get_auto_commit() {
                return Ok(None);
            }
        }
        let generation = self.schema_generation_now()?;
        let unit_start = out.len();

        enum FastOutcome {
            Done(Option<(Arc<WireResultMeta>, FormatSpec, HeldBytes)>),
            Fallback,
            Failed(PgError),
        }

        let outcome = {
            let prepared = self.prepared_entry(prepared_id)?;
            if prepared.catalog_dependent {
                return Ok(None);
            }
            let Ok(analyzed_ref) = prepared.analyzed.try_borrow() else {
                return Ok(None);
            };
            let Some(analyzed) = analyzed_ref.as_ref().filter(|a| a.generation == generation)
            else {
                return Ok(None);
            };
            let Some(spec) = analyzed.single_int_select else {
                return Ok(None);
            };
            let Some(meta) = analyzed.meta.as_ref() else {
                return Ok(None);
            };
            let columns = meta.fields();
            let Some((key, formats)) =
                decode_single_int_bind(spec.key_oid, columns.len(), unit.values)
            else {
                return Ok(None);
            };
            let kept_portal_lease = if need_kept_portal {
                let bytes = std::mem::size_of::<Portal>()
                    .saturating_add(meta.held_bytes())
                    .saturating_add(formats.heap_bytes());
                match self.lease_scoped(bytes) {
                    Ok(lease) => Some(lease),
                    Err(_) => return Ok(None),
                }
            } else {
                None
            };
            let Ok(mut compiled_slot) = prepared.compiled.try_borrow_mut() else {
                return Ok(None);
            };
            let Some(compiled) = compiled_slot
                .as_mut()
                .filter(|c| c.generation == generation && c.key == CompiledKey::Template)
            else {
                return Ok(None);
            };
            let header_res = if unit.describe {
                meta.write_bind_and_row_description(self, out, &formats)
            } else {
                out.extend_from_slice(&wire::BIND_COMPLETE);
                Ok(())
            };
            let complete_1: &[u8] = if with_sync {
                &wire::COMPLETE_SELECT_1_AND_RFQ
            } else {
                &wire::COMPLETE_SELECT_1
            };
            let complete_0: &[u8] = if with_sync {
                &wire::COMPLETE_SELECT_0_AND_RFQ
            } else {
                &wire::COMPLETE_SELECT_0
            };
            let finish_done = |lease: Option<ScopedLease<'_>>| {
                FastOutcome::Done(
                    lease.map(|held| (Arc::clone(meta), formats.clone(), held.into_held())),
                )
            };
            if let Err(err) = header_res {
                out.truncate(unit_start);
                FastOutcome::Failed(err)
            } else {
                let header_end = out.len();
                if let Some(col_oid) = spec.single_int_col_oid
                    && formats.is_all_text()
                {
                    let mut need_fallback = false;
                    let streamed =
                        compiled
                            .statement
                            .try_stream_point_key_fast(key, |at, value| {
                                if at != 0 {
                                    need_fallback = true;
                                    return Ok(());
                                }
                                match value {
                                    ValueRef::Numeric(Numeric::Integer(v))
                                        if col_oid == type_oid::INT8
                                            || i32::try_from(v).is_ok() =>
                                    {
                                        wire::write_single_i64_text_row(out, v, with_sync);
                                        Ok(())
                                    }
                                    ValueRef::Null => {
                                        out.extend_from_slice(&wire::DATA_ROW_SINGLE_NULL);
                                        out.extend_from_slice(complete_1);
                                        Ok(())
                                    }
                                    _ => {
                                        need_fallback = true;
                                        Ok(())
                                    }
                                }
                            });
                    match streamed {
                        Ok(Some(true)) if !need_fallback => finish_done(kept_portal_lease),
                        Ok(Some(false)) => {
                            out.extend_from_slice(complete_0);
                            finish_done(kept_portal_lease)
                        }
                        Ok(Some(_) | None) => {
                            out.truncate(unit_start);
                            FastOutcome::Fallback
                        }
                        Err(err) => {
                            out.truncate(header_end);
                            let _dropped = compiled_slot.take();
                            FastOutcome::Failed(engine(err))
                        }
                    }
                } else {
                    let row_start = out.len();
                    out.push(b'D');
                    out.extend_from_slice(&[0; 6]);
                    let session = self.analysis(None);
                    let mut written = 0usize;
                    let mut refused = None;
                    let streamed =
                        compiled
                            .statement
                            .try_stream_point_key_fast(key, |at, value| {
                                let Some(field) = columns.get(at) else {
                                    return Ok(());
                                };
                                match self.write_column(field, formats.of(at), value, &session, out)
                                {
                                    Ok(()) => {
                                        written = written.saturating_add(1);
                                        Ok(())
                                    }
                                    Err(error) => {
                                        refused = Some(error);
                                        Err(LimboError::InternalError(
                                            "a column was refused".to_owned(),
                                        ))
                                    }
                                }
                            });
                    match (streamed, refused) {
                        (_, Some(err)) => {
                            out.truncate(header_end);
                            let _dropped = compiled_slot.take();
                            FastOutcome::Failed(err)
                        }
                        (Err(err), None) => {
                            out.truncate(header_end);
                            let _dropped = compiled_slot.take();
                            FastOutcome::Failed(engine(err))
                        }
                        (Ok(Some(true)), None) => match frame_row(out, row_start, written) {
                            Ok(()) => {
                                out.extend_from_slice(complete_1);
                                finish_done(kept_portal_lease)
                            }
                            Err(err) => {
                                out.truncate(header_end);
                                FastOutcome::Failed(err)
                            }
                        },
                        (Ok(Some(false)), None) => {
                            out.truncate(row_start);
                            out.extend_from_slice(complete_0);
                            finish_done(kept_portal_lease)
                        }
                        (Ok(None), None) => {
                            out.truncate(unit_start);
                            FastOutcome::Fallback
                        }
                    }
                }
            }
        };

        match outcome {
            FastOutcome::Done(kept_portal) => {
                pipeline.extra_consumed.set(unit.sync_len);
                match mode {
                    SingleFastMode::SyncedFromIdle => {}
                    SingleFastMode::ReadCommittedPipeline { with_sync: true } => {
                        if self.block == Block::Started {
                            let commit_res = self.commit_block();
                            self.pipelining = false;
                            if let Err(err) = commit_res {
                                out.truncate(unit_start);
                                pipeline.extra_consumed.set(0);
                                return self.finish_extended_unit(Err(err), out).map(Some);
                            }
                        } else if !self.portals.is_empty() {
                            self.close_portal("");
                        }
                    }
                    SingleFastMode::ReadCommittedPipeline { with_sync: false } => {
                        self.single_fast_unsynced_ops
                            .set(self.single_fast_unsynced_ops.get().saturating_add(1));
                        if self.block == Block::None {
                            self.block = Block::Started;
                            self.began = (self.clock)();
                        }
                        self.pipelining = true;
                        self.queried = true;
                        if let Some((meta, formats, held)) = kept_portal {
                            self.insert_portal(
                                "",
                                Portal {
                                    meta: Some(meta),
                                    formats,
                                    run: Run::Rows {
                                        rows: Vec::new().into_iter(),
                                        refused: None,
                                        tag: Tag::Select,
                                        prepared: None,
                                    },
                                    range_epoch: 0,
                                    range_plan: None,
                                    route_params: None,
                                    held,
                                },
                            );
                        } else {
                            self.close_portal("");
                        }
                    }
                }
                Ok(Some(Flow::Done))
            }
            FastOutcome::Fallback => Ok(None),
            FastOutcome::Failed(err) => self.finish_extended_unit(Err(err), out).map(Some),
        }
    }

    /// Unified `Bind + [Describe] + Execute` of a prepared `SELECT` on the unnamed portal
    /// (`docs/design/postgres.md` §13–§14): uses pre-compiled [`WireTemplatePlan`] and
    /// [`WireResultMeta`] when eligible so steady-state runs allocate zero SQL strings, zero
    /// `Formats` vectors, zero `PgValue` vectors, and zero `RowDescription` re-encodes.
    pub(super) fn bind_paired_select(
        &mut self,
        prepared_id: PreparedId,
        id: NodeId,
        mut unit: Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        let (param_formats, _count) =
            self.bind_header(unit.statement, prepared_id, &mut unit.values)?;
        if self.block == Block::Failed {
            return Err(aborted());
        }
        let values_after_header = unit.values;
        let kept = !unit.portal_ends || self.block == Block::Explicit;
        // Drop any prior unnamed portal first so its charge refunds into the session's `Lease`
        // spare before any new portal charge is taken.
        if kept {
            self.insert_portal("", Portal::undefined());
        } else {
            self.close_portal("");
        }
        self.take_snapshot()?;

        let generation = self.schema_generation_now()?;
        let transient = {
            let session = self.analysis(Some(self.began));
            self.ensure_analyzed_at_gen(prepared_id, id, &session, generation)?
        };
        let try_any = {
            let prepared = self.prepared_entry(prepared_id)?;
            let analyzed = self.borrow_analyzed(prepared, &transient)?;
            self.may_run(&analyzed.query)?;
            if analyzed.query.locking.is_some() {
                return Err(PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    "a SELECT that locks its rows is not supported through Bind",
                ));
            }
            analyzed
                .any_point
                .as_ref()
                .is_some_and(|a| a.eligible.get() != Some(false))
        };

        if try_any
            && self.try_bind_paired_any_select(
                AnySelectCtx {
                    prepared_id,
                    transient: &transient,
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

        let unit_start = out.len();
        let (ran, kept_portal): (Result<(), PgError>, Option<Portal>) = {
            let prepared = self.prepared_entry(prepared_id)?;
            let analyzed = self.borrow_analyzed(prepared, &transient)?;

            let mut fast_result: Option<(SelectProgram, FormatSpec)> = None;
            if let Some(tpl) = analyzed.template.as_ref().filter(|t| t.direct_wire_decode) {
                let _clear_scratch = StoredScratchRefGuard(&self.stored_scratch);
                let mut vals = values_after_header;
                let (result_formats, saw_null) =
                    self.decode_wire_into_scratch("", prepared, &param_formats, &mut vals)?;
                if !saw_null || tpl.null_safe {
                    let (statement, keep) = self.compiled_template_from_scratch_at_gen(
                        prepared_id,
                        prepared,
                        tpl,
                        generation,
                        analyzed.catalog_epoch,
                    )?;
                    fast_result = Some((SelectProgram::Template(statement, keep), result_formats));
                }
            }

            let (program, formats) = match fast_result {
                Some(ready) => ready,
                None => {
                    let mut vals = values_after_header;
                    let (params, result_formats) =
                        self.decode_values_after_header("", prepared, &param_formats, &mut vals)?;
                    let program = if let Some(tpl) = analyzed
                        .template
                        .as_ref()
                        .filter(|t| t.null_safe || params.iter().all(Option::is_some))
                    {
                        let (statement, keep) = self.compiled_template_from_values_at_gen(
                            prepared_id,
                            prepared,
                            tpl,
                            &params,
                            generation,
                            analyzed.catalog_epoch,
                        )?;
                        SelectProgram::Template(statement, keep)
                    } else {
                        self.lowerings.set(self.lowerings.get().saturating_add(1));
                        let sql = prepared.sql.as_ref();
                        let session = self.analysis(Some(self.began));
                        match self.lower_direct(&analyzed.query, &session, &params, false) {
                            Err(error) if error.runs => SelectProgram::Refused(refusal(error, sql)),
                            Err(error) => return Err(refusal(error, sql)),
                            Ok(lowered) => {
                                let (statement, keep) =
                                    self.compiled(prepared_id, &lowered, analyzed.catalog_epoch)?;
                                SelectProgram::Lowered(statement, keep, lowered.source)
                            }
                        }
                    };
                    (program, result_formats)
                }
            };

            let columns = analyzed
                .meta
                .as_deref()
                .map_or(&[][..], WireResultMeta::fields);
            formats_fit(&formats, columns.len())?;
            let meta_bytes = analyzed
                .meta
                .as_deref()
                .map_or(0, WireResultMeta::held_bytes);
            let fmt_bytes = formats.heap_bytes();
            let held = if kept {
                let bytes = std::mem::size_of::<Portal>()
                    .saturating_add(meta_bytes)
                    .saturating_add(fmt_bytes);
                self.lease_scoped(bytes)?
            } else {
                ScopedLease::empty()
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
            out.extend_from_slice(&wire::BIND_COMPLETE);
            if unit.describe {
                self.describe_meta(out, analyzed.meta.as_deref(), &formats)?;
            }
            let sent = match program {
                SelectProgram::Template(mut statement, keep) => {
                    let sent = self.send_run(&mut statement, columns, &formats, unkept, out);
                    match sent {
                        Sent::RunFast => {
                            keep.give_back_template_after_fast(&self.prepared, statement, true);
                        }
                        Sent::Run(Ok(())) => {
                            keep.give_back_template(&self.prepared, statement);
                        }
                        Sent::Run(Err(_)) | Sent::NoRoom(_) => {
                            drop(statement);
                            drop(keep);
                        }
                    }
                    sent
                }
                SelectProgram::Lowered(mut statement, keep, source) => {
                    let sent = self.send_run(&mut statement, columns, &formats, unkept, out);
                    if matches!(sent, Sent::RunFast | Sent::Run(Ok(()))) {
                        keep.give_back(&self.prepared, statement, &source);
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
                Sent::RunFast | Sent::Run(Ok(())) => {
                    let kept_portal = if kept {
                        Some(Portal {
                            meta: analyzed.meta.clone(),
                            formats,
                            run: Run::Rows {
                                rows: Vec::new().into_iter(),
                                refused: None,
                                tag: Tag::Select,
                                prepared: None,
                            },
                            range_epoch: 0,
                            range_plan: None,
                            route_params: None,
                            held: held.into_held(),
                        })
                    } else {
                        None
                    };
                    (Ok(()), kept_portal)
                }
                Sent::Run(Err(err)) => {
                    let kept_portal = if kept {
                        Some(Portal {
                            meta: analyzed.meta.clone(),
                            formats,
                            run: Run::Rows {
                                rows: Vec::new().into_iter(),
                                refused: None,
                                tag: Tag::Select,
                                prepared: None,
                            },
                            range_epoch: 0,
                            range_plan: None,
                            route_params: None,
                            held: held.into_held(),
                        })
                    } else {
                        None
                    };
                    (Err(err), kept_portal)
                }
                Sent::NoRoom(error) => {
                    drop(held);
                    drop(analyzed);
                    out.truncate(unit_start);
                    self.close_portal("");
                    return Err(error);
                }
            }
        };
        if let Some(portal) = kept_portal {
            self.insert_portal("", portal);
        } else {
            self.close_portal("");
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
        prepared_id: PreparedId,
        command: Command,
        id: NodeId,
        mut unit: Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        let (param_formats, _count) =
            self.bind_header(unit.statement, prepared_id, &mut unit.values)?;
        if self.block == Block::Failed {
            return Err(aborted().into());
        }
        let values_after_header = unit.values;
        self.insert_portal("", Portal::undefined());
        self.take_snapshot()?;

        let generation = self.schema_generation_now()?;
        let transient = {
            let session = self.analysis(Some(self.began));
            self.ensure_analyzed_at_gen(prepared_id, id, &session, generation)?
        };

        let kept = !unit.portal_ends || self.block == Block::Explicit;
        let try_direct = {
            let prepared = self.prepared_entry(prepared_id)?;
            let analyzed = self.borrow_analyzed(prepared, &transient)?;
            analyzed
                .template
                .as_ref()
                .is_some_and(|t| t.direct_wire_decode)
        };

        // Fast zero-alloc path: direct wire decode into `stored_scratch` + cached `WireTemplatePlan`.
        if try_direct {
            let mut exec = StoredScratchGuard(self);
            let mut vals = values_after_header;
            let use_tpl = {
                let prepared = exec.prepared_entry(prepared_id)?;
                let analyzed = exec.borrow_analyzed(prepared, &transient)?;
                let (_result_formats, saw_null) =
                    exec.decode_wire_into_scratch("", prepared, &param_formats, &mut vals)?;
                analyzed
                    .template
                    .as_ref()
                    .is_some_and(|tpl| !saw_null || tpl.null_safe)
            };
            if use_tpl {
                exec.may_run_command(command)?;
                let mut portal_charge = if kept {
                    exec.lease_charge(std::mem::size_of::<Portal>())?
                } else {
                    HeldBytes::ZERO
                };
                out.extend_from_slice(&wire::BIND_COMPLETE);
                if unit.describe {
                    if let Err(err) = exec.start_command() {
                        exec.refund(portal_charge);
                        return Err(err.into());
                    }
                    out.extend_from_slice(&wire::NO_DATA);
                }
                if let Err(err) = exec
                    .start_command()
                    .and_then(|()| exec.ensure_transaction())
                    .and_then(|()| exec.take_snapshot())
                {
                    exec.refund(portal_charge);
                    return Err(err.into());
                }

                let compiled: Result<(Box<Statement>, Keep), PgError> = (|| {
                    let prepared = exec.prepared_entry(prepared_id)?;
                    let analyzed = exec.borrow_analyzed(prepared, &transient)?;
                    let tpl = analyzed.template.as_ref().ok_or_else(|| {
                        PgError::error(SqlState::INTERNAL_ERROR, "missing wire template")
                    })?;
                    exec.compiled_template_from_scratch(
                        prepared_id,
                        prepared,
                        tpl,
                        analyzed.catalog_epoch,
                    )
                })();
                let (mut statement, keep) = match compiled {
                    Ok(pair) => pair,
                    Err(err) => {
                        exec.refund(portal_charge);
                        return Err(err.into());
                    }
                };
                let conn = match exec.conn() {
                    Ok(conn) => Arc::clone(conn),
                    Err(err) => {
                        drop(statement);
                        drop(keep);
                        exec.refund(portal_charge);
                        return Err(err.into());
                    }
                };
                let in_block = !conn.get_auto_commit();
                if in_block && let Err(err) = conn.open_statement() {
                    drop(statement);
                    drop(keep);
                    exec.refund(portal_charge);
                    return Err(engine(err).into());
                }
                match exec.step_dml(&mut statement) {
                    StepOutcome::Done(changed) => {
                        if in_block && let Err(err) = conn.close_statement(false) {
                            drop(statement);
                            drop(keep);
                            exec.refund(portal_charge);
                            return Err(engine(err).into());
                        }
                        keep.give_back_template(&exec.prepared, statement);
                        if let Err(err) =
                            wire::complete_count(out, command_prefix(command), changed)
                        {
                            exec.refund(portal_charge);
                            return Err(err.into());
                        }
                        if kept {
                            exec.insert_portal("", Portal::done_with_charge(portal_charge));
                        } else {
                            exec.refund(portal_charge);
                            exec.close_portal("");
                        }
                        exec.pipelining = true;
                        return Ok(());
                    }
                    StepOutcome::Waits(holder) => {
                        let materialized = {
                            let prepared = exec.prepared_entry(prepared_id)?;
                            let analyzed = exec.borrow_analyzed(prepared, &transient)?;
                            let tpl = analyzed.template.as_ref().ok_or_else(|| {
                                PgError::error(SqlState::INTERNAL_ERROR, "missing wire template")
                            })?;
                            exec.materialize_template_from_scratch(tpl)
                                .map(|values| (tpl.source.clone(), values))
                        };
                        let (source, values) = match materialized {
                            Ok(pair) => pair,
                            Err(err) => {
                                drop(statement);
                                drop(keep);
                                if in_block {
                                    let _ = conn.close_statement(true);
                                }
                                exec.refund(portal_charge);
                                return Err(err.into());
                            }
                        };
                        exec.prepared.pin(keep.home);
                        let running = Self::suspended_template_change(
                            statement, command, source, values, in_block, keep,
                        );
                        if kept {
                            exec.insert_portal("", Portal::done_with_charge(portal_charge));
                        } else {
                            exec.refund(portal_charge);
                        }
                        return Err(Stop::Wait {
                            holder,
                            running: Some(running),
                            undone: None,
                        });
                    }
                    StepOutcome::RowTaken(row_holder) => {
                        drop(statement);
                        drop(keep);
                        if in_block && let Err(err) = conn.close_statement(true) {
                            exec.refund(portal_charge);
                            return Err(engine(err).into());
                        }
                        let retry_info = match row_holder {
                            Some(holder) => {
                                exec.refund(portal_charge.take());
                                let materialized = {
                                    let prepared = exec.prepared_entry(prepared_id)?;
                                    let analyzed = exec.borrow_analyzed(prepared, &transient)?;
                                    let tpl = analyzed.template.as_ref().ok_or_else(|| {
                                        PgError::error(
                                            SqlState::INTERNAL_ERROR,
                                            "missing wire template",
                                        )
                                    })?;
                                    exec.materialize_template_from_scratch(tpl).map(|values| {
                                        (tpl.source.clone(), values, analyzed.catalog_epoch)
                                    })
                                }?;
                                exec.insert_retry_template_portal(
                                    "",
                                    command,
                                    materialized.0,
                                    materialized.1,
                                    prepared_id,
                                    materialized.2,
                                )?;
                                return Err(Stop::Wait {
                                    holder,
                                    running: None,
                                    undone: None,
                                });
                            }
                            None if exec.needs_epq() => {
                                let materialized = {
                                    let prepared = exec.prepared_entry(prepared_id)?;
                                    let analyzed = exec.borrow_analyzed(prepared, &transient)?;
                                    let tpl = analyzed.template.as_ref().ok_or_else(|| {
                                        PgError::error(
                                            SqlState::INTERNAL_ERROR,
                                            "missing wire template",
                                        )
                                    })?;
                                    exec.materialize_template_from_scratch(tpl).map(|values| {
                                        (tpl.source.clone(), values, analyzed.catalog_epoch)
                                    })
                                };
                                match materialized {
                                    Ok(triple) => Some(triple),
                                    Err(err) => {
                                        exec.refund(portal_charge);
                                        return Err(err.into());
                                    }
                                }
                            }
                            None => {
                                exec.refund(portal_charge);
                                return Err(engine(LimboError::RowTaken(None)).into());
                            }
                        };
                        if let Some((source, values, catalog_epoch)) = retry_info {
                            if let Err(err) = conn.renew_snapshot() {
                                exec.refund(portal_charge);
                                return Err(engine(err).into());
                            }
                            let running = match exec.begin_template_change(
                                command,
                                source.clone(),
                                values.clone(),
                                prepared_id,
                                catalog_epoch,
                            ) {
                                Ok(running) => running,
                                Err(err) => {
                                    exec.refund(portal_charge);
                                    return Err(err.into());
                                }
                            };
                            let ran = exec.change(running, out);
                            match &ran {
                                Err(Stop::Wait { running: None, .. }) => {
                                    exec.refund(portal_charge);
                                    exec.insert_retry_template_portal(
                                        "",
                                        command,
                                        source,
                                        values,
                                        prepared_id,
                                        catalog_epoch,
                                    )?;
                                }
                                Err(Stop::Wait {
                                    running: Some(r), ..
                                }) => {
                                    if let Some(keep) = r.keep.as_ref() {
                                        exec.prepared.pin(keep.home);
                                    }
                                    if kept {
                                        exec.insert_portal(
                                            "",
                                            Portal::done_with_charge(portal_charge),
                                        );
                                    } else {
                                        exec.refund(portal_charge);
                                    }
                                }
                                _ => {
                                    if kept {
                                        exec.insert_portal(
                                            "",
                                            Portal::done_with_charge(portal_charge),
                                        );
                                    } else {
                                        exec.refund(portal_charge);
                                        exec.close_portal("");
                                    }
                                }
                            }
                            if ran.is_ok() {
                                exec.pipelining = true;
                            }
                            return ran;
                        }
                    }
                    StepOutcome::Refused(err) => {
                        drop(statement);
                        drop(keep);
                        if in_block && let Err(close_err) = conn.close_statement(true) {
                            exec.refund(portal_charge);
                            return Err(engine(close_err).into());
                        }
                        exec.refund(portal_charge);
                        return Err((*err).into());
                    }
                }
            }
        }

        // General fallback (non-direct-decode types, NULL on `!null_safe`, or non-templated DML).
        enum GeneralDml {
            Template(StmtSource, Vec<Stored>, Option<u64>),
            Lowered(LoweredStmt, Option<u64>),
            Refused(PgError),
        }
        let general = {
            let prepared = self.prepared_entry(prepared_id)?;
            let analyzed = self.borrow_analyzed(prepared, &transient)?;
            let mut vals = values_after_header;
            let (params, _result_formats) =
                self.decode_values_after_header("", prepared, &param_formats, &mut vals)?;
            self.may_run(&analyzed.query)?;
            if let Some(tpl) = analyzed
                .template
                .as_ref()
                .filter(|t| t.null_safe || params.iter().all(Option::is_some))
            {
                let source = tpl.source.clone();
                let values = tpl.materialize_from_values(&params, self.began, &self.time_zone)?;
                GeneralDml::Template(source, values, analyzed.catalog_epoch)
            } else {
                self.lowerings.set(self.lowerings.get().saturating_add(1));
                let sql_str = prepared.sql.as_ref();
                let session = self.analysis(Some(self.began));
                match self.lower_direct(&analyzed.query, &session, &params, false) {
                    Err(error) if error.runs => GeneralDml::Refused(refusal(error, sql_str)),
                    Err(error) => return Err(refusal(error, sql_str).into()),
                    Ok(lowered) => GeneralDml::Lowered(lowered, analyzed.catalog_epoch),
                }
            }
        };

        let portal_charge = if kept {
            self.lease_charge(std::mem::size_of::<Portal>())?
        } else {
            HeldBytes::ZERO
        };

        match general {
            GeneralDml::Refused(err) => {
                self.refund(portal_charge);
                out.extend_from_slice(&wire::BIND_COMPLETE);
                if unit.describe {
                    self.start_command()?;
                    out.extend_from_slice(&wire::NO_DATA);
                }
                self.start_command()?;
                Err(err.into())
            }
            GeneralDml::Template(source, values, catalog_epoch) => {
                out.extend_from_slice(&wire::BIND_COMPLETE);
                if unit.describe {
                    if let Err(err) = self.start_command() {
                        self.refund(portal_charge);
                        return Err(err.into());
                    }
                    out.extend_from_slice(&wire::NO_DATA);
                }
                if let Err(err) = self
                    .start_command()
                    .and_then(|()| self.ensure_transaction())
                    .and_then(|()| self.take_snapshot())
                {
                    self.refund(portal_charge);
                    return Err(err.into());
                }
                let running = match self.begin_template_change(
                    command,
                    source.clone(),
                    values.clone(),
                    prepared_id,
                    catalog_epoch,
                ) {
                    Ok(running) => running,
                    Err(err) => {
                        self.refund(portal_charge);
                        return Err(err.into());
                    }
                };
                let ran = self.change(running, out);
                match &ran {
                    Err(Stop::Wait { running: None, .. }) => {
                        self.refund(portal_charge);
                        self.insert_retry_template_portal(
                            "",
                            command,
                            source,
                            values,
                            prepared_id,
                            catalog_epoch,
                        )?;
                    }
                    Err(Stop::Wait {
                        running: Some(r), ..
                    }) => {
                        if let Some(keep) = r.keep.as_ref() {
                            self.prepared.pin(keep.home);
                        }
                        if kept {
                            self.insert_portal("", Portal::done_with_charge(portal_charge));
                        } else {
                            self.refund(portal_charge);
                        }
                    }
                    _ => {
                        if kept {
                            self.insert_portal("", Portal::done_with_charge(portal_charge));
                        } else {
                            self.refund(portal_charge);
                            self.close_portal("");
                        }
                    }
                }
                if ran.is_ok() {
                    self.pipelining = true;
                }
                ran
            }
            GeneralDml::Lowered(lowered, catalog_epoch) => {
                out.extend_from_slice(&wire::BIND_COMPLETE);
                if unit.describe {
                    if let Err(err) = self.start_command() {
                        self.refund(portal_charge);
                        return Err(err.into());
                    }
                    out.extend_from_slice(&wire::NO_DATA);
                }
                if let Err(err) = self
                    .start_command()
                    .and_then(|()| self.ensure_transaction())
                    .and_then(|()| self.take_snapshot())
                {
                    self.refund(portal_charge);
                    return Err(err.into());
                }
                let running = match self.begin_change(
                    command,
                    lowered.clone(),
                    Some(prepared_id),
                    catalog_epoch,
                ) {
                    Ok(running) => running,
                    Err(err) => {
                        self.refund(portal_charge);
                        return Err(err.into());
                    }
                };
                let ran = self.change(running, out);
                match &ran {
                    Err(Stop::Wait { running: None, .. }) => {
                        self.refund(portal_charge);
                        let bytes =
                            std::mem::size_of::<Portal>().saturating_add(change_bytes(&lowered));
                        let held = self.lease_charge(bytes)?;
                        self.prepared.pin(prepared_id);
                        self.insert_portal(
                            "",
                            Portal {
                                meta: None,
                                formats: FormatSpec::default(),
                                run: Run::Change(command, lowered, prepared_id, catalog_epoch),
                                range_epoch: self.current_range_epoch(),
                                range_plan: None,
                                route_params: None,
                                held,
                            },
                        );
                    }
                    Err(Stop::Wait {
                        running: Some(r), ..
                    }) => {
                        if let Some(keep) = r.keep.as_ref() {
                            self.prepared.pin(keep.home);
                        }
                        if kept {
                            self.insert_portal("", Portal::done_with_charge(portal_charge));
                        } else {
                            self.refund(portal_charge);
                        }
                    }
                    _ => {
                        if kept {
                            self.insert_portal("", Portal::done_with_charge(portal_charge));
                        } else {
                            self.refund(portal_charge);
                            self.close_portal("");
                        }
                    }
                }
                if ran.is_ok() {
                    self.pipelining = true;
                }
                ran
            }
        }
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
        prepared_id: PreparedId,
        catalog_epoch: Option<u64>,
    ) -> Result<(), PgError> {
        let bytes = std::mem::size_of::<Portal>()
            .saturating_add(name.len())
            .saturating_add(source.held_bytes())
            .saturating_add(stored_row_bytes(&values));
        let held = self.lease_charge(bytes)?;
        self.prepared.pin(prepared_id);
        self.insert_portal(
            name,
            Portal {
                meta: None,
                formats: FormatSpec::default(),
                run: Run::ChangeTemplate {
                    command,
                    source,
                    values,
                    prepared: prepared_id,
                    catalog_epoch,
                },
                range_epoch: self.current_range_epoch(),
                range_plan: None,
                route_params: None,
                held,
            },
        );
        Ok(())
    }

    /// Restores a retryable portal entry after a resumed DML statement hit a subsequent row-lock
    /// conflict (`RowTaken(Some)` -> `Stop::Wait { running: None, undone: Some(..) }`), so the
    /// next `resume()` can re-execute the statement from scratch without `55000` or `34000`.
    /// Consumes the pin owned by `undone.home` (transferring it into `Portal.run`, or unpinning
    /// on failure).
    pub(super) fn restore_undone_portal(
        &mut self,
        name: &str,
        undone: Undone,
    ) -> Result<(), PgError> {
        let Undone {
            command,
            source,
            home,
            catalog_epoch,
        } = undone;
        match source {
            ChangeSource::Template { source, values } => {
                let Some(prepared_id) = home else {
                    return Err(PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "missing prepared statement for template retry",
                    ));
                };
                let bytes = std::mem::size_of::<Portal>()
                    .saturating_add(name.len())
                    .saturating_add(source.held_bytes())
                    .saturating_add(stored_row_bytes(&values));
                let held = match self.lease_charge(bytes) {
                    Ok(held) => held,
                    Err(err) => {
                        self.unpin_prepared(prepared_id);
                        return Err(err);
                    }
                };
                self.insert_portal(
                    name,
                    Portal {
                        meta: None,
                        formats: FormatSpec::default(),
                        run: Run::ChangeTemplate {
                            command,
                            source,
                            values,
                            prepared: prepared_id,
                            catalog_epoch,
                        },
                        range_epoch: self.current_range_epoch(),
                        range_plan: None,
                        route_params: None,
                        held,
                    },
                );
                Ok(())
            }
            ChangeSource::Lowered(lowered) => {
                let Some(prepared_id) = home else {
                    return Err(PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "missing prepared statement for lowered retry",
                    ));
                };
                let bytes = std::mem::size_of::<Portal>()
                    .saturating_add(name.len())
                    .saturating_add(change_bytes(&lowered));
                let held = match self.lease_charge(bytes) {
                    Ok(held) => held,
                    Err(err) => {
                        self.unpin_prepared(prepared_id);
                        return Err(err);
                    }
                };
                self.insert_portal(
                    name,
                    Portal {
                        meta: None,
                        formats: FormatSpec::default(),
                        run: Run::Change(command, lowered, prepared_id, catalog_epoch),
                        range_epoch: self.current_range_epoch(),
                        range_plan: None,
                        route_params: None,
                        held,
                    },
                );
                Ok(())
            }
            ChangeSource::Fused { plan, values } => {
                if let Some(id) = home {
                    self.unpin_prepared(id);
                }
                let bytes = std::mem::size_of::<Portal>()
                    .saturating_add(name.len())
                    .saturating_add(stored_row_bytes(&values));
                let held = self.lease_charge(bytes)?;
                self.insert_portal(
                    name,
                    Portal {
                        meta: None,
                        formats: FormatSpec::default(),
                        run: Run::FusedInsert { plan, values },
                        range_epoch: self.current_range_epoch(),
                        range_plan: None,
                        route_params: None,
                        held,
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
        self.insert_portal("", Portal::undefined());
        let may_keep = !unit.portal_ends
            || matches!(control, TxnControl::Begin { .. })
            || self.block == Block::Explicit;
        let portal_charge = if may_keep {
            self.lease_charge(std::mem::size_of::<Portal>())?
        } else {
            HeldBytes::ZERO
        };
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if unit.describe {
            if let Err(err) = self.start_command() {
                self.refund(portal_charge);
                return Err(err.into());
            }
            out.extend_from_slice(&wire::NO_DATA);
        }
        if let Err(err) = self.start_command() {
            self.refund(portal_charge);
            return Err(err.into());
        }
        let ran = self.run_txn_control_stmt(control, out);
        if self.block != Block::None && (!unit.portal_ends || self.block == Block::Explicit) {
            self.insert_portal("", Portal::done_with_charge(portal_charge));
        } else {
            self.refund(portal_charge);
            self.close_portal("");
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
                    return Sent::RunFast;
                }
                (Ok(Some(false)), None) => {
                    out.truncate(start);
                    out.extend_from_slice(&wire::COMPLETE_SELECT_0);
                    return Sent::RunFast;
                }
                (Ok(None), None) => out.truncate(start),
            }
        }
        let (rows, refused) = collect(statement);
        let held = rows
            .iter()
            .map(|row| stored_row_bytes(row))
            .fold(unkept, usize::saturating_add);
        let _held = match self.lease_scoped(held) {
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
        prepared_id: PreparedId,
        mut values: Values<'_>,
    ) -> Result<(Vec<Option<Value>>, FormatSpec), PgError> {
        let (formats, count) = self.bind_header(statement, prepared_id, &mut values)?;
        let what = self.prepared_entry(prepared_id)?.what;
        if self.block == Block::Failed && (!what.is_exit() || count != 0) {
            return Err(aborted());
        }
        if !portal.is_empty() && self.portals.contains_key(portal) {
            return Err(PgError::error(
                SqlState::DUPLICATE_CURSOR,
                format!("cursor \"{portal}\" already exists"),
            ));
        }
        self.insert_portal(portal, Portal::undefined());
        if count > 0 || what.is_optimizable() {
            self.take_snapshot()?;
        }
        let prepared = self.prepared_entry(prepared_id)?;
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
                match type_oid {
                    type_oid::INT4 => {
                        if let Some(n) = parse_wire_int4_text(bytes) {
                            return Ok(Stored::from_i64(i64::from(n)));
                        }
                    }
                    type_oid::INT8 => {
                        if let Some(n) = parse_wire_int8_text(bytes) {
                            return Ok(Stored::from_i64(n));
                        }
                    }
                    _ => {}
                }
                let given = text(bytes)?;
                *shown = Some(if given.is_empty() { "''" } else { "'...'" });
                match type_oid {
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

    /// Ensures `prepared`'s cached [`Analyzed`] matches the current schema generation
    /// (`RevalidateCachedQuery`, plancache.c). Returns `Ok(None)` when the cached entry on
    /// `prepared.analyzed` is valid (zero clone, zero atomic traffic on steady-state reads), or
    /// `Ok(Some(transient))` only if concurrent DDL changed the schema mid-analysis.
    fn ensure_analyzed(
        &self,
        prepared_id: PreparedId,
        id: NodeId,
        session: &amphora_pg_analysis::Session<'_>,
    ) -> Result<Option<Analyzed>, PgError> {
        let generation = self.schema_generation_now()?;
        self.ensure_analyzed_at_gen(prepared_id, id, session, generation)
    }

    fn ensure_analyzed_at_gen(
        &self,
        prepared_id: PreparedId,
        id: NodeId,
        session: &amphora_pg_analysis::Session<'_>,
        generation: u64,
    ) -> Result<Option<Analyzed>, PgError> {
        let prepared = self.prepared_entry(prepared_id)?;
        let (catalog_snap, catalog_epoch) = if prepared.catalog_dependent {
            let snap = self.catalog_snapshot();
            let epoch = snap.epoch;
            (Some(snap), Some(epoch))
        } else {
            (None, None)
        };
        if let Ok(mut kept) = prepared.analyzed.try_borrow_mut() {
            if kept.as_ref().is_some_and(|kept| {
                kept.generation == generation && kept.catalog_epoch == catalog_epoch
            }) {
                return Ok(None);
            }
            // Schema or live `PgCatalog` epoch moved (or nothing kept): drop stale analysis and
            // refund its charge before charging the replacement so old and new are never
            // double-held and a refusal leaves no stale entry cached.
            if let Some(old) = kept.take() {
                old.drop_and_refund(self.lease.as_ref());
            }
        }
        if let Ok(mut kept) = prepared.compiled.try_borrow_mut()
            && kept
                .as_ref()
                .is_some_and(|c| c.generation != generation || c.catalog_epoch != catalog_epoch)
        {
            *kept = None;
        }
        let sql = prepared.sql.as_ref();
        let base_tree = prepared.tree.as_deref().ok_or_else(|| {
            engine(LimboError::InternalError(
                "missing prepared parse tree".to_owned(),
            ))
        })?;
        let rewritten_tree: Option<Tree> = if let Some(catalog) = catalog_snap.as_deref() {
            let mut cloned = base_tree.clone();
            self.rewrite_catalog_stmt_with(sql, &mut cloned, id, catalog)?;
            Some(cloned)
        } else {
            None
        };
        let tree: &Tree = rewritten_tree.as_ref().unwrap_or(base_tree);
        self.analyses.set(self.analyses.get().saturating_add(1));
        let query = analyze(tree, id, session, &prepared.params).map_err(|e| refusal(e, sql))?;
        let meta = match query.command {
            Command::Select => {
                let cols = Arc::from(fields(&query).map_err(|e| refusal(e, sql))?);
                Some(Arc::new(WireResultMeta::from_fields(cols)?))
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
        let node = raw(tree, id)?;
        if self.schema_generation_now()? == generation {
            let built = self.build_analyzed(generation, catalog_epoch, tree, query, node, meta)?;
            if let Ok(mut kept) = prepared.analyzed.try_borrow_mut() {
                if let Some(old) = kept.replace(built) {
                    old.drop_and_refund(self.lease.as_ref());
                }
                return Ok(None);
            }
            return Ok(Some(built));
        }
        let session_a = self.analysis(Some(0));
        let session_b = self.analysis(Some(1));
        let template = build_wire_template(tree, &query, node, &session_a, &session_b);
        let any_point = if template.is_none() {
            build_any_point_plan(&query, node, &session_a)
        } else {
            None
        };
        let single_int_select = build_single_int_select_spec(
            &query,
            meta.as_deref(),
            template.as_ref(),
            any_point.as_ref(),
        );
        Ok(Some(Analyzed {
            generation,
            catalog_epoch,
            query,
            meta,
            template,
            any_point,
            single_int_select,
            held: HeldBytes::ZERO,
        }))
    }

    fn borrow_analyzed<'a>(
        &self,
        prepared: &'a Prepared,
        transient: &'a Option<Analyzed>,
    ) -> Result<AnalyzedBorrow<'a>, PgError> {
        if let Some(transient) = transient.as_ref() {
            return Ok(AnalyzedBorrow::Transient(transient));
        }
        let borrow = prepared.analyzed.try_borrow().map_err(|_| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "prepared statement analysis already borrowed",
            )
        })?;
        Ref::filter_map(borrow, Option::as_ref)
            .map(AnalyzedBorrow::Cached)
            .map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "prepared statement analysis missing after revalidation",
                )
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
        home_id: PreparedId,
        lowered: &LoweredStmt,
        catalog_epoch: Option<u64>,
    ) -> Result<(Box<Statement>, Keep), PgError> {
        let home = self.prepared_entry(home_id)?;
        let now = self.schema_generation_now()?;
        let (mut statement, held, generation) =
            match home.take_compiled(&lowered.source, now, catalog_epoch) {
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
            return Err(error);
        }
        let keep = Keep {
            home: home_id,
            generation,
            catalog_epoch,
            held,
        };
        Ok((statement, keep))
    }

    fn take_or_prepare_template(
        &self,
        home: &Prepared,
        source: &StmtSource,
        catalog_epoch: Option<u64>,
    ) -> Result<PreparedTemplate, PgError> {
        let now = self.schema_generation_now()?;
        self.take_or_prepare_template_at_gen(home, source, now, catalog_epoch)
    }

    fn take_or_prepare_template_at_gen(
        &self,
        home: &Prepared,
        source: &StmtSource,
        now: u64,
        catalog_epoch: Option<u64>,
    ) -> Result<PreparedTemplate, PgError> {
        match home.take_template_compiled(now, catalog_epoch) {
            Some((statement, held)) => Ok(PreparedTemplate {
                statement,
                held,
                generation: now,
                catalog_epoch,
            }),
            None => {
                self.compiles.set(self.compiles.get().saturating_add(1));
                let conn = self.conn()?;
                let statement = Box::new(source.prepare(conn).map_err(engine)?);
                let held = self.charge(compiled_template_bytes(&statement, source))?;
                Ok(PreparedTemplate {
                    statement,
                    held,
                    generation: conn.schema_generation(),
                    catalog_epoch,
                })
            }
        }
    }

    fn compiled_template_from_scratch_at_gen(
        &self,
        home_id: PreparedId,
        home: &Prepared,
        tpl: &WireTemplatePlan,
        now: u64,
        catalog_epoch: Option<u64>,
    ) -> Result<(Box<Statement>, Keep), PgError> {
        let PreparedTemplate {
            mut statement,
            held,
            generation,
            catalog_epoch,
        } = self.take_or_prepare_template_at_gen(home, &tpl.source, now, catalog_epoch)?;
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
                home: home_id,
                generation,
                catalog_epoch,
                held,
            },
        ))
    }

    fn compiled_template_from_values_at_gen(
        &self,
        home_id: PreparedId,
        home: &Prepared,
        tpl: &WireTemplatePlan,
        params: &[Option<Value>],
        now: u64,
        catalog_epoch: Option<u64>,
    ) -> Result<(Box<Statement>, Keep), PgError> {
        let PreparedTemplate {
            mut statement,
            held,
            generation,
            catalog_epoch,
        } = self.take_or_prepare_template_at_gen(home, &tpl.source, now, catalog_epoch)?;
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
                home: home_id,
                generation,
                catalog_epoch,
                held,
            },
        ))
    }

    fn compiled_template_from_scratch(
        &self,
        home_id: PreparedId,
        home: &Prepared,
        tpl: &WireTemplatePlan,
        catalog_epoch: Option<u64>,
    ) -> Result<(Box<Statement>, Keep), PgError> {
        let now = self.schema_generation_now()?;
        self.compiled_template_from_scratch_at_gen(home_id, home, tpl, now, catalog_epoch)
    }

    fn compiled_template_from_values(
        &self,
        home_id: PreparedId,
        home: &Prepared,
        tpl: &WireTemplatePlan,
        params: &[Option<Value>],
        catalog_epoch: Option<u64>,
    ) -> Result<(Box<Statement>, Keep), PgError> {
        let now = self.schema_generation_now()?;
        self.compiled_template_from_values_at_gen(home_id, home, tpl, params, now, catalog_epoch)
    }

    /// Reuses or compiles `home`'s cached [`WireTemplatePlan`] engine program and binds
    /// pre-materialized `values`.
    pub(super) fn compiled_template_values(
        &self,
        home_id: PreparedId,
        source: &StmtSource,
        values: &[Stored],
        catalog_epoch: Option<u64>,
    ) -> Result<(Box<Statement>, Keep), PgError> {
        let home = self.prepared_entry(home_id)?;
        let PreparedTemplate {
            mut statement,
            held,
            generation,
            catalog_epoch,
        } = self.take_or_prepare_template(home, source, catalog_epoch)?;
        if let Err(error) = bind_stored_slice(&mut statement, values) {
            drop(statement);
            drop(held);
            return Err(error);
        }
        Ok((
            statement,
            Keep {
                home: home_id,
                generation,
                catalog_epoch,
                held,
            },
        ))
    }

    /// What an optimizable statement, `id` of `prepared`, runs over its parameters' values
    /// (`GetCachedPlan`), with its result's metadata as the schema now has it.
    fn planned(
        &self,
        prepared: &Prepared,
        query: &Query,
        params: &[Option<Value>],
    ) -> Result<Planned, PgError> {
        let sql = prepared.sql.as_ref();
        let session = self.analysis(Some(self.began));
        self.may_run(query)?;
        if query.locking.is_some() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "a SELECT that locks its rows is not supported through Bind",
            ));
        }
        self.lowerings.set(self.lowerings.get().saturating_add(1));
        let planned = match self.lower_direct(query, &session, params, false) {
            Err(error) if error.runs => Planned::Refused(refusal(error, sql)),
            Err(error) => return Err(refusal(error, sql)),
            Ok(lowered) if query.command == Command::Select => Planned::Select(lowered),
            Ok(lowered) => Planned::Change(query.command, lowered),
        };
        Ok(planned)
    }

    /// The portal of a statement over its parameters' values (`GetCachedPlan`, `PortalStart`).
    fn define(
        &self,
        name: &str,
        prepared_id: PreparedId,
        params: &[Option<Value>],
    ) -> Result<Portal, PgError> {
        let prepared = self.prepared_entry(prepared_id)?;
        let mut held = 0usize;
        // Declared BEFORE `run` so on any `?` error, `run` drops before `pre_charged` refunds
        // (`AC-MB.1.2`).
        let mut pre_charged = ScopedLease::empty();
        let mut analyzed_meta = None;
        let mut pinned = false;
        let bind_range_epoch = self.current_range_epoch();
        let mut portal_range_plan: Option<Arc<RangePlan>> = None;
        let mut portal_route_params: Option<Box<PortalRouteParams>> = None;
        let run = match (prepared.what, prepared.statement) {
            (What::Empty, _) | (_, None) => Run::Empty,
            (What::Show, Some(id)) => {
                let tree = prepared.tree.as_deref().ok_or_else(|| {
                    engine(LimboError::InternalError(
                        "missing prepared parse tree".to_owned(),
                    ))
                })?;
                match raw(tree, id)? {
                    Node::VariableShowStmt { name: Some(name) } => Run::Show(name.clone()),
                    _ => {
                        pinned = true;
                        Run::Utility(prepared_id)
                    }
                }
            }
            (What::Txn(control), Some(_)) => Run::Txn(control),
            (What::Utility | What::Exit, Some(_)) => {
                pinned = true;
                Run::Utility(prepared_id)
            }
            (What::Optimizable(_), Some(id)) => {
                let session = self.analysis(Some(self.began));
                let transient = self.ensure_analyzed(prepared_id, id, &session)?;
                let analyzed = self.borrow_analyzed(prepared, &transient)?;
                self.may_run(&analyzed.query)?;
                if analyzed.query.locking.is_some() {
                    return Err(PgError::error(
                        SqlState::FEATURE_NOT_SUPPORTED,
                        "a SELECT that locks its rows is not supported through Bind",
                    ));
                }
                analyzed_meta = Some(analyzed.meta.clone());
                let keep_route_params = self.has_database_target();
                if keep_route_params {
                    portal_route_params = Some(Box::new(PortalRouteParams {
                        prepared: prepared_id,
                        params: params.to_vec().into_boxed_slice(),
                    }));
                }
                let mut split_refused: Option<PgError> = None;
                if bind_range_epoch != 0 || prepared.range_epoch.get() != bind_range_epoch {
                    let plan = self.refresh_prepared_range_plan(
                        prepared,
                        &analyzed.query,
                        bind_range_epoch,
                    );
                    portal_range_plan = Some(Arc::clone(&plan));
                    if analyzed.query.command == Command::Select
                        && let Err(err) = self.enforce_live_route(
                            &plan,
                            &prepared.params,
                            params,
                            bind_range_epoch,
                        )
                    {
                        split_refused = Some(err);
                    }
                }
                if let Some(err) = split_refused {
                    Run::Refused(err)
                } else if !self.is_replicated()
                    && let Some(any) = analyzed
                        .any_point
                        .as_ref()
                        .filter(|a| a.eligible.get() != Some(false))
                    && let Some((rows, refused, rows_charge)) = self.try_collect_any_point_values(
                        prepared_id,
                        prepared,
                        any,
                        &analyzed.meta,
                        params,
                        analyzed.catalog_epoch,
                    )?
                {
                    pre_charged = ScopedLease::from_held(self.lease.as_ref(), rows_charge);
                    let row_pin = if keep_route_params {
                        Some(prepared_id)
                    } else {
                        None
                    };
                    if row_pin.is_some() {
                        pinned = true;
                    }
                    Run::Rows {
                        rows: rows.into_iter(),
                        refused,
                        tag: Tag::Select,
                        prepared: row_pin,
                    }
                } else if let Some(tpl) = analyzed
                    .template
                    .as_ref()
                    .filter(|t| t.null_safe || params.iter().all(Option::is_some))
                {
                    if analyzed.query.command == Command::Select {
                        let (mut statement, keep) = self.compiled_template_from_values(
                            prepared_id,
                            prepared,
                            tpl,
                            params,
                            analyzed.catalog_epoch,
                        )?;
                        let (rows, refused) = self.collect_select(&mut statement);
                        if refused.is_none() {
                            keep.give_back_template(&self.prepared, statement);
                        } else {
                            drop(statement);
                            drop(keep);
                        }
                        held = rows
                            .iter()
                            .map(|row| stored_row_bytes(row))
                            .fold(0, usize::saturating_add);
                        let row_pin = if keep_route_params {
                            Some(prepared_id)
                        } else {
                            None
                        };
                        if row_pin.is_some() {
                            pinned = true;
                        }
                        Run::Rows {
                            rows: rows.into_iter(),
                            refused: refused.map(engine),
                            tag: Tag::Select,
                            prepared: row_pin,
                        }
                    } else {
                        let source = tpl.source.clone();
                        let values =
                            tpl.materialize_from_values(params, self.began, &self.time_zone)?;
                        held = source
                            .held_bytes()
                            .saturating_add(stored_row_bytes(&values));
                        pinned = true;
                        Run::ChangeTemplate {
                            command: analyzed.query.command,
                            source,
                            values,
                            prepared: prepared_id,
                            catalog_epoch: analyzed.catalog_epoch,
                        }
                    }
                } else {
                    let planned = self.planned(prepared, &analyzed.query, params)?;
                    match planned {
                        Planned::Refused(error) => Run::Refused(error),
                        Planned::Select(lowered) => {
                            let (mut statement, keep) =
                                self.compiled(prepared_id, &lowered, analyzed.catalog_epoch)?;
                            let (rows, refused) = self.collect_select(&mut statement);
                            if refused.is_none() {
                                keep.give_back(&self.prepared, statement, &lowered.source);
                            } else {
                                drop(statement);
                                drop(lowered);
                                drop(keep);
                            }
                            held = rows
                                .iter()
                                .map(|row| stored_row_bytes(row))
                                .fold(0, usize::saturating_add);
                            let row_pin = if keep_route_params {
                                Some(prepared_id)
                            } else {
                                None
                            };
                            if row_pin.is_some() {
                                pinned = true;
                            }
                            Run::Rows {
                                rows: rows.into_iter(),
                                refused: refused.map(engine),
                                tag: Tag::Select,
                                prepared: row_pin,
                            }
                        }
                        Planned::Change(command, lowered) => {
                            held = change_bytes(&lowered);
                            pinned = true;
                            Run::Change(command, lowered, prepared_id, analyzed.catalog_epoch)
                        }
                    }
                }
            }
        };
        let meta = analyzed_meta.unwrap_or_else(|| prepared.meta.clone());
        let route_params_bytes = portal_route_params.as_deref().map_or(0, |rp| {
            std::mem::size_of::<PortalRouteParams>()
                .saturating_add(std::mem::size_of_val(rp.params.as_ref()))
        });
        // The portal under its name, its columns, and what it runs or sends.
        let base_held = [
            std::mem::size_of::<Portal>(),
            name.len(),
            meta.as_deref().map_or(0, WireResultMeta::held_bytes),
            held,
            route_params_bytes,
        ];
        let mut portal_held =
            self.lease_scoped(base_held.into_iter().fold(0, usize::saturating_add))?;
        portal_held.add(pre_charged);
        if pinned {
            self.prepared.pin(prepared_id);
        }
        Ok(Portal {
            meta,
            formats: FormatSpec::default(),
            run,
            range_epoch: bind_range_epoch,
            range_plan: portal_range_plan,
            route_params: portal_route_params,
            held: portal_held.into_held(),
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
                let prepared_id = self.fetched_id(name)?;
                let (what, statement, has_meta, fallback_meta) = {
                    let prepared = self.prepared_entry(prepared_id)?;
                    (
                        prepared.what,
                        prepared.statement,
                        prepared.meta.is_some(),
                        prepared.meta.clone(),
                    )
                };
                if self.block == Block::Failed && has_meta {
                    return Err(aborted());
                }
                let meta = if let (What::Optimizable(Command::Select), Some(id)) = (what, statement)
                {
                    if let Ok(generation) = self.schema_generation_now() {
                        let cached = self.prepared.get(prepared_id).and_then(|prepared| {
                            let expected_epoch = if prepared.catalog_dependent {
                                Some(self.catalog_snapshot().epoch)
                            } else {
                                None
                            };
                            prepared.analyzed.try_borrow().ok().and_then(|kept| {
                                kept.as_ref()
                                    .filter(|a| {
                                        a.generation == generation
                                            && a.catalog_epoch == expected_epoch
                                    })
                                    .and_then(|a| a.meta.clone())
                            })
                        });
                        match cached {
                            Some(m) => Some(m),
                            None if self.block != Block::Failed => {
                                let session = self.analysis(Some(self.began));
                                let transient = self.ensure_analyzed(prepared_id, id, &session)?;
                                let prepared = self.prepared_entry(prepared_id)?;
                                self.borrow_analyzed(prepared, &transient)?.meta.clone()
                            }
                            None => fallback_meta,
                        }
                    } else {
                        fallback_meta
                    }
                } else {
                    fallback_meta
                };
                let prepared = self.prepared_entry(prepared_id)?;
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
            Object::Statement("") => self.prepared.clear_unnamed(self.lease.as_ref()),
            Object::Statement(name) => self.prepared.remove_named(name, self.lease.as_ref()),
            Object::Portal(name) => self.close_portal(name),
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
            Run::Utility(prepared_id) => self
                .prepared
                .get(*prepared_id)
                .is_some_and(|p| p.what.is_exit()),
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
            self.insert_portal(name, portal);
        } else {
            self.drop_portal(portal);
            self.release_idle_lease();
        }
        if ran.is_ok() {
            self.pipelining = true;
        }
        ran
    }

    /// Refreshes a [`Prepared`]'s stamped `(range_epoch, range_plan)` when the bound database's
    /// live routing epoch advanced (`AC-T1.14.2`).
    pub(super) fn refresh_prepared_range_plan(
        &self,
        prepared: &Prepared,
        query: &Query,
        now_range_epoch: u64,
    ) -> Arc<RangePlan> {
        if prepared.range_epoch.get() == now_range_epoch
            && let Ok(slot) = prepared.range_plan.try_borrow()
            && let Some(plan) = slot.as_ref()
        {
            return Arc::clone(plan);
        }
        let plan = Arc::new(StatementKeyExtractor::extract(query, &self.catalog));
        prepared.range_epoch.set(now_range_epoch);
        if let Ok(mut slot) = prepared.range_plan.try_borrow_mut() {
            *slot = Some(Arc::clone(&plan));
        }
        plan
    }

    /// Re-checks live `range_epoch` for a bound `Portal` (including materialized `Run::FusedInsert`
    /// and pre-split `Run::Rows` / `Run::Change` / `Run::ChangeTemplate`) immediately before
    /// execution so a split arriving between `Bind` and `Execute` re-derives and re-routes on the
    /// very next execution (`AC-T1.14.2`).
    fn recheck_portal_route(
        &self,
        portal: &mut Portal,
        now_range_epoch: u64,
    ) -> Result<(), PgError> {
        match &portal.run {
            Run::FusedInsert { plan, values } => {
                let range_plan = if portal.range_epoch == now_range_epoch
                    && let Some(rp) = portal.range_plan.as_ref()
                {
                    Arc::clone(rp)
                } else {
                    Arc::new(StatementKeyExtractor::extract_fused_insert(
                        plan.table_oid,
                        &self.catalog,
                        &plan.col_attnums,
                    ))
                };
                self.enforce_fused_insert_route(&range_plan, plan, values, now_range_epoch)?;
                portal.range_epoch = now_range_epoch;
                portal.range_plan = Some(range_plan);
                Ok(())
            }
            Run::Rows {
                prepared: Some(_), ..
            }
            | Run::Change(..)
            | Run::ChangeTemplate { .. } => {
                let Some(rp) = portal.route_params.as_deref() else {
                    portal.range_epoch = now_range_epoch;
                    return Ok(());
                };
                let prepared_id = rp.prepared;
                let prepared = self.prepared_entry(prepared_id)?;
                let range_plan = if portal.range_epoch == now_range_epoch
                    && let Some(existing) = portal.range_plan.as_ref()
                {
                    Arc::clone(existing)
                } else if prepared.range_epoch.get() == now_range_epoch
                    && let Ok(slot) = prepared.range_plan.try_borrow()
                    && let Some(existing) = slot.as_ref()
                {
                    Arc::clone(existing)
                } else {
                    let Some(stmt_id) = prepared.statement else {
                        portal.range_epoch = now_range_epoch;
                        return Ok(());
                    };
                    let session = self.analysis(Some(self.began));
                    let transient = self.ensure_analyzed(prepared_id, stmt_id, &session)?;
                    let analyzed = self.borrow_analyzed(prepared, &transient)?;
                    self.refresh_prepared_range_plan(prepared, &analyzed.query, now_range_epoch)
                };
                self.enforce_live_route(
                    &range_plan,
                    &prepared.params,
                    &rp.params,
                    now_range_epoch,
                )?;
                portal.range_epoch = now_range_epoch;
                portal.range_plan = Some(range_plan);
                Ok(())
            }
            Run::Empty
            | Run::Rows { prepared: None, .. }
            | Run::Show(_)
            | Run::Txn(_)
            | Run::Refused(_)
            | Run::Utility(_)
            | Run::Done
            | Run::Ran(_) => {
                portal.range_epoch = now_range_epoch;
                Ok(())
            }
        }
    }

    /// `PortalRun` (pquery.c): a SELECT's or SHOW's next rows, anything else once.
    fn run_portal(
        &mut self,
        name: &str,
        portal: &mut Portal,
        max_rows: i32,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        let now_range_epoch = self.current_range_epoch();
        if now_range_epoch != 0 || portal.range_epoch != now_range_epoch {
            self.recheck_portal_route(portal, now_range_epoch)?;
        }
        if let Run::Show(setting) = &portal.run {
            let (_, value) = self.shown(setting)?;
            portal.run = Run::Rows {
                rows: vec![vec![Stored::build_text(value)]].into_iter(),
                refused: None,
                tag: Tag::Show,
                prepared: None,
            };
        }
        if let Run::Rows { .. } = portal.run {
            return Ok(self.send_rows(portal, max_rows, out)?);
        }
        match std::mem::replace(&mut portal.run, Run::Done) {
            Run::Change(command, lowered, prepared_id, catalog_epoch) => {
                let running = match self
                    .ensure_transaction()
                    .and_then(|()| self.take_snapshot())
                    .and_then(|()| {
                        self.begin_change(
                            command,
                            lowered.clone(),
                            Some(prepared_id),
                            catalog_epoch,
                        )
                    }) {
                    Ok(running) => running,
                    Err(err) => {
                        self.unpin_prepared(prepared_id);
                        return Err(err.into());
                    }
                };
                let ran = self.change(running, out);
                if let Err(Stop::Wait { running: None, .. }) = &ran {
                    // Undone: to be run again, whole, once the wait has ended.
                    portal.run = Run::Change(command, lowered, prepared_id, catalog_epoch);
                } else if matches!(
                    ran,
                    Err(Stop::Wait {
                        running: Some(_),
                        ..
                    })
                ) {
                    // Pin ownership transferred to `Stopped.running.keep`.
                } else if ran.is_ok() && self.may_try_again() {
                    portal.run = Run::Ran(Box::new(Run::Change(
                        command,
                        lowered,
                        prepared_id,
                        catalog_epoch,
                    )));
                } else {
                    self.unpin_prepared(prepared_id);
                }
                ran
            }
            Run::ChangeTemplate {
                command,
                source,
                values,
                prepared: prepared_id,
                catalog_epoch,
            } => {
                let running = match self
                    .ensure_transaction()
                    .and_then(|()| self.take_snapshot())
                    .and_then(|()| {
                        self.begin_template_change(
                            command,
                            source.clone(),
                            values.clone(),
                            prepared_id,
                            catalog_epoch,
                        )
                    }) {
                    Ok(running) => running,
                    Err(err) => {
                        self.unpin_prepared(prepared_id);
                        return Err(err.into());
                    }
                };
                let ran = self.change(running, out);
                if let Err(Stop::Wait { running: None, .. }) = &ran {
                    portal.run = Run::ChangeTemplate {
                        command,
                        source,
                        values,
                        prepared: prepared_id,
                        catalog_epoch,
                    };
                } else if matches!(
                    ran,
                    Err(Stop::Wait {
                        running: Some(_),
                        ..
                    })
                ) {
                    // Pin ownership transferred to `Stopped.running.keep`.
                } else if ran.is_ok() && self.may_try_again() {
                    portal.run = Run::Ran(Box::new(Run::ChangeTemplate {
                        command,
                        source,
                        values,
                        prepared: prepared_id,
                        catalog_epoch,
                    }));
                } else {
                    self.unpin_prepared(prepared_id);
                }
                ran
            }
            Run::FusedInsert { plan, values } => {
                self.ensure_transaction()?;
                self.take_snapshot()?;
                let running = self.begin_fused_change(Arc::clone(&plan), values.clone())?;
                let ran = self.change(running, out);
                if let Err(Stop::Wait { running: None, .. }) = &ran {
                    portal.run = Run::FusedInsert { plan, values };
                }
                ran
            }
            Run::Txn(control) => self.run_txn_control_stmt(control, out),
            Run::Refused(error) => Err(error.into()),
            Run::Utility(prepared_id) => {
                let utility = self.prepared.get(prepared_id).and_then(|p| {
                    p.statement.zip(p.tree.as_ref()).map(|(id, tree)| {
                        (
                            Arc::clone(&p.sql),
                            Arc::clone(tree),
                            id,
                            p.catalog_dependent,
                        )
                    })
                });
                let ran = match utility {
                    Some((sql, tree, id, true)) => {
                        let mut rewritten = (*tree).clone();
                        match self.rewrite_catalog_stmt(&sql, &mut rewritten, id) {
                            Ok(()) => self.statement(&sql, &rewritten, id, out),
                            Err(err) => Err(err.into()),
                        }
                    }
                    Some((sql, tree, id, false)) => self.statement(&sql, &tree, id, out),
                    None => Ok(()),
                };
                self.unpin_prepared(prepared_id);
                ran
            }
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
        let Run::Rows {
            rows, refused, tag, ..
        } = &mut portal.run
        else {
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
                                            keys.clear_and_shrink(self.lease.as_ref());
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
                                keys.clear_and_shrink(self.lease.as_ref());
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
                                        keys.clear_and_shrink(self.lease.as_ref());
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
                            keys.clear_and_shrink(self.lease.as_ref());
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
                            keys.clear_and_shrink(self.lease.as_ref());
                            return Err(PgError::error(
                                SqlState::INTERNAL_ERROR,
                                "unexpected array element type in ANY($1) batch",
                            ));
                        }
                    };
                    if let Err(err) = keys.push_charged_capped(self, k, Some(max_cap)) {
                        keys.clear_and_shrink(self.lease.as_ref());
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
        let mut exec = AnyKeysGuard(self);
        let prepared_id = ctx.prepared_id;
        let (mut statement, keep, meta, formats) = {
            let prepared = exec.prepared_entry(prepared_id)?;
            let analyzed = exec.borrow_analyzed(prepared, ctx.transient)?;
            let Some(any) = analyzed.any_point.as_ref() else {
                return Ok(false);
            };
            let Some(meta) = analyzed.meta.clone() else {
                return Ok(false);
            };
            let columns = meta.fields();
            if columns.is_empty() {
                return Ok(false);
            }
            let PreparedTemplate {
                statement,
                held,
                generation,
                catalog_epoch,
            } = match ctx.schema_gen {
                Some(schema_gen) => exec.take_or_prepare_template_at_gen(
                    prepared,
                    &any.point_source,
                    schema_gen,
                    analyzed.catalog_epoch,
                )?,
                None => exec.take_or_prepare_template(
                    prepared,
                    &any.point_source,
                    analyzed.catalog_epoch,
                )?,
            };
            let keep = Keep {
                home: prepared_id,
                generation,
                catalog_epoch,
                held,
            };
            if any.eligible.get().is_none() {
                any.eligible
                    .set(Some(statement.is_point_select_batch_eligible()));
            }
            if any.eligible.get() != Some(true) {
                drop(statement);
                drop(keep);
                return Ok(false);
            }
            let formats =
                match exec.decode_int_array_wire_into_scratch(any, ctx.param_formats, ctx.values) {
                    Ok(decoded) => decoded,
                    Err(err) => {
                        keep.give_back_template(&exec.prepared, statement);
                        return Err(err);
                    }
                };
            if let Err(err) = formats_fit(&formats, columns.len()) {
                keep.give_back_template(&exec.prepared, statement);
                return Err(err);
            }
            if !formats.is_all_valid(columns.len()) {
                keep.give_back_template(&exec.prepared, statement);
                return Ok(false);
            }
            (statement, keep, meta, formats)
        };

        let meta_bytes = meta.held_bytes();
        let fmt_bytes = formats.heap_bytes();
        let kept = ctx.keep_portal && (!ctx.portal_ends || exec.block == Block::Explicit);
        let mut portal_held = if kept {
            let bytes = std::mem::size_of::<Portal>()
                .saturating_add(meta_bytes)
                .saturating_add(fmt_bytes);
            match exec.lease_charge(bytes) {
                Ok(charge) => charge,
                Err(err) => {
                    keep.give_back_template(&exec.prepared, statement);
                    return Err(err);
                }
            }
        } else {
            HeldBytes::ZERO
        };

        let unit_start = out.len();
        out.extend_from_slice(&wire::BIND_COMPLETE);
        let preamble: Result<(), PgError> = (|| {
            if ctx.describe {
                exec.start_command()?;
                exec.describe_meta(out, Some(&meta), &formats)?;
            }
            exec.start_command()
        })();
        if let Err(err) = preamble {
            drop(statement);
            drop(keep);
            exec.refund(portal_held);
            return Err(err);
        }

        let columns = meta.fields();
        let mut keys_len = 0usize;
        let streamed = {
            match exec.any_keys_scratch.try_borrow() {
                Err(_) => Err(PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "array key scratch buffer already borrowed",
                )),
                Ok(keys) => {
                    keys_len = keys.keys.len();
                    if keys.keys.is_empty() {
                        match exec.conn() {
                            Ok(conn) if conn.is_interrupted() => Err(engine(LimboError::Interrupt)),
                            Ok(_) => Ok(Some(0usize)),
                            Err(err) => Err(err),
                        }
                    } else {
                        exec.stream_any_batch_rows(
                            &mut statement,
                            &keys.keys,
                            columns,
                            &formats,
                            out,
                        )
                    }
                }
            }
        };

        match streamed {
            Ok(Some(rows_sent)) => {
                keep.give_back_template(&exec.prepared, statement);
                if let Err(err) = wire::complete_count(
                    out,
                    b"SELECT ",
                    i64::try_from(rows_sent).unwrap_or(i64::MAX),
                ) {
                    exec.refund(portal_held);
                    return Err(err);
                }
                exec.amac_any_batches
                    .set(exec.amac_any_batches.get().saturating_add(1));
                exec.amac_any_keys.set(
                    exec.amac_any_keys
                        .get()
                        .saturating_add(u64::try_from(keys_len).unwrap_or(u64::MAX)),
                );
                if kept {
                    exec.insert_portal(
                        "",
                        Portal {
                            meta: Some(meta),
                            formats,
                            run: Run::Rows {
                                rows: Vec::new().into_iter(),
                                refused: None,
                                tag: Tag::Select,
                                prepared: None,
                            },
                            range_epoch: 0,
                            range_plan: None,
                            route_params: None,
                            held: portal_held.take(),
                        },
                    );
                } else {
                    exec.refund(portal_held);
                    if ctx.keep_portal {
                        exec.close_portal("");
                    }
                }
                exec.pipelining = true;
                Ok(true)
            }
            Ok(None) => {
                out.truncate(unit_start);
                keep.give_back_template(&exec.prepared, statement);
                exec.refund(portal_held);
                Ok(false)
            }
            Err(err) => {
                drop(statement);
                drop(keep);
                exec.refund(portal_held);
                Err(err)
            }
        }
    }

    /// Collects `WHERE pk = ANY($1)` rows via ONE AMAC batch lookup for non-paired `Bind` +
    /// `Execute` (including `max_rows > 0` portals), returning `Ok(None)` to fall back cleanly to
    /// `lower_without_fields` if not eligible.
    fn try_collect_any_point_values(
        &self,
        prepared_id: PreparedId,
        prepared: &Prepared,
        any: &AnyPointPlan,
        meta: &Option<Arc<WireResultMeta>>,
        params: &[Option<Value>],
        catalog_epoch: Option<u64>,
    ) -> Result<Option<AnyCollectedRows>, PgError> {
        let columns = meta.as_deref().map_or(&[][..], WireResultMeta::fields);
        if columns.is_empty() {
            return Ok(None);
        }
        let PreparedTemplate {
            mut statement,
            held,
            generation,
            catalog_epoch,
        } = self.take_or_prepare_template(prepared, &any.point_source, catalog_epoch)?;
        let keep = Keep {
            home: prepared_id,
            generation,
            catalog_epoch,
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

        let _clear_keys = AnyKeysRefGuard(&self.any_keys_scratch);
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
                            keys.clear_and_shrink(self.lease.as_ref());
                            keep.give_back_template(&self.prepared, statement);
                            return Ok(None);
                        }
                    };
                    if let Err(err) = keys.push_charged_capped(self, k, Some(max_cap)) {
                        keys.clear_and_shrink(self.lease.as_ref());
                        keep.give_back_template(&self.prepared, statement);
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
                    HeldBytes::ZERO,
                )));
            }
            keep.give_back_template(&self.prepared, statement);
            self.amac_any_batches
                .set(self.amac_any_batches.get().saturating_add(1));
            return Ok(Some((Vec::new(), None, HeldBytes::ZERO)));
        }

        let mut rows_charge = ScopedScratch::new(self.lease.as_ref());
        let mut rows: Vec<Vec<Stored>> = Vec::new();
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
                if let Err(err) = self.ensure_scratch_charge(rows_charge.charge_mut(), next_bytes) {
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
                Ok(Some((rows, Some(engine(err)), rows_charge.into_held())))
            }
            (Ok(Some(_)), None) => {
                keep.give_back_template(&self.prepared, statement);
                self.amac_any_batches
                    .set(self.amac_any_batches.get().saturating_add(1));
                self.amac_any_keys.set(
                    self.amac_any_keys
                        .get()
                        .saturating_add(u64::try_from(keys_len).unwrap_or(u64::MAX)),
                );
                Ok(Some((rows, None, rows_charge.into_held())))
            }
            (Ok(None), None) => {
                drop(rows);
                drop(rows_charge);
                keep.give_back_template(&self.prepared, statement);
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
        prepared_id: PreparedId,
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
        let Some(_second_unit) = Paired::read_matching_statement(
            second_body,
            rest.get(second_after_bind..).unwrap_or_default(),
            unit.statement,
            whole,
        ) else {
            return Ok(None);
        };
        {
            let conn = self.conn()?;
            if !conn.get_auto_commit() {
                return Ok(None);
            }
        }
        let key_oid = {
            let prepared = self.prepared_entry(prepared_id)?;
            let [key_oid] = &*prepared.params else {
                return Ok(None);
            };
            if !matches!(*key_oid, type_oid::INT4 | type_oid::INT8) {
                return Ok(None);
            }
            *key_oid
        };
        let generation = self.schema_generation_now()?;
        let transient = {
            let session = self.analysis(Some(self.began));
            match self.ensure_analyzed_at_gen(prepared_id, id, &session, generation) {
                Ok(transient) => transient,
                Err(_) => return Ok(None),
            }
        };
        let (meta, tpl_source, analyzed_catalog_epoch) = {
            let prepared = self.prepared_entry(prepared_id)?;
            let analyzed = self.borrow_analyzed(prepared, &transient)?;
            if analyzed.query.locking.is_some() || self.may_run(&analyzed.query).is_err() {
                return Ok(None);
            }
            let Some(meta) = analyzed.meta.clone() else {
                return Ok(None);
            };
            if meta.fields().is_empty() {
                return Ok(None);
            }
            let Some(tpl) = analyzed.template.as_ref() else {
                return Ok(None);
            };
            if !tpl.direct_wire_decode
                || tpl.bindings.len() != 1
                || !matches!(
                    tpl.bindings.first(),
                    Some(ParamBinding::DirectWire {
                        wire_idx: 0,
                        type_oid,
                    }) if *type_oid == key_oid
                )
            {
                return Ok(None);
            }
            (meta, tpl.source.clone(), analyzed.catalog_epoch)
        };
        let columns = meta.fields();

        let Some((first_key, first_formats)) =
            decode_single_int_bind(key_oid, columns.len(), unit.values)
        else {
            return Ok(None);
        };

        let mut exec = SelectBatchGuard(self);
        let sync_per_op = first_has_sync;
        let mut last_portal_ends = unit.portal_ends;
        let mut ended_with_sync = first_has_sync;

        {
            let mut scratch = exec.select_batch_scratch.try_borrow_mut().map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "select batch scratch already borrowed",
                )
            })?;
            scratch.clear_items(exec.lease.as_ref());
            if scratch
                .push_charged(
                    &exec,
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
                let Some(next_unit) = Paired::read_matching_statement(
                    body,
                    rest.get(after_bind..).unwrap_or_default(),
                    unit.statement,
                    whole,
                ) else {
                    break;
                };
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
                    decode_single_int_bind(key_oid, columns.len(), next_unit.values)
                else {
                    break;
                };
                // Bound scratch growth strictly by live `Budget::lease` room (zero picked cap).
                if scratch
                    .push_charged(
                        &exec,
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
        if !ended_with_sync && exec.level != Level::ReadCommitted {
            return Ok(None);
        }

        // Pre-charge the kept unnamed portal if the unsynced pipeline leaves it observable.
        let need_kept_portal = !ended_with_sync && !last_portal_ends;
        let mut last_portal_charge: Option<HeldBytes> = if need_kept_portal {
            let last_fmt_bytes = exec
                .select_batch_scratch
                .try_borrow()
                .ok()
                .and_then(|s| s.items.last().map(|it| it.formats.heap_bytes()))
                .unwrap_or(0);
            let bytes = std::mem::size_of::<Portal>()
                .saturating_add(meta.held_bytes())
                .saturating_add(last_fmt_bytes);
            match exec.lease_charge(bytes) {
                Ok(charge) => Some(charge),
                Err(_) => return Ok(None),
            }
        } else {
            None
        };

        let Ok(PreparedTemplate {
            mut statement,
            held,
            generation: compiled_gen,
            catalog_epoch,
        }) = exec.prepared_entry(prepared_id).and_then(|prepared| {
            exec.take_or_prepare_template_at_gen(
                prepared,
                &tpl_source,
                generation,
                analyzed_catalog_epoch,
            )
        })
        else {
            if let Some(charge) = last_portal_charge.take() {
                exec.refund(charge);
            }
            return Ok(None);
        };
        let keep = Keep {
            home: prepared_id,
            generation: compiled_gen,
            catalog_epoch,
            held,
        };
        if !statement.is_point_select_batch_eligible() {
            keep.give_back_template(&exec.prepared, statement);
            if let Some(charge) = last_portal_charge.take() {
                exec.refund(charge);
            }
            return Ok(None);
        }

        let burst = match exec
            .conn()
            .and_then(|conn| conn.begin_read_burst().map_err(engine))
        {
            Ok(Some(burst)) => burst,
            Ok(None) => {
                keep.give_back_template_after_fast(&exec.prepared, statement, false);
                if let Some(charge) = last_portal_charge.take() {
                    exec.refund(charge);
                }
                return Ok(None);
            }
            Err(err) => {
                drop(statement);
                drop(keep);
                if let Some(charge) = last_portal_charge.take() {
                    exec.refund(charge);
                }
                return Err(err);
            }
        };

        enum AmacStreamOutcome {
            Found,
            Fallback,
            Interrupt,
        }

        let batch_start = out.len();
        let session = exec.analysis(None);
        let mut batch_len = 0usize;
        let mut last_formats_kept = FormatSpec::default();
        let stream_outcome = match exec.select_batch_scratch.try_borrow() {
            Err(_) => AmacStreamOutcome::Fallback,
            Ok(scratch) => {
                batch_len = scratch.items.len();
                if need_kept_portal && let Some(last) = scratch.items.last() {
                    last_formats_kept = last.formats.clone();
                }
                let mut emitted = 0usize;
                let mut open_row: Option<(usize, usize, usize)> = None;
                let mut refused = false;

                let res = statement.try_stream_point_batch_fast_in_burst(
                    &burst,
                    &scratch.keys,
                    |key_idx, col_idx, val| {
                        if let Some((prev_idx, row_start, written)) = open_row
                            && prev_idx != key_idx
                        {
                            if frame_row(out, row_start, written).is_err() {
                                refused = true;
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
                                && meta
                                    .write_row_description(&exec, out, &miss.formats)
                                    .is_err()
                            {
                                refused = true;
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
                                && meta
                                    .write_row_description(&exec, out, &item.formats)
                                    .is_err()
                            {
                                refused = true;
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
                        if exec
                            .write_column(field, item.formats.of(col_idx), val, &session, out)
                            .is_err()
                        {
                            refused = true;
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
                    (_, true) => AmacStreamOutcome::Fallback,
                    (Err(LimboError::Interrupt), false) => AmacStreamOutcome::Interrupt,
                    (Err(_) | Ok(None), false) => AmacStreamOutcome::Fallback,
                    (Ok(Some(_)), false) => {
                        let mut flush_failed = false;
                        if let Some((prev_idx, row_start, written)) = open_row {
                            if frame_row(out, row_start, written).is_err() {
                                flush_failed = true;
                            } else {
                                out.extend_from_slice(&wire::COMPLETE_SELECT_1);
                                if scratch.items.get(prev_idx).is_some_and(|it| it.has_sync) {
                                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                }
                                emitted = prev_idx.saturating_add(1);
                            }
                        }
                        if !flush_failed {
                            while emitted < scratch.items.len() {
                                let Some(miss) = scratch.items.get(emitted) else {
                                    break;
                                };
                                out.extend_from_slice(&wire::BIND_COMPLETE);
                                if miss.describe
                                    && meta
                                        .write_row_description(&exec, out, &miss.formats)
                                        .is_err()
                                {
                                    flush_failed = true;
                                    break;
                                }
                                out.extend_from_slice(&wire::COMPLETE_SELECT_0);
                                if miss.has_sync {
                                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                }
                                emitted = emitted.saturating_add(1);
                            }
                        }
                        if flush_failed {
                            AmacStreamOutcome::Fallback
                        } else {
                            AmacStreamOutcome::Found
                        }
                    }
                }
            }
        };

        match stream_outcome {
            AmacStreamOutcome::Found => {
                if let Err(err) = burst.finish() {
                    out.truncate(batch_start);
                    keep.give_back_template_after_fast(&exec.prepared, statement, false);
                    if let Some(charge) = last_portal_charge.take() {
                        exec.refund(charge);
                    }
                    if matches!(err, LimboError::SerializationFailure) {
                        return Ok(None);
                    }
                    return exec.finish_extended_unit(Err(engine(err)), out).map(Some);
                }
                keep.give_back_template_after_fast(&exec.prepared, statement, false);
                pipeline.extra_consumed.set(cursor);
                exec.amac_select_batches
                    .set(exec.amac_select_batches.get().saturating_add(1));
                exec.amac_select_ops.set(
                    exec.amac_select_ops
                        .get()
                        .saturating_add(u64::try_from(batch_len).unwrap_or(u64::MAX)),
                );
                if ended_with_sync {
                    if let Some(charge) = last_portal_charge.take() {
                        exec.refund(charge);
                    }
                    exec.block = Block::None;
                    exec.pipelining = false;
                    exec.queried = false;
                    exec.clear_portals();
                    drop(exec);
                    self.release_idle_lease();
                } else {
                    exec.block = Block::Started;
                    exec.pipelining = true;
                    exec.queried = true;
                    exec.began = (exec.clock)();
                    if let Some(held) = last_portal_charge.take() {
                        exec.insert_portal(
                            "",
                            Portal {
                                meta: Some(meta),
                                formats: last_formats_kept,
                                run: Run::Rows {
                                    rows: Vec::new().into_iter(),
                                    refused: None,
                                    tag: Tag::Select,
                                    prepared: None,
                                },
                                range_epoch: 0,
                                range_plan: None,
                                route_params: None,
                                held,
                            },
                        );
                    } else {
                        exec.close_portal("");
                    }
                }
                Ok(Some(Flow::Done))
            }
            AmacStreamOutcome::Interrupt => {
                out.truncate(batch_start);
                let _ = burst.finish();
                drop(statement);
                drop(keep);
                if let Some(charge) = last_portal_charge.take() {
                    exec.refund(charge);
                }
                exec.finish_extended_unit(Err(engine(LimboError::Interrupt)), out)
                    .map(Some)
            }
            AmacStreamOutcome::Fallback => {
                out.truncate(batch_start);
                let _ = burst.finish();
                drop(statement);
                drop(keep);
                if let Some(charge) = last_portal_charge.take() {
                    exec.refund(charge);
                }
                Ok(None)
            }
        }
    }

    /// Decodes a `Bind` message's parameters directly from raw wire bytes and binds them onto
    /// `statement` according to `tpl`, avoiding `stored_scratch` borrow/clear/clone churn and
    /// UTF-8 scanning on ASCII `INT4`/`INT8` parameters.
    ///
    /// Returns `Ok(true)` when `statement` is ready to execute, or `Ok(false)` when a `NULL`
    /// parameter appeared on a `!null_safe` template (requiring general lowering).
    fn bind_wire_direct_to_statement(
        &self,
        statement: &mut Statement,
        ctx: DirectBindCtx<'_>,
        mut values: Values<'_>,
    ) -> Result<bool, PgError> {
        let DirectBindCtx {
            stmt_bytes,
            prepared_id,
            transient,
            direct_order,
            bind_consts,
            bind_timestamps,
            null_safe,
            began,
        } = ctx;
        let prepared = self.prepared_entry(prepared_id)?;
        let expected = prepared.params.len();
        let violation = |text: String| PgError::error(SqlState::PROTOCOL_VIOLATION, text);
        let param_formats = values.formats()?;
        let count = values.count()?;
        if param_formats.given() > 1 && param_formats.given() != count {
            return Err(violation(format!(
                "bind message has {} parameter formats but {count} parameters",
                param_formats.given()
            )));
        }
        if count != expected {
            let stmt_name = std::str::from_utf8(stmt_bytes).unwrap_or("");
            return Err(violation(format!(
                "bind message supplies {count} parameters, but prepared statement \"{stmt_name}\" requires {expected}"
            )));
        }

        let mut saw_null = false;
        if direct_order {
            for (at, &type_oid) in prepared.params.iter().enumerate() {
                let number = at.saturating_add(1);
                let mut shown = None;
                let stored = self
                    .decode_wire_stored(
                        type_oid,
                        param_formats.of(at),
                        number,
                        &mut values,
                        &mut shown,
                    )
                    .map_err(|error| error.with_context(parameter_context("", number, shown)))?;
                if matches!(stored, Stored::Null) {
                    saw_null = true;
                }
                let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
                    PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "a statement has too many parameters",
                    )
                })?;
                statement.bind_at(index, stored).map_err(engine)?;
            }
        } else {
            let analyzed = self.borrow_analyzed(prepared, transient)?;
            let Some(tpl) = analyzed.template.as_ref() else {
                return Err(PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "prepared statement template missing after revalidation",
                ));
            };
            if bind_consts || bind_timestamps {
                for (slot_idx, binding) in tpl.bindings.iter().enumerate() {
                    let value = match binding {
                        ParamBinding::Const(val) if bind_consts => val.clone(),
                        ParamBinding::CurrentTimestamp if bind_timestamps => {
                            Stored::from_i64(began)
                        }
                        ParamBinding::CurrentTimestampLocal if bind_timestamps => {
                            let local = datetime::to_timestamp(began, &self.time_zone)
                                .map_err(|e| refusal(e, ""))?;
                            Stored::from_i64(local)
                        }
                        ParamBinding::DirectWire { .. }
                        | ParamBinding::Const(_)
                        | ParamBinding::CurrentTimestamp
                        | ParamBinding::CurrentTimestampLocal => continue,
                    };
                    let index =
                        slot_idx
                            .checked_add(1)
                            .and_then(NonZero::new)
                            .ok_or_else(|| {
                                PgError::error(
                                    SqlState::INTERNAL_ERROR,
                                    "a statement has too many parameters",
                                )
                            })?;
                    statement.bind_at(index, value).map_err(engine)?;
                }
            }
            for (at, &type_oid) in prepared.params.iter().enumerate() {
                let number = at.saturating_add(1);
                let mut shown = None;
                let stored = self
                    .decode_wire_stored(
                        type_oid,
                        param_formats.of(at),
                        number,
                        &mut values,
                        &mut shown,
                    )
                    .map_err(|error| error.with_context(parameter_context("", number, shown)))?;
                if matches!(stored, Stored::Null) {
                    saw_null = true;
                }
                let mut first_slot: Option<NonZero<usize>> = None;
                for (slot_idx, binding) in tpl.bindings.iter().enumerate() {
                    if matches!(
                        binding,
                        ParamBinding::DirectWire { wire_idx, .. } if *wire_idx == at
                    ) {
                        let index =
                            slot_idx
                                .checked_add(1)
                                .and_then(NonZero::new)
                                .ok_or_else(|| {
                                    PgError::error(
                                        SqlState::INTERNAL_ERROR,
                                        "a statement has too many parameters",
                                    )
                                })?;
                        if first_slot.is_none() {
                            first_slot = Some(index);
                        } else {
                            statement.bind_at(index, stored.clone()).map_err(engine)?;
                        }
                    }
                }
                if let Some(index) = first_slot {
                    statement.bind_at(index, stored).map_err(engine)?;
                }
            }
        }
        let _result_formats = values.formats()?;
        values.end()?;
        Ok(!saw_null || null_safe)
    }

    /// Re-decodes `values` into owned engine [`Stored`] bind values strictly on rare lock-wait or
    /// EPQ retry paths, keeping the uncontended batch loop free of `stored_scratch` churn.
    fn materialize_wire_template_values(
        &self,
        prepared_id: PreparedId,
        transient: &Option<Analyzed>,
        mut values: Values<'_>,
    ) -> Result<Vec<Stored>, PgError> {
        let _clear_scratch = StoredScratchRefGuard(&self.stored_scratch);
        let prepared = self.prepared_entry(prepared_id)?;
        let analyzed = self.borrow_analyzed(prepared, transient)?;
        let Some(tpl) = analyzed.template.as_ref() else {
            return Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                "prepared statement template missing after revalidation",
            ));
        };
        let param_formats = values.formats()?;
        let _count = values.count()?;
        let _ = self.decode_wire_into_scratch("", prepared, &param_formats, &mut values)?;
        self.materialize_template_from_scratch(tpl)
    }

    /// Executes a run of `>= 2` consecutive already-buffered same-statement `PairedKind::Dml`
    /// frames by checking out the compiled `Statement` template ONCE (`Keep`) and streaming
    /// directly over `PipelineTail::rest` in one of two explicit, non-overlapping modes:
    ///
    /// - `UnsyncedPipeline` (`sync_len == 0`, `Block::None | Started | Implicit | Explicit`):
    ///   keeps one engine transaction open across the burst, runs per-op `start_command()`,
    ///   `schema_generation_now()`, `take_snapshot()` (mandatory for `READ COMMITTED`), and
    ///   `open_statement()`/`close_statement()`, stops before any trailing `Sync`, handles EPQ,
    ///   `RowTaken`/row-lock `Flow::Waiting` suspension, and mid-batch rollback / `Block::Failed`
    ///   returning `Flow::Refused`.
    /// - `PerOpSyncAutocommit` (`sync_len > 0`, `Block::None`, `!has_committer`): executes each op
    ///   as an independent autocommit transaction and emits `ReadyForQuery('I')`; on error emits
    ///   `ErrorResponse + ReadyForQuery('I')`, consumes op `k`'s trailing `Sync`, and returns
    ///   `Flow::Done` (never `Flow::Refused`, so `skip_to_sync` never swallows op `k+1`); on
    ///   lock wait suspends cleanly before op `k`'s `Sync` and returns `Flow::Waiting`.
    pub(super) fn try_bind_paired_dml_batch(
        &mut self,
        prepared_id: PreparedId,
        command: Command,
        id: NodeId,
        has_fused: bool,
        unit: &Paired<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Option<Flow>, PgError> {
        #[derive(Clone, Copy, PartialEq, Eq)]
        enum DmlBatchMode {
            UnsyncedPipeline,
            PerOpSyncAutocommit,
        }

        struct DmlBatchOp<'a> {
            values: Values<'a>,
            describe: bool,
            portal_ends: bool,
            exec_end: usize,
            step_end: usize,
            trailing_sync: bool,
        }

        if !self.is_standalone()
            || self.is_read_only()
            || self.has_fused()
            || self.block == Block::Failed
            || (has_fused && !unit.describe)
        {
            return Ok(None);
        }
        let Some(pipeline) = unit.pipeline.as_ref() else {
            return Ok(None);
        };
        let rest = pipeline.rest;
        if rest.len() <= unit.sync_len {
            return Ok(None);
        }
        let mode = if unit.sync_len == 0 {
            if !matches!(
                self.block,
                Block::None | Block::Started | Block::Implicit | Block::Explicit
            ) {
                return Ok(None);
            }
            DmlBatchMode::UnsyncedPipeline
        } else if self.block == Block::None && !self.has_committer() && !self.in_active_txn() {
            DmlBatchMode::PerOpSyncAutocommit
        } else {
            return Ok(None);
        };

        // Confirm >= 2 consecutive matching eligible frames before touching schema/analysis.
        let peek_cursor = unit.sync_len;
        let Some((b'B', second_body, second_len)) =
            whole(rest.get(peek_cursor..).unwrap_or_default())
        else {
            return Ok(None);
        };
        let Some(second_after_bind) = peek_cursor.checked_add(second_len) else {
            return Ok(None);
        };
        let Some(second_unit) = Paired::read_matching_statement(
            second_body,
            rest.get(second_after_bind..).unwrap_or_default(),
            unit.statement,
            whole,
        ) else {
            return Ok(None);
        };
        if has_fused && !second_unit.describe {
            return Ok(None);
        }
        if mode == DmlBatchMode::PerOpSyncAutocommit && second_unit.sync_len == 0 {
            return Ok(None);
        }

        let batch_gen = self.schema_generation_now()?;
        if self.prepared_entry(prepared_id)?.catalog_dependent {
            return Ok(None);
        }
        let transient = {
            let session = self.analysis(Some(self.began));
            match self.ensure_analyzed_at_gen(prepared_id, id, &session, batch_gen) {
                Ok(transient) => transient,
                Err(_) => return Ok(None),
            }
        };
        let (tpl_source, catalog_epoch, direct_order, has_timestamps, null_safe) = {
            let prepared = self.prepared_entry(prepared_id)?;
            let analyzed = self.borrow_analyzed(prepared, &transient)?;
            let Some(tpl) = analyzed.template.as_ref() else {
                return Ok(None);
            };
            if !tpl.direct_wire_decode {
                return Ok(None);
            }
            let direct_order = tpl.bindings.len() == prepared.params.len()
                && tpl.bindings.iter().enumerate().all(|(at, binding)| {
                    matches!(binding, ParamBinding::DirectWire { wire_idx, .. } if *wire_idx == at)
                });
            let has_timestamps = tpl.bindings.iter().any(|b| {
                matches!(
                    b,
                    ParamBinding::CurrentTimestamp | ParamBinding::CurrentTimestampLocal
                )
            });
            (
                tpl.source.clone(),
                analyzed.catalog_epoch,
                direct_order,
                has_timestamps,
                tpl.null_safe,
            )
        };

        let PreparedTemplate {
            statement,
            held,
            generation: compiled_gen,
            catalog_epoch: compiled_catalog_epoch,
        } = {
            let prepared = self.prepared_entry(prepared_id)?;
            match self.take_or_prepare_template_at_gen(
                prepared,
                &tpl_source,
                batch_gen,
                catalog_epoch,
            ) {
                Ok(tpl) => tpl,
                Err(_) => return Ok(None),
            }
        };
        let mut active_stmt: Option<(Box<Statement>, Keep)> = Some((
            statement,
            Keep {
                home: prepared_id,
                generation: compiled_gen,
                catalog_epoch: compiled_catalog_epoch,
                held,
            },
        ));
        let mut held_portal_charge = HeldBytes::ZERO;
        let mut completed_ops = 0u64;
        let mut last_consumed = 0usize;
        let mut last_portal_ends = unit.portal_ends;
        let mut cursor = unit.sync_len;
        let mut op_idx = 0usize;

        loop {
            let op = if op_idx == 0 {
                DmlBatchOp {
                    values: unit.values,
                    describe: unit.describe,
                    portal_ends: unit.portal_ends,
                    exec_end: 0,
                    step_end: unit.sync_len,
                    trailing_sync: unit.sync_len > 0,
                }
            } else {
                let Some((b'B', body, bind_len)) = whole(rest.get(cursor..).unwrap_or_default())
                else {
                    break;
                };
                let Some(after_bind) = cursor.checked_add(bind_len) else {
                    break;
                };
                let Some(next_unit) = Paired::read_matching_statement(
                    body,
                    rest.get(after_bind..).unwrap_or_default(),
                    unit.statement,
                    whole,
                ) else {
                    break;
                };
                if has_fused && !next_unit.describe {
                    break;
                }
                if mode == DmlBatchMode::PerOpSyncAutocommit && next_unit.sync_len == 0 {
                    break;
                }
                let Some(exec_end) = after_bind.checked_add(next_unit.then) else {
                    break;
                };
                let step_end = if mode == DmlBatchMode::PerOpSyncAutocommit {
                    let Some(end) = exec_end.checked_add(next_unit.sync_len) else {
                        break;
                    };
                    end
                } else {
                    exec_end
                };
                DmlBatchOp {
                    values: next_unit.values,
                    describe: next_unit.describe,
                    portal_ends: next_unit.portal_ends,
                    exec_end,
                    step_end,
                    trailing_sync: next_unit.sync_len > 0,
                }
            };

            if op_idx > 0 {
                match self.schema_generation_now() {
                    Ok(op_gen) if op_gen == batch_gen => {}
                    _ => break,
                }
            }

            let bind_began = match mode {
                DmlBatchMode::UnsyncedPipeline => {
                    if op_idx == 0 && self.block == Block::None {
                        (self.clock)()
                    } else {
                        self.began
                    }
                }
                DmlBatchMode::PerOpSyncAutocommit => {
                    if has_timestamps {
                        let now = (self.clock)();
                        self.began = now;
                        now
                    } else {
                        self.began
                    }
                }
            };

            let bind_res = if let Some((stmt, _)) = active_stmt.as_mut() {
                self.bind_wire_direct_to_statement(
                    stmt,
                    DirectBindCtx {
                        stmt_bytes: unit.statement.as_bytes(),
                        prepared_id,
                        transient: &transient,
                        direct_order,
                        bind_consts: op_idx == 0,
                        bind_timestamps: op_idx == 0
                            || (mode == DmlBatchMode::PerOpSyncAutocommit && has_timestamps),
                        null_safe,
                        began: bind_began,
                    },
                    op.values,
                )
            } else {
                break;
            };
            match bind_res {
                Ok(true) => {}
                Ok(false) => {
                    if op_idx == 0 {
                        if let Some((stmt, keep)) = active_stmt.take() {
                            keep.give_back_template(&self.prepared, stmt);
                        }
                        self.refund(held_portal_charge);
                        return Ok(None);
                    }
                    break;
                }
                Err(bind_err) => {
                    if op_idx == 0 {
                        if let Some((stmt, keep)) = active_stmt.take() {
                            keep.give_back_template(&self.prepared, stmt);
                        }
                        self.refund(held_portal_charge);
                        return Ok(None);
                    }
                    if let Some((stmt, keep)) = active_stmt.take() {
                        keep.give_back_template(&self.prepared, stmt);
                    }
                    self.refund(held_portal_charge);
                    self.dml_batches
                        .set(self.dml_batches.get().saturating_add(1));
                    self.dml_batch_ops
                        .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                    match mode {
                        DmlBatchMode::UnsyncedPipeline => {
                            pipeline.extra_consumed.set(op.exec_end);
                            return self
                                .refuse_or_replicate_oid(&bind_err, Flow::Refused, out)
                                .map(Some);
                        }
                        DmlBatchMode::PerOpSyncAutocommit => {
                            wire::error_response(out, &bind_err)?;
                            out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                            pipeline.extra_consumed.set(op.step_end);
                            self.release_idle_lease();
                            return Ok(Some(Flow::Done));
                        }
                    }
                }
            }

            // Ensure portal budget charge before emitting BindComplete when the unnamed portal
            // could remain observable after this Mode A op.
            if mode == DmlBatchMode::UnsyncedPipeline
                && (!op.portal_ends || self.block == Block::Explicit)
                && held_portal_charge.is_empty()
            {
                if op_idx == 0 {
                    if self.block == Block::Explicit {
                        self.insert_portal("", Portal::undefined());
                    } else {
                        self.close_portal("");
                    }
                }
                match self.lease_charge(std::mem::size_of::<Portal>()) {
                    Ok(charge) => held_portal_charge = charge,
                    Err(oom) => {
                        if let Some((stmt, keep)) = active_stmt.take() {
                            keep.give_back_template(&self.prepared, stmt);
                        }
                        if op_idx == 0 {
                            return Ok(None);
                        }
                        self.dml_batches
                            .set(self.dml_batches.get().saturating_add(1));
                        self.dml_batch_ops
                            .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                        pipeline.extra_consumed.set(op.exec_end);
                        return self
                            .refuse_or_replicate_oid(&oom, Flow::Refused, out)
                            .map(Some);
                    }
                }
            }

            let conn = match self.conn() {
                Ok(c) => Arc::clone(c),
                Err(err) => {
                    drop(active_stmt.take());
                    self.refund(held_portal_charge);
                    if op_idx == 0 {
                        return Ok(None);
                    }
                    self.dml_batches
                        .set(self.dml_batches.get().saturating_add(1));
                    self.dml_batch_ops
                        .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                    match mode {
                        DmlBatchMode::UnsyncedPipeline => {
                            pipeline.extra_consumed.set(op.exec_end);
                            return self
                                .refuse_or_replicate_oid(&err, Flow::Refused, out)
                                .map(Some);
                        }
                        DmlBatchMode::PerOpSyncAutocommit => {
                            wire::error_response(out, &err)?;
                            out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                            pipeline.extra_consumed.set(op.step_end);
                            self.release_idle_lease();
                            return Ok(Some(Flow::Done));
                        }
                    }
                }
            };

            let in_block = match mode {
                DmlBatchMode::UnsyncedPipeline => {
                    if op_idx == 0 {
                        if self.block == Block::Explicit {
                            self.insert_portal("", Portal::undefined());
                        } else {
                            self.close_portal("");
                        }
                    }
                    if op_idx == 0 && self.block == Block::None {
                        self.block = Block::Started;
                        self.pipelining = false;
                        self.queried = false;
                        self.began = bind_began;
                    } else if let Err(err) = self.start_command() {
                        drop(active_stmt.take());
                        self.refund(held_portal_charge);
                        self.dml_batches
                            .set(self.dml_batches.get().saturating_add(1));
                        self.dml_batch_ops
                            .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                        pipeline.extra_consumed.set(op.exec_end);
                        return self
                            .refuse_or_replicate_oid(&err, Flow::Refused, out)
                            .map(Some);
                    }
                    out.extend_from_slice(&wire::BIND_COMPLETE);
                    if op.describe {
                        out.extend_from_slice(&wire::NO_DATA);
                    }
                    if let Err(err) = self
                        .ensure_transaction()
                        .and_then(|()| self.take_snapshot())
                    {
                        drop(active_stmt.take());
                        self.refund(held_portal_charge);
                        self.dml_batches
                            .set(self.dml_batches.get().saturating_add(1));
                        self.dml_batch_ops
                            .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                        pipeline.extra_consumed.set(op.exec_end);
                        return self
                            .refuse_or_replicate_oid(&err, Flow::Refused, out)
                            .map(Some);
                    }
                    let in_txn = !conn.get_auto_commit();
                    if in_txn && let Err(err) = conn.open_statement() {
                        drop(active_stmt.take());
                        self.refund(held_portal_charge);
                        self.dml_batches
                            .set(self.dml_batches.get().saturating_add(1));
                        self.dml_batch_ops
                            .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                        pipeline.extra_consumed.set(op.exec_end);
                        return self
                            .refuse_or_replicate_oid(&engine(err), Flow::Refused, out)
                            .map(Some);
                    }
                    in_txn
                }
                DmlBatchMode::PerOpSyncAutocommit => {
                    out.extend_from_slice(&wire::BIND_COMPLETE);
                    if op.describe {
                        out.extend_from_slice(&wire::NO_DATA);
                    }
                    false
                }
            };

            let outcome = if let Some((stmt, _)) = active_stmt.as_mut() {
                self.step_dml(stmt)
            } else {
                break;
            };
            match outcome {
                StepOutcome::Done(changed) => {
                    if in_block && let Err(err) = conn.close_statement(false) {
                        drop(active_stmt.take());
                        self.refund(held_portal_charge);
                        self.dml_batches
                            .set(self.dml_batches.get().saturating_add(1));
                        self.dml_batch_ops
                            .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                        pipeline.extra_consumed.set(op.exec_end);
                        return self
                            .refuse_or_replicate_oid(&engine(err), Flow::Refused, out)
                            .map(Some);
                    }
                    if let Err(err) = wire::complete_count(out, command_prefix(command), changed) {
                        drop(active_stmt.take());
                        self.refund(held_portal_charge);
                        return Err(err);
                    }
                    match mode {
                        DmlBatchMode::UnsyncedPipeline => {
                            self.pipelining = true;
                        }
                        DmlBatchMode::PerOpSyncAutocommit => {
                            out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                        }
                    }
                    completed_ops = completed_ops.saturating_add(1);
                    last_consumed = op.step_end;
                    last_portal_ends = op.portal_ends;
                    cursor = op.step_end;
                    pipeline.extra_consumed.set(last_consumed);
                    op_idx = op_idx.saturating_add(1);

                    if mode == DmlBatchMode::UnsyncedPipeline && op.trailing_sync {
                        break;
                    }
                    if let Some((stmt, _)) = active_stmt.as_mut()
                        && stmt.reset().is_err()
                    {
                        drop(active_stmt.take());
                        break;
                    }
                }
                StepOutcome::Waits(holder) => {
                    let Some((stmt, keep)) = active_stmt.take() else {
                        break;
                    };
                    let values = match self.materialize_wire_template_values(
                        prepared_id,
                        &transient,
                        op.values,
                    ) {
                        Ok(values) => values,
                        Err(err) => {
                            drop(stmt);
                            drop(keep);
                            if in_block {
                                let _ = conn.close_statement(true);
                            }
                            self.refund(held_portal_charge);
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            match mode {
                                DmlBatchMode::UnsyncedPipeline => {
                                    pipeline.extra_consumed.set(op.exec_end);
                                    return self
                                        .refuse_or_replicate_oid(&err, Flow::Refused, out)
                                        .map(Some);
                                }
                                DmlBatchMode::PerOpSyncAutocommit => {
                                    wire::error_response(out, &err)?;
                                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                    pipeline.extra_consumed.set(op.step_end);
                                    self.release_idle_lease();
                                    return Ok(Some(Flow::Done));
                                }
                            }
                        }
                    };
                    self.prepared.pin(keep.home);
                    let running = Self::suspended_template_change(
                        stmt, command, tpl_source, values, in_block, keep,
                    );
                    self.dml_batches
                        .set(self.dml_batches.get().saturating_add(1));
                    self.dml_batch_ops
                        .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                    match mode {
                        DmlBatchMode::UnsyncedPipeline => {
                            if !op.portal_ends || self.block == Block::Explicit {
                                self.insert_portal(
                                    "",
                                    Portal::done_with_charge(held_portal_charge),
                                );
                            } else {
                                self.refund(held_portal_charge);
                            }
                        }
                        DmlBatchMode::PerOpSyncAutocommit => {
                            self.refund(held_portal_charge);
                            self.block = Block::Started;
                            self.began = (self.clock)();
                            self.queried = true;
                            self.pipelining = false;
                        }
                    }
                    pipeline.extra_consumed.set(op.exec_end);
                    self.install_stopped_execute(holder, Some(running));
                    return Ok(Some(Flow::Waiting));
                }
                StepOutcome::RowTaken(Some(holder)) => {
                    drop(active_stmt.take());
                    self.refund(held_portal_charge);
                    if in_block && let Err(err) = conn.close_statement(true) {
                        self.dml_batches
                            .set(self.dml_batches.get().saturating_add(1));
                        self.dml_batch_ops
                            .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                        pipeline.extra_consumed.set(op.exec_end);
                        return self
                            .refuse_or_replicate_oid(&engine(err), Flow::Refused, out)
                            .map(Some);
                    }
                    let values = match self.materialize_wire_template_values(
                        prepared_id,
                        &transient,
                        op.values,
                    ) {
                        Ok(values) => values,
                        Err(err) => {
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            match mode {
                                DmlBatchMode::UnsyncedPipeline => {
                                    pipeline.extra_consumed.set(op.exec_end);
                                    return self
                                        .refuse_or_replicate_oid(&err, Flow::Refused, out)
                                        .map(Some);
                                }
                                DmlBatchMode::PerOpSyncAutocommit => {
                                    wire::error_response(out, &err)?;
                                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                    pipeline.extra_consumed.set(op.step_end);
                                    self.release_idle_lease();
                                    return Ok(Some(Flow::Done));
                                }
                            }
                        }
                    };
                    self.dml_batches
                        .set(self.dml_batches.get().saturating_add(1));
                    self.dml_batch_ops
                        .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                    if mode == DmlBatchMode::PerOpSyncAutocommit {
                        self.block = Block::Started;
                        self.began = (self.clock)();
                        self.queried = true;
                        self.pipelining = false;
                    }
                    if let Err(err) = self.insert_retry_template_portal(
                        "",
                        command,
                        tpl_source,
                        values,
                        prepared_id,
                        catalog_epoch,
                    ) {
                        match mode {
                            DmlBatchMode::UnsyncedPipeline => {
                                pipeline.extra_consumed.set(op.exec_end);
                                return self
                                    .refuse_or_replicate_oid(&err, Flow::Refused, out)
                                    .map(Some);
                            }
                            DmlBatchMode::PerOpSyncAutocommit => {
                                self.end();
                                self.pipelining = false;
                                wire::error_response(out, &err)?;
                                out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                pipeline.extra_consumed.set(op.step_end);
                                return Ok(Some(Flow::Done));
                            }
                        }
                    }
                    pipeline.extra_consumed.set(op.exec_end);
                    self.install_stopped_execute(holder, None);
                    return Ok(Some(Flow::Waiting));
                }
                StepOutcome::RowTaken(None) if self.needs_epq() => {
                    drop(active_stmt.take());
                    if in_block {
                        if let Err(err) = conn.close_statement(true) {
                            self.refund(held_portal_charge);
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            pipeline.extra_consumed.set(op.exec_end);
                            return self
                                .refuse_or_replicate_oid(&engine(err), Flow::Refused, out)
                                .map(Some);
                        }
                        if let Err(err) = conn.renew_snapshot() {
                            self.refund(held_portal_charge);
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            pipeline.extra_consumed.set(op.exec_end);
                            return self
                                .refuse_or_replicate_oid(&engine(err), Flow::Refused, out)
                                .map(Some);
                        }
                    }
                    let values = match self.materialize_wire_template_values(
                        prepared_id,
                        &transient,
                        op.values,
                    ) {
                        Ok(values) => values,
                        Err(err) => {
                            self.refund(held_portal_charge);
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            match mode {
                                DmlBatchMode::UnsyncedPipeline => {
                                    pipeline.extra_consumed.set(op.exec_end);
                                    return self
                                        .refuse_or_replicate_oid(&err, Flow::Refused, out)
                                        .map(Some);
                                }
                                DmlBatchMode::PerOpSyncAutocommit => {
                                    wire::error_response(out, &err)?;
                                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                    pipeline.extra_consumed.set(op.step_end);
                                    self.release_idle_lease();
                                    return Ok(Some(Flow::Done));
                                }
                            }
                        }
                    };
                    let running = match self.begin_template_change(
                        command,
                        tpl_source.clone(),
                        values.clone(),
                        prepared_id,
                        catalog_epoch,
                    ) {
                        Ok(running) => running,
                        Err(err) => {
                            self.refund(held_portal_charge);
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            match mode {
                                DmlBatchMode::UnsyncedPipeline => {
                                    pipeline.extra_consumed.set(op.exec_end);
                                    return self
                                        .refuse_or_replicate_oid(&err, Flow::Refused, out)
                                        .map(Some);
                                }
                                DmlBatchMode::PerOpSyncAutocommit => {
                                    wire::error_response(out, &err)?;
                                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                    pipeline.extra_consumed.set(op.step_end);
                                    self.release_idle_lease();
                                    return Ok(Some(Flow::Done));
                                }
                            }
                        }
                    };
                    let ran = self.change(running, out);
                    match ran {
                        Ok(()) => {
                            completed_ops = completed_ops.saturating_add(1);
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            match mode {
                                DmlBatchMode::UnsyncedPipeline => {
                                    self.pipelining = true;
                                    if !op.portal_ends || self.block == Block::Explicit {
                                        self.insert_portal(
                                            "",
                                            Portal::done_with_charge(held_portal_charge),
                                        );
                                    } else {
                                        self.refund(held_portal_charge);
                                        self.close_portal("");
                                    }
                                    pipeline.extra_consumed.set(op.exec_end);
                                }
                                DmlBatchMode::PerOpSyncAutocommit => {
                                    self.refund(held_portal_charge);
                                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                    pipeline.extra_consumed.set(op.step_end);
                                    self.release_idle_lease();
                                }
                            }
                            return Ok(Some(Flow::Done));
                        }
                        Err(Stop::Wait {
                            holder,
                            running: None,
                            ..
                        }) => {
                            self.refund(held_portal_charge);
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            if mode == DmlBatchMode::PerOpSyncAutocommit {
                                self.block = Block::Started;
                                self.began = (self.clock)();
                                self.queried = true;
                                self.pipelining = false;
                            }
                            if let Err(err) = self.insert_retry_template_portal(
                                "",
                                command,
                                tpl_source,
                                values,
                                prepared_id,
                                catalog_epoch,
                            ) {
                                match mode {
                                    DmlBatchMode::UnsyncedPipeline => {
                                        pipeline.extra_consumed.set(op.exec_end);
                                        return self
                                            .refuse_or_replicate_oid(&err, Flow::Refused, out)
                                            .map(Some);
                                    }
                                    DmlBatchMode::PerOpSyncAutocommit => {
                                        self.end();
                                        self.pipelining = false;
                                        wire::error_response(out, &err)?;
                                        out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                        pipeline.extra_consumed.set(op.step_end);
                                        return Ok(Some(Flow::Done));
                                    }
                                }
                            }
                            pipeline.extra_consumed.set(op.exec_end);
                            self.install_stopped_execute(holder, None);
                            return Ok(Some(Flow::Waiting));
                        }
                        Err(Stop::Wait {
                            holder,
                            running: Some(running),
                            ..
                        }) => {
                            if let Some(k) = &running.keep {
                                self.prepared.pin(k.home);
                            }
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            match mode {
                                DmlBatchMode::UnsyncedPipeline => {
                                    if !op.portal_ends || self.block == Block::Explicit {
                                        self.insert_portal(
                                            "",
                                            Portal::done_with_charge(held_portal_charge),
                                        );
                                    } else {
                                        self.refund(held_portal_charge);
                                    }
                                }
                                DmlBatchMode::PerOpSyncAutocommit => {
                                    self.refund(held_portal_charge);
                                    self.block = Block::Started;
                                    self.began = (self.clock)();
                                    self.queried = true;
                                    self.pipelining = false;
                                }
                            }
                            pipeline.extra_consumed.set(op.exec_end);
                            self.install_stopped_execute(holder, Some(running));
                            return Ok(Some(Flow::Waiting));
                        }
                        Err(Stop::Refused(err)) => {
                            self.refund(held_portal_charge);
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            match mode {
                                DmlBatchMode::UnsyncedPipeline => {
                                    pipeline.extra_consumed.set(op.exec_end);
                                    return self
                                        .refuse_or_replicate_oid(&err, Flow::Refused, out)
                                        .map(Some);
                                }
                                DmlBatchMode::PerOpSyncAutocommit => {
                                    wire::error_response(out, &err)?;
                                    out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                                    pipeline.extra_consumed.set(op.step_end);
                                    self.release_idle_lease();
                                    return Ok(Some(Flow::Done));
                                }
                            }
                        }
                        Err(other_stop) => {
                            self.refund(held_portal_charge);
                            self.dml_batches
                                .set(self.dml_batches.get().saturating_add(1));
                            self.dml_batch_ops
                                .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                            pipeline.extra_consumed.set(op.exec_end);
                            let flow = self.executed("", Err(other_stop), out)?;
                            return self.launch_commit(flow, out).map(Some);
                        }
                    }
                }
                StepOutcome::RowTaken(None) => {
                    drop(active_stmt.take());
                    self.refund(held_portal_charge);
                    if in_block {
                        let _ = conn.close_statement(true);
                    }
                    let err = engine(LimboError::RowTaken(None));
                    self.dml_batches
                        .set(self.dml_batches.get().saturating_add(1));
                    self.dml_batch_ops
                        .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                    match mode {
                        DmlBatchMode::UnsyncedPipeline => {
                            pipeline.extra_consumed.set(op.exec_end);
                            return self
                                .refuse_or_replicate_oid(&err, Flow::Refused, out)
                                .map(Some);
                        }
                        DmlBatchMode::PerOpSyncAutocommit => {
                            wire::error_response(out, &err)?;
                            out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                            pipeline.extra_consumed.set(op.step_end);
                            self.release_idle_lease();
                            return Ok(Some(Flow::Done));
                        }
                    }
                }
                StepOutcome::Refused(err) => {
                    drop(active_stmt.take());
                    self.refund(held_portal_charge);
                    if in_block {
                        let _ = conn.close_statement(true);
                    }
                    self.dml_batches
                        .set(self.dml_batches.get().saturating_add(1));
                    self.dml_batch_ops
                        .set(self.dml_batch_ops.get().saturating_add(completed_ops));
                    match mode {
                        DmlBatchMode::UnsyncedPipeline => {
                            pipeline.extra_consumed.set(op.exec_end);
                            return self
                                .refuse_or_replicate_oid(&err, Flow::Refused, out)
                                .map(Some);
                        }
                        DmlBatchMode::PerOpSyncAutocommit => {
                            wire::error_response(out, &err)?;
                            out.extend_from_slice(&wire::READY_FOR_QUERY_IDLE);
                            pipeline.extra_consumed.set(op.step_end);
                            self.release_idle_lease();
                            return Ok(Some(Flow::Done));
                        }
                    }
                }
            }
        }

        if let Some((stmt, keep)) = active_stmt.take() {
            keep.give_back_template(&self.prepared, stmt);
        }
        self.dml_batches
            .set(self.dml_batches.get().saturating_add(1));
        self.dml_batch_ops
            .set(self.dml_batch_ops.get().saturating_add(completed_ops));
        match mode {
            DmlBatchMode::UnsyncedPipeline => {
                if !last_portal_ends || self.block == Block::Explicit {
                    self.insert_portal("", Portal::done_with_charge(held_portal_charge));
                } else {
                    self.refund(held_portal_charge);
                    self.close_portal("");
                }
                self.pipelining = true;
            }
            DmlBatchMode::PerOpSyncAutocommit => {
                self.refund(held_portal_charge);
                self.pipelining = false;
                self.release_idle_lease();
            }
        }
        pipeline.extra_consumed.set(last_consumed);
        Ok(Some(Flow::Done))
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

        let mut exec = TxnPlanGuard(self);
        let mut commit_step: Option<TxnStepRange> = None;
        let step_count: usize;

        {
            let mut steps = exec.txn_plan_scratch.try_borrow_mut().map_err(|_| {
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
                let Ok(prep_id) = exec.fetched_id(next_unit.statement) else {
                    return Ok(None);
                };
                let Some(prep) = exec.prepared.get(prep_id) else {
                    return Ok(None);
                };
                let Some(body_start) = after_bind.checked_sub(body.len()) else {
                    return Ok(None);
                };
                let Some(stmt_start) = body_start.checked_add(1) else {
                    return Ok(None);
                };
                let Some(stmt_end) = stmt_start.checked_add(next_unit.statement.len()) else {
                    return Ok(None);
                };
                let Some(values_start) = stmt_end.checked_add(1) else {
                    return Ok(None);
                };
                let values_end = after_bind;
                match prep.paired_kind() {
                    Some(PairedKind::Txn(TxnControl::Commit)) => {
                        if !validate_zero_param_bind(next_unit.values) || steps.is_empty() {
                            return Ok(None);
                        }
                        commit_step = Some(TxnStepRange {
                            stmt_start,
                            stmt_end,
                            values_start,
                            values_end,
                            exec_end,
                            step_end,
                            prep_id,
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
                        &exec,
                        TxnStepRange {
                            stmt_start,
                            stmt_end,
                            values_start,
                            values_end,
                            exec_end,
                            step_end,
                            prep_id,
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
        if let Err(err) = exec.start_command() {
            return exec.finish_extended_unit(Err(err), out).map(Some);
        }
        exec.close_portal("");
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if unit.describe {
            out.extend_from_slice(&wire::NO_DATA);
        }
        let begin_ran = exec.run_txn_control_stmt(TxnControl::Begin { start_tag }, out);
        if let Err(stop) = begin_ran {
            let flow = exec.executed("", Err(stop), out)?;
            return exec.launch_commit(flow, out).map(Some);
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
                let steps = exec.txn_plan_scratch.try_borrow().map_err(|_| {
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
            let Some(stmt_bytes) = rest.get(step.stmt_start..step.stmt_end) else {
                break;
            };
            let Some(values_bytes) = rest.get(step.values_start..step.values_end) else {
                break;
            };
            let step_values = Values::from_bytes(values_bytes);
            let prepared_id = step.prep_id;
            if (idx == 0 || exec.level == Level::ReadCommitted)
                && let Err(err) = exec.take_snapshot()
            {
                pipeline.extra_consumed.set(step.exec_end);
                return exec.finish_extended_unit(Err(err), out).map(Some);
            }
            let step_schema_gen = match exec.schema_generation_now() {
                Ok(schema_gen) => schema_gen,
                Err(err) => {
                    pipeline.extra_consumed.set(step.exec_end);
                    return exec.finish_extended_unit(Err(err), out).map(Some);
                }
            };
            let kind = exec
                .prepared
                .get(prepared_id)
                .and_then(Prepared::paired_kind);
            let bind = TxnStepBind {
                stmt_bytes,
                values: step_values,
                describe: step.describe,
            };
            match kind {
                Some(PairedKind::Select(id)) => {
                    match exec.run_txn_plan_select(prepared_id, id, bind, step_schema_gen, out) {
                        Ok(()) => {
                            if step.has_sync {
                                out.extend_from_slice(&wire::READY_FOR_QUERY_TX);
                            }
                            pipeline.extra_consumed.set(step.step_end);
                        }
                        Err(err) => {
                            pipeline.extra_consumed.set(step.exec_end);
                            return exec.finish_extended_unit(Err(err), out).map(Some);
                        }
                    }
                }
                Some(PairedKind::Dml(command, id)) => {
                    match exec.run_txn_plan_dml(
                        prepared_id,
                        command,
                        id,
                        bind,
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
                            let flow = exec.executed("", Err(stop), out)?;
                            return exec.launch_commit(flow, out).map(Some);
                        }
                    }
                }
                _ => {
                    pipeline.extra_consumed.set(step.exec_end);
                    return exec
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
        drop(exec);
        if let Ok(mut steps) = self.txn_plan_scratch.try_borrow_mut() {
            steps.clear_and_shrink(self.lease.as_ref());
        }

        // 3. Execute `COMMIT` directly with ONE durability fence.
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if commit_step.describe {
            out.extend_from_slice(&wire::NO_DATA);
        }
        match self.run_txn_control_stmt(TxnControl::Commit, out) {
            Ok(()) => {
                self.close_portal("");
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
        prepared_id: PreparedId,
        id: NodeId,
        bind: TxnStepBind<'_>,
        schema_gen: u64,
        out: &mut Vec<u8>,
    ) -> Result<(), PgError> {
        let TxnStepBind {
            stmt_bytes,
            mut values,
            describe,
        } = bind;
        let (param_formats, _count) =
            self.bind_header_bytes(stmt_bytes, prepared_id, &mut values)?;
        let values_after_header = values;
        let transient = {
            let session = self.analysis(Some(self.began));
            self.ensure_analyzed_at_gen(prepared_id, id, &session, schema_gen)?
        };
        let try_any = {
            let prepared = self.prepared_entry(prepared_id)?;
            let analyzed = self.borrow_analyzed(prepared, &transient)?;
            self.may_run(&analyzed.query)?;
            if analyzed.query.locking.is_some() {
                return Err(PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    "a SELECT that locks its rows is not supported through Bind",
                ));
            }
            analyzed
                .any_point
                .as_ref()
                .is_some_and(|a| a.eligible.get() != Some(false))
        };
        if try_any
            && self.try_bind_paired_any_select(
                AnySelectCtx {
                    prepared_id,
                    transient: &transient,
                    param_formats: &param_formats,
                    values: values_after_header,
                    describe,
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
            Template(Box<Statement>, Keep),
            Lowered(Box<Statement>, Keep, StmtSource),
            Refused(PgError),
        }

        let prepared = self.prepared_entry(prepared_id)?;
        let analyzed = self.borrow_analyzed(prepared, &transient)?;
        let mut fast_result: Option<(SelectProgram, FormatSpec)> = None;
        if let Some(tpl) = analyzed.template.as_ref().filter(|t| t.direct_wire_decode) {
            let _clear_scratch = StoredScratchRefGuard(&self.stored_scratch);
            let mut vals = values_after_header;
            let (result_formats, saw_null) =
                self.decode_wire_into_scratch("", prepared, &param_formats, &mut vals)?;
            if !saw_null || tpl.null_safe {
                let (statement, keep) = self.compiled_template_from_scratch_at_gen(
                    prepared_id,
                    prepared,
                    tpl,
                    schema_gen,
                    analyzed.catalog_epoch,
                )?;
                fast_result = Some((SelectProgram::Template(statement, keep), result_formats));
            }
        }

        let (program, formats) = match fast_result {
            Some(ready) => ready,
            None => {
                let mut vals = values_after_header;
                let (params, result_formats) =
                    self.decode_values_after_header("", prepared, &param_formats, &mut vals)?;
                let program = if let Some(tpl) = analyzed
                    .template
                    .as_ref()
                    .filter(|t| t.null_safe || params.iter().all(Option::is_some))
                {
                    let (statement, keep) = self.compiled_template_from_values(
                        prepared_id,
                        prepared,
                        tpl,
                        &params,
                        analyzed.catalog_epoch,
                    )?;
                    SelectProgram::Template(statement, keep)
                } else {
                    self.lowerings.set(self.lowerings.get().saturating_add(1));
                    let sql = prepared.sql.as_ref();
                    let session = self.analysis(Some(self.began));
                    match self.lower_direct(&analyzed.query, &session, &params, false) {
                        Err(error) if error.runs => SelectProgram::Refused(refusal(error, sql)),
                        Err(error) => return Err(refusal(error, sql)),
                        Ok(lowered) => {
                            let (statement, keep) =
                                self.compiled(prepared_id, &lowered, analyzed.catalog_epoch)?;
                            SelectProgram::Lowered(statement, keep, lowered.source)
                        }
                    }
                };
                (program, result_formats)
            }
        };

        let columns = analyzed
            .meta
            .as_deref()
            .map_or(&[][..], WireResultMeta::fields);
        formats_fit(&formats, columns.len())?;
        let unkept = std::mem::size_of::<Portal>()
            .saturating_add(
                analyzed
                    .meta
                    .as_deref()
                    .map_or(0, WireResultMeta::held_bytes),
            )
            .saturating_add(formats.heap_bytes());
        let unit_start = out.len();
        out.extend_from_slice(&wire::BIND_COMPLETE);
        if describe {
            self.describe_meta(out, analyzed.meta.as_deref(), &formats)?;
        }
        let sent = match program {
            SelectProgram::Template(mut statement, keep) => {
                let sent = self.send_run(&mut statement, columns, &formats, unkept, out);
                match sent {
                    Sent::RunFast => {
                        keep.give_back_template_after_fast(&self.prepared, statement, true);
                    }
                    Sent::Run(Ok(())) => {
                        keep.give_back_template(&self.prepared, statement);
                    }
                    Sent::Run(Err(_)) | Sent::NoRoom(_) => {
                        drop(statement);
                        drop(keep);
                    }
                }
                sent
            }
            SelectProgram::Lowered(mut statement, keep, source) => {
                let sent = self.send_run(&mut statement, columns, &formats, unkept, out);
                if matches!(sent, Sent::RunFast | Sent::Run(Ok(()))) {
                    keep.give_back(&self.prepared, statement, &source);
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
            Sent::RunFast => Ok(()),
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
        prepared_id: PreparedId,
        command: Command,
        id: NodeId,
        bind: TxnStepBind<'_>,
        schema_gen: u64,
        out: &mut Vec<u8>,
    ) -> Result<(), Stop> {
        let TxnStepBind {
            stmt_bytes,
            mut values,
            describe,
        } = bind;
        let (param_formats, _count) =
            self.bind_header_bytes(stmt_bytes, prepared_id, &mut values)?;
        let values_after_header = values;
        let transient = {
            let session = self.analysis(Some(self.began));
            self.ensure_analyzed_at_gen(prepared_id, id, &session, schema_gen)?
        };

        let try_direct = {
            let prepared = self.prepared_entry(prepared_id)?;
            let analyzed = self.borrow_analyzed(prepared, &transient)?;
            analyzed
                .template
                .as_ref()
                .is_some_and(|t| t.direct_wire_decode)
        };
        if try_direct {
            enum FastDmlOutcome {
                Fallback,
                Done,
                Waits(u64, Box<Running>),
                RowTakenWait {
                    holder: u64,
                    source: StmtSource,
                    values: Vec<Stored>,
                    catalog_epoch: Option<u64>,
                },
                EpqRetry {
                    source: StmtSource,
                    values: Vec<Stored>,
                    catalog_epoch: Option<u64>,
                },
            }

            let outcome = {
                let _clear_scratch = StoredScratchRefGuard(&self.stored_scratch);
                let prepared = self.prepared_entry(prepared_id)?;
                let analyzed = self.borrow_analyzed(prepared, &transient)?;
                let Some(tpl) = analyzed.template.as_ref() else {
                    return Err(PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "prepared statement template missing after revalidation",
                    )
                    .into());
                };
                let mut vals = values_after_header;
                let (_result_formats, saw_null) =
                    self.decode_wire_into_scratch("", prepared, &param_formats, &mut vals)?;
                if !saw_null || tpl.null_safe {
                    self.may_run_command(command)?;
                    out.extend_from_slice(&wire::BIND_COMPLETE);
                    if describe {
                        out.extend_from_slice(&wire::NO_DATA);
                    }
                    let (mut statement, keep) = self.compiled_template_from_scratch_at_gen(
                        prepared_id,
                        prepared,
                        tpl,
                        schema_gen,
                        analyzed.catalog_epoch,
                    )?;
                    let conn = self.conn()?;
                    let in_block = !conn.get_auto_commit();
                    if in_block && let Err(err) = conn.open_statement() {
                        drop(statement);
                        drop(keep);
                        return Err(engine(err).into());
                    }
                    match self.step_dml(&mut statement) {
                        StepOutcome::Done(changed) => {
                            if in_block {
                                conn.close_statement(false).map_err(engine)?;
                            }
                            keep.give_back_template(&self.prepared, statement);
                            wire::complete_count(out, command_prefix(command), changed)?;
                            FastDmlOutcome::Done
                        }
                        StepOutcome::Waits(holder) => {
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
                            FastDmlOutcome::Waits(holder, running)
                        }
                        StepOutcome::RowTaken(row_holder) => {
                            drop(statement);
                            drop(keep);
                            if in_block {
                                conn.close_statement(true).map_err(engine)?;
                            }
                            match row_holder {
                                Some(holder) => {
                                    let values = self.materialize_template_from_scratch(tpl)?;
                                    FastDmlOutcome::RowTakenWait {
                                        holder,
                                        source: tpl.source.clone(),
                                        values,
                                        catalog_epoch: analyzed.catalog_epoch,
                                    }
                                }
                                None if self.needs_epq() => {
                                    let values = self.materialize_template_from_scratch(tpl)?;
                                    FastDmlOutcome::EpqRetry {
                                        source: tpl.source.clone(),
                                        values,
                                        catalog_epoch: analyzed.catalog_epoch,
                                    }
                                }
                                None => return Err(engine(LimboError::RowTaken(None)).into()),
                            }
                        }
                        StepOutcome::Refused(err) => {
                            drop(statement);
                            drop(keep);
                            if in_block {
                                conn.close_statement(true).map_err(engine)?;
                            }
                            return Err((*err).into());
                        }
                    }
                } else {
                    FastDmlOutcome::Fallback
                }
            };

            match outcome {
                FastDmlOutcome::Fallback => {}
                FastDmlOutcome::Done => return Ok(()),
                FastDmlOutcome::Waits(holder, running) => {
                    if let Some(keep) = &running.keep {
                        self.prepared.pin(keep.home);
                    }
                    return Err(Stop::Wait {
                        holder,
                        running: Some(running),
                        undone: None,
                    });
                }
                FastDmlOutcome::RowTakenWait {
                    holder,
                    source,
                    values,
                    catalog_epoch,
                } => {
                    self.insert_retry_template_portal(
                        "",
                        command,
                        source,
                        values,
                        prepared_id,
                        catalog_epoch,
                    )?;
                    return Err(Stop::Wait {
                        holder,
                        running: None,
                        undone: None,
                    });
                }
                FastDmlOutcome::EpqRetry {
                    source,
                    values,
                    catalog_epoch,
                } => {
                    self.conn()?.renew_snapshot().map_err(engine)?;
                    let running = self.begin_template_change(
                        command,
                        source.clone(),
                        values.clone(),
                        prepared_id,
                        catalog_epoch,
                    )?;
                    let ran = self.change(running, out);
                    match &ran {
                        Err(Stop::Wait { running: None, .. }) => {
                            self.insert_retry_template_portal(
                                "",
                                command,
                                source,
                                values,
                                prepared_id,
                                catalog_epoch,
                            )?;
                        }
                        Err(Stop::Wait {
                            running: Some(running),
                            ..
                        }) => {
                            if let Some(keep) = &running.keep {
                                self.prepared.pin(keep.home);
                            }
                        }
                        _ => {}
                    }
                    return ran;
                }
            }
        }

        // General fallback inside `TxnPlan` (non-direct-decode types, NULL on `!null_safe`, or
        // non-templated DML).
        enum GeneralDmlPlan {
            Template(StmtSource, Vec<Stored>, Option<u64>),
            Lowered(LoweredStmt, Option<u64>),
            RefusedAtRun(PgError),
        }

        let plan = {
            let prepared = self.prepared_entry(prepared_id)?;
            let analyzed = self.borrow_analyzed(prepared, &transient)?;
            let mut vals = values_after_header;
            let (params, _result_formats) =
                self.decode_values_after_header("", prepared, &param_formats, &mut vals)?;
            self.may_run(&analyzed.query)?;
            if let Some(tpl) = analyzed
                .template
                .as_ref()
                .filter(|t| t.null_safe || params.iter().all(Option::is_some))
            {
                let source = tpl.source.clone();
                let values = tpl.materialize_from_values(&params, self.began, &self.time_zone)?;
                GeneralDmlPlan::Template(source, values, analyzed.catalog_epoch)
            } else {
                self.lowerings.set(self.lowerings.get().saturating_add(1));
                let sql_str = prepared.sql.as_ref();
                let session = self.analysis(Some(self.began));
                match self.lower_direct(&analyzed.query, &session, &params, false) {
                    Err(error) if error.runs => {
                        GeneralDmlPlan::RefusedAtRun(refusal(error, sql_str))
                    }
                    Err(error) => return Err(refusal(error, sql_str).into()),
                    Ok(lowered) => GeneralDmlPlan::Lowered(lowered, analyzed.catalog_epoch),
                }
            }
        };

        match plan {
            GeneralDmlPlan::Template(source, values, catalog_epoch) => {
                out.extend_from_slice(&wire::BIND_COMPLETE);
                if describe {
                    out.extend_from_slice(&wire::NO_DATA);
                }
                let running = self.begin_template_change(
                    command,
                    source.clone(),
                    values.clone(),
                    prepared_id,
                    catalog_epoch,
                )?;
                let ran = self.change(running, out);
                match &ran {
                    Err(Stop::Wait { running: None, .. }) => {
                        self.insert_retry_template_portal(
                            "",
                            command,
                            source,
                            values,
                            prepared_id,
                            catalog_epoch,
                        )?;
                    }
                    Err(Stop::Wait {
                        running: Some(running),
                        ..
                    }) => {
                        if let Some(keep) = &running.keep {
                            self.prepared.pin(keep.home);
                        }
                    }
                    _ => {}
                }
                ran
            }
            GeneralDmlPlan::RefusedAtRun(error) => {
                out.extend_from_slice(&wire::BIND_COMPLETE);
                if describe {
                    out.extend_from_slice(&wire::NO_DATA);
                }
                Err(error.into())
            }
            GeneralDmlPlan::Lowered(lowered, catalog_epoch) => {
                out.extend_from_slice(&wire::BIND_COMPLETE);
                if describe {
                    out.extend_from_slice(&wire::NO_DATA);
                }
                let running =
                    self.begin_change(command, lowered.clone(), Some(prepared_id), catalog_epoch)?;
                let ran = self.change(running, out);
                match &ran {
                    Err(Stop::Wait { running: None, .. }) => {
                        let bytes =
                            std::mem::size_of::<Portal>().saturating_add(change_bytes(&lowered));
                        let held = self.lease_charge(bytes)?;
                        self.prepared.pin(prepared_id);
                        self.insert_portal(
                            "",
                            Portal {
                                meta: None,
                                formats: FormatSpec::default(),
                                run: Run::Change(command, lowered, prepared_id, catalog_epoch),
                                range_epoch: self.current_range_epoch(),
                                range_plan: None,
                                route_params: None,
                                held,
                            },
                        );
                    }
                    Err(Stop::Wait {
                        running: Some(running),
                        ..
                    }) => {
                        if let Some(keep) = &running.keep {
                            self.prepared.pin(keep.home);
                        }
                    }
                    _ => {}
                }
                ran
            }
        }
    }
}

/// Parameters for [`Executor::bind_wire_direct_to_statement`].
struct DirectBindCtx<'a> {
    stmt_bytes: &'a [u8],
    prepared_id: PreparedId,
    transient: &'a Option<Analyzed>,
    direct_order: bool,
    bind_consts: bool,
    bind_timestamps: bool,
    null_safe: bool,
    began: i64,
}

/// Parameters for [`Executor::try_bind_paired_any_select`].
struct AnySelectCtx<'a> {
    prepared_id: PreparedId,
    transient: &'a Option<Analyzed>,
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

    /// AC-MB.1.1: `RequestedTypes` encodes `Parse` parameter lists inline with zero extra heap
    /// charge when `types.len() <= 64` and every OID is `0` or matches resolved `params`,
    /// distinguishes `[]`, `[0]`, `[23]`, and `[20]`, preserves exact `spec_hash` parity, and
    /// falls back to `Boxed` for `UNKNOWN` (705) or `> 64` parameters.
    #[test]
    fn requested_types_inline_mask_distinguishes_all_shapes_and_boxes_overflow() {
        use super::{RequestedTypes, spec_hash};
        use amphora_pg_catalog::data::type_oid;
        let sql = "SELECT v FROM t WHERE k = $1";
        let resolved = [23u32];

        let empty = RequestedTypes::from_parse(&[], &resolved);
        let zero = RequestedTypes::from_parse(&[0], &resolved);
        let typed = RequestedTypes::from_parse(&[23], &resolved);
        let unknown = RequestedTypes::from_parse(&[type_oid::UNKNOWN], &resolved);

        assert_eq!(empty.heap_bytes(), 0);
        assert_eq!(zero.heap_bytes(), 0);
        assert_eq!(typed.heap_bytes(), 0);
        assert_eq!(unknown.heap_bytes(), std::mem::size_of::<u32>());

        assert!(empty.matches(&resolved, &[]));
        assert!(!empty.matches(&resolved, &[0]));
        assert!(!empty.matches(&resolved, &[23]));

        assert!(zero.matches(&resolved, &[0]));
        assert!(!zero.matches(&resolved, &[]));
        assert!(!zero.matches(&resolved, &[23]));

        assert!(typed.matches(&resolved, &[23]));
        assert!(!typed.matches(&resolved, &[20]));
        assert!(!typed.matches(&resolved, &[0]));
        assert!(!typed.matches(&resolved, &[]));

        assert!(unknown.matches(&resolved, &[type_oid::UNKNOWN]));
        assert!(!unknown.matches(&resolved, &[23]));

        assert_eq!(empty.spec_hash(sql, &resolved), spec_hash(sql, &[]));
        assert_eq!(zero.spec_hash(sql, &resolved), spec_hash(sql, &[0]));
        assert_eq!(typed.spec_hash(sql, &resolved), spec_hash(sql, &[23]));
        assert_eq!(
            unknown.spec_hash(sql, &resolved),
            spec_hash(sql, &[type_oid::UNKNOWN])
        );

        let wide = vec![23u32; 65];
        let boxed = RequestedTypes::from_parse(&wide, &wide);
        assert_eq!(boxed.heap_bytes(), 65 * std::mem::size_of::<u32>());
        assert!(boxed.matches(&wide, &wide));
        assert!(!boxed.matches(&wide, &wide[..64]));
        assert_eq!(boxed.spec_hash(sql, &wide), spec_hash(sql, &wide));
    }

    mod w50_2b {
        use std::sync::{Arc, Mutex};
        use std::task::{Context, Poll, Waker};

        use amphora_engine::storage::versioned::switch::DurableFence;
        use hmac::{Hmac, Mac};
        use sha2::{Digest, Sha256};

        use super::super::super::execute::{Database, Executor, SessionRole};
        use super::super::super::extended::{Message, Paired};
        use super::super::super::listener::StoredRoles;
        use super::super::super::scram;
        use super::super::super::session::{
            Config, Copy, Flow, Next, Seed, Session, Statements, TxStatus, WaitLimits, whole,
        };
        use super::super::super::wire::PgError;

        #[derive(Clone)]
        struct SharedExec(Arc<Mutex<Executor>>);

        impl Statements for SharedExec {
            fn status(&self) -> TxStatus {
                self.0.lock().unwrap().status()
            }
            fn simple_query(&mut self, sql: &str, out: &mut Vec<u8>) -> Result<Flow, PgError> {
                self.0.lock().unwrap().simple_query(sql, out)
            }
            fn poll_wait(&mut self, cx: &mut Context<'_>) -> Poll<()> {
                self.0.lock().unwrap().poll_wait(cx)
            }
            fn wait_limits(&self) -> WaitLimits {
                self.0.lock().unwrap().wait_limits()
            }
            fn check_deadlock(&mut self) -> bool {
                self.0.lock().unwrap().check_deadlock()
            }
            fn lock_timed_out(&mut self) {
                self.0.lock().unwrap().lock_timed_out();
            }
            fn resume(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
                self.0.lock().unwrap().resume(out)
            }
            fn poll_commit(&mut self, cx: &mut Context<'_>) -> Poll<()> {
                self.0.lock().unwrap().poll_commit(cx)
            }
            fn finish_commit(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
                self.0.lock().unwrap().finish_commit(out)
            }
            fn extended(
                &mut self,
                message: Message<'_>,
                out: &mut Vec<u8>,
            ) -> Result<Flow, PgError> {
                self.0.lock().unwrap().extended(message, out)
            }
            fn bind_execute(
                &mut self,
                unit: Paired<'_>,
                out: &mut Vec<u8>,
            ) -> Result<Option<Flow>, PgError> {
                self.0.lock().unwrap().bind_execute(unit, out)
            }
            fn copy(&mut self, message: Copy<'_>, out: &mut Vec<u8>) -> Result<Flow, PgError> {
                self.0.lock().unwrap().copy(message, out)
            }
            fn flush(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
                self.0.lock().unwrap().flush(out)
            }
            fn sync(&mut self, out: &mut Vec<u8>) -> Result<Flow, PgError> {
                self.0.lock().unwrap().sync(out)
            }
            fn refuse(&mut self, error: &PgError, out: &mut Vec<u8>) -> Result<(), PgError> {
                self.0.lock().unwrap().refuse(error, out)
            }
            fn mark(&self) -> DurableFence {
                self.0.lock().unwrap().mark()
            }
            fn fence(&self, mark: DurableFence) -> Option<DurableFence> {
                self.0.lock().unwrap().fence(mark)
            }
            fn durable(&self) -> DurableFence {
                self.0.lock().unwrap().durable()
            }
            fn poll_durable(
                &mut self,
                fence: DurableFence,
                cx: &mut Context<'_>,
            ) -> Poll<Result<(), PgError>> {
                self.0.lock().unwrap().poll_durable(fence, cx)
            }
            fn park(&mut self) {
                self.0.lock().unwrap().park();
            }
        }

        const TEST_PW: &str = "pencil";
        const TEST_SALT: &[u8] = b"0123456789abcdef";

        fn hmac_sha256(key: &[u8], data: &[u8]) -> [u8; 32] {
            let mut mac = Hmac::<Sha256>::new_from_slice(key).unwrap();
            mac.update(data);
            mac.finalize().into_bytes().into()
        }

        fn salted_pw(salt: &[u8], iterations: u32) -> [u8; 32] {
            let mut block = salt.to_vec();
            block.extend_from_slice(&1u32.to_be_bytes());
            let mut u = hmac_sha256(TEST_PW.as_bytes(), &block);
            let mut out = u;
            for _ in 1..iterations {
                u = hmac_sha256(TEST_PW.as_bytes(), &u);
                for (o, x) in out.iter_mut().zip(u) {
                    *o ^= x;
                }
            }
            out
        }

        fn test_roles() -> StoredRoles {
            let salted = salted_pw(TEST_SALT, scram::DEFAULT_ITERATIONS);
            let stored_key: [u8; 32] = Sha256::digest(hmac_sha256(&salted, b"Client Key")).into();
            let server_key = hmac_sha256(&salted, b"Server Key");
            let line = format!(
                "ada SCRAM-SHA-256${}:{}${}:{} superuser\n",
                scram::DEFAULT_ITERATIONS,
                scram::base64_encode(TEST_SALT),
                scram::base64_encode(&stored_key),
                scram::base64_encode(&server_key),
            );
            StoredRoles::parse(&line).unwrap()
        }

        fn msg(tag: u8, body: &[u8]) -> Vec<u8> {
            let mut out = Vec::with_capacity(5 + body.len());
            out.push(tag);
            out.extend_from_slice(&i32::try_from(body.len() + 4).unwrap().to_be_bytes());
            out.extend_from_slice(body);
            out
        }

        fn cstr(out: &mut Vec<u8>, s: &str) {
            out.extend_from_slice(s.as_bytes());
            out.push(0);
        }

        fn parse_msg(name: &str, sql: &str, types: &[u32]) -> Vec<u8> {
            let mut body = Vec::new();
            cstr(&mut body, name);
            cstr(&mut body, sql);
            body.extend_from_slice(&i16::try_from(types.len()).unwrap().to_be_bytes());
            for &t in types {
                body.extend_from_slice(&t.to_be_bytes());
            }
            msg(b'P', &body)
        }

        fn bind_msg(
            portal: &str,
            stmt: &str,
            param_fmts: &[i16],
            params: &[Option<&[u8]>],
            res_fmts: &[i16],
        ) -> Vec<u8> {
            let mut body = Vec::new();
            cstr(&mut body, portal);
            cstr(&mut body, stmt);
            body.extend_from_slice(&i16::try_from(param_fmts.len()).unwrap().to_be_bytes());
            for &f in param_fmts {
                body.extend_from_slice(&f.to_be_bytes());
            }
            body.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
            for p in params {
                match p {
                    None => body.extend_from_slice(&(-1i32).to_be_bytes()),
                    Some(bytes) => {
                        body.extend_from_slice(&i32::try_from(bytes.len()).unwrap().to_be_bytes());
                        body.extend_from_slice(bytes);
                    }
                }
            }
            body.extend_from_slice(&i16::try_from(res_fmts.len()).unwrap().to_be_bytes());
            for &f in res_fmts {
                body.extend_from_slice(&f.to_be_bytes());
            }
            msg(b'B', &body)
        }

        fn describe_portal_msg(portal: &str) -> Vec<u8> {
            let mut body = vec![b'P'];
            cstr(&mut body, portal);
            msg(b'D', &body)
        }

        fn exec_msg(portal: &str, max_rows: i32) -> Vec<u8> {
            let mut body = Vec::new();
            cstr(&mut body, portal);
            body.extend_from_slice(&max_rows.to_be_bytes());
            msg(b'E', &body)
        }

        fn flush_msg() -> Vec<u8> {
            msg(b'H', b"")
        }

        fn sync_msg() -> Vec<u8> {
            msg(b'S', b"")
        }

        fn query_msg(sql: &str) -> Vec<u8> {
            let mut body = Vec::new();
            cstr(&mut body, sql);
            msg(b'Q', &body)
        }

        fn open_session(db: &Database, pid: i32) -> (Session, SharedExec, StoredRoles) {
            let roles = test_roles();
            let exec = db
                .session(
                    SessionRole {
                        name: "ada",
                        superuser: true,
                    },
                    "UTC",
                    pid,
                )
                .unwrap();
            let shared = SharedExec(Arc::new(Mutex::new(exec)));
            let for_open = shared.clone();
            let mut session = Session::new(
                Config {
                    tls: None,
                    time_zone: "UTC".to_owned(),
                    mock_nonce: [7u8; 32],
                },
                Seed {
                    process_id: pid,
                    cancel_key: [9u8; 32],
                    scram_nonce: [11u8; scram::RAW_NONCE_LEN],
                },
            )
            .with_database(Box::new(move |_| Ok(Box::new(for_open))));

            let mut startup_body = 0x0003_0000u32.to_be_bytes().to_vec();
            startup_body.extend_from_slice(b"user\0ada\0database\0ada\0\0");
            let mut startup = u32::try_from(startup_body.len() + 4)
                .unwrap()
                .to_be_bytes()
                .to_vec();
            startup.extend_from_slice(&startup_body);
            let mut out = Vec::new();
            let step = session.step(&startup, &roles, &mut out).unwrap();
            assert_eq!(step.consumed, startup.len());

            let client_first_bare = "n=,r=rOprNGfwEbeRWgbNEkqO";
            let data = format!("n,,{client_first_bare}");
            let mut initial = scram::MECHANISM.as_bytes().to_vec();
            initial.push(0);
            initial.extend_from_slice(&i32::try_from(data.len()).unwrap().to_be_bytes());
            initial.extend_from_slice(data.as_bytes());
            let sasl_init = msg(b'p', &initial);
            out.clear();
            let step = session.step(&sasl_init, &roles, &mut out).unwrap();
            assert_eq!(step.consumed, sasl_init.len());
            let (tag, body, _) = backend_frame(&out).unwrap();
            assert_eq!(tag, b'R');
            let server_first = String::from_utf8(body[4..].to_vec()).unwrap();
            let attr = |name: &str| {
                server_first
                    .split(',')
                    .find_map(|a| a.strip_prefix(name))
                    .unwrap()
                    .to_owned()
            };
            let salted = salted_pw(
                &scram::base64_decode(attr("s=").as_bytes()).unwrap(),
                attr("i=").parse().unwrap(),
            );
            let client_key = hmac_sha256(&salted, b"Client Key");
            let stored_key: [u8; 32] = Sha256::digest(client_key).into();
            let without_proof = format!("c=biws,r={}", attr("r="));
            let auth_message = format!("{client_first_bare},{server_first},{without_proof}");
            let signature = hmac_sha256(&stored_key, auth_message.as_bytes());
            let proof: Vec<u8> = client_key
                .iter()
                .zip(signature)
                .map(|(k, s)| k ^ s)
                .collect();
            let sasl_final = msg(
                b'p',
                format!("{without_proof},p={}", scram::base64_encode(&proof)).as_bytes(),
            );
            out.clear();
            let step = session.step(&sasl_final, &roles, &mut out).unwrap();
            assert_eq!(step.consumed, sasl_final.len());
            assert!(wire_frames(&out).iter().any(|(t, _)| *t == b'Z'));
            (session, shared, roles)
        }

        fn open_test_db(name: &str) -> (tempfile::TempDir, Database) {
            let dir = tempfile::tempdir().unwrap();
            let path = dir.path().join(name);
            let db = Database::open(
                path.to_str().unwrap(),
                amphora_engine::storage::versioned::memory::machine(),
            )
            .unwrap();
            (dir, db)
        }

        fn step_buffered(session: &mut Session, roles: &StoredRoles, input: &[u8]) -> Vec<u8> {
            let mut out = Vec::new();
            let mut at = 0;
            while at < input.len() {
                let step = session.step(&input[at..], roles, &mut out).unwrap();
                assert!(step.consumed > 0, "stalled at {at}: {:?}", step.next);
                at += step.consumed;
                assert!(
                    matches!(step.next, Next::Continue | Next::Flush),
                    "unexpected {:?}",
                    step.next
                );
            }
            out
        }

        fn step_serial(session: &mut Session, roles: &StoredRoles, input: &[u8]) -> Vec<u8> {
            let mut out = Vec::new();
            let mut at = 0;
            while at < input.len() {
                let (_, _, len) = whole(&input[at..]).expect("complete frame");
                let step = session.step(&input[at..at + len], roles, &mut out).unwrap();
                assert_eq!(step.consumed, len);
                at += len;
                assert!(
                    matches!(step.next, Next::Continue | Next::Flush),
                    "unexpected serial {:?}",
                    step.next
                );
            }
            out
        }

        fn backend_frame(bytes: &[u8]) -> Option<(u8, &[u8], usize)> {
            let tag = *bytes.first()?;
            let len_word = i32::from_be_bytes(bytes.get(1..5)?.try_into().ok()?);
            let total = usize::try_from(len_word).ok()?.checked_add(1)?;
            let body = bytes.get(5..total)?;
            Some((tag, body, total))
        }

        fn wire_frames(mut bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
            let mut out = Vec::new();
            while !bytes.is_empty() {
                let (tag, body, len) = backend_frame(bytes).expect("valid backend wire frame");
                out.push((tag, body.to_vec()));
                bytes = &bytes[len..];
            }
            out
        }

        fn error_sqlstates(bytes: &[u8]) -> Vec<String> {
            wire_frames(bytes)
                .into_iter()
                .filter(|(t, _)| *t == b'E')
                .filter_map(|(_, body)| {
                    let mut rest = body.as_slice();
                    while let Some((&code, after)) = rest.split_first() {
                        if code == 0 {
                            break;
                        }
                        let end = after.iter().position(|&b| b == 0)?;
                        if code == b'C' {
                            return Some(String::from_utf8_lossy(&after[..end]).into_owned());
                        }
                        rest = &after[end + 1..];
                    }
                    None
                })
                .collect()
        }

        fn select_i32(session: &mut Session, roles: &StoredRoles, sql: &str) -> i32 {
            let out = step_buffered(session, roles, &query_msg(sql));
            for (tag, body) in wire_frames(&out) {
                if tag == b'D' {
                    let len = usize::try_from(i32::from_be_bytes(body[2..6].try_into().unwrap()))
                        .unwrap();
                    return std::str::from_utf8(&body[6..6 + len])
                        .unwrap()
                        .parse()
                        .unwrap();
                }
            }
            panic!("no DataRow for {sql}: {:?}", wire_frames(&out));
        }

        fn exec_setup(db: &Database, stmts: &[&str]) {
            let conn = db.connect().unwrap();
            for sql in stmts {
                conn.execute(*sql).unwrap();
            }
        }

        /// W50-2b Test 1: Unsynced `try_bind_paired_select_single_fast` runs under `READ COMMITTED`
        /// (including unnamed portal retention/reuse when `!portal_ends` and `Block::Started`
        /// rollback on subsequent error), and strictly bails out under `REPEATABLE READ` /
        /// `SERIALIZABLE`.
        #[test]
        fn w50_2b_unsynced_single_fast_rc_vs_rr_ser_portal_reuse_and_rollback() {
            let (_dir_p, db_p) = open_test_db("sf_pipe.db");
            let (_dir_o, db_o) = open_test_db("sf_oracle.db");
            let setup = [
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INT CHECK (v >= 0))",
                "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30)",
            ];
            exec_setup(&db_p, &setup);
            exec_setup(&db_o, &setup);
            let (mut pipe, pipe_ex, roles) = open_session(&db_p, 1);
            let (mut oracle, oracle_ex, _) = open_session(&db_o, 2);

            // Prepare two distinct point-SELECTs so AMAC batch cannot combine them, forcing
            // single-op dispatch on unsynced frames, plus an UPDATE to test Block::Started rollback.
            let prep = [
                parse_msg("s1", "SELECT v FROM t WHERE id = $1", &[23]),
                parse_msg("s2", "SELECT v FROM t WHERE id = $1", &[23]),
                parse_msg("u", "UPDATE t SET v = $1 WHERE id = $2", &[23, 23]),
                bind_msg("", "s1", &[0], &[Some(b"1")], &[0]),
                exec_msg("", 0),
                sync_msg(),
                bind_msg("", "s2", &[0], &[Some(b"2")], &[0]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let prep_p = step_buffered(&mut pipe, &roles, &prep);
            let prep_o = step_serial(&mut oracle, &roles, &prep);
            assert_eq!(error_sqlstates(&prep_p), Vec::<String>::new());
            assert_eq!(prep_p, prep_o);

            // 1. READ COMMITTED unsynced alternating single_fast + Flush (so !portal_ends on s2),
            //    leaving a retained completed unnamed portal in Block::Started.
            let before = pipe_ex.0.lock().unwrap().single_fast_unsynced_ops();
            let rc_burst = [
                bind_msg("", "s1", &[0], &[Some(b"1")], &[0]),
                exec_msg("", 0),
                bind_msg("", "s2", &[0], &[Some(b"2")], &[0]),
                exec_msg("", 0),
                flush_msg(),
            ]
            .concat();
            let out_p1 = step_buffered(&mut pipe, &roles, &rc_burst);
            let out_o1 = step_serial(&mut oracle, &roles, &rc_burst);
            assert_eq!(out_p1, out_o1, "unsynced RC single_fast must match oracle");
            assert!(
                !wire_frames(&out_p1).iter().any(|(t, _)| *t == b'Z'),
                "unsynced single_fast must not emit ReadyForQuery"
            );
            let after1 = pipe_ex.0.lock().unwrap().single_fast_unsynced_ops();
            assert!(
                after1 >= before + 2,
                "expected >= 2 unsynced single_fast ops under READ COMMITTED, got {}",
                after1 - before
            );

            // Reuse the unnamed completed portal in Block::Started via another unsynced
            // single_fast + Flush, then verify retained portal observability (Describe + Execute
            // at EOF) + Sync matches the serial oracle byte-for-byte.
            let portal_reuse_unsynced = [
                bind_msg("", "s1", &[0], &[Some(b"3")], &[0]),
                exec_msg("", 0),
                flush_msg(),
            ]
            .concat();
            let out_p2a = step_buffered(&mut pipe, &roles, &portal_reuse_unsynced);
            let out_o2a = step_serial(&mut oracle, &roles, &portal_reuse_unsynced);
            assert_eq!(
                out_p2a, out_o2a,
                "unsynced single_fast reusing completed unnamed portal must match oracle"
            );
            let after2 = pipe_ex.0.lock().unwrap().single_fast_unsynced_ops();
            assert!(
                after2 > after1,
                "unsynced single_fast should reuse unnamed completed portal in Block::Started"
            );

            let portal_describe_and_sync =
                [describe_portal_msg(""), exec_msg("", 0), sync_msg()].concat();
            let out_p2b = step_buffered(&mut pipe, &roles, &portal_describe_and_sync);
            let out_o2b = step_serial(&mut oracle, &roles, &portal_describe_and_sync);
            assert_eq!(
                out_p2b, out_o2b,
                "retained unnamed portal Describe/Execute/Sync must match oracle"
            );

            // 2. Unsynced single_fast transitions Block::None -> Block::Started (pipelining=true,
            //    queried=true): subsequent UPDATE + failing UPDATE rolls back the UPDATE on Sync.
            let rollback_burst = [
                bind_msg("", "s1", &[0], &[Some(b"1")], &[0]),
                exec_msg("", 0),
                bind_msg("", "u", &[0], &[Some(b"99"), Some(b"1")], &[]),
                exec_msg("", 0),
                bind_msg("", "u", &[0], &[Some(b"-5"), Some(b"2")], &[]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let out_p3 = step_buffered(&mut pipe, &roles, &rollback_burst);
            let out_o3 = step_serial(&mut oracle, &roles, &rollback_burst);
            assert_eq!(
                out_p3, out_o3,
                "Block::Started rollback wire must match oracle"
            );
            assert_eq!(error_sqlstates(&out_p3), vec!["23514"]);
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 1"),
                10,
                "preceding UPDATE in Block::Started pipeline must roll back on subsequent error"
            );

            // 3. REPEATABLE READ and SERIALIZABLE MUST strictly bail out of unsynced single_fast.
            for iso in ["repeatable read", "serializable"] {
                let set_iso = query_msg(&format!("SET default_transaction_isolation = '{iso}'"));
                assert_eq!(
                    step_buffered(&mut pipe, &roles, &set_iso),
                    step_serial(&mut oracle, &roles, &set_iso)
                );
                let before_iso = pipe_ex.0.lock().unwrap().single_fast_unsynced_ops();
                let burst = [
                    bind_msg("", "s1", &[0], &[Some(b"1")], &[0]),
                    exec_msg("", 0),
                    bind_msg("", "s2", &[0], &[Some(b"2")], &[0]),
                    exec_msg("", 0),
                    sync_msg(),
                ]
                .concat();
                let out_p = step_buffered(&mut pipe, &roles, &burst);
                let out_o = step_serial(&mut oracle, &roles, &burst);
                assert_eq!(out_p, out_o, "wire parity under {iso}");
                assert_eq!(
                    pipe_ex.0.lock().unwrap().single_fast_unsynced_ops(),
                    before_iso,
                    "unsynced single_fast MUST bail out under {iso}"
                );
            }
            assert_eq!(oracle_ex.0.lock().unwrap().single_fast_unsynced_ops(), 0);
        }

        /// W50-2b Test 2: Mode A (64-op `\startpipeline` `UPDATE`/`DELETE`) + Mode B (per-op `Sync`)
        /// byte-identical wire parity, plus concurrent commit visibility between op 1 and op 2
        /// under `READ COMMITTED` vs snapshot stability under `REPEATABLE READ`.
        #[test]
        fn w50_2b_dml_batch_mode_a_and_mode_b_parity_and_rc_visibility() {
            let (_dir_p, db_p) = open_test_db("dml_ab_pipe.db");
            let (_dir_o, db_o) = open_test_db("dml_ab_oracle.db");
            for db in [&db_p, &db_o] {
                let conn = db.connect().unwrap();
                conn.execute("CREATE TABLE t (id INTEGER PRIMARY KEY, v INT)")
                    .unwrap();
                for i in 1..=128i32 {
                    conn.execute(format!("INSERT INTO t VALUES ({i}, {})", i * 10))
                        .unwrap();
                }
            }
            let (mut pipe, pipe_ex, roles) = open_session(&db_p, 1);
            let (mut oracle, oracle_ex, _) = open_session(&db_o, 2);

            let prep = [
                parse_msg("upd", "UPDATE t SET v = v + $1 WHERE id = $2", &[23, 23]),
                parse_msg("del", "DELETE FROM t WHERE id = $1", &[23]),
                sync_msg(),
            ]
            .concat();
            let prep_p = step_buffered(&mut pipe, &roles, &prep);
            let prep_o = step_serial(&mut oracle, &roles, &prep);
            assert_eq!(error_sqlstates(&prep_p), Vec::<String>::new());
            assert_eq!(prep_p, prep_o);

            // Mode A: 64-op unsynced UPDATE pipeline + trailing Sync (mixed text/binary params & Describe).
            let mut mode_a_upd = Vec::new();
            for i in 1..=64i32 {
                if i % 2 == 0 {
                    let delta = i.to_be_bytes();
                    let id = i.to_be_bytes();
                    mode_a_upd.extend_from_slice(&bind_msg(
                        "",
                        "upd",
                        &[1, 1],
                        &[Some(&delta), Some(&id)],
                        &[],
                    ));
                    mode_a_upd.extend_from_slice(&describe_portal_msg(""));
                } else {
                    let delta = i.to_string();
                    let id = i.to_string();
                    mode_a_upd.extend_from_slice(&bind_msg(
                        "",
                        "upd",
                        &[0],
                        &[Some(delta.as_bytes()), Some(id.as_bytes())],
                        &[],
                    ));
                }
                mode_a_upd.extend_from_slice(&exec_msg("", 0));
            }
            mode_a_upd.extend_from_slice(&sync_msg());
            let b0 = pipe_ex.0.lock().unwrap().dml_batches();
            let o0 = pipe_ex.0.lock().unwrap().dml_batch_ops();
            let out_p = step_buffered(&mut pipe, &roles, &mode_a_upd);
            let out_o = step_serial(&mut oracle, &roles, &mode_a_upd);
            assert_eq!(out_p, out_o, "Mode A 64-op UPDATE wire must match oracle");
            assert!(pipe_ex.0.lock().unwrap().dml_batches() > b0);
            assert_eq!(pipe_ex.0.lock().unwrap().dml_batch_ops() - o0, 64);

            // Mode A: 64-op unsynced DELETE pipeline + trailing Sync.
            let mut mode_a_del = Vec::new();
            for i in 65..=128i32 {
                let id = i.to_string();
                mode_a_del.extend_from_slice(&bind_msg(
                    "",
                    "del",
                    &[0],
                    &[Some(id.as_bytes())],
                    &[],
                ));
                mode_a_del.extend_from_slice(&exec_msg("", 0));
            }
            mode_a_del.extend_from_slice(&sync_msg());
            let b1 = pipe_ex.0.lock().unwrap().dml_batches();
            let o1 = pipe_ex.0.lock().unwrap().dml_batch_ops();
            assert_eq!(
                step_buffered(&mut pipe, &roles, &mode_a_del),
                step_serial(&mut oracle, &roles, &mode_a_del),
                "Mode A 64-op DELETE wire must match oracle"
            );
            assert!(pipe_ex.0.lock().unwrap().dml_batches() > b1);
            assert_eq!(pipe_ex.0.lock().unwrap().dml_batch_ops() - o1, 64);

            // Mode B: 64-op per-op Sync autocommit UPDATE batch.
            let mut mode_b_upd = Vec::new();
            for i in 1..=64i32 {
                let delta = 5i32.to_string();
                let id = i.to_string();
                mode_b_upd.extend_from_slice(&bind_msg(
                    "",
                    "upd",
                    &[0],
                    &[Some(delta.as_bytes()), Some(id.as_bytes())],
                    &[],
                ));
                mode_b_upd.extend_from_slice(&exec_msg("", 0));
                mode_b_upd.extend_from_slice(&sync_msg());
            }
            let b2 = pipe_ex.0.lock().unwrap().dml_batches();
            let o2 = pipe_ex.0.lock().unwrap().dml_batch_ops();
            let out_mb_p = step_buffered(&mut pipe, &roles, &mode_b_upd);
            let out_mb_o = step_serial(&mut oracle, &roles, &mode_b_upd);
            assert_eq!(
                out_mb_p, out_mb_o,
                "Mode B 64-op per-op Sync UPDATE wire must match oracle"
            );
            assert!(pipe_ex.0.lock().unwrap().dml_batches() > b2);
            assert_eq!(pipe_ex.0.lock().unwrap().dml_batch_ops() - o2, 64);
            assert_eq!(oracle_ex.0.lock().unwrap().dml_batches(), 0);
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 64"),
                64 * 10 + 64 + 5
            );
            assert_eq!(select_i32(&mut pipe, &roles, "SELECT count(*) FROM t"), 64);

            // Concurrent commit visibility under READ COMMITTED inside an already-open explicit
            // transaction (Mode A MUST renew snapshot per op, NOT reuse a stale snapshot!):
            let (mut other, _, _) = open_session(&db_p, 3);
            step_buffered(
                &mut pipe,
                &roles,
                &[
                    parse_msg(
                        "upd_if",
                        "UPDATE t SET v = v + 1 WHERE id = $1 AND v = $2",
                        &[23, 23],
                    ),
                    sync_msg(),
                ]
                .concat(),
            );
            // Open explicit RC transaction on `pipe` and pin snapshot via SELECT before `other` writes.
            step_buffered(&mut pipe, &roles, &query_msg("BEGIN"));
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 2"),
                2 * 10 + 2 + 5
            );
            // Concurrent writer commits `v = 777` on id=2 and `v = 888` on id=3.
            step_buffered(
                &mut other,
                &roles,
                &query_msg("UPDATE t SET v = 777 WHERE id = 2; UPDATE t SET v = 888 WHERE id = 3;"),
            );
            let b3 = pipe_ex.0.lock().unwrap().dml_batches();
            let vis_burst = [
                bind_msg("", "upd_if", &[0], &[Some(b"2"), Some(b"777")], &[]),
                exec_msg("", 0),
                bind_msg("", "upd_if", &[0], &[Some(b"3"), Some(b"888")], &[]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let vis_out = step_buffered(&mut pipe, &roles, &vis_burst);
            assert!(pipe_ex.0.lock().unwrap().dml_batches() > b3);
            let complete_tags: Vec<String> = wire_frames(&vis_out)
                .into_iter()
                .filter(|(t, _)| *t == b'C')
                .map(|(_, b)| String::from_utf8_lossy(&b[..b.len().saturating_sub(1)]).into_owned())
                .collect();
            assert_eq!(
                complete_tags,
                vec!["UPDATE 1", "UPDATE 1"],
                "Mode A under READ COMMITTED must renew snapshot and see concurrent commits"
            );
            step_buffered(&mut pipe, &roles, &query_msg("COMMIT"));
            assert_eq!(
                select_i32(&mut other, &roles, "SELECT v FROM t WHERE id = 2"),
                778
            );
            assert_eq!(
                select_i32(&mut other, &roles, "SELECT v FROM t WHERE id = 3"),
                889
            );
        }

        /// W50-2b Test 3: Mode B mid-batch constraint/overflow error returns
        /// `ErrorResponse + ReadyForQuery('I')` and executes op `k+1` cleanly (proving
        /// `skip_to_sync` is NOT poisoned).
        #[test]
        fn w50_2b_dml_batch_mode_b_mid_batch_error_does_not_poison_skip_to_sync() {
            let (_dir_p, db_p) = open_test_db("mb_err_pipe.db");
            let (_dir_o, db_o) = open_test_db("mb_err_oracle.db");
            let setup = [
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INT CHECK (v >= 0))",
                "INSERT INTO t VALUES (1, 10), (2, 10), (3, 10), (4, 10)",
            ];
            exec_setup(&db_p, &setup);
            exec_setup(&db_o, &setup);
            let (mut pipe, pipe_ex, roles) = open_session(&db_p, 1);
            let (mut oracle, _, _) = open_session(&db_o, 2);

            let prep = [
                parse_msg("u", "UPDATE t SET v = v + $1 WHERE id = $2", &[23, 23]),
                sync_msg(),
            ]
            .concat();
            let prep_p = step_buffered(&mut pipe, &roles, &prep);
            let prep_o = step_serial(&mut oracle, &roles, &prep);
            assert_eq!(error_sqlstates(&prep_p), Vec::<String>::new());
            assert_eq!(prep_p, prep_o);

            // 1. Mid-batch CHECK constraint violation (23514) at op 1, followed by valid ops 2 & 3.
            let b0 = pipe_ex.0.lock().unwrap().dml_batches();
            let check_burst = [
                bind_msg("", "u", &[0], &[Some(b"5"), Some(b"1")], &[]),
                exec_msg("", 0),
                sync_msg(),
                bind_msg("", "u", &[0], &[Some(b"-50"), Some(b"2")], &[]),
                exec_msg("", 0),
                sync_msg(),
                bind_msg("", "u", &[0], &[Some(b"7"), Some(b"3")], &[]),
                exec_msg("", 0),
                sync_msg(),
                bind_msg("", "u", &[0], &[Some(b"9"), Some(b"4")], &[]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let out_p = step_buffered(&mut pipe, &roles, &check_burst);
            let out_o = step_serial(&mut oracle, &roles, &check_burst);
            assert_eq!(
                out_p, out_o,
                "Mode B mid-batch CHECK error wire must match serial oracle"
            );
            assert!(pipe_ex.0.lock().unwrap().dml_batches() > b0);
            assert_eq!(error_sqlstates(&out_p), vec!["23514"]);
            assert_eq!(
                wire_frames(&out_p)
                    .iter()
                    .filter(|(t, b)| *t == b'Z' && b.as_slice() == b"I")
                    .count(),
                4,
                "every per-op Sync must emit ReadyForQuery('I')"
            );
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 1"),
                15
            );
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 2"),
                10
            );
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 3"),
                17
            );
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 4"),
                19
            );

            // 2. Mid-batch wire INT4 overflow error (22003) at Bind time on op 1, followed by valid op 2.
            let b1 = pipe_ex.0.lock().unwrap().dml_batches();
            let ovf_burst = [
                bind_msg("", "u", &[0], &[Some(b"1"), Some(b"1")], &[]),
                exec_msg("", 0),
                sync_msg(),
                bind_msg("", "u", &[0], &[Some(b"9999999999999"), Some(b"2")], &[]),
                exec_msg("", 0),
                sync_msg(),
                bind_msg("", "u", &[0], &[Some(b"2"), Some(b"3")], &[]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let out_p2 = step_buffered(&mut pipe, &roles, &ovf_burst);
            let out_o2 = step_serial(&mut oracle, &roles, &ovf_burst);
            assert_eq!(
                out_p2, out_o2,
                "Mode B mid-batch INT4 bind overflow wire must match serial oracle"
            );
            assert!(pipe_ex.0.lock().unwrap().dml_batches() > b1);
            assert_eq!(error_sqlstates(&out_p2), vec!["22003"]);
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 1"),
                16
            );
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 3"),
                19
            );
        }

        /// W50-2b Test 4: Mode A mid-batch constraint error rolls back ops `1..k-1` and skips
        /// strictly to `Sync`; `Block::Explicit` transitions to `Block::Failed` (`25P02`).
        #[test]
        fn w50_2b_dml_batch_mode_a_mid_batch_error_rollback_and_explicit_25p02() {
            let (_dir_p, db_p) = open_test_db("ma_err_pipe.db");
            let (_dir_o, db_o) = open_test_db("ma_err_oracle.db");
            let setup = [
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INT CHECK (v >= 0))",
                "INSERT INTO t VALUES (1, 10), (2, 10), (3, 10), (4, 10)",
            ];
            exec_setup(&db_p, &setup);
            exec_setup(&db_o, &setup);
            let (mut pipe, pipe_ex, roles) = open_session(&db_p, 1);
            let (mut oracle, _, _) = open_session(&db_o, 2);

            let prep = [
                parse_msg("u", "UPDATE t SET v = v + $1 WHERE id = $2", &[23, 23]),
                sync_msg(),
            ]
            .concat();
            let prep_p = step_buffered(&mut pipe, &roles, &prep);
            let prep_o = step_serial(&mut oracle, &roles, &prep);
            assert_eq!(error_sqlstates(&prep_p), Vec::<String>::new());
            assert_eq!(prep_p, prep_o);

            // 1. Implicit pipeline (Block::None): op 0 & op 1 succeed, op 2 fails CHECK (23514),
            //    op 3 is skipped to Sync, ops 0..1 are rolled back, op 4 AFTER Sync commits!
            let b0 = pipe_ex.0.lock().unwrap().dml_batches();
            let imp_burst = [
                bind_msg("", "u", &[0], &[Some(b"5"), Some(b"1")], &[]),
                exec_msg("", 0),
                bind_msg("", "u", &[0], &[Some(b"6"), Some(b"2")], &[]),
                exec_msg("", 0),
                bind_msg("", "u", &[0], &[Some(b"-99"), Some(b"3")], &[]),
                exec_msg("", 0),
                bind_msg("", "u", &[0], &[Some(b"7"), Some(b"4")], &[]),
                exec_msg("", 0),
                sync_msg(),
                bind_msg("", "u", &[0], &[Some(b"3"), Some(b"4")], &[]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let out_p = step_buffered(&mut pipe, &roles, &imp_burst);
            let out_o = step_serial(&mut oracle, &roles, &imp_burst);
            assert_eq!(
                out_p, out_o,
                "Mode A implicit mid-batch error must match oracle"
            );
            assert!(pipe_ex.0.lock().unwrap().dml_batches() > b0);
            assert_eq!(error_sqlstates(&out_p), vec!["23514"]);
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 1"),
                10
            );
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 2"),
                10
            );
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 3"),
                10
            );
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 4"),
                13
            );

            // 2. Explicit transaction (Block::Explicit): op 1 fails CHECK -> transitions to
            //    Block::Failed, skips op 2 to Sync (ReadyForQuery('E')), then subsequent op gets
            //    25P02 until ROLLBACK.
            assert_eq!(
                step_buffered(&mut pipe, &roles, &query_msg("BEGIN")),
                step_serial(&mut oracle, &roles, &query_msg("BEGIN"))
            );
            let b1 = pipe_ex.0.lock().unwrap().dml_batches();
            let exp_burst = [
                bind_msg("", "u", &[0], &[Some(b"4"), Some(b"1")], &[]),
                exec_msg("", 0),
                bind_msg("", "u", &[0], &[Some(b"-99"), Some(b"2")], &[]),
                exec_msg("", 0),
                bind_msg("", "u", &[0], &[Some(b"8"), Some(b"3")], &[]),
                exec_msg("", 0),
                sync_msg(),
                bind_msg("", "u", &[0], &[Some(b"1"), Some(b"1")], &[]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let out_e_p = step_buffered(&mut pipe, &roles, &exp_burst);
            let out_e_o = step_serial(&mut oracle, &roles, &exp_burst);
            assert_eq!(
                out_e_p, out_e_o,
                "Mode A explicit mid-batch error + 25P02 must match oracle"
            );
            assert!(pipe_ex.0.lock().unwrap().dml_batches() > b1);
            assert_eq!(error_sqlstates(&out_e_p), vec!["23514", "25P02"]);
            assert!(
                wire_frames(&out_e_p)
                    .iter()
                    .any(|(t, b)| *t == b'Z' && b.as_slice() == b"E"),
                "failed explicit transaction must report ReadyForQuery('E')"
            );
            assert_eq!(
                step_buffered(&mut pipe, &roles, &query_msg("ROLLBACK")),
                step_serial(&mut oracle, &roles, &query_msg("ROLLBACK"))
            );
            assert_eq!(
                select_i32(&mut pipe, &roles, "SELECT v FROM t WHERE id = 1"),
                10
            );
        }

        /// W50-2b Test 5: Mid-batch `RowTaken` lock wait, EPQ, and `40P01` deadlock resume with
        /// zero double-applied ops and zero duplicate `BindComplete`.
        #[test]
        fn w50_2b_dml_batch_mid_batch_row_taken_epq_and_deadlock_40p01() {
            let (_dir, db) = open_test_db("dml_lock_epq_40p01.db");
            exec_setup(
                &db,
                &[
                    "CREATE TABLE t (id INTEGER PRIMARY KEY, v INT)",
                    "INSERT INTO t VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
                ],
            );
            let (mut sess_a, exec_a, roles) = open_session(&db, 101);
            let (mut sess_b, _, _) = open_session(&db, 102);

            let prep = [
                parse_msg("u", "UPDATE t SET v = v + $1 WHERE id = $2", &[23, 23]),
                parse_msg("set_v", "UPDATE t SET v = $1 WHERE id = $2", &[23, 23]),
                parse_msg("ins_d", "INSERT INTO t (id, v) VALUES ($1, $2)", &[23, 23]),
                sync_msg(),
            ]
            .concat();
            let prep_out = step_buffered(&mut sess_a, &roles, &prep);
            assert_eq!(error_sqlstates(&prep_out), Vec::<String>::new());

            let mut cx = Context::from_waker(Waker::noop());

            // Part A: Mode A mid-batch lock wait + EPQ resume (zero double-apply, zero dup BindComplete).
            step_buffered(
                &mut sess_b,
                &roles,
                &query_msg("BEGIN; UPDATE t SET v = v + 50 WHERE id = 2;"),
            );
            let batch_a = [
                bind_msg("", "u", &[0], &[Some(b"1"), Some(b"1")], &[]),
                exec_msg("", 0),
                bind_msg("", "u", &[0], &[Some(b"1"), Some(b"2")], &[]),
                exec_msg("", 0),
                bind_msg("", "u", &[0], &[Some(b"1"), Some(b"3")], &[]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let ba0 = exec_a.0.lock().unwrap().dml_batches();
            let mut out_a = Vec::new();
            let step1 = sess_a.step(&batch_a, &roles, &mut out_a).unwrap();
            assert_eq!(
                step1.next,
                Next::Wait,
                "op 1 must suspend waiting on sess_b"
            );
            assert!(exec_a.0.lock().unwrap().dml_batches() > ba0);
            assert!(matches!(sess_a.poll_wait(&mut cx), Poll::Pending));

            // Session B commits (+50 on id=2 -> 70), waking Session A.
            step_buffered(&mut sess_b, &roles, &query_msg("COMMIT"));
            assert!(matches!(sess_a.poll_wait(&mut cx), Poll::Ready(())));
            let res = sess_a.resume(&mut out_a).unwrap();
            assert_eq!(res.next, Next::Continue);
            let rem = step_buffered(&mut sess_a, &roles, &batch_a[step1.consumed..]);
            out_a.extend_from_slice(&rem);

            let frames_a = wire_frames(&out_a);
            assert_eq!(
                frames_a.iter().filter(|(t, _)| *t == b'2').count(),
                3,
                "must emit exactly 3 BindComplete (zero duplicates): {frames_a:?}"
            );
            assert_eq!(
                frames_a.iter().filter(|(t, _)| *t == b'C').count(),
                3,
                "must emit exactly 3 CommandComplete"
            );
            assert_eq!(
                frames_a.iter().filter(|(t, _)| *t == b'Z').count(),
                1,
                "must emit exactly 1 ReadyForQuery"
            );
            assert_eq!(
                select_i32(&mut sess_a, &roles, "SELECT v FROM t WHERE id = 1"),
                11
            );
            assert_eq!(
                select_i32(&mut sess_a, &roles, "SELECT v FROM t WHERE id = 2"),
                71
            );
            assert_eq!(
                select_i32(&mut sess_a, &roles, "SELECT v FROM t WHERE id = 3"),
                31
            );

            // Part B: Mode B (per-op Sync) mid-batch lock wait + resume before op k's Sync.
            // Use non-commutative assignment (`set_v`) so Doppel escrow does not bypass the row lock.
            step_buffered(
                &mut sess_b,
                &roles,
                &query_msg("BEGIN; UPDATE t SET v = 200 WHERE id = 2;"),
            );
            let batch_b = [
                bind_msg("", "set_v", &[0], &[Some(b"111"), Some(b"1")], &[]),
                exec_msg("", 0),
                sync_msg(),
                bind_msg("", "set_v", &[0], &[Some(b"222"), Some(b"2")], &[]),
                exec_msg("", 0),
                sync_msg(),
                bind_msg("", "set_v", &[0], &[Some(b"333"), Some(b"3")], &[]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let bb0 = exec_a.0.lock().unwrap().dml_batches();
            let mut out_b = Vec::new();
            let step_b1 = sess_a.step(&batch_b, &roles, &mut out_b).unwrap();
            assert_eq!(step_b1.next, Next::Wait);
            assert!(exec_a.0.lock().unwrap().dml_batches() > bb0);
            // Op 0 already committed before op 1 suspended!
            assert_eq!(
                select_i32(&mut sess_b, &roles, "SELECT v FROM t WHERE id = 1"),
                111
            );

            step_buffered(&mut sess_b, &roles, &query_msg("COMMIT"));
            assert!(matches!(sess_a.poll_wait(&mut cx), Poll::Ready(())));
            let res_b = sess_a.resume(&mut out_b).unwrap();
            assert_eq!(res_b.next, Next::Continue);
            let rem_b = step_buffered(&mut sess_a, &roles, &batch_b[step_b1.consumed..]);
            out_b.extend_from_slice(&rem_b);

            let frames_b = wire_frames(&out_b);
            assert_eq!(frames_b.iter().filter(|(t, _)| *t == b'2').count(), 3);
            assert_eq!(frames_b.iter().filter(|(t, _)| *t == b'C').count(), 3);
            assert_eq!(
                frames_b
                    .iter()
                    .filter(|(t, b)| *t == b'Z' && b.as_slice() == b"I")
                    .count(),
                3
            );
            assert_eq!(
                select_i32(&mut sess_a, &roles, "SELECT v FROM t WHERE id = 1"),
                111
            );
            assert_eq!(
                select_i32(&mut sess_a, &roles, "SELECT v FROM t WHERE id = 2"),
                222
            );
            assert_eq!(
                select_i32(&mut sess_a, &roles, "SELECT v FROM t WHERE id = 3"),
                333
            );

            // Part C: Mid-batch 40P01 deadlock inside Mode A explicit transaction rolls back op 0,
            //         emits 40P01 + ReadyForQuery('E'), and unblocks Session B cleanly.
            step_buffered(
                &mut sess_a,
                &roles,
                &query_msg("BEGIN; UPDATE t SET v = 500 WHERE id = 1;"),
            );
            step_buffered(
                &mut sess_b,
                &roles,
                &query_msg("BEGIN; UPDATE t SET v = 600 WHERE id = 2;"),
            );
            let dl_batch = [
                bind_msg("", "set_v", &[0], &[Some(b"444"), Some(b"4")], &[]),
                exec_msg("", 0),
                bind_msg("", "set_v", &[0], &[Some(b"777"), Some(b"2")], &[]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let mut out_dl = Vec::new();
            let step_dl = sess_a.step(&dl_batch, &roles, &mut out_dl).unwrap();
            assert_eq!(step_dl.next, Next::Wait);
            assert!(matches!(sess_a.poll_wait(&mut cx), Poll::Pending));

            // Session B now tries to lock row 1 (held by Session A) -> deadlock ring!
            let mut out_b_dl = Vec::new();
            let b_wait = sess_b
                .step(
                    &query_msg("UPDATE t SET v = 888 WHERE id = 1"),
                    &roles,
                    &mut out_b_dl,
                )
                .unwrap();
            assert_eq!(b_wait.next, Next::Wait);
            assert!(matches!(sess_b.poll_wait(&mut cx), Poll::Pending));

            assert!(sess_a.check_deadlock(), "deadlock detector must fire 40P01");
            let res_dl = sess_a.resume(&mut out_dl).unwrap();
            assert_eq!(res_dl.next, Next::Continue);
            let rem_dl = step_buffered(&mut sess_a, &roles, &dl_batch[step_dl.consumed..]);
            out_dl.extend_from_slice(&rem_dl);

            assert_eq!(error_sqlstates(&out_dl), vec!["40P01"]);
            assert_eq!(
                wire_frames(&out_dl)
                    .iter()
                    .filter(|(t, _)| *t == b'2')
                    .count(),
                2,
                "zero duplicate BindComplete on deadlock"
            );
            assert!(
                wire_frames(&out_dl)
                    .iter()
                    .any(|(t, b)| *t == b'Z' && b.as_slice() == b"E")
            );
            step_buffered(&mut sess_a, &roles, &query_msg("ROLLBACK"));

            // Session B is now unblocked and commits cleanly; Session A's op 0 (id=4) was rolled back!
            assert!(matches!(sess_b.poll_wait(&mut cx), Poll::Ready(())));
            let res_b2 = sess_b.resume(&mut out_b_dl).unwrap();
            assert_eq!(res_b2.next, Next::Continue);
            step_buffered(&mut sess_b, &roles, &query_msg("COMMIT"));
            assert_eq!(
                select_i32(&mut sess_b, &roles, "SELECT v FROM t WHERE id = 4"),
                40
            );
            assert_eq!(
                select_i32(&mut sess_b, &roles, "SELECT v FROM t WHERE id = 1"),
                888
            );

            // Part D: Unique-key `RowTaken(Some(holder))` retry portal in Mode A INSERT+Describe
            //         batch suspends on op 1, resumes cleanly after holder rollback with zero
            //         duplicate BindComplete and zero double-applied op 0.
            step_buffered(
                &mut sess_b,
                &roles,
                &query_msg("BEGIN; INSERT INTO t (id, v) VALUES (10, 999);"),
            );
            let ins_batch = [
                bind_msg("", "ins_d", &[0], &[Some(b"9"), Some(b"90")], &[]),
                describe_portal_msg(""),
                exec_msg("", 0),
                bind_msg("", "ins_d", &[0], &[Some(b"10"), Some(b"100")], &[]),
                describe_portal_msg(""),
                exec_msg("", 0),
                bind_msg("", "ins_d", &[0], &[Some(b"11"), Some(b"110")], &[]),
                describe_portal_msg(""),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let mut out_ins = Vec::new();
            let step_ins = sess_a.step(&ins_batch, &roles, &mut out_ins).unwrap();
            assert_eq!(step_ins.next, Next::Wait);
            assert!(matches!(sess_a.poll_wait(&mut cx), Poll::Pending));
            step_buffered(&mut sess_b, &roles, &query_msg("ROLLBACK"));
            assert!(matches!(sess_a.poll_wait(&mut cx), Poll::Ready(())));
            let res_ins = sess_a.resume(&mut out_ins).unwrap();
            assert_eq!(res_ins.next, Next::Continue);
            let rem_ins = step_buffered(&mut sess_a, &roles, &ins_batch[step_ins.consumed..]);
            out_ins.extend_from_slice(&rem_ins);
            let frames_ins = wire_frames(&out_ins);
            assert_eq!(frames_ins.iter().filter(|(t, _)| *t == b'2').count(), 3);
            assert_eq!(frames_ins.iter().filter(|(t, _)| *t == b'C').count(), 3);
            assert_eq!(error_sqlstates(&out_ins), Vec::<String>::new());
            assert_eq!(
                select_i32(&mut sess_a, &roles, "SELECT v FROM t WHERE id = 9"),
                90
            );
            assert_eq!(
                select_i32(&mut sess_a, &roles, "SELECT v FROM t WHERE id = 10"),
                100
            );
            assert_eq!(
                select_i32(&mut sess_a, &roles, "SELECT v FROM t WHERE id = 11"),
                110
            );
        }

        /// W50-2b Test 6: `INSERT` pipeline with `has_fused && !unit.describe` still routes to
        /// `FusedBatch`/`Coalescer` and is NEVER hijacked by `try_bind_paired_dml_batch`.
        #[test]
        fn w50_2b_insert_pipeline_with_fused_without_describe_not_hijacked_by_dml_batch() {
            let (_dir, db) = open_test_db("fused_insert_guard.db");
            exec_setup(&db, &["CREATE TABLE ins (id INTEGER PRIMARY KEY, v INT)"]);
            let (mut sess, exec, roles) = open_session(&db, 1);

            let prep_out = step_buffered(
                &mut sess,
                &roles,
                &[
                    parse_msg(
                        "ins_p",
                        "INSERT INTO ins (id, v) VALUES ($1, $2)",
                        &[23, 23],
                    ),
                    sync_msg(),
                ]
                .concat(),
            );
            assert_eq!(
                error_sqlstates(&prep_out),
                Vec::<String>::new(),
                "Parse ins_p failed: {:?}",
                wire_frames(&prep_out)
            );

            // 1. Pure Bind+Execute (no Describe) INSERT pipeline -> must bypass dml_batch.
            let mut pure_ins = Vec::new();
            for i in 1..=8i32 {
                let id = i.to_string();
                let v = (i * 10).to_string();
                pure_ins.extend_from_slice(&bind_msg(
                    "",
                    "ins_p",
                    &[0],
                    &[Some(id.as_bytes()), Some(v.as_bytes())],
                    &[],
                ));
                pure_ins.extend_from_slice(&exec_msg("", 0));
            }
            pure_ins.extend_from_slice(&sync_msg());
            let out1 = step_buffered(&mut sess, &roles, &pure_ins);
            assert_eq!(error_sqlstates(&out1), Vec::<String>::new());
            assert_eq!(
                exec.0.lock().unwrap().dml_batches(),
                0,
                "INSERT pipeline with has_fused && !describe must route to FusedBatch, not dml_batch"
            );
            assert_eq!(select_i32(&mut sess, &roles, "SELECT count(*) FROM ins"), 8);

            // 2. Op 0 has Describe, ops 1..4 have NO Describe -> ops 1..4 must STILL not be hijacked.
            let mut mixed_ins = Vec::new();
            for i in 9..=12i32 {
                let id = i.to_string();
                let v = (i * 10).to_string();
                mixed_ins.extend_from_slice(&bind_msg(
                    "",
                    "ins_p",
                    &[0],
                    &[Some(id.as_bytes()), Some(v.as_bytes())],
                    &[],
                ));
                if i == 9 {
                    mixed_ins.extend_from_slice(&describe_portal_msg(""));
                }
                mixed_ins.extend_from_slice(&exec_msg("", 0));
            }
            mixed_ins.extend_from_slice(&sync_msg());
            let out2 = step_buffered(&mut sess, &roles, &mixed_ins);
            assert_eq!(error_sqlstates(&out2), Vec::<String>::new());
            assert_eq!(
                exec.0.lock().unwrap().dml_batches(),
                0,
                "following !describe fused INSERTs must not be pulled into dml_batch"
            );
            assert_eq!(
                select_i32(&mut sess, &roles, "SELECT count(*) FROM ins"),
                12
            );

            // 3. Control: all ops WITH Describe (Bind+Describe+Execute) DO hit dml_batch cleanly!
            let mut desc_ins = Vec::new();
            for i in 13..=16i32 {
                let id = i.to_string();
                let v = (i * 10).to_string();
                desc_ins.extend_from_slice(&bind_msg(
                    "",
                    "ins_p",
                    &[0],
                    &[Some(id.as_bytes()), Some(v.as_bytes())],
                    &[],
                ));
                desc_ins.extend_from_slice(&describe_portal_msg(""));
                desc_ins.extend_from_slice(&exec_msg("", 0));
            }
            desc_ins.extend_from_slice(&sync_msg());
            let out3 = step_buffered(&mut sess, &roles, &desc_ins);
            assert_eq!(error_sqlstates(&out3), Vec::<String>::new());
            assert!(
                exec.0.lock().unwrap().dml_batches() >= 1,
                "Bind+Describe+Execute INSERT pipeline (not eligible for FusedBatch) should batch cleanly"
            );
            assert_eq!(
                select_i32(&mut sess, &roles, "SELECT count(*) FROM ins"),
                16
            );
        }

        /// W50-2c P3 #5 (`CLAUDE.md §3`, PG 19 protocol parity): in `try_bind_paired_dml_batch`
        /// Mode A inside `Block::Explicit`, when `op_idx >= 1` fails (execution constraint error or
        /// bind parameter error), the unnamed portal `""` MUST remain installed as
        /// `Portal::undefined()` (matching `bind_paired_dml`), so a post-`Sync` `Describe(Portal
        /// "")` in `Block::Failed` returns `NoData` (`'n'`) instead of `34000`.
        #[test]
        fn w50_2c_p3_dml_batch_explicit_error_keeps_undefined_portal_for_describe() {
            let (_dir_p, db_p) = open_test_db("dml_exp_pipe.db");
            let (_dir_o, db_o) = open_test_db("dml_exp_oracle.db");
            let setup = [
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INT NOT NULL)",
                "INSERT INTO t VALUES (10, 100)",
            ];
            exec_setup(&db_p, &setup);
            exec_setup(&db_o, &setup);
            let (mut pipe, pipe_ex, roles) = open_session(&db_p, 1);
            let (mut oracle, _, _) = open_session(&db_o, 2);

            let prep = [
                parse_msg("upd", "UPDATE t SET v = $1 WHERE id = $2", &[23, 23]),
                parse_msg("ins", "INSERT INTO t VALUES ($1, $2)", &[23, 23]),
                sync_msg(),
            ]
            .concat();
            assert_eq!(
                step_buffered(&mut pipe, &roles, &prep),
                step_serial(&mut oracle, &roles, &prep)
            );

            // Case 1: Mode A batch in Block::Explicit where op_idx == 0 succeeds and op_idx == 1
            // fails during execution (PK violation 23505), followed by post-Sync Describe(Portal "").
            let begin = query_msg("BEGIN");
            assert_eq!(
                step_buffered(&mut pipe, &roles, &begin),
                step_serial(&mut oracle, &roles, &begin)
            );
            let before_batches = pipe_ex.0.lock().unwrap().dml_batches();
            // Use Bind+Describe+Execute so INSERT routes through `try_bind_paired_dml_batch`
            // (Mode A) rather than FusedBatch.
            let batch_exec_err = [
                bind_msg("", "ins", &[0], &[Some(b"1"), Some(b"10")], &[]),
                describe_portal_msg(""),
                exec_msg("", 0),
                bind_msg("", "ins", &[0], &[Some(b"10"), Some(b"200")], &[]),
                describe_portal_msg(""),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let out_p = step_buffered(&mut pipe, &roles, &batch_exec_err);
            let out_o = step_serial(&mut oracle, &roles, &batch_exec_err);
            assert_eq!(error_sqlstates(&out_p), vec!["23505"]);
            assert_eq!(out_p, out_o, "Mode A batch exec error must match oracle");
            assert!(
                pipe_ex.0.lock().unwrap().dml_batches() > before_batches,
                "expected Mode A try_bind_paired_dml_batch to execute"
            );

            let desc_after_fail = [describe_portal_msg(""), sync_msg()].concat();
            let desc_p = step_buffered(&mut pipe, &roles, &desc_after_fail);
            let desc_o = step_serial(&mut oracle, &roles, &desc_after_fail);
            assert_eq!(
                error_sqlstates(&desc_p),
                Vec::<String>::new(),
                "Describe(Portal \"\") in Block::Failed after Mode A error must return NoData, not 34000"
            );
            assert_eq!(
                wire_frames(&desc_p)
                    .iter()
                    .map(|(t, _)| *t)
                    .collect::<Vec<_>>(),
                vec![b'n', b'Z']
            );
            assert_eq!(desc_p, desc_o);

            let rb = query_msg("ROLLBACK");
            assert_eq!(
                step_buffered(&mut pipe, &roles, &rb),
                step_serial(&mut oracle, &roles, &rb)
            );

            // Case 2: Mode A batch in Block::Explicit where op_idx == 0 succeeds and op_idx == 1
            // fails during bind parameter decode (22P02), followed by Describe(Portal "").
            assert_eq!(
                step_buffered(&mut pipe, &roles, &begin),
                step_serial(&mut oracle, &roles, &begin)
            );
            let before_batches2 = pipe_ex.0.lock().unwrap().dml_batches();
            let batch_bind_err = [
                bind_msg("", "upd", &[0], &[Some(b"111"), Some(b"10")], &[]),
                exec_msg("", 0),
                bind_msg("", "upd", &[0], &[Some(b"not_an_int"), Some(b"10")], &[]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let out_p2 = step_buffered(&mut pipe, &roles, &batch_bind_err);
            let out_o2 = step_serial(&mut oracle, &roles, &batch_bind_err);
            assert_eq!(error_sqlstates(&out_p2), vec!["22P02"]);
            assert_eq!(out_p2, out_o2, "Mode A batch bind error must match oracle");
            assert!(pipe_ex.0.lock().unwrap().dml_batches() > before_batches2);

            let desc_p2 = step_buffered(&mut pipe, &roles, &desc_after_fail);
            let desc_o2 = step_serial(&mut oracle, &roles, &desc_after_fail);
            assert_eq!(
                error_sqlstates(&desc_p2),
                Vec::<String>::new(),
                "Describe(Portal \"\") after Mode A op_idx>=1 bind error must return NoData"
            );
            assert_eq!(desc_p2, desc_o2);
        }

        /// W50-2c P3 #6 (`CLAUDE.md §3`): when `try_bind_paired_select_single_fast` fails during
        /// `Execute` (after `Bind` + optional `Describe` already succeeded), it must preserve
        /// `BindComplete` (+ `RowDescription`) before `ErrorResponse` to match `bind_paired_select`
        /// and PostgreSQL 19 Extended Query Protocol framing byte-for-byte.
        #[test]
        fn w50_2c_p3_single_fast_execute_error_preserves_bind_complete_and_row_description() {
            let (_dir_p, db_p) = open_test_db("sf_err_pipe.db");
            let (_dir_o, db_o) = open_test_db("sf_err_oracle.db");
            // Row 2 stores an out-of-INT4-range integer directly in SQLite storage so binary
            // INT4 wire encoding fails during Execute in `write_column` (after BindComplete +
            // RowDescription have already been emitted).
            let setup = [
                "CREATE TABLE t (id INTEGER PRIMARY KEY, v INT4)",
                "INSERT INTO t VALUES (1, 10), (2, 3000000000)",
            ];
            exec_setup(&db_p, &setup);
            exec_setup(&db_o, &setup);
            let (mut pipe, _, roles) = open_session(&db_p, 1);
            let (mut oracle, _, _) = open_session(&db_o, 2);

            // Warm up prepared statement `s1` so `compiled` template cache is populated.
            let warm = [
                parse_msg("s1", "SELECT v FROM t WHERE id = $1", &[23]),
                bind_msg("", "s1", &[0], &[Some(b"1")], &[0]),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            assert_eq!(
                step_buffered(&mut pipe, &roles, &warm),
                step_serial(&mut oracle, &roles, &warm)
            );

            // Execute `id = 2` with binary result format (&[1]) + Describe + Sync: hits
            // `try_bind_paired_select_single_fast` else-branch and fails inside `write_column`.
            let fail_unit = [
                bind_msg("", "s1", &[0], &[Some(b"2")], &[1]),
                describe_portal_msg(""),
                exec_msg("", 0),
                sync_msg(),
            ]
            .concat();
            let out_p = step_buffered(&mut pipe, &roles, &fail_unit);
            let out_o = step_serial(&mut oracle, &roles, &fail_unit);
            let tags_p: Vec<u8> = wire_frames(&out_p).iter().map(|(t, _)| *t).collect();
            let tags_o: Vec<u8> = wire_frames(&out_o).iter().map(|(t, _)| *t).collect();
            assert_eq!(
                tags_p,
                vec![b'2', b'T', b'E', b'Z'],
                "single_fast Execute failure must preserve BindComplete + RowDescription before ErrorResponse"
            );
            assert_eq!(tags_p, tags_o);
            assert_eq!(out_p, out_o);
        }
    }
}
