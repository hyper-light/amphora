//! COPY FROM STDIN on an engine connection (REL_19_0 src/backend/commands/copyfrom.c and copyfromparse.c):
//! rows arrive in CopyData messages across text, CSV, or binary formats, buffer into Memory::Budget-bounded
//! streaming waves, flush through a single wave seam, and finish on CopyDone or CopyFail.

use std::borrow::Cow;
use std::num::NonZero;
use std::sync::Arc;

use amphora_engine::dialect::postgres::to_engine;
use amphora_engine::schema::allow_user_dml;
use amphora_engine::storage::sqlite3_ondisk::varint_len;
use amphora_engine::storage::versioned::page::PAGE_SIZE;
use amphora_engine::types::{AsValueRef, Record, SerialType};
use amphora_engine::{
    BulkInsertOpts, Connection, FkCheckMode, LimboError, Statement, Value as EngineValue,
};
use amphora_engine_parser::ast::{self, Expr, Literal, UnaryOperator};
use amphora_pg_analysis::Value;
use amphora_pg_analysis::copy::{CopyIn as Spec, Event, Reader, Refused, copy_in};
use amphora_pg_parser::tree::{NodeId, Tree};

use super::execute::{Block, Executor, Ran, Stop, complete, engine, refusal};
use super::session::{Copy, Flow};
use super::wire::{self, PgError, SqlState};
use crate::memory::Charge;

/// One decoded and engine-converted COPY row waiting in the current wave.
struct BufferedRow {
    number: u64,
    values: Vec<EngineValue>,
}

impl AsRef<[EngineValue]> for BufferedRow {
    fn as_ref(&self) -> &[EngineValue] {
        &self.values
    }
}

/// Schema-derived transient heap layout for one wave of [`Connection::bulk_insert_rows`].
///
/// Mirrors the staging allocations in `crates/engine/connection.rs` (`DirectRows::values`) and
/// `crates/engine/storage/bulk_insert.rs` (`OpBulkInsertState::{values, raw_rowids, rowids,
/// table_order, index_orders, record_reg, probe_reg, scratch_vals}`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct BulkStagingLayout {
    table_cols: usize,
    table_col_name_bytes: usize,
    input_cols: usize,
    index_count: usize,
    cursor_count: usize,
    tracks_raw_rowids: bool,
    rowid_alias_input_idx: Option<usize>,
    omitted_default_payload_bytes: usize,
    omitted_record_header_bytes: usize,
    omitted_record_body_bytes: usize,
    uses_probe_reg: bool,
    max_scratch_cols: usize,
}

impl BulkStagingLayout {
    /// Primary O(schema) per-wave staging buffers independent of wave row count:
    /// - `col_names` slice (`copy.rs:flush_wave_bulk`),
    /// - column-name string bytes and `String` + `EngineValue` slot estimate for
    ///   `BulkInsertData::columns` (`bulk_insert.rs:1217-1233`),
    /// - `OpBulkInsertState::index_orders` outer `Vec` (`bulk_insert.rs:2521-2523`),
    /// - `OpBulkInsertState::scratch_vals` backing array (`bulk_insert.rs:1609`),
    /// - one active `PAGE_SIZE` B-tree leaf buffer per open cursor (`connection.rs:3109-3112`).
    ///
    /// Smaller O(schema) plan-compilation and VDBE metadata (`BulkIndexSpec`, `BulkChildFkSpec`,
    /// compiled `CHECK` ops, `Vec<Arc<Index>>`, and `ProgramBuilder`/`Statement` instructions and
    /// registers) do not scale with wave row count and are not itemized here.
    fn fixed_wave_bytes(&self) -> Option<usize> {
        let col_names = self.input_cols.checked_mul(std::mem::size_of::<&str>())?;
        let col_spec_slot =
            std::mem::size_of::<String>().checked_add(std::mem::size_of::<EngineValue>())?;
        let col_specs = self
            .table_cols
            .checked_mul(col_spec_slot)?
            .checked_add(self.table_col_name_bytes)?;
        let index_order_vecs = self
            .index_count
            .checked_mul(std::mem::size_of::<Vec<usize>>())?;
        let scratch_slots = if self.max_scratch_cols > 0 {
            self.max_scratch_cols
                .checked_next_power_of_two()?
                .checked_mul(std::mem::size_of::<EngineValue>())?
        } else {
            0
        };
        let cursor_pages = self.cursor_count.checked_mul(PAGE_SIZE)?;
        col_names
            .checked_add(col_specs)?
            .checked_add(index_order_vecs)?
            .checked_add(scratch_slots)?
            .checked_add(cursor_pages)
    }

    /// Per-row transient staging bytes inside `Connection::bulk_insert_rows`:
    /// - `DirectRows::values` slots (`connection.rs:3102-3107`) + cloned payloads (`connection.rs:3106`,
    ///   moved without a second clone at `bulk_insert.rs:2044, 2060, 2076`),
    /// - `OpBulkInsertState::values` full table-width slots (`bulk_insert.rs:1952-1958`) + cloned
    ///   omitted constant `DEFAULT` payloads (`bulk_insert.rs:2046, 2078`),
    /// - `OpBulkInsertState::raw_rowids` slot when rowids are tracked (`bulk_insert.rs:1960-1966`),
    /// - `OpBulkInsertState::rowids` (`bulk_insert.rs:2094-2097`),
    /// - `OpBulkInsertState::table_order` + `index_orders` (`bulk_insert.rs:2475-2478, 2525-2530`).
    fn per_row_bulk_bytes(&self, cloned_payload: usize) -> Option<usize> {
        let direct_slots = self
            .input_cols
            .checked_mul(std::mem::size_of::<EngineValue>())?;
        let table_slots = self
            .table_cols
            .checked_mul(std::mem::size_of::<EngineValue>())?;
        let raw_rowid_slot = if self.tracks_raw_rowids {
            std::mem::size_of::<EngineValue>()
        } else {
            0
        };
        let rowid_slot = std::mem::size_of::<i64>();
        let order_slots = self
            .index_count
            .checked_add(1)?
            .checked_mul(std::mem::size_of::<usize>())?;

        direct_slots
            .checked_add(cloned_payload)?
            .checked_add(table_slots)?
            .checked_add(self.omitted_default_payload_bytes)?
            .checked_add(raw_rowid_slot)?
            .checked_add(rowid_slot)?
            .checked_add(order_slots)
    }

    /// Reusable per-wave record/probe/scratch payload bytes needed if this row is the wave's
    /// largest (`bulk_insert.rs:1603-1609, 1789-1835, 2930, 3086`).
    fn row_scratch_bytes(&self, fp: &RowFootprint) -> Option<usize> {
        let probe_reg = if self.uses_probe_reg {
            fp.record_bytes
        } else {
            0
        };
        let scratch_payload = if self.max_scratch_cols > 0 {
            fp.cloned_payload
                .checked_add(self.omitted_default_payload_bytes)?
        } else {
            0
        };
        fp.record_bytes
            .checked_add(probe_reg)?
            .checked_add(scratch_payload)
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct RowFootprint {
    buffered_cells: usize,
    cloned_payload: usize,
    record_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct DefaultFootprint {
    payload_bytes: usize,
    record_header_bytes: usize,
    record_body_bytes: usize,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum WaveMode {
    Normal,
    SingleRowFallback,
}

/// A COPY under way.
pub(super) struct CopyIn {
    spec: Spec,
    reader: Reader,
    insert: Statement,
    rows: Vec<BufferedRow>,
    /// Schema-derived transient staging layout for `Connection::bulk_insert_rows`, or `None` when
    /// this COPY flushes via the prepared row-by-row `copy.insert` path.
    bulk_layout: Option<BulkStagingLayout>,
    wave_mode: WaveMode,
    wave_fixed_bytes: usize,
    wave_var_bytes: usize,
    wave_peak_scratch: usize,
    wave_charged: usize,
    wave_held: Vec<Charge>,
    input_charged: usize,
    input_held: Vec<Charge>,
    copied: u64,
    /// Whether its transaction began with it: it ends with it.
    own: bool,
}

/// What goes on once a COPY has ended.
pub(super) enum Then {
    Query(super::execute::Query),
    /// An Execute, whose answer no ReadyForQuery ends.
    Execute,
}

/// Heap bytes currently owned by one [`EngineValue`] beyond its enum slot.
fn owned_value_heap_bytes(value: &EngineValue) -> usize {
    match value {
        EngineValue::Text(text) => match &text.value {
            Cow::Owned(s) => s.capacity(),
            Cow::Borrowed(_) => 0,
        },
        EngineValue::Blob(blob) => blob.capacity(),
        EngineValue::Null | EngineValue::Numeric(_) => 0,
    }
}

/// Heap bytes newly allocated when `Connection::bulk_insert_rows` clones one [`EngineValue`] into
/// `DirectRows::values` (`crates/engine/connection.rs:3106`).
fn cloned_value_heap_bytes(value: &EngineValue) -> usize {
    match value {
        EngineValue::Text(text) => match &text.value {
            Cow::Owned(s) => s.len(),
            Cow::Borrowed(_) => 0,
        },
        EngineValue::Blob(blob) => blob.len(),
        EngineValue::Null | EngineValue::Numeric(_) => 0,
    }
}

fn serial_type_text_checked(len: usize) -> Option<SerialType> {
    let n = u64::try_from(len).ok()?;
    // SQLite 3 record format (`https://www.sqlite.org/fileformat.html#record_format`):
    // TEXT serial type is `2 * len + 13`.
    let _ = n.checked_mul(2)?.checked_add(13)?;
    Some(SerialType::text(n))
}

fn serial_type_blob_checked(len: usize) -> Option<SerialType> {
    let n = u64::try_from(len).ok()?;
    // SQLite 3 record format (`https://www.sqlite.org/fileformat.html#record_format`):
    // BLOB serial type is `2 * len + 12`.
    let _ = n.checked_mul(2)?.checked_add(12)?;
    Some(SerialType::blob(n))
}

/// SQLite Datatypes §3.1 type-affinity rule 1/2 check for `TEXT` affinity.
fn column_has_text_affinity(ty_str: &str) -> bool {
    let lower = ty_str.to_ascii_lowercase();
    if lower.contains("int") {
        return false;
    }
    lower.contains("char") || lower.contains("clob") || lower.contains("text")
}

/// Exact byte length of `crates/engine/translate/expr/utils.rs:sanitize_string(raw)` without
/// allocating.
fn sanitized_string_literal_len(raw: &str) -> Option<usize> {
    let inner = raw
        .strip_prefix('\'')
        .and_then(|s| s.strip_suffix('\''))
        .or_else(|| raw.strip_prefix('"').and_then(|s| s.strip_suffix('"')))?;
    let mut bytes = inner.as_bytes();
    let mut doubled_quotes: usize = 0;
    while let Some((&first, rest)) = bytes.split_first() {
        if first == b'\''
            && let Some((&second, after)) = rest.split_first()
            && second == b'\''
        {
            doubled_quotes = doubled_quotes.checked_add(1)?;
            bytes = after;
        } else {
            bytes = rest;
        }
    }
    inner.len().checked_sub(doubled_quotes)
}

fn formatted_numeric_text_len(raw: &str) -> usize {
    if let Ok(i) = raw.parse::<i64>() {
        i.to_string().len()
    } else if let Ok(f) = raw.parse::<f64>() {
        EngineValue::from_f64(f).to_string().len()
    } else {
        raw.len()
    }
}

fn numeric_default_footprint(
    raw: &str,
    negative: bool,
    text_affinity: bool,
) -> Option<DefaultFootprint> {
    if text_affinity {
        let formatted_len = if negative {
            let mut prefixed = String::new();
            prefixed.try_reserve_exact(raw.len().checked_add(1)?).ok()?;
            prefixed.push('-');
            prefixed.push_str(raw);
            formatted_numeric_text_len(&prefixed)
        } else {
            formatted_numeric_text_len(raw)
        };
        let st = serial_type_text_checked(formatted_len)?;
        return Some(DefaultFootprint {
            payload_bytes: formatted_len,
            record_header_bytes: varint_len(st.into()),
            record_body_bytes: formatted_len,
        });
    }
    let st = SerialType::i64();
    Some(DefaultFootprint {
        payload_bytes: 0,
        record_header_bytes: varint_len(st.into()),
        record_body_bytes: st.size(),
    })
}

/// Evaluates the per-row heap/record footprint of an omitted column's `DEFAULT` expression,
/// matching `crates/engine/storage/bulk_insert.rs:eval_pure_constant_expr` (non-recursive).
/// Returns `None` for volatile or compound defaults so callers fail closed to `copy_insert`.
fn constant_default_footprint(expr: &Expr, text_affinity: bool) -> Option<DefaultFootprint> {
    let mut cur = expr;
    while let Expr::Parenthesized(items) = cur {
        if items.len() != 1 {
            return None;
        }
        cur = items.first()?;
    }

    match cur {
        Expr::Literal(Literal::Null) => {
            let st = SerialType::null();
            Some(DefaultFootprint {
                payload_bytes: 0,
                record_header_bytes: varint_len(st.into()),
                record_body_bytes: 0,
            })
        }
        Expr::Literal(Literal::True | Literal::False) => {
            if text_affinity {
                let st = serial_type_text_checked(1)?;
                Some(DefaultFootprint {
                    payload_bytes: 1,
                    record_header_bytes: varint_len(st.into()),
                    record_body_bytes: 1,
                })
            } else {
                let st = SerialType::const_int1();
                Some(DefaultFootprint {
                    payload_bytes: 0,
                    record_header_bytes: varint_len(st.into()),
                    record_body_bytes: 0,
                })
            }
        }
        Expr::Literal(Literal::Numeric(raw)) => {
            numeric_default_footprint(raw, false, text_affinity)
        }
        Expr::Literal(Literal::String(raw)) => {
            let len = sanitized_string_literal_len(raw)?;
            let st = serial_type_text_checked(len)?;
            Some(DefaultFootprint {
                payload_bytes: len,
                record_header_bytes: varint_len(st.into()),
                record_body_bytes: len,
            })
        }
        Expr::Literal(Literal::Blob(raw)) => {
            let len = ast::blob_literal_bytes(raw).count();
            let st = serial_type_blob_checked(len)?;
            Some(DefaultFootprint {
                payload_bytes: len,
                record_header_bytes: varint_len(st.into()),
                record_body_bytes: len,
            })
        }
        Expr::Unary(UnaryOperator::Positive, inner) => match inner.as_ref() {
            Expr::Literal(Literal::Numeric(raw)) => {
                numeric_default_footprint(raw, false, text_affinity)
            }
            Expr::Literal(Literal::Null) => {
                let st = SerialType::null();
                Some(DefaultFootprint {
                    payload_bytes: 0,
                    record_header_bytes: varint_len(st.into()),
                    record_body_bytes: 0,
                })
            }
            _ => None,
        },
        Expr::Unary(UnaryOperator::Negative, inner) => match inner.as_ref() {
            Expr::Literal(Literal::Numeric(raw)) => {
                numeric_default_footprint(raw, true, text_affinity)
            }
            Expr::Literal(Literal::Null) => {
                let st = SerialType::null();
                Some(DefaultFootprint {
                    payload_bytes: 0,
                    record_header_bytes: varint_len(st.into()),
                    record_body_bytes: 0,
                })
            }
            _ => None,
        },
        _ => None,
    }
}

fn buffered_cells_bytes(values: &[EngineValue], capacity: usize) -> Option<usize> {
    let mut bytes = capacity.checked_mul(std::mem::size_of::<EngineValue>())?;
    for val in values {
        bytes = bytes.checked_add(owned_value_heap_bytes(val))?;
    }
    Some(bytes)
}

fn row_footprint(row: &BufferedRow, layout: Option<&BulkStagingLayout>) -> Option<RowFootprint> {
    let buffered_cells = buffered_cells_bytes(&row.values, row.values.capacity())?;
    let mut cloned_payload: usize = 0;
    let mut record_header_bytes = layout.map_or(0, |l| l.omitted_record_header_bytes);
    let mut record_body_bytes = layout.map_or(0, |l| l.omitted_record_body_bytes);

    for (idx, val) in row.values.iter().enumerate() {
        cloned_payload = cloned_payload.checked_add(cloned_value_heap_bytes(val))?;
        if let Some(layout) = layout
            && layout.rowid_alias_input_idx != Some(idx)
        {
            let st = SerialType::from(val.as_value_ref());
            record_header_bytes = record_header_bytes.checked_add(varint_len(st.into()))?;
            record_body_bytes = record_body_bytes.checked_add(st.size())?;
        }
    }

    let record_bytes = if let Some(layout) = layout {
        if layout.index_count > 0 {
            let rid_st = SerialType::i64();
            record_header_bytes = record_header_bytes.checked_add(varint_len(rid_st.into()))?;
            record_body_bytes = record_body_bytes.checked_add(rid_st.size())?;
        }
        Record::calc_header_size(record_header_bytes).checked_add(record_body_bytes)?
    } else {
        0
    };

    Some(RowFootprint {
        buffered_cells,
        cloned_payload,
        record_bytes,
    })
}

/// Maps engine execution errors during `COPY FROM STDIN` to exact PostgreSQL 19 SQLSTATEs.
fn copy_engine_error(relname: &str, error: LimboError) -> PgError {
    match error {
        LimboError::Constraint(message) => {
            if let Some(expr) = message.strip_prefix("CHECK constraint failed: ") {
                PgError::error(
                    SqlState::new("23514"),
                    format!(
                        "new row for relation \"{relname}\" violates check constraint \"{expr}\""
                    ),
                )
            } else {
                engine(LimboError::Constraint(message))
            }
        }
        LimboError::ForeignKeyConstraint(_) => PgError::error(
            SqlState::new("23503"),
            format!("insert or update on table \"{relname}\" violates foreign key constraint"),
        ),
        other => engine(other),
    }
}

/// Converts one decoded COPY row in table-column order into engine values in `spec.fields` order.
fn convert_row(spec: &Spec, row: &[Option<Value>]) -> Result<Vec<EngineValue>, PgError> {
    let mut converted = Vec::with_capacity(spec.fields.len());
    for &col_idx in &spec.fields {
        let column = spec.columns.get(col_idx).ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "a column of the copied table is missing",
            )
        })?;
        let value = row.get(col_idx).ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "a column value of the copied row is missing",
            )
        })?;
        let stored = match value {
            None => EngineValue::Null,
            Some(value) => to_engine(column.type_oid, value).map_err(engine)?,
        };
        converted.push(stored);
    }
    Ok(converted)
}

/// Returns `Ok(Some(BulkStagingLayout))` only when `spec` resolves unambiguously to a `public`
/// table that [`Connection::can_bulk_insert_rows`] confirms eligible for the fast path; otherwise
/// fails closed to `copy_insert`.
fn bulk_plan_layout(
    conn: &Arc<Connection>,
    spec: &Spec,
    session: &amphora_pg_analysis::Session<'_>,
) -> Result<Option<BulkStagingLayout>, LimboError> {
    if spec.fields.is_empty() || !allow_user_dml(&spec.relname) {
        return Ok(None);
    }
    let Some(public_ns) = session.relations.namespace("public") else {
        return Ok(None);
    };
    let Some((rel_ns, rel_name)) = session.relations.name(spec.relation) else {
        return Ok(None);
    };
    if rel_ns != public_ns || rel_name != spec.relname {
        return Ok(None);
    }

    let mut col_names = Vec::new();
    col_names
        .try_reserve_exact(spec.fields.len())
        .map_err(|_| LimboError::OutOfMemory)?;
    for &col_idx in &spec.fields {
        let Some(spec_col) = spec.columns.get(col_idx) else {
            return Ok(None);
        };
        col_names.push(spec_col.name.as_str());
    }

    // Single source of truth: query the engine's real eligibility analyzer before extracting
    // byte-accounting metadata so COPY never misroutes an ineligible table into bulk fallback.
    if !conn.can_bulk_insert_rows(
        &spec.relname,
        Some(&col_names),
        BulkInsertOpts {
            fk_check_mode: FkCheckMode::PostBatch,
        },
    )? {
        return Ok(None);
    }

    extract_bulk_staging_layout(conn, spec)
}

/// Extracts per-row and per-wave staging byte-accounting metadata for a table already verified
/// eligible by [`Connection::can_bulk_insert_rows`].
fn extract_bulk_staging_layout(
    conn: &Arc<Connection>,
    spec: &Spec,
) -> Result<Option<BulkStagingLayout>, LimboError> {
    let schema = conn.current_schema();
    let Some(table) = schema.get_table(&spec.relname).and_then(|t| t.btree()) else {
        return Ok(None);
    };

    let table_cols = table.columns();
    let mut table_col_name_bytes: usize = 0;
    for col in table_cols {
        let Some(col_name) = col.name.as_deref() else {
            return Ok(None);
        };
        let Some(next) = table_col_name_bytes.checked_add(col_name.len()) else {
            return Ok(None);
        };
        table_col_name_bytes = next;
    }

    let mut supplied = vec![false; table_cols.len()];
    let mut rowid_assigned = false;
    let mut rowid_alias_input_idx = None;
    for (input_idx, &col_idx) in spec.fields.iter().enumerate() {
        let Some(spec_col) = spec.columns.get(col_idx) else {
            return Ok(None);
        };
        let Some((table_col_idx, table_col)) = table.get_column(&spec_col.name) else {
            return Ok(None);
        };
        if table_col.is_rowid_alias() {
            rowid_assigned = true;
            rowid_alias_input_idx = Some(input_idx);
        } else {
            let Some(slot) = supplied.get_mut(table_col_idx) else {
                return Ok(None);
            };
            *slot = true;
        }
    }

    let mut tracks_raw_rowids = rowid_assigned;
    let mut omitted_default_payload_bytes: usize = 0;
    let mut omitted_record_header_bytes: usize = 0;
    let mut omitted_record_body_bytes: usize = 0;
    let null_header_bytes = varint_len(SerialType::null().into());

    if !rowid_assigned
        && table.pk_layout.forbids_null_rowid_alias()
        && let Some(alias_col) = table_cols
            .iter()
            .find(|c| c.is_rowid_alias() && c.notnull())
    {
        tracks_raw_rowids = true;
        if let Some(default_expr) = alias_col.default.as_deref() {
            let Some(fp) = constant_default_footprint(default_expr, false) else {
                return Ok(None);
            };
            let Some(next) = omitted_default_payload_bytes.checked_add(fp.payload_bytes) else {
                return Ok(None);
            };
            omitted_default_payload_bytes = next;
        }
    }

    for (table_col_idx, col) in table_cols.iter().enumerate() {
        if col.is_rowid_alias() {
            // Rowid-alias column slots store `Value::Null` in table records (`bulk_insert.rs:2036`).
            let Some(next) = omitted_record_header_bytes.checked_add(null_header_bytes) else {
                return Ok(None);
            };
            omitted_record_header_bytes = next;
            continue;
        }
        if supplied.get(table_col_idx).copied().unwrap_or(false) {
            continue;
        }
        if let Some(default_expr) = col.default.as_deref() {
            let Some(fp) =
                constant_default_footprint(default_expr, column_has_text_affinity(&col.ty_str))
            else {
                return Ok(None);
            };
            let Some(next_payload) = omitted_default_payload_bytes.checked_add(fp.payload_bytes)
            else {
                return Ok(None);
            };
            let Some(next_hdr) = omitted_record_header_bytes.checked_add(fp.record_header_bytes)
            else {
                return Ok(None);
            };
            let Some(next_body) = omitted_record_body_bytes.checked_add(fp.record_body_bytes)
            else {
                return Ok(None);
            };
            omitted_default_payload_bytes = next_payload;
            omitted_record_header_bytes = next_hdr;
            omitted_record_body_bytes = next_body;
        } else {
            let Some(next_hdr) = omitted_record_header_bytes.checked_add(null_header_bytes) else {
                return Ok(None);
            };
            omitted_record_header_bytes = next_hdr;
        }
    }

    let mut index_count: usize = 0;
    let mut uses_probe_reg = false;
    let mut max_scratch_cols: usize = 0;
    for idx in schema.get_indices(&table.name) {
        let Some(next_idx) = index_count.checked_add(1) else {
            return Ok(None);
        };
        index_count = next_idx;
        // `build_index_record` pushes each key column plus the trailing rowid (`bulk_insert.rs:1815-1825`).
        let Some(scratch_cols) = idx.columns.len().checked_add(1) else {
            return Ok(None);
        };
        max_scratch_cols = max_scratch_cols.max(scratch_cols);
        if idx.unique {
            uses_probe_reg = true;
        }
    }

    let mut child_fk_count: usize = 0;
    if conn.foreign_keys_enabled() {
        let child_fks = schema.resolved_fks_for_child(&table.name)?;
        for fk in child_fks {
            let Some(next_fk) = child_fk_count.checked_add(1) else {
                return Ok(None);
            };
            child_fk_count = next_fk;
            max_scratch_cols = max_scratch_cols.max(fk.child_pos.len());
            if !fk.parent_uses_rowid {
                uses_probe_reg = true;
            }
        }
    }

    // `connection.rs:3109-3112`: 1 table cursor + 1 per secondary index + 1 per child FK parent.
    let Some(cursor_count) = 1usize
        .checked_add(index_count)
        .and_then(|n| n.checked_add(child_fk_count))
    else {
        return Ok(None);
    };

    Ok(Some(BulkStagingLayout {
        table_cols: table_cols.len(),
        table_col_name_bytes,
        input_cols: spec.fields.len(),
        index_count,
        cursor_count,
        tracks_raw_rowids,
        rowid_alias_input_idx,
        omitted_default_payload_bytes,
        omitted_record_header_bytes,
        omitted_record_body_bytes,
        uses_probe_reg,
        max_scratch_cols,
    }))
}

impl Executor {
    /// `BeginCopyFrom` and the start of `CopyFrom`: the statement's transaction, CopyInResponse, and what FREEZE needs.
    pub(super) fn copy_begin(
        &mut self,
        sql: &str,
        tree: &Tree,
        id: NodeId,
        out: &mut Vec<u8>,
    ) -> Result<Box<CopyIn>, PgError> {
        let mut spec = {
            let session = self.analysis(None);
            copy_in(tree, id, &session)
                .map_err(|e| refusal(e, sql))?
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "not a COPY"))?
        };
        self.allow_omitted_defaults(&mut spec)?;
        let own = self.block == Block::None;
        if own {
            self.begin()?;
        } else {
            self.ensure_transaction()?;
        }
        let started = self.copy_started(&spec, own, out);
        if started.is_err() && own {
            self.end();
        }
        started
    }

    /// Defers `NOT NULL` checks for columns omitted from `COPY`'s column list that declare a
    /// `DEFAULT` so the engine applies the default expression during `INSERT` (still enforcing
    /// `NOT NULL` if the default evaluates to `NULL`).
    fn allow_omitted_defaults(&self, spec: &mut Spec) -> Result<(), PgError> {
        let has_omitted_not_null = spec
            .columns
            .iter()
            .enumerate()
            .any(|(idx, col)| col.not_null && !spec.fields.contains(&idx));
        if !has_omitted_not_null {
            return Ok(());
        }
        let mut stmt = self.prepare(
            "SELECT attname, atthasdef FROM pg_attribute WHERE attrelid = ?1 AND attnum > 0 AND attisdropped = 0 ORDER BY attnum",
        )?;
        stmt.bind_at(
            NonZero::<usize>::MIN,
            amphora_engine::Value::Numeric(amphora_engine::Numeric::Integer(i64::from(
                spec.relation,
            ))),
        )
        .map_err(engine)?;
        let rows = stmt.run_collect_rows().map_err(engine)?;
        for row in rows {
            let Some(amphora_engine::Value::Text(name)) = row.first() else {
                continue;
            };
            let has_default = matches!(
                row.get(1),
                Some(amphora_engine::Value::Numeric(
                    amphora_engine::Numeric::Integer(1)
                ))
            );
            if !has_default {
                continue;
            }
            if let Some((idx, col)) = spec
                .columns
                .iter_mut()
                .enumerate()
                .find(|(_, col)| col.name == name.as_str())
                && !spec.fields.contains(&idx)
            {
                col.not_null = false;
            }
        }
        Ok(())
    }

    fn copy_started(
        &mut self,
        spec: &Spec,
        own: bool,
        out: &mut Vec<u8>,
    ) -> Result<Box<CopyIn>, PgError> {
        let names: Vec<String> = spec
            .fields
            .iter()
            .map(|&at| {
                spec.columns
                    .get(at)
                    .map(|column| format!("\"{}\"", column.name.replace('"', "\"\"")))
                    .ok_or_else(|| {
                        PgError::error(
                            SqlState::INTERNAL_ERROR,
                            "a column of the copied table is missing",
                        )
                    })
            })
            .collect::<Result<_, _>>()?;
        let binds: Vec<String> = (1..=spec.fields.len()).map(|n| format!("?{n}")).collect();
        let text = if names.is_empty() {
            format!(
                "INSERT INTO \"{}\" DEFAULT VALUES",
                spec.relname.replace('"', "\"\"")
            )
        } else {
            format!(
                "INSERT INTO \"{}\"({}) VALUES ({})",
                spec.relname.replace('"', "\"\""),
                names.join(", "),
                binds.join(", ")
            )
        };
        let insert = self.prepare(&text)?;
        let bulk_layout = {
            let conn = Arc::clone(&insert.get_program().connection);
            let session = self.analysis(None);
            bulk_plan_layout(&conn, spec, &session).map_err(engine)?
        };
        // ReceiveCopyBegin: overall format byte and per-column format codes (0 = text/csv, 1 = binary).
        let overall = spec.format.wire_format();
        let col_format = i16::from(overall);
        let count = i16::try_from(spec.fields.len())
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "a COPY has too many columns"))?;
        wire::message(out, b'G', |out| {
            out.push(overall);
            out.extend_from_slice(&count.to_be_bytes());
            for _ in 0..count {
                out.extend_from_slice(&col_format.to_be_bytes());
            }
        })?;
        if spec.freeze {
            if self.holds_a_ready_portal() {
                return Err(PgError::error(
                    SqlState::new("25000"),
                    "cannot perform COPY FREEZE because of prior transaction activity",
                ));
            }
            if !self.made_or_emptied(spec.relation) {
                return Err(PgError::error(
                    SqlState::OBJECT_NOT_IN_PREREQUISITE_STATE,
                    "cannot perform COPY FREEZE because the table was not created or truncated in the current subtransaction",
                ));
            }
        }
        let reader = spec.reader();
        Ok(Box::new(CopyIn {
            spec: spec.clone(),
            reader,
            insert,
            rows: Vec::new(),
            bulk_layout,
            wave_mode: WaveMode::Normal,
            wave_fixed_bytes: 0,
            wave_var_bytes: 0,
            wave_peak_scratch: 0,
            wave_charged: 0,
            wave_held: Vec::new(),
            input_charged: 0,
            input_held: Vec::new(),
            copied: 0,
            own,
        }))
    }

    /// A message of a COPY under way: [`Flow::CopyIn`] while it goes on.
    pub(super) fn copy_message(
        &mut self,
        message: Copy<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let Some((mut copy, then)) = self.copying.take() else {
            return Ok(Flow::Done);
        };
        let ended = match message {
            Copy::Data(data) => {
                if let Err(error) = self.copy_data(&mut copy, data) {
                    Err(error)
                } else {
                    self.copying = Some((copy, then));
                    return Ok(Flow::CopyIn);
                }
            }
            Copy::Fail(reason) => Err(PgError::error(
                SqlState::new("57014"),
                format!("COPY from stdin failed: {reason}"),
            )
            .with_context(copy.spec.at_line(copy.reader.number().saturating_add(1)))),
            Copy::Done => self.copy_done(&mut copy, out),
        };
        match (ended, then) {
            (Ok(()), Then::Query(mut query)) => {
                query.at = query.at.saturating_add(1);
                self.run_query(query, None, out)
            }
            (Ok(()), Then::Execute) => {
                self.pipelining = true;
                Ok(Flow::Done)
            }
            (Err(error), then) => {
                if copy.own {
                    self.end();
                }
                drop(copy);
                self.refused(&error, out)?;
                Ok(match then {
                    Then::Query(_) => Flow::Done,
                    Then::Execute => Flow::Refused,
                })
            }
        }
    }

    fn oom_overflow() -> PgError {
        PgError::error(SqlState::OUT_OF_MEMORY, "out of memory")
    }

    fn reserve_rows_slots(rows: &mut Vec<BufferedRow>, growth_slots: usize) -> Result<(), PgError> {
        if growth_slots > 0 {
            rows.try_reserve_exact(growth_slots)
                .map_err(|_| Self::oom_overflow())?;
        }
        Ok(())
    }

    /// Charges incoming bytes against `Memory::Budget`, flushing any buffered wave first if tight.
    fn reserve_input(&mut self, copy: &mut CopyIn, data_len: usize) -> Result<(), PgError> {
        let wanted = copy
            .reader
            .buffered_bytes()
            .checked_add(data_len)
            .ok_or_else(Self::oom_overflow)?;
        if wanted <= copy.input_charged {
            return Ok(());
        }
        let deficit = wanted
            .checked_sub(copy.input_charged)
            .ok_or_else(Self::oom_overflow)?;
        let grant = deficit.max(copy.input_charged);
        match self.charge(grant) {
            Ok(charge) => {
                if let Some(charge) = charge {
                    copy.input_held.push(charge);
                }
                copy.input_charged = copy
                    .input_charged
                    .checked_add(grant)
                    .ok_or_else(Self::oom_overflow)?;
                return Ok(());
            }
            Err(err) if err.code == SqlState::OUT_OF_MEMORY => {}
            Err(err) => return Err(err),
        }
        if grant > deficit {
            match self.charge(deficit) {
                Ok(charge) => {
                    if let Some(charge) = charge {
                        copy.input_held.push(charge);
                    }
                    copy.input_charged = copy
                        .input_charged
                        .checked_add(deficit)
                        .ok_or_else(Self::oom_overflow)?;
                    return Ok(());
                }
                Err(err) if err.code == SqlState::OUT_OF_MEMORY => {}
                Err(err) => return Err(err),
            }
        }
        if !copy.rows.is_empty() || copy.wave_charged > 0 {
            self.flush_wave(copy)?;
        }
        if let Some(charge) = self.charge(deficit)? {
            copy.input_held.push(charge);
        }
        copy.input_charged = copy
            .input_charged
            .checked_add(deficit)
            .ok_or_else(Self::oom_overflow)?;
        Ok(())
    }

    /// Releases input charges once the streaming reader has drained every buffered byte.
    fn release_drained_input(copy: &mut CopyIn) {
        copy.reader.compact_if_empty();
        if copy.reader.buffered_bytes() == 0 {
            copy.input_held.clear();
            copy.input_charged = 0;
        }
    }

    /// Reserves `Memory::Budget` room for `row` (including the per-row and primary per-wave
    /// staging buffers of `Connection::bulk_insert_rows` when `bulk_layout` is `Some`, plus
    /// `copy.rows` capacity growth); if full, flushes the wave and drops its charges before
    /// starting a fresh wave.
    fn reserve_wave(&mut self, copy: &mut CopyIn, row: BufferedRow) -> Result<(), PgError> {
        if copy.wave_mode == WaveMode::SingleRowFallback && !copy.rows.is_empty() {
            self.flush_wave(copy)?;
        }
        let fp = row_footprint(&row, copy.bulk_layout.as_ref()).ok_or_else(Self::oom_overflow)?;

        if !copy.rows.is_empty() {
            let growth_slots = if copy.rows.len() < copy.rows.capacity() {
                0
            } else {
                copy.rows.capacity()
            };
            let growth_bytes = growth_slots
                .checked_mul(std::mem::size_of::<BufferedRow>())
                .ok_or_else(Self::oom_overflow)?;
            let buffered_delta = growth_bytes
                .checked_add(fp.buffered_cells)
                .ok_or_else(Self::oom_overflow)?;
            let (scratch_delta, per_row_bulk, next_peak_scratch) =
                if let Some(layout) = copy.bulk_layout {
                    let row_scratch = layout
                        .row_scratch_bytes(&fp)
                        .ok_or_else(Self::oom_overflow)?;
                    let next_peak = copy.wave_peak_scratch.max(row_scratch);
                    let delta_scratch = next_peak
                        .checked_sub(copy.wave_peak_scratch)
                        .ok_or_else(Self::oom_overflow)?;
                    let per_row = layout
                        .per_row_bulk_bytes(fp.cloned_payload)
                        .ok_or_else(Self::oom_overflow)?;
                    (delta_scratch, per_row, next_peak)
                } else {
                    (0, 0, 0)
                };
            let next_fixed = copy
                .wave_fixed_bytes
                .checked_add(scratch_delta)
                .ok_or_else(Self::oom_overflow)?;
            let var_delta = buffered_delta
                .checked_add(per_row_bulk)
                .ok_or_else(Self::oom_overflow)?;
            let next_var = copy
                .wave_var_bytes
                .checked_add(var_delta)
                .ok_or_else(Self::oom_overflow)?;
            let needed = next_fixed
                .checked_add(next_var)
                .ok_or_else(Self::oom_overflow)?;
            if needed <= copy.wave_charged {
                Self::reserve_rows_slots(&mut copy.rows, growth_slots)?;
                copy.wave_fixed_bytes = next_fixed;
                copy.wave_var_bytes = next_var;
                copy.wave_peak_scratch = next_peak_scratch;
                copy.rows.push(row);
                return Ok(());
            }
            let deficit = needed
                .checked_sub(copy.wave_charged)
                .ok_or_else(Self::oom_overflow)?;
            // Double only the per-row variable budget so O(1) per-wave fixed overhead is never
            // amplified geometrically and `wave_held` stays O(log(budget)).
            let var_charged = copy
                .wave_charged
                .checked_sub(copy.wave_fixed_bytes)
                .ok_or_else(Self::oom_overflow)?;
            let grant = deficit.max(var_charged);
            match self.charge(grant) {
                Ok(charge) => {
                    Self::reserve_rows_slots(&mut copy.rows, growth_slots)?;
                    if let Some(charge) = charge {
                        copy.wave_held.push(charge);
                    }
                    copy.wave_charged = copy
                        .wave_charged
                        .checked_add(grant)
                        .ok_or_else(Self::oom_overflow)?;
                    copy.wave_fixed_bytes = next_fixed;
                    copy.wave_var_bytes = next_var;
                    copy.wave_peak_scratch = next_peak_scratch;
                    copy.rows.push(row);
                    return Ok(());
                }
                Err(err) if err.code == SqlState::OUT_OF_MEMORY => {
                    self.flush_wave(copy)?;
                }
                Err(err) => return Err(err),
            }
        }

        // Start a fresh wave (`copy.rows` is empty); re-read `bulk_layout` after any flush above.
        let Some(layout) = copy.bulk_layout else {
            return self.insert_single_row(copy, row.number, row.values);
        };
        let fresh_buffered = std::mem::size_of::<BufferedRow>()
            .checked_add(fp.buffered_cells)
            .ok_or_else(Self::oom_overflow)?;
        let fixed = layout.fixed_wave_bytes().ok_or_else(Self::oom_overflow)?;
        let fresh_peak_scratch = layout
            .row_scratch_bytes(&fp)
            .ok_or_else(Self::oom_overflow)?;
        let fresh_per_row_bulk = layout
            .per_row_bulk_bytes(fp.cloned_payload)
            .ok_or_else(Self::oom_overflow)?;
        let fresh_fixed = fixed
            .checked_add(fresh_peak_scratch)
            .ok_or_else(Self::oom_overflow)?;
        let fresh_var = fresh_buffered
            .checked_add(fresh_per_row_bulk)
            .ok_or_else(Self::oom_overflow)?;
        let fresh_total = fresh_fixed
            .checked_add(fresh_var)
            .ok_or_else(Self::oom_overflow)?;
        match self.charge(fresh_total) {
            Ok(charge) => {
                Self::reserve_rows_slots(&mut copy.rows, 1)?;
                if let Some(charge) = charge {
                    copy.wave_held.push(charge);
                }
                copy.wave_charged = fresh_total;
                copy.wave_fixed_bytes = fresh_fixed;
                copy.wave_var_bytes = fresh_var;
                copy.wave_peak_scratch = fresh_peak_scratch;
                copy.wave_mode = WaveMode::Normal;
                copy.rows.push(row);
                Ok(())
            }
            Err(err) if err.code == SqlState::OUT_OF_MEMORY => {
                let charge = self.charge(fresh_buffered)?;
                Self::reserve_rows_slots(&mut copy.rows, 1)?;
                if let Some(charge) = charge {
                    copy.wave_held.push(charge);
                }
                copy.wave_charged = fresh_buffered;
                copy.wave_fixed_bytes = 0;
                copy.wave_var_bytes = fresh_buffered;
                copy.wave_peak_scratch = 0;
                copy.wave_mode = WaveMode::SingleRowFallback;
                copy.rows.push(row);
                Ok(())
            }
            Err(error) => Err(error),
        }
    }

    /// Streams one decoded row directly through `copy_insert` when the table is ineligible for
    /// bulk waves, charging the single-row high-water mark against `Memory::Budget` so peak
    /// transient heap stays O(1 row) while `wave_held` stays O(log(max_row_bytes)).
    fn insert_single_row(
        &mut self,
        copy: &mut CopyIn,
        number: u64,
        values: Vec<EngineValue>,
    ) -> Result<(), PgError> {
        let row_bytes =
            buffered_cells_bytes(&values, values.capacity()).ok_or_else(Self::oom_overflow)?;
        if row_bytes > copy.wave_charged {
            let deficit = row_bytes
                .checked_sub(copy.wave_charged)
                .ok_or_else(Self::oom_overflow)?;
            let grant = deficit.max(copy.wave_charged);
            match self.charge(grant) {
                Ok(charge) => {
                    if let Some(charge) = charge {
                        copy.wave_held.push(charge);
                    }
                    copy.wave_charged = copy
                        .wave_charged
                        .checked_add(grant)
                        .ok_or_else(Self::oom_overflow)?;
                }
                Err(err) if err.code == SqlState::OUT_OF_MEMORY && grant > deficit => {
                    if let Some(charge) = self.charge(deficit)? {
                        copy.wave_held.push(charge);
                    }
                    copy.wave_charged = copy
                        .wave_charged
                        .checked_add(deficit)
                        .ok_or_else(Self::oom_overflow)?;
                }
                Err(err) => return Err(err),
            }
        }
        let context = copy.spec.at_line(number);
        let result = match self.copy_insert(copy, &values) {
            Ok(inserted) => {
                copy.copied = copy.copied.checked_add(inserted).ok_or_else(|| {
                    PgError::error(SqlState::INTERNAL_ERROR, "COPY row count overflow")
                })?;
                Ok(())
            }
            Err(error) => Err(error.with_context(context)),
        };
        copy.insert.clear_bindings();
        drop(values);
        result
    }

    /// CopyData: charge input, decode rows into budget-bounded waves, and flush completed waves.
    fn copy_data(&mut self, copy: &mut CopyIn, data: &[u8]) -> Result<(), PgError> {
        self.reserve_input(copy, data.len())?;
        copy.reader.push(data);
        self.copy_drain(copy, false)?;
        Self::release_drained_input(copy);
        if !copy.rows.is_empty() || copy.wave_charged > 0 {
            self.flush_wave(copy)?;
        }
        Ok(())
    }

    /// Drains all complete rows currently buffered in `copy.reader`, through EOF when `eof`.
    fn copy_drain(&mut self, copy: &mut CopyIn, eof: bool) -> Result<(), PgError> {
        loop {
            let next = {
                let session = self.analysis(Some(self.began));
                copy.reader.next_row(&copy.spec, &session, eof)
            };
            match next {
                Ok(Event::More) => return Ok(()),
                Ok(Event::End) => {
                    Self::release_drained_input(copy);
                    return self.flush_wave(copy);
                }
                Ok(Event::Row { number, values, .. }) => {
                    let converted = match convert_row(&copy.spec, &values) {
                        Ok(converted) => converted,
                        Err(error) => {
                            drop(values);
                            if !copy.rows.is_empty() || copy.wave_charged > 0 {
                                self.flush_wave(copy)?;
                            }
                            return Err(error.with_context(copy.spec.at_line(number)));
                        }
                    };
                    drop(values);
                    if copy.bulk_layout.is_none() {
                        self.insert_single_row(copy, number, converted)?;
                    } else {
                        self.reserve_wave(
                            copy,
                            BufferedRow {
                                number,
                                values: converted,
                            },
                        )?;
                    }
                }
                Err(Refused { error, context }) => {
                    if !copy.rows.is_empty() || copy.wave_charged > 0 {
                        self.flush_wave(copy)?;
                    }
                    return Err(refusal(error, "").with_context(context));
                }
            }
        }
    }

    /// Single wave-flush seam: inserts the buffered wave through `Connection::bulk_insert_rows`
    /// when eligible (replaying row-by-row via `copy_insert` on row-level constraint failures for
    /// exact PG 19 `CONTEXT: COPY <table>, line <N>` attribution) and releases `Memory::Budget`
    /// charges strictly after dropping the row buffers (`free-before-refund`).
    fn flush_wave(&mut self, copy: &mut CopyIn) -> Result<(), PgError> {
        if copy.rows.is_empty() {
            copy.insert.clear_bindings();
            copy.wave_fixed_bytes = 0;
            copy.wave_var_bytes = 0;
            copy.wave_peak_scratch = 0;
            copy.wave_charged = 0;
            copy.wave_mode = WaveMode::Normal;
            copy.wave_held.clear();
            return Ok(());
        }
        let rows = std::mem::take(&mut copy.rows);
        let use_bulk = copy.bulk_layout.is_some() && copy.wave_mode == WaveMode::Normal;
        let result = if use_bulk {
            self.flush_wave_bulk(copy, &rows)
        } else {
            self.flush_wave_rows(copy, &rows)
        };
        drop(rows);
        copy.wave_fixed_bytes = 0;
        copy.wave_var_bytes = 0;
        copy.wave_peak_scratch = 0;
        copy.wave_charged = 0;
        copy.wave_mode = WaveMode::Normal;
        copy.wave_held.clear();
        result
    }

    fn flush_wave_bulk(&mut self, copy: &mut CopyIn, rows: &[BufferedRow]) -> Result<(), PgError> {
        let Some(first_number) = rows.first().map(|row| row.number) else {
            return Ok(());
        };
        let col_names: Vec<&str> = copy
            .spec
            .fields
            .iter()
            .map(|&col_idx| {
                copy.spec
                    .columns
                    .get(col_idx)
                    .map(|col| col.name.as_str())
                    .ok_or_else(|| {
                        PgError::error(
                            SqlState::INTERNAL_ERROR,
                            "a column of the copied table is missing",
                        )
                    })
            })
            .collect::<Result<_, _>>()?;
        copy.insert.reset().map_err(engine)?;
        let conn = Arc::clone(&copy.insert.get_program().connection);
        // PG 19 `COPY FROM` is a single statement whose immediate FK checks (`RI_FKey_check_ins`)
        // run as AFTER triggers at statement end (`AfterTriggerEndQuery`), matching `PostBatch`.
        let outcome = conn.bulk_insert_rows(
            &copy.spec.relname,
            Some(&col_names),
            rows,
            BulkInsertOpts {
                fk_check_mode: FkCheckMode::PostBatch,
            },
        );
        drop(conn);
        match outcome {
            Ok(outcome) => {
                let expected = u64::try_from(rows.len()).map_err(|_| {
                    PgError::error(SqlState::INTERNAL_ERROR, "COPY wave row count overflow")
                })?;
                if outcome.used_fast_path {
                    if outcome.rows_inserted != expected {
                        return Err(PgError::error(
                            SqlState::INTERNAL_ERROR,
                            format!(
                                "COPY bulk insert count mismatch: inserted {} of {} rows",
                                outcome.rows_inserted, expected
                            ),
                        )
                        .with_context(copy.spec.at_line(first_number)));
                    }
                } else {
                    copy.bulk_layout = None;
                }
                copy.copied = copy
                    .copied
                    .checked_add(outcome.rows_inserted)
                    .ok_or_else(|| {
                        PgError::error(SqlState::INTERNAL_ERROR, "COPY row count overflow")
                    })?;
                Ok(())
            }
            Err(
                error @ (LimboError::Constraint(_)
                | LimboError::ForeignKeyConstraint(_)
                | LimboError::Postgres { .. }),
            ) => {
                // `bulk_insert_rows` rolled back its statement savepoint atomically, leaving zero
                // rows from this wave applied. Replay row-by-row via `copy_insert` so the exact
                // lowest failing row produces PG 19 `CONTEXT: COPY <table>, line <N>` and SQLSTATE.
                self.flush_wave_rows(copy, rows)?;
                Err(copy_engine_error(&copy.spec.relname, error)
                    .with_context(copy.spec.at_line(first_number)))
            }
            Err(error) => Err(copy_engine_error(&copy.spec.relname, error)
                .with_context(copy.spec.at_line(first_number))),
        }
    }

    fn flush_wave_rows(&mut self, copy: &mut CopyIn, rows: &[BufferedRow]) -> Result<(), PgError> {
        let mut result = Ok(());
        for row in rows {
            let context = copy.spec.at_line(row.number);
            match self.copy_insert(copy, &row.values) {
                Ok(inserted) => {
                    copy.copied = copy.copied.checked_add(inserted).ok_or_else(|| {
                        PgError::error(SqlState::INTERNAL_ERROR, "COPY row count overflow")
                    })?;
                }
                Err(error) => {
                    result = Err(error.with_context(context));
                    break;
                }
            }
        }
        copy.insert.clear_bindings();
        result
    }

    fn copy_insert(&mut self, copy: &mut CopyIn, values: &[EngineValue]) -> Result<u64, PgError> {
        copy.insert.reset().map_err(engine)?;
        for (at, value) in values.iter().enumerate() {
            let index = at.checked_add(1).and_then(NonZero::new).ok_or_else(|| {
                PgError::error(SqlState::INTERNAL_ERROR, "a COPY has too many columns")
            })?;
            copy.insert.bind_at(index, value.clone()).map_err(engine)?;
        }
        match self.step(&mut copy.insert) {
            Ok(Ran::Done(changed)) => u64::try_from(changed).map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "negative row count from COPY insert",
                )
            }),
            // COPY doesn't wait for another session's transaction here.
            Ok(Ran::Waits(_)) => Err(engine(LimboError::SerializationFailure)),
            Err(error) => Err(copy_engine_error(&copy.spec.relname, error)),
        }
    }

    /// CopyDone: drains remaining rows, flushes the final wave, commits own transaction, and emits `COPY <N>`.
    fn copy_done(&mut self, copy: &mut CopyIn, out: &mut Vec<u8>) -> Result<(), PgError> {
        self.copy_drain(copy, true)?;
        Self::release_drained_input(copy);
        self.flush_wave(copy)?;
        if copy.own {
            self.conn_commit()?;
        }
        complete(out, &format!("COPY {}", copy.copied))
    }
}

impl Stop {
    /// A COPY began: its data is to come.
    pub(super) fn copy(copy: Box<CopyIn>) -> Self {
        Self::Copy(copy)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use amphora_engine::{ConnectOpts, Database, PlatformIO, PostgresDialect};
    use amphora_pg_analysis::copy::{CopyFormat, HeaderMode};
    use amphora_pg_analysis::{Column, Relations};
    use amphora_pg_catalog::SearchPath;
    use amphora_pg_catalog::data::type_oid;

    struct CustomSchemaRelations {
        public_oid: u32,
        rel_ns: u32,
        rel_name: String,
    }

    impl Relations for CustomSchemaRelations {
        fn namespace(&self, name: &str) -> Option<u32> {
            if name == "public" {
                Some(self.public_oid)
            } else {
                None
            }
        }

        fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
            if namespace == self.rel_ns && name == self.rel_name {
                Some(16384)
            } else {
                None
            }
        }

        fn name(&self, oid: u32) -> Option<(u32, String)> {
            (oid == 16384).then(|| (self.rel_ns, self.rel_name.clone()))
        }

        fn namespace_name(&self, oid: u32) -> Option<String> {
            if oid == self.public_oid {
                Some("public".to_owned())
            } else {
                Some("custom".to_owned())
            }
        }

        fn columns(&self, _oid: u32) -> Vec<Column> {
            vec![Column {
                name: "id".to_owned(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            }]
        }

        fn primary_key(&self, _relation: u32) -> Vec<usize> {
            Vec::new()
        }

        fn index(&self, _relation: u32, _name: &str) -> bool {
            false
        }
    }

    #[test]
    fn bulk_eligibility_rejects_non_public_schema_and_empty_fields() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("copy_elig.db");
        let db = Database::open_file(
            Arc::new(PlatformIO::new().unwrap()),
            path.to_str().unwrap(),
            Arc::new(PostgresDialect::new()),
        )
        .unwrap();
        let conn = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap();
        conn.execute("CREATE TABLE items (id int)").unwrap();

        let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let base_spec = Spec {
            relation: 16384,
            relname: "items".to_owned(),
            columns: vec![Column {
                name: "id".to_owned(),
                type_oid: type_oid::INT4,
                typmod: -1,
                not_null: false,
            }],
            fields: vec![0],
            format: CopyFormat::Text {
                delimiter: b'\t',
                null: "\\N".to_owned(),
                header: HeaderMode::None,
            },
            freeze: false,
        };

        // Positive control: `public` schema with non-empty fields is eligible.
        let public_rel = CustomSchemaRelations {
            public_oid: 2200,
            rel_ns: 2200,
            rel_name: "items".to_owned(),
        };
        let path_pub = SearchPath::new(&["public"], "ada", None, |n| public_rel.namespace(n));
        let sess_pub = amphora_pg_analysis::Session {
            path: &path_pub,
            relations: &public_rel,
            time_zone: &tz,
            now: None,
        };
        assert_eq!(
            bulk_plan_layout(&conn, &base_spec, &sess_pub).unwrap(),
            Some(BulkStagingLayout {
                table_cols: 1,
                table_col_name_bytes: 2,
                input_cols: 1,
                index_count: 0,
                cursor_count: 1,
                tracks_raw_rowids: false,
                rowid_alias_input_idx: None,
                omitted_default_payload_bytes: 0,
                omitted_record_header_bytes: 0,
                omitted_record_body_bytes: 0,
                uses_probe_reg: false,
                max_scratch_cols: 0,
            })
        );

        // Non-public schema fails closed to `copy_insert`.
        let custom_rel = CustomSchemaRelations {
            public_oid: 2200,
            rel_ns: 9999,
            rel_name: "items".to_owned(),
        };
        let sess_custom = amphora_pg_analysis::Session {
            path: &path_pub,
            relations: &custom_rel,
            time_zone: &tz,
            now: None,
        };
        assert_eq!(
            bulk_plan_layout(&conn, &base_spec, &sess_custom).unwrap(),
            None
        );

        // Empty column list (`DEFAULT VALUES`) fails closed to `copy_insert`.
        let mut empty_fields = base_spec;
        empty_fields.fields.clear();
        assert_eq!(
            bulk_plan_layout(&conn, &empty_fields, &sess_pub).unwrap(),
            None
        );
    }

    #[test]
    fn bulk_plan_layout_accounts_for_table_width_indexes_raw_rowids_and_defaults() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("copy_layout.db");
        let db = Database::open_file(
            Arc::new(PlatformIO::new().unwrap()),
            path.to_str().unwrap(),
            Arc::new(PostgresDialect::new()),
        )
        .unwrap();
        let conn = db
            .connect(
                ConnectOpts::new()
                    .with_versioned_storage()
                    .with_memory(amphora_engine::storage::versioned::memory::machine()),
            )
            .unwrap();
        conn.execute(
            "CREATE TABLE wide_idx (id int PRIMARY KEY, k int, note text DEFAULT 'it''s ok', raw bytea DEFAULT X'deadbeef', extra int)",
        )
        .unwrap();
        conn.execute("CREATE INDEX wide_idx_k ON wide_idx (k, extra)")
            .unwrap();
        conn.execute("CREATE TABLE vol_t (k int, r float8 DEFAULT (random()))")
            .unwrap();
        conn.execute("CREATE TABLE fn_chk_t (k int, CHECK (abs(k) >= 0))")
            .unwrap();
        conn.execute("CREATE TABLE auto_uniq_t (k int UNIQUE)")
            .unwrap();
        conn.execute("CREATE TABLE temp_trig_t (k int)").unwrap();
        conn.execute("CREATE TEMP TRIGGER tt_ins AFTER INSERT ON temp_trig_t BEGIN SELECT 1; END")
            .unwrap();

        let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let rel = CustomSchemaRelations {
            public_oid: 2200,
            rel_ns: 2200,
            rel_name: "wide_idx".to_owned(),
        };
        let path_pub = SearchPath::new(&["public"], "ada", None, |n| rel.namespace(n));
        let sess = amphora_pg_analysis::Session {
            path: &path_pub,
            relations: &rel,
            time_zone: &tz,
            now: None,
        };
        let spec = Spec {
            relation: 16384,
            relname: "wide_idx".to_owned(),
            columns: vec![
                Column {
                    name: "id".to_owned(),
                    type_oid: type_oid::INT4,
                    typmod: -1,
                    not_null: true,
                },
                Column {
                    name: "k".to_owned(),
                    type_oid: type_oid::INT4,
                    typmod: -1,
                    not_null: false,
                },
            ],
            fields: vec![0, 1],
            format: CopyFormat::Text {
                delimiter: b'\t',
                null: "\\N".to_owned(),
                header: HeaderMode::None,
            },
            freeze: false,
        };

        let layout = bulk_plan_layout(&conn, &spec, &sess).unwrap().unwrap();
        assert_eq!(layout.table_cols, 5);
        assert_eq!(layout.input_cols, 2);
        assert_eq!(layout.index_count, 1);
        assert!(layout.tracks_raw_rowids);
        assert_eq!(layout.rowid_alias_input_idx, Some(0));
        // "it's ok" (7 B) + X'deadbeef' (4 B) = 11 B cloned default payload per row.
        assert_eq!(layout.omitted_default_payload_bytes, 11);
        assert_eq!(layout.max_scratch_cols, 3);
        assert!(!layout.uses_probe_reg);

        let expected_per_row = 2 * std::mem::size_of::<EngineValue>()
            + 5 * std::mem::size_of::<EngineValue>()
            + std::mem::size_of::<EngineValue>()
            + 11
            + std::mem::size_of::<i64>()
            + 2 * std::mem::size_of::<usize>();
        assert_eq!(layout.per_row_bulk_bytes(0), Some(expected_per_row));

        for ineligible in ["vol_t", "fn_chk_t", "auto_uniq_t", "temp_trig_t"] {
            let inel_rel = CustomSchemaRelations {
                public_oid: 2200,
                rel_ns: 2200,
                rel_name: ineligible.to_owned(),
            };
            let inel_sess = amphora_pg_analysis::Session {
                path: &path_pub,
                relations: &inel_rel,
                time_zone: &tz,
                now: None,
            };
            let inel_spec = Spec {
                relation: 16384,
                relname: ineligible.to_owned(),
                columns: vec![Column {
                    name: "k".to_owned(),
                    type_oid: type_oid::INT4,
                    typmod: -1,
                    not_null: false,
                }],
                fields: vec![0],
                format: CopyFormat::Text {
                    delimiter: b'\t',
                    null: "\\N".to_owned(),
                    header: HeaderMode::None,
                },
                freeze: false,
            };
            assert_eq!(
                bulk_plan_layout(&conn, &inel_spec, &inel_sess).unwrap(),
                None,
                "engine-ineligible table `{ineligible}` must fail closed to copy_insert"
            );
        }
    }
}
