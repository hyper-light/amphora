//! COPY FROM STDIN on an engine connection (REL_19_0 src/backend/commands/copyfrom.c and copyfromparse.c):
//! rows arrive in CopyData messages across text, CSV, or binary formats, buffer into waves that span
//! messages (bounded by the Memory::Budget's room and [`wave_cap`]), flush through a single wave seam,
//! and finish on CopyDone or CopyFail.

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::num::NonZero;
use std::sync::Arc;

use amphora_engine::Numeric as EngineNumeric;
use amphora_engine::dialect::postgres::to_engine;
use amphora_engine::schema::allow_user_dml;
use amphora_engine::storage::machine_profile::MachineProfile;
use amphora_engine::storage::sqlite3_ondisk::varint_len;
use amphora_engine::storage::versioned::page::PAGE_SIZE;
use amphora_engine::storage::versioned::version::FreshCopySession;
use amphora_engine::types::{
    AsValueRef, Record, SerialType, TextRef as EngineTextRef, TextSubtype as EngineTextSubtype,
    ValueRef as EngineValueRef,
};
use amphora_engine::{
    BulkInsertOpts, Connection, FkCheckMode, LimboError, Statement, Value as EngineValue,
};
use amphora_engine_parser::ast::{self, Expr, Literal, UnaryOperator};
use amphora_pg_analysis::Value;
use amphora_pg_analysis::copy::{
    CopyFormat, CopyIn as Spec, Event, HeaderMode, Reader, Refused, copy_in,
};
use amphora_pg_catalog::data::type_oid;
use amphora_pg_parser::gram::{self, Parsed};
use amphora_pg_parser::tree::{Node, NodeId, Tree, Val};

use super::catalog::{GlobalUniqueIndexSpec, KeyMap, TableRanges};
use super::databases::{LiveRanges, TableSeqDefault};
use super::execute::{Block, Executor, HeldBytes, Ran, Stop, complete, engine, refusal};
use super::ranges::{
    KeyValue, encode_key_pos, encode_unique_key, hex_encode_lower, key_value_from_pg_text,
    unique_index_id, unique_index_key, unique_key_owner_group, unique_key_slot,
};
use super::remote::UniqueKeyOp;
use super::session::{Copy, Flow};
use super::wire::{self, PgError, SqlState};
use crate::memory::Charge;
use crate::reshard::GroupId;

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

/// Schema-derived transient heap layout for single-row streaming execution via `copy.insert`.
///
/// Mirrors the simultaneously live owned buffers inside [`Executor::insert_single_row`] and the
/// single-row `INSERT` VDBE program:
/// - owned row cells moved into `copy.insert` registers (or parameters when direct loading is
///   unavailable, in which case `Op::Variable` clones payloads into registers),
/// - any un-released pre-`MakeRecord` register copies (when dead-register release before
///   `MakeRecord` cannot be proved),
/// - the table row's serialized SQLite 3 record (`Op::MakeRecord`),
/// - secondary-index key copies and serialized index records (`emit_commit_phase`).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
struct SingleRowLayout {
    rowid_alias_input_idx: Option<usize>,
    omitted_record_header_bytes: usize,
    omitted_record_body_bytes: usize,
    /// For each secondary index on the table, the supplied `spec.fields` input positions copied
    /// into that index's key record (all supplied input positions for expression indexes).
    indexed_input_cols: Vec<Vec<usize>>,
}

impl SingleRowLayout {
    fn peak_bytes(
        &self,
        values: &[EngineValue],
        capacity: usize,
        direct_regs: bool,
        releases_before_make_record: bool,
    ) -> Option<usize> {
        let input_cells = buffered_cells_bytes(values, capacity)?;
        let mut cloned_payload: usize = 0;
        let mut table_hdr = self.omitted_record_header_bytes;
        let mut table_body = self.omitted_record_body_bytes;

        for (idx, val) in values.iter().enumerate() {
            cloned_payload = cloned_payload.checked_add(cloned_value_heap_bytes(val))?;
            if self.rowid_alias_input_idx != Some(idx) {
                let st = SerialType::from(val.as_value_ref());
                table_hdr = table_hdr.checked_add(varint_len(st.into()))?;
                table_body = table_body.checked_add(st.size())?;
            }
        }
        let table_record_bytes = Record::calc_header_size(table_hdr).checked_add(table_body)?;

        let param_clone_bytes = if direct_regs { 0 } else { cloned_payload };
        let pre_record_copy_bytes = if releases_before_make_record {
            0
        } else {
            cloned_payload
        };

        let mut index_extra_bytes: usize = 0;
        let rid_st = SerialType::i64();
        let rid_hdr = varint_len(rid_st.into());
        let rid_body = rid_st.size();
        for idx_cols in &self.indexed_input_cols {
            let mut idx_hdr = rid_hdr;
            let mut idx_body = rid_body;
            let mut idx_copy: usize = 0;
            for &input_idx in idx_cols {
                if let Some(val) = values.get(input_idx) {
                    idx_copy = idx_copy.checked_add(cloned_value_heap_bytes(val))?;
                    let st = SerialType::from(val.as_value_ref());
                    idx_hdr = idx_hdr.checked_add(varint_len(st.into()))?;
                    idx_body = idx_body.checked_add(st.size())?;
                }
            }
            let idx_record = Record::calc_header_size(idx_hdr).checked_add(idx_body)?;
            index_extra_bytes = index_extra_bytes
                .checked_add(idx_copy)?
                .checked_add(idx_record)?;
        }

        input_cells
            .checked_add(param_clone_bytes)?
            .checked_add(pre_record_copy_bytes)?
            .checked_add(table_record_bytes)?
            .checked_add(index_extra_bytes)
    }
}

/// A COPY under way.
///
/// `wave_held` and `input_held` are declared after `reader`, `insert`, and `rows` so Drop frees
/// all owned row/input/statement buffers before refunding `Memory::Budget` (`free-before-refund`).
pub(super) struct CopyIn {
    spec: Spec,
    reader: Reader,
    insert: Statement,
    insert_sql: String,
    direct_regs: Option<Vec<usize>>,
    releases_before_make_record: bool,
    single_layout: SingleRowLayout,
    rows: Vec<BufferedRow>,
    /// Active bottom-up fresh-tree COPY session for empty tables with no secondary indexes, FKs,
    /// or CHECK constraints (`L4`); declared before `wave_held` so Drop frees its packed buffer
    /// before refunding `Memory::Budget`.
    fresh_copy: Option<FreshCopySession>,
    /// True when `spec` uses plain `FORMAT text` without header and only fast-parseable scalar
    /// column types, allowing zero-allocation line decoding directly from CopyData frames.
    fresh_text_fast: bool,
    /// Lines consumed directly by the fast text path outside `reader`.
    fast_text_lines: u64,
    /// True once a `\.` end-of-data line was consumed: the rest of the stream is ignored.
    fast_text_eof: bool,
    /// How the stream's first line ends, which every later one must too.
    first_end: FirstEnd,
    /// Schema-derived transient staging layout for `Connection::bulk_insert_rows`, or `None` when
    /// this COPY streams row-by-row through `copy.insert`.
    bulk_layout: Option<BulkStagingLayout>,
    /// The most bytes the rows of a wave of several stage, beside its per-wave staging ([`wave_cap`]).
    wave_cap: usize,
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

/// How the first line of a text-format stream ends, as [`Reader`] read it: PostgreSQL takes it for every
/// line after it (`eol_type`, REL_19_0 src/backend/commands/copyfromparse.c, `CopyReadLineText`), so lines
/// are parsed past the reader only once it knows they end in a line feed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FirstEnd {
    /// Not read yet; whether the last byte given to the reader escapes the next.
    Unread {
        escaped: bool,
    },
    LineFeed,
    /// A carriage return, alone or before a line feed.
    CarriageReturn,
}

impl FirstEnd {
    /// The end after `bytes`, the next the reader was given.
    fn after(self, bytes: &[u8]) -> Self {
        let Self::Unread { mut escaped } = self else {
            return self;
        };
        for byte in bytes {
            match byte {
                b'\n' if !escaped => return Self::LineFeed,
                b'\r' if !escaped => return Self::CarriageReturn,
                _ => escaped = *byte == b'\\' && !escaped,
            }
        }
        Self::Unread { escaped }
    }
}

/// Whether the line feed after `line` is data: a backslash before it, itself not escaped (PostgreSQL 19,
/// COPY, "Text Format").
fn escapes_its_end(line: &[u8]) -> bool {
    let backslashes = line.iter().rev().take_while(|&&b| b == b'\\').count();
    backslashes & 1 == 1
}

/// What goes on once a COPY has ended.
pub(super) enum Then {
    Query(super::execute::Query),
    /// An Execute, whose answer no ReadyForQuery ends.
    Execute,
}

/// The most bytes the rows of a wave stage before it is flushed: one core's L2 cache as the machine
/// reports it ([`MachineProfile`]), else its L1d, else the engine's page. Rows are decoded into the
/// wave's staging and read back by the sorted bulk insert, so staging that fits the core's L2 is
/// read back from it; the wave's per-table staging (its cursors' pages, column names) is apart. Waves span CopyData messages, since pgbench sends one row per message
/// (`pgbench.c:5068-5075`, `fe-exec.c:2750`): this cap and the budget's room bound a wave, never the
/// client's framing (docs/design/postgres.md, "COPY waves span CopyData messages").
fn wave_cap() -> usize {
    MachineProfile::current()
        .ok()
        .and_then(|machine| machine.l2_bytes.or(machine.l1d_bytes))
        .map_or(PAGE_SIZE, NonZero::get)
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

/// Converts one decoded COPY value into an engine value without cloning owned text payloads.
fn to_engine_owned(oid: u32, value: Value) -> Result<EngineValue, LimboError> {
    match value {
        Value::Text(mut s) if oid == type_oid::BPCHAR => {
            let trimmed_len = s.trim_end_matches(' ').len();
            s.truncate(trimmed_len);
            Ok(EngineValue::build_text(s))
        }
        Value::Text(s) | Value::Unknown(s) => Ok(EngineValue::build_text(s)),
        other => to_engine(oid, &other),
    }
}

/// Converts one decoded COPY row in table-column order into engine values in `spec.fields` order,
/// consuming `row` so owned text payloads move directly without copying.
fn convert_row(spec: &Spec, mut row: Vec<Option<Value>>) -> Result<Vec<EngineValue>, PgError> {
    let mut converted = Vec::with_capacity(spec.fields.len());
    for &col_idx in &spec.fields {
        let column = spec.columns.get(col_idx).ok_or_else(|| {
            PgError::error(
                SqlState::INTERNAL_ERROR,
                "a column of the copied table is missing",
            )
        })?;
        let value = row
            .get_mut(col_idx)
            .ok_or_else(|| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "a column value of the copied row is missing",
                )
            })?
            .take();
        let stored = match value {
            None => EngineValue::Null,
            Some(value) => to_engine_owned(column.type_oid, value).map_err(engine)?,
        };
        converted.push(stored);
    }
    Ok(converted)
}

/// Extracts exact schema-derived byte-accounting metadata for single-row streaming execution via
/// `copy.insert` (table record overhead for omitted columns and secondary-index column coverage).
fn extract_single_row_layout(conn: &Arc<Connection>, spec: &Spec) -> SingleRowLayout {
    let schema = conn.current_schema();
    let Some(table) = schema.get_table(&spec.relname).and_then(|t| t.btree()) else {
        return SingleRowLayout::default();
    };

    let table_cols = table.columns();
    let mut table_col_to_input: Vec<Option<usize>> = vec![None; table_cols.len()];
    let mut rowid_alias_input_idx = None;
    for (input_idx, &col_idx) in spec.fields.iter().enumerate() {
        let Some(spec_col) = spec.columns.get(col_idx) else {
            continue;
        };
        let Some((table_col_idx, table_col)) = table.get_column(&spec_col.name) else {
            continue;
        };
        if table_col.is_rowid_alias() {
            rowid_alias_input_idx = Some(input_idx);
        }
        if let Some(slot) = table_col_to_input.get_mut(table_col_idx) {
            *slot = Some(input_idx);
        }
    }

    let null_header_bytes = varint_len(SerialType::null().into());
    let mut omitted_record_header_bytes: usize = 0;
    let mut omitted_record_body_bytes: usize = 0;
    for (table_col_idx, col) in table_cols.iter().enumerate() {
        if col.is_rowid_alias() {
            omitted_record_header_bytes =
                omitted_record_header_bytes.saturating_add(null_header_bytes);
            continue;
        }
        if table_col_to_input
            .get(table_col_idx)
            .copied()
            .flatten()
            .is_some()
        {
            continue;
        }
        if let Some(default_expr) = col.default.as_deref()
            && let Some(fp) =
                constant_default_footprint(default_expr, column_has_text_affinity(&col.ty_str))
        {
            omitted_record_header_bytes =
                omitted_record_header_bytes.saturating_add(fp.record_header_bytes);
            omitted_record_body_bytes =
                omitted_record_body_bytes.saturating_add(fp.record_body_bytes);
        } else {
            omitted_record_header_bytes =
                omitted_record_header_bytes.saturating_add(null_header_bytes);
        }
    }

    let mut indexed_input_cols = Vec::new();
    for idx in schema.get_indices(&table.name) {
        let mut cols = Vec::new();
        if idx.columns.iter().any(|c| c.expr.is_some()) {
            cols.extend(0..spec.fields.len());
        } else {
            for idx_col in &idx.columns {
                if let Some(Some(input_idx)) = table_col_to_input.get(idx_col.pos_in_table) {
                    cols.push(*input_idx);
                }
            }
        }
        indexed_input_cols.push(cols);
    }

    SingleRowLayout {
        rowid_alias_input_idx,
        omitted_record_header_bytes,
        omitted_record_body_bytes,
        indexed_input_cols,
    }
}

/// Returns `true` when `spec` is eligible for zero-allocation direct text line decoding.
fn supports_fast_text_parse(spec: &Spec) -> bool {
    if !matches!(
        spec.format,
        CopyFormat::Text {
            header: HeaderMode::None,
            ..
        }
    ) || spec.fields.is_empty()
    {
        return false;
    }
    spec.fields.iter().all(|&col_idx| {
        spec.columns.get(col_idx).is_some_and(|col| {
            matches!(
                col.type_oid,
                type_oid::INT2
                    | type_oid::INT4
                    | type_oid::INT8
                    | type_oid::TEXT
                    | type_oid::VARCHAR
                    | type_oid::BPCHAR
            )
        })
    })
}

/// Parses an unpadded ASCII signed base-10 integer into `i64` without UTF-8 or locale overhead.
#[inline]
fn parse_ascii_i64(bytes: &[u8]) -> Option<i64> {
    let (&first, rest) = bytes.split_first()?;
    let (negative, digits) = if first == b'-' {
        if rest.is_empty() {
            return None;
        }
        (true, rest)
    } else if first == b'+' {
        if rest.is_empty() {
            return None;
        }
        (false, rest)
    } else {
        (false, bytes)
    };
    let mut acc = 0i64;
    if negative {
        for &b in digits {
            if !b.is_ascii_digit() {
                return None;
            }
            let d = i64::from(b.checked_sub(b'0')?);
            acc = acc.checked_mul(10)?.checked_sub(d)?;
        }
    } else {
        for &b in digits {
            if !b.is_ascii_digit() {
                return None;
            }
            let d = i64::from(b.checked_sub(b'0')?);
            acc = acc.checked_mul(10)?.checked_add(d)?;
        }
    }
    Some(acc)
}

/// Attempts zero-allocation parsing of one unescaped `FORMAT text` line into `out`.
/// Returns `false` on any escape, carriage return, NULL on NOT NULL, field count mismatch, parse
/// error, or length overflow so callers fall back identically to `spec.row(...)`.
fn try_parse_fast_text_line<'a>(
    spec: &Spec,
    line: &'a [u8],
    delimiter: u8,
    null_bytes: &[u8],
    out: &mut Vec<EngineValueRef<'a>>,
) -> bool {
    if line.iter().any(|&b| b == b'\\' || b == b'\r' || b == 0) {
        return false;
    }
    out.clear();
    let expected = spec.fields.len();
    let mut start = 0usize;
    let mut field_idx = 0usize;
    let len = line.len();
    loop {
        let Some(&col_idx) = spec.fields.get(field_idx) else {
            return false;
        };
        let Some(col) = spec.columns.get(col_idx) else {
            return false;
        };
        let tail = match line.get(start..) {
            Some(t) => t,
            None => return false,
        };
        let (field, next_start) = match tail.iter().position(|&b| b == delimiter) {
            Some(rel) => {
                let end = match start.checked_add(rel) {
                    Some(e) => e,
                    None => return false,
                };
                let next = match end.checked_add(1) {
                    Some(n) => n,
                    None => return false,
                };
                match line.get(start..end) {
                    Some(f) => (f, Some(next)),
                    None => return false,
                }
            }
            None => (tail, None),
        };
        if field == null_bytes {
            if col.not_null {
                return false;
            }
            out.push(EngineValueRef::Null);
        } else {
            let val = match col.type_oid {
                type_oid::INT2 => {
                    let Some(v) = parse_ascii_i64(field) else {
                        return false;
                    };
                    if i16::try_from(v).is_err() {
                        return false;
                    }
                    EngineValueRef::Numeric(EngineNumeric::Integer(v))
                }
                type_oid::INT4 => {
                    let Some(v) = parse_ascii_i64(field) else {
                        return false;
                    };
                    if i32::try_from(v).is_err() {
                        return false;
                    }
                    EngineValueRef::Numeric(EngineNumeric::Integer(v))
                }
                type_oid::INT8 => {
                    let Some(v) = parse_ascii_i64(field) else {
                        return false;
                    };
                    EngineValueRef::Numeric(EngineNumeric::Integer(v))
                }
                type_oid::BPCHAR => {
                    let trimmed = {
                        let mut end = field.len();
                        while end > 0 {
                            let prev = end.saturating_sub(1);
                            if field.get(prev) == Some(&b' ') {
                                end = prev;
                            } else {
                                break;
                            }
                        }
                        match field.get(..end) {
                            Some(t) => t,
                            None => return false,
                        }
                    };
                    let Ok(s) = std::str::from_utf8(trimmed) else {
                        return false;
                    };
                    if let Some(max_chars) = col.typmod.checked_sub(4).filter(|&n| n > 0) {
                        let Ok(limit) = usize::try_from(max_chars) else {
                            return false;
                        };
                        let chars = if trimmed.is_ascii() {
                            trimmed.len()
                        } else {
                            s.chars().count()
                        };
                        if chars > limit {
                            return false;
                        }
                    }
                    EngineValueRef::Text(EngineTextRef::new(s, EngineTextSubtype::Text))
                }
                type_oid::TEXT | type_oid::VARCHAR => {
                    let Ok(s) = std::str::from_utf8(field) else {
                        return false;
                    };
                    if col.type_oid == type_oid::VARCHAR
                        && let Some(max_chars) = col.typmod.checked_sub(4).filter(|&n| n > 0)
                    {
                        let Ok(limit) = usize::try_from(max_chars) else {
                            return false;
                        };
                        let chars = if field.is_ascii() {
                            field.len()
                        } else {
                            s.chars().count()
                        };
                        if chars > limit {
                            return false;
                        }
                    }
                    EngineValueRef::Text(EngineTextRef::new(s, EngineTextSubtype::Text))
                }
                _ => return false,
            };
            out.push(val);
        }
        field_idx = match field_idx.checked_add(1) {
            Some(n) => n,
            None => return false,
        };
        match next_start {
            Some(next) if next <= len => start = next,
            None => break,
            _ => return false,
        }
    }
    field_idx == expected
}

/// Returns the byte offset immediately after the first line ending (`\r\n`, `\n`, or `\r`) in
/// `bytes`, keeping CRLF pairs intact.
fn first_eol_end(bytes: &[u8]) -> Option<usize> {
    let pos = bytes.iter().position(|&b| b == b'\n' || b == b'\r')?;
    if bytes.get(pos) == Some(&b'\r') && bytes.get(pos.saturating_add(1)) == Some(&b'\n') {
        pos.checked_add(2)
    } else {
        pos.checked_add(1)
    }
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
        let raw_insert = self.prepare(&text)?;
        let (insert, direct_regs, releases_before_make_record, single_layout, bulk_layout) = {
            let conn = Arc::clone(&raw_insert.get_program().connection);
            let (insert, direct_regs, releases_before_make_record) = conn
                .optimize_streaming_insert(raw_insert, spec.fields.len())
                .map_err(engine)?;
            let single_layout = extract_single_row_layout(&conn, spec);
            let session = self.analysis(None);
            let bulk_layout = bulk_plan_layout(&conn, spec, &session).map_err(engine)?;
            (
                insert,
                direct_regs,
                releases_before_make_record,
                single_layout,
                bulk_layout,
            )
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
        let mut fresh_copy = None;
        let mut wave_fixed_bytes = 0usize;
        let mut wave_charged = 0usize;
        let mut wave_held = Vec::new();
        if let Some(layout) = bulk_layout
            && let Some(fixed) = layout.fixed_wave_bytes()
        {
            match self.charge(fixed) {
                Ok(charge) => {
                    let col_names: Result<Vec<&str>, PgError> = spec
                        .fields
                        .iter()
                        .map(|&col_idx| {
                            spec.columns
                                .get(col_idx)
                                .map(|col| col.name.as_str())
                                .ok_or_else(|| {
                                    PgError::error(
                                        SqlState::INTERNAL_ERROR,
                                        "a column of the copied table is missing",
                                    )
                                })
                        })
                        .collect();
                    let col_names = col_names?;
                    let conn = Arc::clone(&insert.get_program().connection);
                    let maybe_fresh = conn
                        .try_begin_fresh_copy(&spec.relname, Some(&col_names))
                        .map_err(engine)?;
                    if let Some(session) = maybe_fresh {
                        if let Some(charge) = charge {
                            wave_held.push(charge);
                        }
                        wave_fixed_bytes = fixed;
                        wave_charged = fixed;
                        fresh_copy = Some(session);
                    }
                }
                Err(err) if err.code == SqlState::OUT_OF_MEMORY => {}
                Err(err) => return Err(err),
            }
        }
        let fresh_text_fast = supports_fast_text_parse(spec);
        let reader = spec.reader();
        Ok(Box::new(CopyIn {
            spec: spec.clone(),
            reader,
            insert,
            insert_sql: text,
            direct_regs,
            releases_before_make_record,
            single_layout,
            rows: Vec::new(),
            fresh_copy,
            fresh_text_fast,
            fast_text_lines: 0,
            fast_text_eof: false,
            first_end: FirstEnd::Unread { escaped: false },
            bulk_layout,
            wave_cap: wave_cap(),
            wave_fixed_bytes,
            wave_var_bytes: 0,
            wave_peak_scratch: 0,
            wave_charged,
            wave_held,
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
        if let Some(split_copy) = self.split_copying.take() {
            return self.split_copy_message(split_copy, message, out);
        }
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
            .with_context(
                copy.spec.at_line(
                    copy.reader
                        .number()
                        .saturating_add(copy.fast_text_lines)
                        .saturating_add(1),
                ),
            )),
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
                drop(copy);
                let flow_on_done = match then {
                    Then::Query(_) => Flow::Done,
                    Then::Execute => Flow::Refused,
                };
                self.refuse_or_replicate_oid(&error, flow_on_done, out)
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
        if !copy.rows.is_empty() || (copy.fresh_copy.is_none() && copy.wave_charged > 0) {
            self.flush_wave(copy)?;
        } else if copy.fresh_copy.is_some() {
            self.flush_fresh_copy_wave(copy)?;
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

    /// Releases input budget charges whenever the streaming reader has drained every buffered byte.
    fn release_drained_input(copy: &mut CopyIn) {
        copy.reader.compact_if_empty();
        if copy.reader.buffered_bytes() == 0 {
            copy.input_held.clear();
            copy.input_charged = 0;
        }
    }

    /// Streams a `FreshCopySession`'s packed wave directly into its active bottom-up fresh tree
    /// builder (or live leaf batches on overflow/conflict) and refunds variable session budget
    /// charges while keeping `wave_fixed_bytes` intact.
    fn flush_fresh_copy_wave(&mut self, copy: &mut CopyIn) -> Result<(), PgError> {
        let Some(fresh) = copy.fresh_copy.as_mut() else {
            return Ok(());
        };
        if fresh.buffered_rows() == 0 {
            return Ok(());
        }
        let _ = fresh.flush_wave().map_err(engine)?;
        let fixed = copy.wave_fixed_bytes;
        Self::release_wave_charges(copy);
        if fixed > 0
            && let Ok(charge) = self.charge(fixed)
        {
            if let Some(charge) = charge {
                copy.wave_held.push(charge);
            }
            copy.wave_fixed_bytes = fixed;
            copy.wave_charged = fixed;
        }
        Ok(())
    }

    /// Pushes one borrowed row into `copy.fresh_copy`, charging packed buffer capacity strictly
    /// before allocation against `Memory::Budget` (capped at `copy.wave_cap` so waves stream
    /// bottom-up into `FreshTreeBuilder` with bounded session heap and fail closed `53200` when a
    /// single row exceeds the budget).
    fn push_fresh_row_refs(
        &mut self,
        copy: &mut CopyIn,
        number: u64,
        refs: &[EngineValueRef<'_>],
    ) -> Result<(), PgError> {
        let entry_bytes = {
            let Some(fresh) = copy.fresh_copy.as_ref() else {
                return Err(PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "fresh COPY session missing",
                ));
            };
            fresh.estimate_row_entry_bytes(refs).map_err(|error| {
                copy.fresh_copy = None;
                Self::release_wave_charges(copy);
                copy_engine_error(&copy.spec.relname, error).with_context(copy.spec.at_line(number))
            })?
        };

        let needs_cap_flush = copy.fresh_copy.as_ref().is_some_and(|fresh| {
            fresh.buffered_rows() > 0
                && fresh
                    .packed_len()
                    .checked_add(entry_bytes)
                    .is_none_or(|n| n > copy.wave_cap)
        });
        if needs_cap_flush {
            self.flush_fresh_copy_wave(copy)?;
        }

        loop {
            let (cur_len, cur_cap, buffered_rows) = {
                let Some(fresh) = copy.fresh_copy.as_ref() else {
                    return Err(PgError::error(
                        SqlState::INTERNAL_ERROR,
                        "fresh COPY session missing",
                    ));
                };
                (
                    fresh.packed_len(),
                    fresh.packed_capacity(),
                    fresh.buffered_rows(),
                )
            };
            let next_len = cur_len
                .checked_add(entry_bytes)
                .ok_or_else(Self::oom_overflow)?;
            let target_cap = if next_len <= cur_cap {
                cur_cap
            } else if buffered_rows == 0 {
                next_len
            } else {
                cur_cap
                    .saturating_mul(2)
                    .max(next_len)
                    .min(copy.wave_cap.max(next_len))
            };
            let needed = copy
                .wave_fixed_bytes
                .checked_add(target_cap)
                .ok_or_else(Self::oom_overflow)?;
            if needed <= copy.wave_charged {
                if let Some(fresh) = copy.fresh_copy.as_mut() {
                    fresh
                        .reserve_packed_exact(target_cap)
                        .map_err(|err| copy_engine_error(&copy.spec.relname, err))?;
                }
                break;
            }
            let deficit = needed
                .checked_sub(copy.wave_charged)
                .ok_or_else(Self::oom_overflow)?;
            let charged = match self.charge(deficit) {
                Ok(c) => Ok(c),
                Err(err) if err.code == SqlState::OUT_OF_MEMORY => {
                    Self::release_drained_input(copy);
                    if buffered_rows == 0 {
                        self.charge(deficit)
                    } else {
                        Err(err)
                    }
                }
                Err(err) => Err(err),
            };
            match charged {
                Ok(charge) => {
                    if let Some(charge) = charge {
                        copy.wave_held.push(charge);
                    }
                    copy.wave_charged = copy
                        .wave_charged
                        .checked_add(deficit)
                        .ok_or_else(Self::oom_overflow)?;
                    if let Some(fresh) = copy.fresh_copy.as_mut() {
                        fresh
                            .reserve_packed_exact(target_cap)
                            .map_err(|err| copy_engine_error(&copy.spec.relname, err))?;
                    }
                    break;
                }
                Err(err) if err.code == SqlState::OUT_OF_MEMORY => {
                    if buffered_rows > 0 {
                        self.flush_fresh_copy_wave(copy)?;
                        continue;
                    }
                    copy.fresh_copy = None;
                    Self::release_wave_charges(copy);
                    return Err(err);
                }
                Err(err) => {
                    copy.fresh_copy = None;
                    Self::release_wave_charges(copy);
                    return Err(err);
                }
            }
        }

        let Some(fresh) = copy.fresh_copy.as_mut() else {
            return Err(PgError::error(
                SqlState::INTERNAL_ERROR,
                "fresh COPY session missing",
            ));
        };
        if let Err(error) = fresh.push_borrowed_refs(refs) {
            copy.fresh_copy = None;
            Self::release_wave_charges(copy);
            return Err(copy_engine_error(&copy.spec.relname, error)
                .with_context(copy.spec.at_line(number)));
        }
        copy.copied = copy
            .copied
            .checked_add(1)
            .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "COPY row count overflow"))?;
        Ok(())
    }

    /// Pushes one owned row into `copy.fresh_copy` (CSV, BINARY, or escaped/split TEXT rows),
    /// transiently charging the live owned `values` footprint alongside `fresh.packed` so peak
    /// live memory stays strictly within `Memory::Budget`.
    fn push_fresh_row_owned(
        &mut self,
        copy: &mut CopyIn,
        number: u64,
        values: &[EngineValue],
    ) -> Result<(), PgError> {
        let mut owned_bytes = values
            .len()
            .checked_mul(std::mem::size_of::<EngineValue>())
            .ok_or_else(Self::oom_overflow)?;
        for v in values {
            let extra = match v {
                EngineValue::Text(t) => t.as_str().len(),
                EngineValue::Blob(b) => b.len(),
                EngineValue::Null | EngineValue::Numeric(_) => 0,
            };
            owned_bytes = owned_bytes
                .checked_add(extra)
                .ok_or_else(Self::oom_overflow)?;
        }
        let _owned_charge = match self.charge(owned_bytes) {
            Ok(c) => c,
            Err(err) if err.code == SqlState::OUT_OF_MEMORY => {
                Self::release_drained_input(copy);
                if copy
                    .fresh_copy
                    .as_ref()
                    .is_some_and(|f| f.buffered_rows() > 0)
                {
                    self.flush_fresh_copy_wave(copy)?;
                }
                match self.charge(owned_bytes) {
                    Ok(c) => c,
                    Err(e) => {
                        copy.fresh_copy = None;
                        Self::release_wave_charges(copy);
                        return Err(e);
                    }
                }
            }
            Err(err) => {
                copy.fresh_copy = None;
                Self::release_wave_charges(copy);
                return Err(err);
            }
        };
        let mut refs: Vec<EngineValueRef<'_>> = Vec::with_capacity(values.len());
        for v in values {
            refs.push(v.as_value_ref());
        }
        self.push_fresh_row_refs(copy, number, &refs)
    }

    /// Releases held wave budget charges once row/statement buffers have been dropped.
    fn release_wave_charges(copy: &mut CopyIn) {
        copy.wave_fixed_bytes = 0;
        copy.wave_var_bytes = 0;
        copy.wave_peak_scratch = 0;
        copy.wave_charged = 0;
        copy.wave_held.clear();
    }

    /// Reserves `Memory::Budget` room for `row` (including the per-row and primary per-wave
    /// staging buffers of `Connection::bulk_insert_rows` when `bulk_layout` is `Some`, plus
    /// `copy.rows` capacity growth); if full, flushes the wave and drops its charges before
    /// starting a fresh wave or streaming the single row via [`Self::insert_single_row`].
    fn reserve_wave(&mut self, copy: &mut CopyIn, row: BufferedRow) -> Result<(), PgError> {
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
            if next_var > copy.wave_cap {
                self.flush_wave(copy)?;
            } else if needed <= copy.wave_charged {
                Self::reserve_rows_slots(&mut copy.rows, growth_slots)?;
                copy.wave_fixed_bytes = next_fixed;
                copy.wave_var_bytes = next_var;
                copy.wave_peak_scratch = next_peak_scratch;
                copy.rows.push(row);
                return Ok(());
            } else {
                let deficit = needed
                    .checked_sub(copy.wave_charged)
                    .ok_or_else(Self::oom_overflow)?;
                // Double only the per-row variable budget so O(1) per-wave fixed overhead is never
                // amplified geometrically and `wave_held` stays O(log(budget)); the doubling stops
                // at `wave_cap`, since `next_var` above it flushes the wave and no row reaches it.
                let var_charged = copy
                    .wave_charged
                    .checked_sub(copy.wave_fixed_bytes)
                    .ok_or_else(Self::oom_overflow)?;
                let max_var_grant = copy.wave_cap.saturating_sub(var_charged);
                let grant = deficit.max(var_charged.min(max_var_grant));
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
        }

        // Release any lingering single-row charge before attempting a fresh bulk wave.
        if copy.wave_charged > 0 {
            Self::release_wave_charges(copy);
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
                copy.rows.push(row);
                Ok(())
            }
            Err(err) if err.code == SqlState::OUT_OF_MEMORY => {
                // Retry once after releasing any warm drained input lease before falling back.
                if copy.reader.buffered_bytes() == 0 && copy.input_charged > 0 {
                    Self::release_drained_input(copy);
                    if let Ok(charge) = self.charge(fresh_total) {
                        Self::reserve_rows_slots(&mut copy.rows, 1)?;
                        if let Some(charge) = charge {
                            copy.wave_held.push(charge);
                        }
                        copy.wave_charged = fresh_total;
                        copy.wave_fixed_bytes = fresh_fixed;
                        copy.wave_var_bytes = fresh_var;
                        copy.wave_peak_scratch = fresh_peak_scratch;
                        copy.rows.push(row);
                        return Ok(());
                    }
                }
                // Bulk staging exceeded the remaining budget: stream this row directly through the
                // single-row path under its exact single-row peak footprint.
                self.insert_single_row(copy, row.number, row.values)
            }
            Err(error) => Err(error),
        }
    }

    /// Streams one decoded row directly through `copy_insert`, charging its exact schema-derived
    /// peak live transient footprint (`SingleRowLayout::peak_bytes`: owned cells moved into
    /// `copy.insert`, any fallback parameter/pre-record copies, serialized table record, and
    /// secondary-index staging) against `Memory::Budget` while keeping `wave_held` at
    /// O(log(max_row_bytes)).
    fn insert_single_row(
        &mut self,
        copy: &mut CopyIn,
        number: u64,
        values: Vec<EngineValue>,
    ) -> Result<(), PgError> {
        let row_bytes = copy
            .single_layout
            .peak_bytes(
                &values,
                values.capacity(),
                copy.direct_regs.is_some(),
                copy.releases_before_make_record,
            )
            .ok_or_else(Self::oom_overflow)?;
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
                Err(err) if err.code == SqlState::OUT_OF_MEMORY => {
                    Self::release_drained_input(copy);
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
        match self.copy_insert(copy, values) {
            Ok(inserted) => {
                copy.copied = copy.copied.checked_add(inserted).ok_or_else(|| {
                    PgError::error(SqlState::INTERNAL_ERROR, "COPY row count overflow")
                })?;
                Ok(())
            }
            Err(error) => Err(error.with_context(context)),
        }
    }

    /// CopyData: charge input and decode rows into the wave under way (or single-row streaming),
    /// compacting drained input buffers at row boundaries. The wave outlives the message: it is
    /// flushed when full ([`Self::reserve_wave`], [`Self::reserve_input`]), before a refused row's
    /// error ([`Self::copy_drain`]), and at CopyDone; a CopyFail drops it unflushed.
    fn copy_data(&mut self, copy: &mut CopyIn, data: &[u8]) -> Result<(), PgError> {
        if copy.fast_text_eof {
            return Ok(());
        }
        let line_oriented = matches!(
            copy.spec.format,
            CopyFormat::Text { .. } | CopyFormat::Csv { .. }
        );
        let mut remaining = data;
        while !remaining.is_empty() {
            let fast = copy.fresh_copy.is_some() && copy.fresh_text_fast;
            if fast && copy.first_end == FirstEnd::LineFeed && copy.reader.buffered_bytes() == 0 {
                remaining = self.copy_fast_lines(copy, remaining)?;
                if copy.fast_text_eof || remaining.is_empty() {
                    break;
                }
            }
            // A row that spans CopyData frames is closed at its first line end, so `copy.reader` compacts its
            // buffer and refunds `input_held` before the row runs; so is a line the fast path left to the
            // reader, which takes no more than that line.
            let by_line = copy.reader.buffered_bytes() > 0
                || (fast && copy.first_end != FirstEnd::CarriageReturn);
            let mut split_at = if line_oriented && by_line {
                first_eol_end(remaining).unwrap_or(remaining.len())
            } else {
                remaining.len()
            };
            match self.reserve_input(copy, split_at) {
                Ok(()) => {}
                Err(err) if err.code == SqlState::OUT_OF_MEMORY && line_oriented => {
                    let Some(eol_end) = first_eol_end(remaining).filter(|&end| end < split_at)
                    else {
                        return Err(err);
                    };
                    split_at = eol_end;
                    self.reserve_input(copy, split_at)?;
                }
                Err(err) => return Err(err),
            }
            let (piece, rest) = remaining.split_at_checked(split_at).ok_or_else(|| {
                PgError::error(SqlState::INTERNAL_ERROR, "COPY chunk split out of bounds")
            })?;
            copy.first_end = copy.first_end.after(piece);
            copy.reader.push(piece);
            self.copy_drain(copy, false)?;
            Self::release_drained_input(copy);
            if copy.fast_text_eof {
                break;
            }
            remaining = rest;
        }
        // Only a wave of buffered rows or an active fresh-tree session outlives its message: a row
        // streamed alone was inserted and its bindings cleared, so its charge goes back now.
        if copy.rows.is_empty() && copy.fresh_copy.is_none() && copy.wave_charged > 0 {
            Self::release_wave_charges(copy);
        }
        Ok(())
    }

    /// Decodes the plain lines at the front of `data` straight into the fresh tree, past the reader, which
    /// holds nothing and knows that lines end in a line feed. What is left begins with a line for the reader:
    /// one whose line feed is data, one with a carriage return, or the start of one not whole yet.
    fn copy_fast_lines<'a>(
        &mut self,
        copy: &mut CopyIn,
        data: &'a [u8],
    ) -> Result<&'a [u8], PgError> {
        let CopyFormat::Text {
            delimiter,
            ref null,
            header: HeaderMode::None,
        } = copy.spec.format
        else {
            return Ok(data);
        };
        let null_bytes = null.as_bytes().to_vec();
        let mut remaining = data;
        let mut field_refs: Vec<EngineValueRef<'_>> = Vec::with_capacity(copy.spec.fields.len());
        while let Some(nl_pos) = remaining.iter().position(|&b| b == b'\n') {
            let (Some(line), Some(rest)) = (
                remaining.get(..nl_pos),
                nl_pos.checked_add(1).and_then(|next| remaining.get(next..)),
            ) else {
                break;
            };
            if escapes_its_end(line) || line.contains(&b'\r') {
                break;
            }
            if line == b"\\." {
                copy.fast_text_eof = true;
                return Ok(rest);
            }
            let line_number = copy
                .fast_text_lines
                .saturating_add(copy.reader.number())
                .saturating_add(1);
            if try_parse_fast_text_line(&copy.spec, line, delimiter, &null_bytes, &mut field_refs) {
                copy.fast_text_lines = copy.fast_text_lines.saturating_add(1);
                self.push_fresh_row_refs(copy, line_number, &field_refs)?;
            } else {
                let parsed = {
                    let session = self.analysis(Some(self.began));
                    copy.spec.row(line_number, line, &session)
                };
                match parsed {
                    Ok(values) => {
                        copy.fast_text_lines = copy.fast_text_lines.saturating_add(1);
                        let converted = convert_row(&copy.spec, values).map_err(|error| {
                            copy.fresh_copy = None;
                            error.with_context(copy.spec.at_line(line_number))
                        })?;
                        self.push_fresh_row_owned(copy, line_number, &converted)?;
                    }
                    Err(Refused { error, context }) => {
                        copy.fresh_copy = None;
                        return Err(refusal(error, "").with_context(context));
                    }
                }
            }
            remaining = rest;
        }
        Ok(remaining)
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
                    // Bytes after a text stream's end are ignored; a binary one's reader refuses them.
                    copy.fast_text_eof |= matches!(copy.spec.format, CopyFormat::Text { .. });
                    Self::release_drained_input(copy);
                    if copy.fresh_copy.is_some() {
                        return Ok(());
                    }
                    return self.flush_wave(copy);
                }
                Ok(Event::Row { number, values, .. }) => {
                    // Release/compact the reader's input buffer immediately whenever this row
                    // drained all buffered bytes so input capacity never overlaps row execution.
                    Self::release_drained_input(copy);
                    let true_number = number.saturating_add(copy.fast_text_lines);
                    let converted = match convert_row(&copy.spec, values) {
                        Ok(converted) => converted,
                        Err(error) => {
                            copy.fresh_copy = None;
                            if !copy.rows.is_empty() || copy.wave_charged > 0 {
                                self.flush_wave(copy)?;
                            }
                            return Err(error.with_context(copy.spec.at_line(true_number)));
                        }
                    };
                    if copy.fresh_copy.is_some() {
                        self.push_fresh_row_owned(copy, true_number, &converted)?;
                    } else if copy.bulk_layout.is_none() {
                        self.insert_single_row(copy, true_number, converted)?;
                    } else {
                        self.reserve_wave(
                            copy,
                            BufferedRow {
                                number: true_number,
                                values: converted,
                            },
                        )?;
                    }
                }
                Err(Refused { error, mut context }) => {
                    if copy.fast_text_lines > 0 {
                        let reader_num = copy.reader.number();
                        let adjusted = reader_num.saturating_add(copy.fast_text_lines);
                        let old_tag = format!("line {reader_num}");
                        let new_tag = format!("line {adjusted}");
                        context = context.replacen(&old_tag, &new_tag, 1);
                    }
                    copy.fresh_copy = None;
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
        Self::release_drained_input(copy);
        if copy.rows.is_empty() {
            copy.insert.clear_bindings();
            Self::release_wave_charges(copy);
            return Ok(());
        }
        let rows = std::mem::take(&mut copy.rows);
        let result = if copy.bulk_layout.is_some() {
            self.flush_wave_bulk(copy, rows)
        } else {
            self.flush_wave_rows(copy, rows)
        };
        Self::release_wave_charges(copy);
        result
    }

    fn flush_wave_bulk(
        &mut self,
        copy: &mut CopyIn,
        rows: Vec<BufferedRow>,
    ) -> Result<(), PgError> {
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
            &rows,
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

    fn flush_wave_rows(
        &mut self,
        copy: &mut CopyIn,
        rows: Vec<BufferedRow>,
    ) -> Result<(), PgError> {
        let mut result = Ok(());
        for row in rows {
            let context = copy.spec.at_line(row.number);
            match self.copy_insert(copy, row.values) {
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
        result
    }

    fn copy_insert(&mut self, copy: &mut CopyIn, values: Vec<EngineValue>) -> Result<u64, PgError> {
        Connection::load_streaming_insert_row(
            &mut copy.insert,
            &mut copy.direct_regs,
            &mut copy.releases_before_make_record,
            &copy.insert_sql,
            values,
        )
        .map_err(engine)?;
        let result = match self.step(&mut copy.insert) {
            Ok(Ran::Done(changed)) => u64::try_from(changed).map_err(|_| {
                PgError::error(
                    SqlState::INTERNAL_ERROR,
                    "negative row count from COPY insert",
                )
            }),
            // COPY doesn't wait for another session's transaction here.
            Ok(Ran::Waits(_)) => Err(engine(LimboError::SerializationFailure)),
            Err(error) => Err(copy_engine_error(&copy.spec.relname, error)),
        };
        // Release statement register and parameter buffers immediately so wide-row payloads never
        // linger inside `copy.insert` while subsequent rows are parsed or converted.
        copy.insert.clear_bindings();
        match result {
            Ok(inserted) => {
                copy.insert.reset().map_err(engine)?;
                Ok(inserted)
            }
            Err(error) => {
                let _ = copy.insert.reset();
                Err(error)
            }
        }
    }

    /// CopyDone: drains remaining rows, flushes the final wave or publishes the fresh tree,
    /// commits own transaction, and emits `COPY <N>`.
    fn copy_done(&mut self, copy: &mut CopyIn, out: &mut Vec<u8>) -> Result<(), PgError> {
        if !copy.fast_text_eof {
            self.copy_drain(copy, true)?;
        }
        Self::release_drained_input(copy);
        if let Some(fresh) = copy.fresh_copy.take() {
            let res = fresh
                .finish()
                .map_err(|err| copy_engine_error(&copy.spec.relname, err));
            Self::release_wave_charges(copy);
            let _ = res?;
        } else {
            self.flush_wave(copy)?;
        }
        if copy.own {
            self.conn_commit()?;
        }
        complete(out, &format!("COPY {}", copy.copied))
    }

    /// Starts a cross-range / sequence-default / global-unique-aware `COPY FROM STDIN` (`W49-5b`).
    /// Emits `CopyInResponse` (`'G'`) and installs [`SplitCopyIn`] on `self.split_copying`.
    pub(super) fn split_copy_begin(
        &mut self,
        sql: &str,
        tree: &Tree,
        id: NodeId,
        live: Arc<LiveRanges>,
        home: GroupId,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        self.writable("COPY FROM")?;
        let mut spec = {
            let session = self.analysis(Some(self.began));
            copy_in(tree, id, &session)
                .map_err(|e| refusal(e, sql))?
                .ok_or_else(|| PgError::error(SqlState::INTERNAL_ERROR, "not a COPY"))?
        };
        let table_name = spec.relname.clone();
        let table_oid = spec.relation;
        let all_seq_defaults = self.fetch_table_seq_defaults(&table_name)?;
        // Mark omitted columns that have sequence defaults as nullable during PG19 row parsing so
        // `Reader` accepts omitted SERIAL/IDENTITY columns before we evaluate them below.
        let mut omitted_seq_defaults: Vec<(usize, TableSeqDefault)> = Vec::new();
        for def in &all_seq_defaults {
            if let Some(col_idx) = spec
                .columns
                .iter()
                .position(|c| c.name.eq_ignore_ascii_case(&def.column_name))
                && !spec.fields.contains(&col_idx)
            {
                if let Some(col) = spec.columns.get_mut(col_idx) {
                    col.not_null = false;
                }
                omitted_seq_defaults.push((col_idx, def.clone()));
            }
        }
        // Also defer NOT NULL checks for omitted columns that have SQL defaults in `pg_attribute`,
        // and capture ordinary (non-sequence) column DEFAULT expressions so split COPY evaluates
        // them BEFORE computing global UNIQUE secondary index keys (`W49-5c` B12).
        let _ = self.allow_omitted_defaults(&mut spec);
        let schema_defaults = self.table_column_default_exprs(&table_name)?;
        let mut omitted_plain_defaults: Vec<(usize, String, String, u32)> = Vec::new();
        for (col_idx, col) in spec.columns.iter().enumerate() {
            if spec.fields.contains(&col_idx)
                || omitted_seq_defaults.iter().any(|(i, _)| *i == col_idx)
            {
                continue;
            }
            if let Some(default_sql) = schema_defaults
                .iter()
                .find(|(name, _)| name.eq_ignore_ascii_case(&col.name))
                .map(|(_, expr)| expr.clone())
            {
                omitted_plain_defaults.push((col_idx, col.name.clone(), default_sql, col.type_oid));
            }
        }

        let table_ranges = live.ranges.tables.get(&table_oid).cloned();
        let pk_attnums = self.catalog_primary_key_attnums(table_oid);
        let mut pk_indices = Vec::with_capacity(pk_attnums.len());
        for attnum in pk_attnums {
            if let Some(idx) = attnum.checked_sub(1)
                && let Some(col) = spec.columns.get(idx)
            {
                pk_indices.push((idx, col.type_oid));
            }
        }
        let unique_indexes = self.resolve_table_global_unique_indexes(table_oid, &table_name);
        let mut all_target_col_names = Vec::with_capacity(
            spec.fields
                .len()
                .saturating_add(omitted_seq_defaults.len())
                .saturating_add(omitted_plain_defaults.len()),
        );
        for &at in &spec.fields {
            if let Some(col) = spec.columns.get(at) {
                all_target_col_names.push(col.name.clone());
            }
        }
        for (_, def) in &omitted_seq_defaults {
            all_target_col_names.push(def.column_name.clone());
        }
        for (_, col_name, _, _) in &omitted_plain_defaults {
            all_target_col_names.push(col_name.clone());
        }

        let format_code: u8 = match spec.format {
            CopyFormat::Text { .. } | CopyFormat::Csv { .. } => 0,
            CopyFormat::Binary => 1,
        };
        let col_count = u16::try_from(spec.fields.len())
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "too many COPY columns"))?;
        wire::message(out, b'G', |body| {
            body.push(format_code);
            body.extend_from_slice(&col_count.to_be_bytes());
            let col_fmt = u16::from(format_code).to_be_bytes();
            for _ in 0..col_count {
                body.extend_from_slice(&col_fmt);
            }
        })?;
        let own = self.block == Block::None;
        let reader = spec.reader();
        self.split_copying = Some(Box::new(SplitCopyIn {
            spec,
            reader,
            live,
            home,
            table_ranges,
            pk_indices,
            unique_indexes,
            omitted_seq_defaults,
            omitted_plain_defaults,
            all_target_col_names,
            rows_by_group: BTreeMap::new(),
            unique_ops_by_group: BTreeMap::new(),
            seen_pks: BTreeSet::new(),
            seen_unique_keys: BTreeSet::new(),
            eof_seen: false,
            copied: 0,
            own,
            held: Vec::new(),
        }));
        Ok(Flow::CopyIn)
    }

    fn split_copy_message(
        &mut self,
        mut copy: Box<SplitCopyIn>,
        message: Copy<'_>,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let ended: Result<Option<Flow>, PgError> = match message {
            Copy::Data(data) => {
                if !copy.eof_seen {
                    let charge = match self.lease_charge(data.len()) {
                        Ok(c) => c,
                        Err(err) => {
                            for c in copy.held.drain(..) {
                                self.refund_charge(c);
                            }
                            self.record_routed_error_pub(&err, out)?;
                            return Ok(Flow::Done);
                        }
                    };
                    copy.held.push(charge);
                    copy.reader.push(data);
                    if let Err(err) = self.split_copy_drain(&mut copy, false) {
                        for c in copy.held.drain(..) {
                            self.refund_charge(c);
                        }
                        Err(err)
                    } else {
                        self.split_copying = Some(copy);
                        return Ok(Flow::CopyIn);
                    }
                } else {
                    self.split_copying = Some(copy);
                    return Ok(Flow::CopyIn);
                }
            }
            Copy::Fail(reason) => {
                for c in copy.held.drain(..) {
                    self.refund_charge(c);
                }
                let line = copy.reader.number().saturating_add(1);
                let ctx = copy.spec.at_line(line);
                Err(PgError::error(
                    SqlState::new("57014"),
                    format!("COPY from stdin failed: {reason}"),
                )
                .with_context(ctx))
            }
            Copy::Done => {
                if !copy.eof_seen {
                    if let Err(err) = self.split_copy_drain(&mut copy, true) {
                        for c in copy.held.drain(..) {
                            self.refund_charge(c);
                        }
                        Err(err)
                    } else {
                        self.finish_split_copy(*copy, out).map(Some)
                    }
                } else {
                    self.finish_split_copy(*copy, out).map(Some)
                }
            }
        };
        match ended {
            Ok(Some(flow)) => Ok(flow),
            Ok(None) => Ok(Flow::Done),
            Err(err) => {
                self.record_routed_error_pub(&err, out)?;
                Ok(Flow::Done)
            }
        }
    }

    fn split_copy_drain(&mut self, copy: &mut SplitCopyIn, eof: bool) -> Result<(), PgError> {
        loop {
            let next = {
                let session = self.analysis(Some(self.began));
                copy.reader.next_row(&copy.spec, &session, eof)
            };
            match next {
                Ok(Event::More) => return Ok(()),
                Ok(Event::End) => {
                    copy.eof_seen = true;
                    return Ok(());
                }
                Ok(Event::Row { number, values, .. }) => {
                    let ctx = copy.spec.at_line(number);
                    self.stage_split_copy_row(copy, number, values)
                        .map_err(|err| {
                            if err.context.is_some() {
                                err
                            } else {
                                err.with_context(ctx)
                            }
                        })?;
                }
                Err(Refused { error, context }) => {
                    return Err(refusal(error, "").with_context(context));
                }
            }
        }
    }

    fn stage_split_copy_row(
        &mut self,
        copy: &mut SplitCopyIn,
        line_number: u64,
        values: Vec<Option<Value>>,
    ) -> Result<(), PgError> {
        let mut full_row_text: Vec<Option<String>> = vec![None; copy.spec.columns.len()];
        let mut tuple_literals: Vec<String> = Vec::with_capacity(copy.all_target_col_names.len());
        {
            let session = self.analysis(Some(self.began));
            for &col_idx in &copy.spec.fields {
                let col = copy.spec.columns.get(col_idx).ok_or_else(|| {
                    PgError::error(SqlState::INTERNAL_ERROR, "COPY column out of bounds")
                })?;
                // `Event::Row.values` is indexed by table column index (`col_idx`), NOT COPY
                // field position (`W49-5c` B3).
                let val_opt = values.get(col_idx).and_then(Option::as_ref);
                match val_opt {
                    None => {
                        tuple_literals.push("NULL".to_owned());
                    }
                    Some(v) => {
                        let rendered = amphora_pg_analysis::func::output(col.type_oid, v, &session)
                            .map_err(|e| refusal(e, ""))?;
                        if let Some(slot) = full_row_text.get_mut(col_idx) {
                            *slot = Some(rendered.clone());
                        }
                        tuple_literals.push(pg_text_to_sql_literal(col.type_oid, &rendered));
                    }
                }
            }
        }
        // Evaluate omitted SERIAL / IDENTITY / sequence defaults BEFORE routing (`W49-5b`).
        for &(col_idx, ref def) in &copy.omitted_seq_defaults {
            let seq_val = self.allocate_nextval(&def.seq_name)?;
            let text = seq_val.to_string();
            if let Some(slot) = full_row_text.get_mut(col_idx) {
                *slot = Some(text.clone());
            }
            tuple_literals.push(text);
        }
        // Evaluate omitted ordinary SQL DEFAULTs BEFORE routing and global UNIQUE claims (`W49-5c` B12).
        if !copy.omitted_plain_defaults.is_empty() {
            let now = if self.block == Block::None {
                (self.clock)()
            } else {
                self.began
            };
            for &(col_idx, ref col_name, ref default_sql, type_oid) in &copy.omitted_plain_defaults
            {
                let rendered = self.eval_table_column_default_text(
                    &copy.spec.relname,
                    col_name,
                    type_oid,
                    default_sql,
                    now,
                )?;
                match rendered {
                    None => tuple_literals.push("NULL".to_owned()),
                    Some(text) => {
                        if let Some(slot) = full_row_text.get_mut(col_idx) {
                            *slot = Some(text.clone());
                        }
                        tuple_literals.push(pg_text_to_sql_literal(type_oid, &text));
                    }
                }
            }
        }

        // Compute owning range group and canonical PK bytes.
        let mut pk_kvals: Vec<KeyValue> = Vec::with_capacity(copy.pk_indices.len());
        let mut pk_text_parts: Vec<String> = Vec::with_capacity(copy.pk_indices.len());
        for &(col_idx, type_oid) in &copy.pk_indices {
            let Some(text) = full_row_text.get(col_idx).and_then(Option::as_deref) else {
                return Err(PgError::error(
                    SqlState::new("23502"),
                    format!(
                        "null value in column \"{}\" violates not-null constraint",
                        copy.spec
                            .columns
                            .get(col_idx)
                            .map_or("pk", |c| c.name.as_str())
                    ),
                ));
            };
            let kv = key_value_from_pg_text(type_oid, text).map_err(|_| {
                PgError::error(
                    SqlState::new("22P02"),
                    format!("invalid primary key value \"{text}\" in COPY"),
                )
            })?;
            pk_kvals.push(kv);
            pk_text_parts.push(text.to_owned());
        }
        let owner_pk = if pk_text_parts.is_empty() {
            self.next_keyless_owner_pk("copy", line_number)
        } else {
            pk_text_parts.join("\0")
        };

        // Detect intra-COPY duplicate PKs with exact line attribution.
        if !pk_kvals.is_empty() {
            let pk_refs: Vec<(u32, Option<&KeyValue>)> = copy
                .pk_indices
                .iter()
                .zip(pk_kvals.iter())
                .map(|(&(_, oid), kv)| (oid, Some(kv)))
                .collect();
            if let Ok(Some(pk_bytes)) = encode_unique_key(&pk_refs, true)
                && !copy.seen_pks.insert(pk_bytes)
            {
                return Err(PgError::error(
                    SqlState::new("23505"),
                    format!(
                        "duplicate key value violates unique constraint \"{}_pkey\"",
                        copy.spec.relname
                    ),
                ));
            }
        }

        let data_group = match copy.table_ranges.as_ref() {
            None => copy.home,
            Some(tr) => match &tr.key {
                KeyMap::Local => self.active_group_txn_group().unwrap_or(copy.home),
                KeyMap::Ordered { .. } | KeyMap::Hashed { .. } => {
                    let pos = encode_key_pos(&tr.key, &pk_kvals).map_err(|_| {
                        PgError::error(
                            SqlState::new("22003"),
                            "primary key value out of range for partitioned table",
                        )
                    })?;
                    tr.directory.owner(pos).unwrap_or(copy.home)
                }
            },
        };

        // Compute global UNIQUE secondary index claims.
        for idx_spec in &copy.unique_indexes {
            let mut parsed_vals: Vec<Option<KeyValue>> = Vec::with_capacity(idx_spec.columns.len());
            for (col_name, col_oid) in &idx_spec.columns {
                let col_idx = copy
                    .spec
                    .columns
                    .iter()
                    .position(|c| c.name.eq_ignore_ascii_case(col_name));
                let cell = col_idx
                    .and_then(|i| full_row_text.get(i))
                    .and_then(Option::as_deref);
                match cell {
                    None => parsed_vals.push(None),
                    Some(text) => {
                        let kv = key_value_from_pg_text(*col_oid, text)
                            .unwrap_or_else(|_| KeyValue::Text(text.to_owned()));
                        parsed_vals.push(Some(kv));
                    }
                }
            }
            let typed_refs: Vec<(u32, Option<&KeyValue>)> = idx_spec
                .columns
                .iter()
                .zip(parsed_vals.iter())
                .map(|((_, oid), opt)| (*oid, opt.as_ref()))
                .collect();
            let Some(norm_key) = encode_unique_key(&typed_refs, idx_spec.nulls_not_distinct)
                .map_err(|_| {
                    PgError::error(SqlState::INTERNAL_ERROR, "failed to normalize unique key")
                })?
            else {
                continue;
            };
            let idx_key = unique_index_key(&idx_spec.table_name, &idx_spec.index_name);
            let ukey_hex = hex_encode_lower(&norm_key);
            if !copy
                .seen_unique_keys
                .insert((idx_key.clone(), ukey_hex.clone()))
            {
                return Err(PgError::error(
                    SqlState::new("23505"),
                    format!(
                        "duplicate key value violates unique constraint \"{}\"",
                        idx_spec.index_name
                    ),
                ));
            }
            let idx_id = unique_index_id(&idx_spec.table_name, &idx_spec.index_name);
            let uniq_group = match copy.table_ranges.as_ref() {
                Some(tr) => unique_key_owner_group(tr, idx_id, &norm_key).unwrap_or(copy.home),
                None => copy.home,
            };
            let key_slot = unique_key_slot(&idx_key, &ukey_hex);
            copy.unique_ops_by_group
                .entry(uniq_group)
                .or_default()
                .push((
                    line_number,
                    UniqueKeyOp::Claim {
                        index_key: idx_key,
                        constraint_name: idx_spec.index_name.clone(),
                        ukey_hex,
                        key_slot,
                        owner_pk: owner_pk.clone(),
                    },
                ));
        }

        let tuple_sql = format!("({})", tuple_literals.join(", "));
        let charge = self.lease_charge(tuple_sql.len())?;
        copy.held.push(charge);
        copy.rows_by_group
            .entry(data_group)
            .or_default()
            .push((line_number, tuple_sql));
        copy.copied = copy.copied.saturating_add(1);
        Ok(())
    }

    fn finish_split_copy(&mut self, copy: SplitCopyIn, out: &mut Vec<u8>) -> Result<Flow, PgError> {
        let SplitCopyIn {
            spec,
            live,
            home,
            table_ranges,
            all_target_col_names,
            rows_by_group,
            unique_ops_by_group,
            copied,
            own,
            held,
            ..
        } = copy;
        // Hold memory charges until the split COPY commit settles (`W49-5c` S6, `CLAUDE.md §2`).
        let res = self.exec_split_copy_commit(
            SplitCopyCommitArgs {
                table_oid: spec.relation,
                table_name: spec.relname,
                column_names: all_target_col_names,
                live,
                home,
                is_local_table: table_ranges
                    .as_ref()
                    .is_some_and(|tr| matches!(tr.key, KeyMap::Local)),
                rows_by_group,
                unique_ops_by_group,
                copied,
                own,
            },
            out,
        );
        for c in held {
            self.refund_charge(c);
        }
        res
    }

    /// Executes `COPY <table> [(cols)] TO STDOUT [WITH (...)]` on unsplit or split tables
    /// (`W49-5b`), emitting PG v3 `CopyOutResponse`, `CopyData`, `CopyDone`, and `COPY <N>`.
    pub(super) fn exec_copy_to_stdout(
        &mut self,
        tree: &Tree,
        stmt_node: NodeId,
        sql: &str,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let Node::CopyStmt {
            relation,
            query,
            attlist,
            is_from: false,
            is_program,
            filename,
            options,
            ..
        } = tree
            .get(stmt_node)
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "missing CopyStmt node"))?
        else {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "unsupported COPY TO form",
            ));
        };
        if *is_program || filename.is_some() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "COPY to a file or a program is not supported",
            ));
        }
        let opts = parse_copy_out_options(tree, options)?;
        let (select_sql, table_oid, col_names) = if query.is_some() {
            // `COPY (SELECT ...) TO STDOUT`: extract parenthesized query cleanly from `sql`.
            let inner = extract_copy_query_sql(sql)?;
            (inner, None, Vec::new())
        } else {
            let Some(rel_id) = relation else {
                return Err(PgError::error(
                    SqlState::SYNTAX_ERROR,
                    "COPY TO requires a table name or query",
                ));
            };
            let Node::RangeVar { relname, .. } = tree
                .get(*rel_id)
                .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "missing relation node"))?
            else {
                return Err(PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    "unsupported COPY TO relation",
                ));
            };
            if relname.starts_with("__amphora_") {
                return Err(PgError::error(
                    SqlState::new("42939"),
                    format!("unacceptable relation name \"{relname}\": reserved prefix"),
                ));
            }
            let (oid, all_cols) = self.resolve_public_table_columns(relname)?;
            let selected_names: Vec<String> = if attlist.is_empty() {
                all_cols.into_iter().map(|c| c.name).collect()
            } else {
                let mut names = Vec::with_capacity(attlist.len());
                for &id in attlist {
                    let Node::String(col) = tree.get(id).map_err(|_| {
                        PgError::error(SqlState::INTERNAL_ERROR, "missing COPY column node")
                    })?
                    else {
                        return Err(PgError::error(
                            SqlState::SYNTAX_ERROR,
                            "invalid COPY column name",
                        ));
                    };
                    if !all_cols.iter().any(|c| c.name == *col) {
                        return Err(PgError::error(
                            SqlState::new("42703"),
                            format!("column \"{col}\" of relation \"{relname}\" does not exist"),
                        ));
                    }
                    names.push(col.clone());
                }
                names
            };
            let q_cols: Vec<String> = selected_names
                .iter()
                .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
                .collect();
            let q_tbl = format!("\"{}\"", relname.replace('"', "\"\""));
            let sel = format!("SELECT {} FROM {q_tbl}", q_cols.join(", "));
            (sel, Some(oid), selected_names)
        };

        self.emit_copy_to_stdout(&select_sql, table_oid, col_names, &opts, out)
    }

    /// Handles `COPY (<query>) TO STDOUT [WITH (...)]` when `pg-parser` returns `Parsed::Unported`
    /// because the parenthesized-query grammar rule is not ported yet (`W49-5c` B12).
    pub(super) fn try_exec_copy_query_to_stdout(
        &mut self,
        sql: &str,
        out: &mut Vec<u8>,
    ) -> Result<Option<Flow>, PgError> {
        let Some((inner_sql, tail)) = extract_copy_query_sql_and_tail(sql)? else {
            return Ok(None);
        };
        let stub_sql = format!("COPY _copy_query_stub {tail}");
        let Ok(Parsed::Tree { tree, statements }) = gram::parse_tree(stub_sql.as_bytes()) else {
            return Ok(None);
        };
        if statements.len() != 1 {
            return Ok(None);
        }
        let Some(&raw_id) = statements.first() else {
            return Ok(None);
        };
        let Ok(Node::RawStmt {
            stmt: Some(stmt_node),
            ..
        }) = tree.get(raw_id)
        else {
            return Ok(None);
        };
        let Ok(Node::CopyStmt {
            is_from: false,
            is_program,
            filename,
            options,
            ..
        }) = tree.get(*stmt_node)
        else {
            return Ok(None);
        };
        if *is_program || filename.is_some() {
            return Err(PgError::error(
                SqlState::FEATURE_NOT_SUPPORTED,
                "COPY to a file or a program is not supported",
            ));
        }
        let opts = parse_copy_out_options(&tree, options)?;
        self.emit_copy_to_stdout(&inner_sql, None, Vec::new(), &opts, out)
            .map(Some)
    }

    fn emit_copy_to_stdout(
        &mut self,
        select_sql: &str,
        table_oid: Option<u32>,
        col_names: Vec<String>,
        opts: &CopyOutOptions,
        out: &mut Vec<u8>,
    ) -> Result<Flow, PgError> {
        let (resolved_cols, rows) = self.collect_rows_for_copy_out(select_sql, table_oid)?;
        let header_cols = if col_names.is_empty() {
            resolved_cols
        } else {
            col_names
        };
        let ncols = u16::try_from(header_cols.len())
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "too many COPY TO columns"))?;
        wire::message(out, b'H', |body| {
            body.push(0); // text / csv format
            body.extend_from_slice(&ncols.to_be_bytes());
            for _ in 0..ncols {
                body.extend_from_slice(&0u16.to_be_bytes());
            }
        })?;
        if opts.header {
            let hdr_cells: Vec<Option<String>> = header_cols.iter().cloned().map(Some).collect();
            let line = format_copy_out_row(&hdr_cells, opts);
            wire::message(out, b'd', |body| body.extend_from_slice(line.as_bytes()))?;
        }
        let row_count = rows.len();
        for row in &rows {
            let line = format_copy_out_row(row, opts);
            wire::message(out, b'd', |body| body.extend_from_slice(line.as_bytes()))?;
        }
        wire::message(out, b'c', |_| {})?;
        complete(out, &format!("COPY {row_count}"))?;
        Ok(Flow::Done)
    }
}

/// Active cross-range `COPY FROM STDIN` session staging rows across range groups (`W49-5b`).
pub(super) struct SplitCopyIn {
    spec: Spec,
    reader: Reader,
    live: Arc<LiveRanges>,
    home: GroupId,
    table_ranges: Option<TableRanges>,
    pk_indices: Vec<(usize, u32)>,
    unique_indexes: Vec<GlobalUniqueIndexSpec>,
    omitted_seq_defaults: Vec<(usize, TableSeqDefault)>,
    omitted_plain_defaults: Vec<(usize, String, String, u32)>,
    all_target_col_names: Vec<String>,
    rows_by_group: BTreeMap<GroupId, Vec<(u64, String)>>,
    unique_ops_by_group: BTreeMap<GroupId, Vec<(u64, UniqueKeyOp)>>,
    seen_pks: BTreeSet<Vec<u8>>,
    seen_unique_keys: BTreeSet<(String, String)>,
    eof_seen: bool,
    copied: u64,
    own: bool,
    held: Vec<HeldBytes>,
}

/// Bundled payload committed atomically by `Executor::exec_split_copy_commit` (`W49-5b`).
pub(super) struct SplitCopyCommitArgs {
    pub(super) table_oid: u32,
    pub(super) table_name: String,
    pub(super) column_names: Vec<String>,
    pub(super) live: Arc<LiveRanges>,
    pub(super) home: GroupId,
    pub(super) is_local_table: bool,
    pub(super) rows_by_group: BTreeMap<GroupId, Vec<(u64, String)>>,
    pub(super) unique_ops_by_group: BTreeMap<GroupId, Vec<(u64, UniqueKeyOp)>>,
    pub(super) copied: u64,
    pub(super) own: bool,
}

#[derive(Debug, Clone)]
struct CopyOutOptions {
    csv: bool,
    delimiter: char,
    null_str: String,
    header: bool,
    quote: char,
    escape: char,
}

fn parse_copy_out_options(tree: &Tree, options: &[NodeId]) -> Result<CopyOutOptions, PgError> {
    let mut csv = false;
    let mut delimiter: Option<char> = None;
    let mut null_str: Option<String> = None;
    let mut header = false;
    let mut quote = '"';
    let mut escape: Option<char> = None;
    for &opt_id in options {
        let Node::DefElem { defname, arg, .. } = tree
            .get(opt_id)
            .map_err(|_| PgError::error(SqlState::INTERNAL_ERROR, "missing DefElem"))?
        else {
            continue;
        };
        let str_arg = || -> Result<String, PgError> {
            let Some(aid) = arg else {
                return Err(PgError::error(
                    SqlState::SYNTAX_ERROR,
                    format!("{defname} requires a parameter"),
                ));
            };
            match tree.get(*aid) {
                Ok(Node::String(s)) => Ok(s.clone()),
                Ok(Node::AConst {
                    val: Val::String(s),
                    ..
                }) => Ok(s.clone()),
                Ok(Node::AConst {
                    val: Val::Boolean(b),
                    ..
                }) => Ok(if *b { "true" } else { "false" }.to_owned()),
                _ => Err(PgError::error(
                    SqlState::SYNTAX_ERROR,
                    format!("invalid {defname} option value"),
                )),
            }
        };
        match defname.as_str() {
            "format" => {
                let f = str_arg()?;
                match f.to_ascii_lowercase().as_str() {
                    "text" => csv = false,
                    "csv" => csv = true,
                    other => {
                        return Err(PgError::error(
                            SqlState::FEATURE_NOT_SUPPORTED,
                            format!("COPY TO format \"{other}\" is not supported"),
                        ));
                    }
                }
            }
            "delimiter" => {
                let s = str_arg()?;
                let mut chars = s.chars();
                let (Some(ch), None) = (chars.next(), chars.next()) else {
                    return Err(PgError::error(
                        SqlState::new("0A000"),
                        "COPY delimiter must be a single one-byte character",
                    ));
                };
                delimiter = Some(ch);
            }
            "null" => {
                null_str = Some(str_arg()?);
            }
            "header" => {
                if arg.is_none() {
                    header = true;
                } else {
                    let s = str_arg()?;
                    header = matches!(
                        s.to_ascii_lowercase().as_str(),
                        "true" | "t" | "1" | "on" | "yes"
                    );
                }
            }
            "quote" => {
                let s = str_arg()?;
                let mut chars = s.chars();
                if let (Some(ch), None) = (chars.next(), chars.next()) {
                    quote = ch;
                }
            }
            "escape" => {
                let s = str_arg()?;
                let mut chars = s.chars();
                if let (Some(ch), None) = (chars.next(), chars.next()) {
                    escape = Some(ch);
                }
            }
            other => {
                return Err(PgError::error(
                    SqlState::FEATURE_NOT_SUPPORTED,
                    format!("COPY TO option \"{other}\" is not supported"),
                ));
            }
        }
    }
    Ok(CopyOutOptions {
        csv,
        delimiter: delimiter.unwrap_or(if csv { ',' } else { '\t' }),
        null_str: null_str.unwrap_or_else(|| if csv { String::new() } else { "\\N".to_owned() }),
        header,
        quote,
        escape: escape.unwrap_or(quote),
    })
}

fn extract_copy_query_sql_and_tail(sql: &str) -> Result<Option<(String, String)>, PgError> {
    let trimmed = sql.trim();
    let Some(prefix) = trimmed.get(..4) else {
        return Ok(None);
    };
    if !prefix.eq_ignore_ascii_case("copy") {
        return Ok(None);
    }
    let after_kw = trimmed.get(4..).unwrap_or_default();
    if !after_kw
        .as_bytes()
        .first()
        .is_some_and(u8::is_ascii_whitespace)
    {
        return Ok(None);
    }
    let after_ws = after_kw.trim_start();
    if !after_ws.starts_with('(') {
        return Ok(None);
    }
    let mut depth = 0usize;
    let mut in_single = false;
    let mut in_double = false;
    let mut end_idx = None;
    let bytes = after_ws.as_bytes();
    let mut i = 0usize;
    while let Some(&b) = bytes.get(i) {
        if b == b'\'' && !in_double {
            in_single = !in_single;
        } else if b == b'"' && !in_single {
            in_double = !in_double;
        } else if !in_single && !in_double {
            if b == b'(' {
                depth = depth.saturating_add(1);
            } else if b == b')' {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    end_idx = Some(i);
                    break;
                }
            }
        }
        i = i.saturating_add(1);
    }
    let Some(close) = end_idx else {
        return Err(PgError::error(
            SqlState::SYNTAX_ERROR,
            "unterminated parenthesized query in COPY TO",
        ));
    };
    let inner = after_ws
        .get(1..close)
        .map(|s| s.trim().to_owned())
        .ok_or_else(|| PgError::error(SqlState::SYNTAX_ERROR, "invalid COPY query slice"))?;
    let tail = after_ws
        .get(close.saturating_add(1)..)
        .map(|s| s.trim().to_owned())
        .unwrap_or_default();
    Ok(Some((inner, tail)))
}

fn extract_copy_query_sql(sql: &str) -> Result<String, PgError> {
    extract_copy_query_sql_and_tail(sql)?
        .map(|(inner, _)| inner)
        .ok_or_else(|| {
            PgError::error(
                SqlState::SYNTAX_ERROR,
                "missing parenthesized query in COPY TO",
            )
        })
}

fn format_copy_out_row(cells: &[Option<String>], opts: &CopyOutOptions) -> String {
    let mut line = String::new();
    for (idx, cell) in cells.iter().enumerate() {
        if idx > 0 {
            line.push(opts.delimiter);
        }
        match cell {
            None => line.push_str(&opts.null_str),
            Some(text) if !opts.csv => {
                for ch in text.chars() {
                    match ch {
                        '\u{0008}' => line.push_str("\\b"),
                        '\u{000C}' => line.push_str("\\f"),
                        '\n' => line.push_str("\\n"),
                        '\r' => line.push_str("\\r"),
                        '\t' => line.push_str("\\t"),
                        '\u{000B}' => line.push_str("\\v"),
                        '\\' => line.push_str("\\\\"),
                        c if c == opts.delimiter => {
                            line.push('\\');
                            line.push(c);
                        }
                        c => line.push(c),
                    }
                }
            }
            Some(text) => {
                let needs_quote = text.contains(opts.delimiter)
                    || text.contains(opts.quote)
                    || text.contains('\n')
                    || text.contains('\r')
                    || *text == opts.null_str;
                if !needs_quote {
                    line.push_str(text);
                } else {
                    line.push(opts.quote);
                    for ch in text.chars() {
                        if ch == opts.quote || ch == opts.escape {
                            line.push(opts.escape);
                        }
                        line.push(ch);
                    }
                    line.push(opts.quote);
                }
            }
        }
    }
    line.push('\n');
    line
}

pub(super) fn pg_text_to_sql_literal(type_oid: u32, text: &str) -> String {
    match type_oid {
        type_oid::BOOL => {
            if matches!(text, "t" | "true" | "TRUE" | "1") {
                "true".to_owned()
            } else {
                "false".to_owned()
            }
        }
        type_oid::INT2 | type_oid::INT4 | type_oid::INT8 | type_oid::OID => text.trim().to_owned(),
        _ => format!("'{}'", text.replace('\'', "''")),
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

    #[test]
    fn single_row_layout_peak_bytes_and_eol_splitting_derive_exact_staging() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("single_row_layout.db");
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
        conn.execute("CREATE TABLE int_uniq (k int UNIQUE, a text)")
            .unwrap();
        conn.execute("CREATE TABLE text_uniq (k int, a text UNIQUE)")
            .unwrap();

        let make_spec = |name: &str| Spec {
            relation: 16384,
            relname: name.to_owned(),
            columns: vec![
                Column {
                    name: "k".to_owned(),
                    type_oid: type_oid::INT4,
                    typmod: -1,
                    not_null: false,
                },
                Column {
                    name: "a".to_owned(),
                    type_oid: type_oid::TEXT,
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

        let payload_len = 100_000usize;
        let row = vec![
            EngineValue::from_i64(7),
            EngineValue::build_text("x".repeat(payload_len)),
        ];

        // Non-indexed text column: direct-register + pre-MakeRecord release charges ~2x payload
        // (owned cells + table record), while fallback bind_at + unreleased pre-record copy adds
        // +2x cloned payload.
        let int_layout = extract_single_row_layout(&conn, &make_spec("int_uniq"));
        assert_eq!(int_layout.indexed_input_cols, vec![vec![0]]);
        let direct_peak = int_layout
            .peak_bytes(&row, row.capacity(), true, true)
            .unwrap();
        let fallback_peak = int_layout
            .peak_bytes(&row, row.capacity(), false, false)
            .unwrap();
        assert!(
            direct_peak >= 2 * payload_len && direct_peak < 2 * payload_len + 1024,
            "expected ~2x payload for direct streaming int_uniq, got {direct_peak}"
        );
        assert_eq!(fallback_peak - direct_peak, 2 * payload_len);

        // Indexed text column: secondary index adds cloned key + index record (~2x payload more).
        let text_layout = extract_single_row_layout(&conn, &make_spec("text_uniq"));
        assert_eq!(text_layout.indexed_input_cols, vec![vec![1]]);
        let text_idx_peak = text_layout
            .peak_bytes(&row, row.capacity(), true, true)
            .unwrap();
        assert!(
            text_idx_peak >= 4 * payload_len && text_idx_peak < 4 * payload_len + 1024,
            "expected ~4x payload for direct streaming text_uniq, got {text_idx_peak}"
        );

        assert_eq!(first_eol_end(b"abc\ndef"), Some(4));
        assert_eq!(first_eol_end(b"abc\r\ndef"), Some(5));
        assert_eq!(first_eol_end(b"abc\rdef"), Some(4));
        assert_eq!(first_eol_end(b"abc\r"), Some(4));
        assert_eq!(first_eol_end(b"abcdef"), None);
    }
}
