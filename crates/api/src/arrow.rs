//! Sans-IO columnar Apache Arrow batch seam (`CLAUDE.md §9`, `docs/design/columnar.md`).
//!
//! Aligned with `crates/amphora-ffi/src/arrow_c.rs` and the Apache Arrow Columnar Format:
//! - Validity bitmaps and boolean buffers are LSB-first bit-packed (`8` bits per byte; bit
//!   `i % 8` of byte `i / 8` is set when row `i` is valid / `true`).
//! - Variable-width `Utf8` and `Binary` buffers use `row_count + 1` non-negative, monotonically
//!   non-decreasing 32-bit byte offsets indexing into contiguous `data`.
//! - Every batch validates structural invariants, Arrow C Data `i64` row-count bounds, offset
//!   monotonicity, UTF-8 validity, bitmap lengths, non-nullability, and [`RESULT_MAX`] byte
//!   bounds at the boundary.

use std::mem::size_of;
use std::time::Instant;

use serde::{Deserialize, Serialize};

use crate::{FAMILY_MAX, REQUEST_MAX, RESULT_MAX, Refusal, SQL_MAX, TX_MAX, Value, bound, invalid};

/// Apache Arrow bitmaps pack 8 values per byte, least-significant bit first.
pub const BITMAP_BITS: usize = 8;

/// Logical columnar type aligned with Apache Arrow C Data Interface formats.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ColumnType {
    Int64,
    Float64,
    Utf8,
    Binary,
    Bool,
}

impl ColumnType {
    /// Returns the Apache Arrow C Data Interface format string (`l`, `g`, `u`, `z`, `b`).
    #[must_use]
    pub const fn arrow_format(self) -> &'static str {
        match self {
            Self::Int64 => "l",
            Self::Float64 => "g",
            Self::Utf8 => "u",
            Self::Binary => "z",
            Self::Bool => "b",
        }
    }
}

/// Schema description for one column of an [`ArrowBatch`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ColumnField {
    pub name: String,
    pub ty: ColumnType,
    pub nullable: bool,
}

impl ColumnField {
    /// Constructs a validated field, refusing empty, oversized, or NUL-containing names
    /// (aligned with `amphora_ffi::arrow_c::FieldSpec::new`).
    pub fn new(name: impl Into<String>, ty: ColumnType, nullable: bool) -> Result<Self, Refusal> {
        let field = Self {
            name: name.into(),
            ty,
            nullable,
        };
        field.validate()?;
        Ok(field)
    }

    /// Validates this field's name against boundary rules.
    pub fn validate(&self) -> Result<(), Refusal> {
        if self.name.is_empty() {
            return Err(invalid("field name", "empty"));
        }
        bound("field name", self.name.len(), FAMILY_MAX)?;
        if self.name.bytes().any(|b| b == 0) {
            return Err(invalid("field name", "contains NUL byte"));
        }
        Ok(())
    }
}

/// Physical contiguous columnar buffer aligned with Apache Arrow's buffer layout.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum ColumnBuffer {
    Int64(Vec<i64>),
    Float64(Vec<f64>),
    Utf8 { offsets: Vec<i32>, data: Vec<u8> },
    Binary { offsets: Vec<i32>, data: Vec<u8> },
    Bool(Vec<u8>),
}

impl ColumnBuffer {
    /// Returns the logical [`ColumnType`] of this buffer.
    #[must_use]
    pub const fn ty(&self) -> ColumnType {
        match self {
            Self::Int64(_) => ColumnType::Int64,
            Self::Float64(_) => ColumnType::Float64,
            Self::Utf8 { .. } => ColumnType::Utf8,
            Self::Binary { .. } => ColumnType::Binary,
            Self::Bool(_) => ColumnType::Bool,
        }
    }

    /// Computes payload byte size of this column buffer using checked arithmetic.
    pub fn byte_size(&self) -> Result<usize, Refusal> {
        let overflow = || invalid("arrow column", "byte size overflow");
        match self {
            Self::Int64(v) => v.len().checked_mul(size_of::<i64>()).ok_or_else(overflow),
            Self::Float64(v) => v.len().checked_mul(size_of::<f64>()).ok_or_else(overflow),
            Self::Utf8 { offsets, data } | Self::Binary { offsets, data } => offsets
                .len()
                .checked_mul(size_of::<i32>())
                .and_then(|n| n.checked_add(data.len()))
                .ok_or_else(overflow),
            Self::Bool(bytes) => Ok(bytes.len()),
        }
    }
}

/// Sans-IO columnar record batch aligned with `amphora-ffi`'s Arrow C Data exporter.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ArrowBatch {
    pub fields: Vec<ColumnField>,
    pub row_count: usize,
    pub columns: Vec<ColumnBuffer>,
    /// Per-column Arrow validity bitmaps (`None` = all non-null; `Some(bits)` = LSB-first bit `i`
    /// set when row `i` is valid / non-null, clear when row `i` is NULL).
    pub null_bitmaps: Vec<Option<Vec<u8>>>,
}

/// Returns whether bit `index` (LSB-first) is set in `bitmap`.
#[must_use]
pub fn bitmap_bit(bitmap: &[u8], index: usize) -> Option<bool> {
    let byte_idx = index.checked_div(BITMAP_BITS)?;
    let bit_idx = index.checked_rem(BITMAP_BITS)?;
    let shift = u32::try_from(bit_idx).ok()?;
    let byte = *bitmap.get(byte_idx)?;
    let mask = 1u8.checked_shl(shift)?;
    Some((byte & mask) != 0)
}

/// Sets bit `index` (LSB-first) in `bitmap`, extending `bitmap` if needed.
fn set_bitmap_bit(bitmap: &mut Vec<u8>, index: usize) -> Result<(), Refusal> {
    let byte_idx = index
        .checked_div(BITMAP_BITS)
        .ok_or_else(|| invalid("bitmap", "index overflow"))?;
    let bit_idx = index
        .checked_rem(BITMAP_BITS)
        .ok_or_else(|| invalid("bitmap", "index overflow"))?;
    let shift = u32::try_from(bit_idx).map_err(|_| invalid("bitmap", "shift overflow"))?;
    let mask = 1u8
        .checked_shl(shift)
        .ok_or_else(|| invalid("bitmap", "mask overflow"))?;
    let min_len = byte_idx
        .checked_add(1)
        .ok_or_else(|| invalid("bitmap", "size overflow"))?;
    if bitmap.len() < min_len {
        bitmap.resize(min_len, 0);
    }
    if let Some(slot) = bitmap.get_mut(byte_idx) {
        *slot |= mask;
    }
    Ok(())
}

/// Counts clear (NULL) bits among the first `row_count` bits of `bitmap`; returns `None` if
/// `bitmap` has fewer than `row_count.div_ceil(BITMAP_BITS)` bytes.
#[must_use]
pub fn count_null_bits(bitmap: &[u8], row_count: usize) -> Option<usize> {
    let needed = row_count.div_ceil(BITMAP_BITS);
    let slice = bitmap.get(..needed)?;
    let mut present = 0usize;
    let mut left = row_count;
    for &byte in slice {
        let bits = left.min(BITMAP_BITS);
        let shift = u32::try_from(BITMAP_BITS.checked_sub(bits)?).ok()?;
        let mask = u8::MAX.checked_shr(shift)?;
        let ones = usize::try_from((byte & mask).count_ones()).ok()?;
        present = present.checked_add(ones)?;
        left = left.checked_sub(bits)?;
    }
    row_count.checked_sub(present)
}

impl ArrowBatch {
    /// Creates an empty (`row_count = 0`) validated batch with the given schema fields.
    pub fn empty(fields: Vec<ColumnField>) -> Result<Self, Refusal> {
        let mut columns = Vec::with_capacity(fields.len());
        let mut null_bitmaps = Vec::with_capacity(fields.len());
        for field in &fields {
            field.validate()?;
            let buf = match field.ty {
                ColumnType::Int64 => ColumnBuffer::Int64(Vec::new()),
                ColumnType::Float64 => ColumnBuffer::Float64(Vec::new()),
                ColumnType::Utf8 => ColumnBuffer::Utf8 {
                    offsets: vec![0],
                    data: Vec::new(),
                },
                ColumnType::Binary => ColumnBuffer::Binary {
                    offsets: vec![0],
                    data: Vec::new(),
                },
                ColumnType::Bool => ColumnBuffer::Bool(Vec::new()),
            };
            columns.push(buf);
            null_bitmaps.push(None);
        }
        let batch = Self {
            fields,
            row_count: 0,
            columns,
            null_bitmaps,
        };
        batch.validate()?;
        Ok(batch)
    }

    /// Computes the total logical byte footprint of this batch (field names, column buffers, and
    /// validity bitmaps) using checked arithmetic.
    pub fn byte_size(&self) -> Result<usize, Refusal> {
        let overflow = || invalid("arrow batch", "byte size overflow");
        let mut total = 0usize;
        for field in &self.fields {
            total = total.checked_add(field.name.len()).ok_or_else(overflow)?;
        }
        for col in &self.columns {
            total = total.checked_add(col.byte_size()?).ok_or_else(overflow)?;
        }
        for bytes in self.null_bitmaps.iter().flatten() {
            total = total.checked_add(bytes.len()).ok_or_else(overflow)?;
        }
        Ok(total)
    }

    /// Strictly validates all structural, Arrow C Data `i64` row-count, type, offset, UTF-8,
    /// bitmap, nullability, and [`RESULT_MAX`] byte-bound invariants.
    pub fn validate(&self) -> Result<(), Refusal> {
        let max_rows = usize::try_from(i64::MAX).unwrap_or(usize::MAX);
        bound("arrow row_count", self.row_count, max_rows)?;
        if self.fields.len() != self.columns.len() {
            return Err(invalid(
                "arrow batch",
                "column count does not match field count",
            ));
        }
        if self.fields.len() != self.null_bitmaps.len() {
            return Err(invalid(
                "arrow batch",
                "null_bitmaps length does not match field count",
            ));
        }
        let expected_bitmap_bytes = self.row_count.div_ceil(BITMAP_BITS);
        for (field, (col, bitmap)) in self
            .fields
            .iter()
            .zip(self.columns.iter().zip(self.null_bitmaps.iter()))
        {
            field.validate()?;
            if col.ty() != field.ty {
                return Err(invalid(
                    "arrow column",
                    "column buffer type does not match field type",
                ));
            }
            match col {
                ColumnBuffer::Int64(v) => {
                    if v.len() != self.row_count {
                        return Err(invalid(
                            "int64 column",
                            "value count does not match row_count",
                        ));
                    }
                }
                ColumnBuffer::Float64(v) => {
                    if v.len() != self.row_count {
                        return Err(invalid(
                            "float64 column",
                            "value count does not match row_count",
                        ));
                    }
                }
                ColumnBuffer::Utf8 { offsets, data } => {
                    validate_var_column(offsets, data, self.row_count, true)?;
                }
                ColumnBuffer::Binary { offsets, data } => {
                    validate_var_column(offsets, data, self.row_count, false)?;
                }
                ColumnBuffer::Bool(bits) => {
                    if bits.len() < expected_bitmap_bytes {
                        return Err(invalid("bool column", "buffer shorter than row_count bits"));
                    }
                }
            }
            if let Some(bits) = bitmap {
                let nulls = count_null_bits(bits, self.row_count).ok_or_else(|| {
                    invalid("validity bitmap", "buffer shorter than row_count bits")
                })?;
                if !field.nullable && nulls > 0 {
                    return Err(invalid(
                        "arrow column",
                        "contains NULL in non-nullable field",
                    ));
                }
            }
        }
        let total = self.byte_size()?;
        bound("arrow batch", total, RESULT_MAX)?;
        Ok(())
    }

    /// Returns whether cell `(col, row)` is NULL.
    pub fn is_null(&self, col: usize, row: usize) -> Result<bool, Refusal> {
        if col >= self.columns.len() || row >= self.row_count {
            return Err(invalid("arrow cell", "index out of bounds"));
        }
        match self
            .null_bitmaps
            .get(col)
            .ok_or_else(|| invalid("arrow batch", "missing null bitmap slot"))?
        {
            None => Ok(false),
            Some(bitmap) => {
                let valid = bitmap_bit(bitmap, row)
                    .ok_or_else(|| invalid("validity bitmap", "shorter than row_count"))?;
                Ok(!valid)
            }
        }
    }

    /// Returns the `i64` cell at `(col, row)`, or `None` if NULL.
    pub fn get_i64(&self, col: usize, row: usize) -> Result<Option<i64>, Refusal> {
        if self.is_null(col, row)? {
            return Ok(None);
        }
        let buf = self
            .columns
            .get(col)
            .ok_or_else(|| invalid("arrow column", "index out of bounds"))?;
        match buf {
            ColumnBuffer::Int64(values) => values
                .get(row)
                .copied()
                .map(Some)
                .ok_or_else(|| invalid("int64 column", "row index out of bounds")),
            _ => Err(invalid("arrow column", "expected Int64 column")),
        }
    }

    /// Returns the `f64` cell at `(col, row)`, or `None` if NULL.
    pub fn get_f64(&self, col: usize, row: usize) -> Result<Option<f64>, Refusal> {
        if self.is_null(col, row)? {
            return Ok(None);
        }
        let buf = self
            .columns
            .get(col)
            .ok_or_else(|| invalid("arrow column", "index out of bounds"))?;
        match buf {
            ColumnBuffer::Float64(values) => values
                .get(row)
                .copied()
                .map(Some)
                .ok_or_else(|| invalid("float64 column", "row index out of bounds")),
            _ => Err(invalid("arrow column", "expected Float64 column")),
        }
    }

    /// Returns the UTF-8 string cell at `(col, row)`, or `None` if NULL.
    pub fn get_str(&self, col: usize, row: usize) -> Result<Option<&str>, Refusal> {
        if self.is_null(col, row)? {
            return Ok(None);
        }
        let buf = self
            .columns
            .get(col)
            .ok_or_else(|| invalid("arrow column", "index out of bounds"))?;
        match buf {
            ColumnBuffer::Utf8 { offsets, data } => {
                let slice = var_slice(offsets, data, row)?;
                let text = std::str::from_utf8(slice)
                    .map_err(|_| invalid("utf8 column", "cell is not valid UTF-8"))?;
                Ok(Some(text))
            }
            _ => Err(invalid("arrow column", "expected Utf8 column")),
        }
    }

    /// Returns the binary slice cell at `(col, row)`, or `None` if NULL.
    pub fn get_binary(&self, col: usize, row: usize) -> Result<Option<&[u8]>, Refusal> {
        if self.is_null(col, row)? {
            return Ok(None);
        }
        let buf = self
            .columns
            .get(col)
            .ok_or_else(|| invalid("arrow column", "index out of bounds"))?;
        match buf {
            ColumnBuffer::Binary { offsets, data } => Ok(Some(var_slice(offsets, data, row)?)),
            _ => Err(invalid("arrow column", "expected Binary column")),
        }
    }

    /// Returns the boolean cell at `(col, row)`, or `None` if NULL.
    pub fn get_bool(&self, col: usize, row: usize) -> Result<Option<bool>, Refusal> {
        if self.is_null(col, row)? {
            return Ok(None);
        }
        let buf = self
            .columns
            .get(col)
            .ok_or_else(|| invalid("arrow column", "index out of bounds"))?;
        match buf {
            ColumnBuffer::Bool(bits) => bitmap_bit(bits, row)
                .map(Some)
                .ok_or_else(|| invalid("bool column", "row index out of bounds")),
            _ => Err(invalid("arrow column", "expected Bool column")),
        }
    }

    /// Returns a contiguous sub-batch covering rows `offset..offset + len`, rebasing offsets and
    /// repacking validity and boolean bitmaps cleanly.
    pub fn slice(&self, offset: usize, len: usize) -> Result<Self, Refusal> {
        self.validate()?;
        let end = offset
            .checked_add(len)
            .ok_or_else(|| invalid("arrow slice", "range overflow"))?;
        if end > self.row_count {
            return Err(invalid("arrow slice", "range exceeds row_count"));
        }
        let mut columns = Vec::with_capacity(self.columns.len());
        let mut null_bitmaps = Vec::with_capacity(self.null_bitmaps.len());

        for col in &self.columns {
            let sliced = match col {
                ColumnBuffer::Int64(v) => ColumnBuffer::Int64(
                    v.get(offset..end)
                        .ok_or_else(|| invalid("int64 column", "slice out of bounds"))?
                        .to_vec(),
                ),
                ColumnBuffer::Float64(v) => ColumnBuffer::Float64(
                    v.get(offset..end)
                        .ok_or_else(|| invalid("float64 column", "slice out of bounds"))?
                        .to_vec(),
                ),
                ColumnBuffer::Utf8 { offsets, data } => {
                    let (new_offsets, new_data) = slice_var(offsets, data, offset, end)?;
                    ColumnBuffer::Utf8 {
                        offsets: new_offsets,
                        data: new_data,
                    }
                }
                ColumnBuffer::Binary { offsets, data } => {
                    let (new_offsets, new_data) = slice_var(offsets, data, offset, end)?;
                    ColumnBuffer::Binary {
                        offsets: new_offsets,
                        data: new_data,
                    }
                }
                ColumnBuffer::Bool(bits) => ColumnBuffer::Bool(slice_bitmap(bits, offset, len)?),
            };
            columns.push(sliced);
        }

        for bitmap in &self.null_bitmaps {
            match bitmap {
                None => null_bitmaps.push(None),
                Some(bits) => {
                    let repacked = slice_bitmap(bits, offset, len)?;
                    let nulls = count_null_bits(&repacked, len)
                        .ok_or_else(|| invalid("validity bitmap", "repacked bitmap truncated"))?;
                    if nulls == 0 {
                        null_bitmaps.push(None);
                    } else {
                        null_bitmaps.push(Some(repacked));
                    }
                }
            }
        }

        let out = Self {
            fields: self.fields.clone(),
            row_count: len,
            columns,
            null_bitmaps,
        };
        out.validate()?;
        Ok(out)
    }
}

fn validate_var_column(
    offsets: &[i32],
    data: &[u8],
    row_count: usize,
    check_utf8: bool,
) -> Result<(), Refusal> {
    let expected_offsets = row_count
        .checked_add(1)
        .ok_or_else(|| invalid("variable column", "row_count overflow"))?;
    if offsets.len() != expected_offsets {
        return Err(invalid(
            "variable column",
            "offsets length must equal row_count + 1",
        ));
    }
    let first = *offsets
        .first()
        .ok_or_else(|| invalid("variable column", "offsets are empty"))?;
    let first_u =
        usize::try_from(first).map_err(|_| invalid("variable column", "negative offset"))?;
    if first_u > data.len() {
        return Err(invalid("variable column", "offset exceeds data buffer"));
    }
    for pair in offsets.windows(2) {
        let [start_i32, end_i32] = pair else {
            return Err(invalid("variable column", "incomplete offset pair"));
        };
        if end_i32 < start_i32 {
            return Err(invalid(
                "variable column",
                "offsets are not monotonically non-decreasing",
            ));
        }
        let start = usize::try_from(*start_i32)
            .map_err(|_| invalid("variable column", "negative offset"))?;
        let end =
            usize::try_from(*end_i32).map_err(|_| invalid("variable column", "negative offset"))?;
        let slice = data
            .get(start..end)
            .ok_or_else(|| invalid("variable column", "offset exceeds data buffer"))?;
        if check_utf8 && std::str::from_utf8(slice).is_err() {
            return Err(invalid("utf8 column", "value is not valid UTF-8"));
        }
    }
    Ok(())
}

fn var_slice<'a>(offsets: &[i32], data: &'a [u8], row: usize) -> Result<&'a [u8], Refusal> {
    let next_idx = row
        .checked_add(1)
        .ok_or_else(|| invalid("variable column", "row overflow"))?;
    let start_i32 = *offsets
        .get(row)
        .ok_or_else(|| invalid("variable column", "offset out of bounds"))?;
    let end_i32 = *offsets
        .get(next_idx)
        .ok_or_else(|| invalid("variable column", "offset out of bounds"))?;
    let start = usize::try_from(start_i32)
        .map_err(|_| invalid("variable column", "negative start offset"))?;
    let end =
        usize::try_from(end_i32).map_err(|_| invalid("variable column", "negative end offset"))?;
    data.get(start..end)
        .ok_or_else(|| invalid("variable column", "offset past data buffer"))
}

fn slice_var(
    offsets: &[i32],
    data: &[u8],
    offset: usize,
    end: usize,
) -> Result<(Vec<i32>, Vec<u8>), Refusal> {
    let base_i32 = *offsets
        .get(offset)
        .ok_or_else(|| invalid("variable column", "slice start offset out of bounds"))?;
    let limit_i32 = *offsets
        .get(end)
        .ok_or_else(|| invalid("variable column", "slice end offset out of bounds"))?;
    let base =
        usize::try_from(base_i32).map_err(|_| invalid("variable column", "negative offset"))?;
    let limit =
        usize::try_from(limit_i32).map_err(|_| invalid("variable column", "negative offset"))?;
    let new_data = data
        .get(base..limit)
        .ok_or_else(|| invalid("variable column", "slice data out of bounds"))?
        .to_vec();
    let end_inclusive = end
        .checked_add(1)
        .ok_or_else(|| invalid("variable column", "offset range overflow"))?;
    let slice_offsets = offsets
        .get(offset..end_inclusive)
        .ok_or_else(|| invalid("variable column", "offset slice out of bounds"))?;
    let mut new_offsets = Vec::with_capacity(slice_offsets.len());
    for &off in slice_offsets {
        let rebased = off
            .checked_sub(base_i32)
            .ok_or_else(|| invalid("variable column", "offset rebase underflow"))?;
        new_offsets.push(rebased);
    }
    Ok((new_offsets, new_data))
}

fn slice_bitmap(bitmap: &[u8], offset: usize, len: usize) -> Result<Vec<u8>, Refusal> {
    let mut out = vec![0u8; len.div_ceil(BITMAP_BITS)];
    for dst_idx in 0..len {
        let src_idx = offset
            .checked_add(dst_idx)
            .ok_or_else(|| invalid("bitmap", "slice index overflow"))?;
        if bitmap_bit(bitmap, src_idx)
            .ok_or_else(|| invalid("bitmap", "slice source out of bounds"))?
        {
            set_bitmap_bit(&mut out, dst_idx)?;
        }
    }
    Ok(out)
}

/// Typed cell value for ergonomic, lossless [`ArrowBatchBuilder`] construction across all 5
/// [`ColumnType`]s.
#[derive(Debug, Clone, PartialEq)]
pub enum ArrowCell {
    Null,
    Int64(i64),
    Float64(f64),
    Utf8(String),
    Binary(Vec<u8>),
    Bool(bool),
}

/// Incremental builder producing a boundary-validated [`ArrowBatch`].
pub struct ArrowBatchBuilder {
    fields: Vec<ColumnField>,
    columns: Vec<ColumnBuffer>,
    valid_bits: Vec<Vec<u8>>,
    has_nulls: Vec<bool>,
    row_count: usize,
}

impl ArrowBatchBuilder {
    /// Creates a builder for the validated schema `fields`.
    pub fn new(fields: Vec<ColumnField>) -> Result<Self, Refusal> {
        let mut columns = Vec::with_capacity(fields.len());
        let mut valid_bits = Vec::with_capacity(fields.len());
        let mut has_nulls = Vec::with_capacity(fields.len());
        for field in &fields {
            field.validate()?;
            let buf = match field.ty {
                ColumnType::Int64 => ColumnBuffer::Int64(Vec::new()),
                ColumnType::Float64 => ColumnBuffer::Float64(Vec::new()),
                ColumnType::Utf8 => ColumnBuffer::Utf8 {
                    offsets: vec![0],
                    data: Vec::new(),
                },
                ColumnType::Binary => ColumnBuffer::Binary {
                    offsets: vec![0],
                    data: Vec::new(),
                },
                ColumnType::Bool => ColumnBuffer::Bool(Vec::new()),
            };
            columns.push(buf);
            valid_bits.push(Vec::new());
            has_nulls.push(false);
        }
        Ok(Self {
            fields,
            columns,
            valid_bits,
            has_nulls,
            row_count: 0,
        })
    }

    /// Appends one complete row of [`ArrowCell`]s matching the schema's arity, types, and
    /// nullability.
    pub fn push_row(&mut self, row: &[ArrowCell]) -> Result<(), Refusal> {
        if row.len() != self.fields.len() {
            return Err(invalid("arrow row", "cell count does not match fields"));
        }
        let row_idx = self.row_count;
        for (col_idx, (field, cell)) in self.fields.iter().zip(row).enumerate() {
            match (field.ty, cell) {
                (_, ArrowCell::Null) if !field.nullable => {
                    return Err(invalid("arrow cell", "NULL in non-nullable field"));
                }
                (ColumnType::Int64, ArrowCell::Null | ArrowCell::Int64(_))
                | (ColumnType::Float64, ArrowCell::Null | ArrowCell::Float64(_))
                | (ColumnType::Utf8, ArrowCell::Null | ArrowCell::Utf8(_))
                | (ColumnType::Binary, ArrowCell::Null | ArrowCell::Binary(_))
                | (ColumnType::Bool, ArrowCell::Null | ArrowCell::Bool(_)) => {}
                _ => {
                    return Err(invalid("arrow cell", "cell type does not match field type"));
                }
            }
            if let ArrowCell::Utf8(s) = cell
                && let Some(ColumnBuffer::Utf8 { data, .. }) = self.columns.get(col_idx)
            {
                let next_len = data
                    .len()
                    .checked_add(s.len())
                    .ok_or_else(|| invalid("utf8 column", "data length overflow"))?;
                if i32::try_from(next_len).is_err() {
                    return Err(invalid("utf8 column", "offset exceeds i32::MAX"));
                }
            }
            if let ArrowCell::Binary(b) = cell
                && let Some(ColumnBuffer::Binary { data, .. }) = self.columns.get(col_idx)
            {
                let next_len = data
                    .len()
                    .checked_add(b.len())
                    .ok_or_else(|| invalid("binary column", "data length overflow"))?;
                if i32::try_from(next_len).is_err() {
                    return Err(invalid("binary column", "offset exceeds i32::MAX"));
                }
            }
        }

        let next_row_count = row_idx
            .checked_add(1)
            .ok_or_else(|| invalid("arrow batch", "row_count overflow"))?;
        let needed_bitmap_bytes = next_row_count.div_ceil(BITMAP_BITS);

        for (col_idx, cell) in row.iter().enumerate() {
            let valid_map = self
                .valid_bits
                .get_mut(col_idx)
                .ok_or_else(|| invalid("arrow builder", "missing validity slot"))?;
            if valid_map.len() < needed_bitmap_bytes {
                valid_map.resize(needed_bitmap_bytes, 0);
            }
            let null_flag = self
                .has_nulls
                .get_mut(col_idx)
                .ok_or_else(|| invalid("arrow builder", "missing null flag slot"))?;
            let col = self
                .columns
                .get_mut(col_idx)
                .ok_or_else(|| invalid("arrow builder", "missing column slot"))?;

            match (col, cell) {
                (ColumnBuffer::Int64(v), ArrowCell::Null) => {
                    v.push(0);
                    *null_flag = true;
                }
                (ColumnBuffer::Int64(v), ArrowCell::Int64(n)) => {
                    v.push(*n);
                    set_bitmap_bit(valid_map, row_idx)?;
                }
                (ColumnBuffer::Float64(v), ArrowCell::Null) => {
                    v.push(0.0);
                    *null_flag = true;
                }
                (ColumnBuffer::Float64(v), ArrowCell::Float64(f)) => {
                    v.push(*f);
                    set_bitmap_bit(valid_map, row_idx)?;
                }
                (ColumnBuffer::Utf8 { offsets, data }, ArrowCell::Null) => {
                    let end = i32::try_from(data.len())
                        .map_err(|_| invalid("utf8 column", "offset exceeds i32::MAX"))?;
                    offsets.push(end);
                    *null_flag = true;
                }
                (ColumnBuffer::Utf8 { offsets, data }, ArrowCell::Utf8(s)) => {
                    data.extend_from_slice(s.as_bytes());
                    let end = i32::try_from(data.len())
                        .map_err(|_| invalid("utf8 column", "offset exceeds i32::MAX"))?;
                    offsets.push(end);
                    set_bitmap_bit(valid_map, row_idx)?;
                }
                (ColumnBuffer::Binary { offsets, data }, ArrowCell::Null) => {
                    let end = i32::try_from(data.len())
                        .map_err(|_| invalid("binary column", "offset exceeds i32::MAX"))?;
                    offsets.push(end);
                    *null_flag = true;
                }
                (ColumnBuffer::Binary { offsets, data }, ArrowCell::Binary(b)) => {
                    data.extend_from_slice(b);
                    let end = i32::try_from(data.len())
                        .map_err(|_| invalid("binary column", "offset exceeds i32::MAX"))?;
                    offsets.push(end);
                    set_bitmap_bit(valid_map, row_idx)?;
                }
                (ColumnBuffer::Bool(bits), ArrowCell::Null) => {
                    if bits.len() < needed_bitmap_bytes {
                        bits.resize(needed_bitmap_bytes, 0);
                    }
                    *null_flag = true;
                }
                (ColumnBuffer::Bool(bits), ArrowCell::Bool(b)) => {
                    if bits.len() < needed_bitmap_bytes {
                        bits.resize(needed_bitmap_bytes, 0);
                    }
                    if *b {
                        set_bitmap_bit(bits, row_idx)?;
                    }
                    set_bitmap_bit(valid_map, row_idx)?;
                }
                _ => {
                    return Err(invalid("arrow cell", "cell type does not match column"));
                }
            }
        }
        self.row_count = next_row_count;
        Ok(())
    }

    /// Finalizes and validates the constructed [`ArrowBatch`].
    pub fn finish(self) -> Result<ArrowBatch, Refusal> {
        let mut null_bitmaps = Vec::with_capacity(self.fields.len());
        for (bits, has_null) in self.valid_bits.into_iter().zip(self.has_nulls) {
            if has_null {
                null_bitmaps.push(Some(bits));
            } else {
                null_bitmaps.push(None);
            }
        }
        let batch = ArrowBatch {
            fields: self.fields,
            row_count: self.row_count,
            columns: self.columns,
            null_bitmaps,
        };
        batch.validate()?;
        Ok(batch)
    }
}

/// Validates boundary arguments for [`ColumnarQueries::query_arrow`].
pub fn validate_query_request(sql: &str, params: &[Value], max_rows: usize) -> Result<(), Refusal> {
    if sql.trim().is_empty() {
        return Err(invalid("SQL", "empty"));
    }
    bound("SQL", sql.len(), SQL_MAX)?;
    bound("SQL parameters", params.len(), TX_MAX)?;
    if max_rows == 0 {
        return Err(invalid("max_rows", "zero"));
    }
    let mut bytes = sql.len();
    for value in params {
        let add = match value {
            Value::Null | Value::Integer(_) | Value::Real(_) => size_of::<u64>(),
            Value::Text(s) => s.len(),
            Value::Blob(b) => b.len(),
        };
        bytes = bytes
            .checked_add(add)
            .ok_or_else(|| invalid("SQL request", "size overflow"))?;
    }
    bound("SQL request bytes", bytes, REQUEST_MAX)?;
    Ok(())
}

/// Columnar SQL query seam returning validated Apache Arrow batches (`CLAUDE.md §9`).
pub trait ColumnarQueries: Send + Sync {
    /// Executes `sql` with `params` returning at most `max_rows` rows packed into a validated
    /// [`ArrowBatch`] within [`RESULT_MAX`] bytes.
    fn query_arrow(
        &self,
        sql: &str,
        params: &[Value],
        max_rows: usize,
        deadline: Instant,
    ) -> Result<ArrowBatch, Refusal>;
}

/// Fixture seam allowing the columnar Arrow conformance suite to run identically against
/// [`crate::sim::SimRecords`] and live SQL database adapters (`CLAUDE.md §9`).
pub trait ColumnarFixture: ColumnarQueries {
    /// Seeds a deterministic dataset matching `expected` and returns a `(sql, params)` query that
    /// reads all rows in order.
    fn prepare_arrow_query(
        &self,
        expected: &ArrowBatch,
        deadline: Instant,
    ) -> Result<(String, Vec<Value>), Refusal>;
}
