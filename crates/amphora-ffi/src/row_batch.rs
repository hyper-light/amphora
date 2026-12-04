//! A batch of result rows that crosses the FFI boundary once, however many cells it holds
//! (docs/CONCURRENCY_DESIGN_PT2.md, Item 12.1: "never cross the FFI boundary once per cell").
//!
//! Cells are row-major. Three flat buffers hold them: a type tag per cell ([`ValueTag`], `Null`
//! among them, so the tags are the null map), the end of each cell's bytes in `values` (a cell's
//! bytes start where the previous cell's end), and the bytes. Integers and floats are 8 bytes
//! little-endian; text and numeric are UTF-8 (numeric as its decimal text, PostgreSQL's
//! `numeric_out` form); blobs are their bytes. A binding reads the three buffers in place.
//!
//! [`FfiRowBatch::reset`] empties the batch and keeps its buffers, so a statement that refills one
//! batch with rows of the shape it held allocates nothing.

use std::num::NonZeroU32;

use crate::error::FfiError;

/// The type of a cell.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum ValueTag {
    Null = 0,
    Int64 = 1,
    Float64 = 2,
    Text = 3,
    Blob = 4,
    Numeric = 5,
}

impl ValueTag {
    #[must_use]
    pub fn from_byte(byte: u8) -> Option<Self> {
        match byte {
            0 => Some(Self::Null),
            1 => Some(Self::Int64),
            2 => Some(Self::Float64),
            3 => Some(Self::Text),
            4 => Some(Self::Blob),
            5 => Some(Self::Numeric),
            _ => None,
        }
    }
}

/// A cell's value, borrowed from the batch when it has bytes.
#[derive(Clone, Copy, Debug, PartialEq)]
pub enum FfiValue<'a> {
    Null,
    Int64(i64),
    Float64(f64),
    Text(&'a str),
    Blob(&'a [u8]),
    /// Decimal text: an optional sign, digits with an optional point, an optional exponent; or
    /// `NaN`, `Infinity`, `-Infinity`.
    Numeric(&'a str),
}

impl FfiValue<'_> {
    #[must_use]
    pub fn tag(&self) -> ValueTag {
        match self {
            Self::Null => ValueTag::Null,
            Self::Int64(_) => ValueTag::Int64,
            Self::Float64(_) => ValueTag::Float64,
            Self::Text(_) => ValueTag::Text,
            Self::Blob(_) => ValueTag::Blob,
            Self::Numeric(_) => ValueTag::Numeric,
        }
    }
}

/// Rows of `columns` cells each, in at most `budget_bytes` of tags, ends and values.
pub struct FfiRowBatch {
    columns: NonZeroU32,
    tags: Vec<u8>,
    ends: Vec<u32>,
    values: Vec<u8>,
    budget_bytes: usize,
}

const END_BYTES: usize = std::mem::size_of::<u32>();
const WORD_BYTES: usize = std::mem::size_of::<u64>();

impl FfiRowBatch {
    #[must_use]
    pub fn new(columns: NonZeroU32, budget_bytes: usize) -> Self {
        Self {
            columns,
            tags: Vec::new(),
            ends: Vec::new(),
            values: Vec::new(),
            budget_bytes,
        }
    }

    /// Empties the batch for rows of `columns` cells, keeping its buffers' capacity.
    pub fn reset(&mut self, columns: NonZeroU32) {
        self.columns = columns;
        self.tags.clear();
        self.ends.clear();
        self.values.clear();
    }

    /// Appends the next cell. Refused [`crate::FfiErrorKind::MemoryBudget`] past the batch's
    /// budget, [`crate::FfiErrorKind::TooLarge`] past the 4 GiB its 32-bit ends address, and
    /// [`crate::FfiErrorKind::InvalidInput`] for numeric text that isn't a number; a refused cell
    /// leaves the batch as it was.
    pub fn push(&mut self, value: FfiValue<'_>) -> Result<(), FfiError> {
        let word: [u8; WORD_BYTES];
        let payload: &[u8] = match value {
            FfiValue::Null => &[],
            FfiValue::Int64(v) => {
                word = v.to_le_bytes();
                &word
            }
            FfiValue::Float64(v) => {
                word = v.to_bits().to_le_bytes();
                &word
            }
            FfiValue::Text(text) => text.as_bytes(),
            FfiValue::Blob(bytes) => bytes,
            FfiValue::Numeric(text) => {
                if !is_numeric_text(text) {
                    return Err(FfiError::invalid("numeric", "not decimal text"));
                }
                text.as_bytes()
            }
        };
        let cell_bytes = payload
            .len()
            .checked_add(1)
            .and_then(|n| n.checked_add(END_BYTES));
        let held = cell_bytes.and_then(|n| n.checked_add(self.held_bytes()));
        match held {
            Some(held) if held <= self.budget_bytes => {}
            _ => {
                return Err(FfiError::memory_budget(
                    "the row batch",
                    u64::try_from(self.budget_bytes).unwrap_or(u64::MAX),
                ));
            }
        }
        let end = self
            .values
            .len()
            .checked_add(payload.len())
            .and_then(|end| u32::try_from(end).ok())
            .ok_or_else(|| {
                FfiError::too_large(
                    "the row batch's values",
                    u64::try_from(self.values.len()).unwrap_or(u64::MAX),
                    u64::from(u32::MAX),
                )
            })?;
        let out_of_memory = |_| {
            FfiError::memory_budget(
                "the row batch",
                u64::try_from(self.budget_bytes).unwrap_or(u64::MAX),
            )
        };
        self.tags.try_reserve(1).map_err(out_of_memory)?;
        self.ends.try_reserve(1).map_err(out_of_memory)?;
        self.values
            .try_reserve(payload.len())
            .map_err(out_of_memory)?;
        self.tags.push(value.tag() as u8);
        self.ends.push(end);
        self.values.extend_from_slice(payload);
        Ok(())
    }

    #[must_use]
    pub fn columns(&self) -> NonZeroU32 {
        self.columns
    }

    /// Complete rows held; cells past the last complete row aren't counted.
    #[must_use]
    pub fn rows(&self) -> usize {
        usize::try_from(self.columns.get())
            .ok()
            .and_then(|columns| self.tags.len().checked_div(columns))
            .unwrap_or(0)
    }

    /// Bytes of tags, ends and values held, what the budget counts.
    #[must_use]
    pub fn held_bytes(&self) -> usize {
        self.ends
            .len()
            .saturating_mul(END_BYTES)
            .saturating_add(self.tags.len())
            .saturating_add(self.values.len())
    }

    /// The cell at `row`, `column`; refused [`crate::FfiErrorKind::InvalidInput`] outside the
    /// batch's complete rows.
    pub fn get(&self, row: usize, column: usize) -> Result<FfiValue<'_>, FfiError> {
        let columns = usize::try_from(self.columns.get())
            .map_err(|_| FfiError::internal("column count is over the address space"))?;
        let outside = || FfiError::invalid("cell", "outside the batch's rows and columns");
        if column >= columns || row >= self.rows() {
            return Err(outside());
        }
        let cell = row
            .checked_mul(columns)
            .and_then(|at| at.checked_add(column))
            .ok_or_else(outside)?;
        self.cell(cell)
    }

    /// One tag per cell (a [`ValueTag`] each).
    #[must_use]
    pub fn tags(&self) -> &[u8] {
        &self.tags
    }

    /// The end of each cell's bytes in [`FfiRowBatch::values`].
    #[must_use]
    pub fn ends(&self) -> &[u32] {
        &self.ends
    }

    #[must_use]
    pub fn values(&self) -> &[u8] {
        &self.values
    }

    fn cell(&self, cell: usize) -> Result<FfiValue<'_>, FfiError> {
        let broken = || FfiError::internal("a row batch cell's tag or bounds are inconsistent");
        let tag = self
            .tags
            .get(cell)
            .and_then(|&byte| ValueTag::from_byte(byte))
            .ok_or_else(broken)?;
        let start = match cell.checked_sub(1) {
            Some(previous) => *self.ends.get(previous).ok_or_else(broken)?,
            None => 0,
        };
        let end = *self.ends.get(cell).ok_or_else(broken)?;
        let start = usize::try_from(start).map_err(|_| broken())?;
        let end = usize::try_from(end).map_err(|_| broken())?;
        let bytes = self.values.get(start..end).ok_or_else(broken)?;
        let word = || <[u8; WORD_BYTES]>::try_from(bytes).map_err(|_| broken());
        let text = || std::str::from_utf8(bytes).map_err(|_| broken());
        Ok(match tag {
            ValueTag::Null if bytes.is_empty() => FfiValue::Null,
            ValueTag::Null => return Err(broken()),
            ValueTag::Int64 => FfiValue::Int64(i64::from_le_bytes(word()?)),
            ValueTag::Float64 => FfiValue::Float64(f64::from_bits(u64::from_le_bytes(word()?))),
            ValueTag::Text => FfiValue::Text(text()?),
            ValueTag::Blob => FfiValue::Blob(bytes),
            ValueTag::Numeric => FfiValue::Numeric(text()?),
        })
    }
}

/// Whether `text` is decimal text: `[+-]? (digits [. digits?] | . digits) ([eE] [+-]? digits)?`,
/// or `NaN`, `Infinity`, `+Infinity`, `-Infinity` (PostgreSQL's `numeric_in` special values).
#[must_use]
pub fn is_numeric_text(text: &str) -> bool {
    if matches!(text, "NaN" | "Infinity" | "+Infinity" | "-Infinity") {
        return true;
    }
    let (whole, rest) = digits(without_sign(text.as_bytes()));
    let (fraction, rest) = match rest.split_first() {
        Some((b'.', after)) => digits(after),
        _ => (0, rest),
    };
    if whole == 0 && fraction == 0 {
        return false;
    }
    let rest = match rest.split_first() {
        Some((b'e' | b'E', after)) => {
            let (exponent, rest) = digits(without_sign(after));
            if exponent == 0 {
                return false;
            }
            rest
        }
        _ => rest,
    };
    rest.is_empty()
}

fn without_sign(text: &[u8]) -> &[u8] {
    match text.split_first() {
        Some((b'+' | b'-', rest)) => rest,
        _ => text,
    }
}

/// How many ASCII digits `text` starts with, and what follows them.
fn digits(text: &[u8]) -> (usize, &[u8]) {
    let count = text.iter().take_while(|b| b.is_ascii_digit()).count();
    (count, text.get(count..).unwrap_or_default())
}
