//! Amphora: vectorized scans over a table's column copy, granule by granule, with summaries
//! (G11 step 4, CS.4; `docs/design/columnar.md` decision 1).
//!
//! A granule is one of the copy's blocks, decoded into column vectors: its size is the block size
//! [`super::Sizer`] chooses from the cost per row measured at each size tried, charged by
//! [`super::Columns::measured_scan`] per row of the table, so the granules the summaries let a scan
//! skip count for the size that let them be skipped (decision 1, part 6). No granule size is a
//! number here.
//!
//! Each granule carries its summaries: per column the least and greatest value and the null count
//! (min/max), and its first and last key and the position of its first row in the scan
//! (positional). A filter whose literal falls outside a granule's range skips the granule without
//! reading it. Filters and aggregates run over whole column vectors; grouped, one pass over the
//! group columns gives each row its group's slot in the granule, and each aggregate folds its
//! vector by slot. A column whose values mix types in a granule falls back to comparing value by
//! value, with the same answers.
//!
//! A granule whose block no change touches at the scan's snapshot is decoded once per generation
//! and kept ([`Cache`]); one with deltas, or with keys the queue holds, is decoded from its rows at
//! the snapshot each scan. So every scan reads exactly the rows at its snapshot, as
//! [`super::Columns::scan`] does.
//!
//! Morsel-parallel execution: [`Plan`] is a pipeline of the morsel executor (`vdbe/morsel.rs`,
//! lane qs6), with granules as the unit a worker takes and new groups charged to the statement's
//! shared memory budget. Every answer is the same however the granules are split among workers and
//! merged: counts and integer sums are exact, real sums exact until one rounding, and of values or
//! group keys equal under [`order`] (an integer and an equal real) the earliest row's is kept.
//!
//! Values compare as SQLite orders them under the BINARY collation: NULL first, then integers and
//! reals by value, then text bytewise, then blobs bytewise.

use super::{as_u64, Block, ColumnValue, Columns, IntFilterOp, Rows, Rowset};
use crate::error::LimboError;
use crate::numeric::Numeric;
use crate::storage::versioned::cursor::key_rowid;
use crate::storage::versioned::memory::Source;
use crate::storage::versioned::version::Ts;
use crate::sync::{Arc, Mutex};
use crate::types::{ImmutableRecordRef, SumAggState, Value, ValueRef};
use crate::vdbe::execute::{finalize_kbn_avg, finalize_kbn_sum, KBN_EXACT_INTEGER_LIMIT};
use crate::vdbe::morsel::{
    self, Arm, Case, CmpOp, ExactSum, MachineCosts, MemoryBudget, MorselError, ParallelMode,
    Pipeline, RunStats, When,
};
use crate::Result;
use rustc_hash::FxHashMap;
use std::cmp::Ordering;
use std::collections::{BTreeMap, BTreeSet};
use std::ops::{Bound, Range};

/// One column's value in a row.
#[derive(Clone, Debug, PartialEq)]
pub enum Cell {
    Null,
    Int(i64),
    Real(f64),
    Text(Vec<u8>),
    Blob(Vec<u8>),
}

fn class(c: &Cell) -> u8 {
    match c {
        Cell::Null => 0,
        Cell::Int(_) | Cell::Real(_) => 1,
        Cell::Text(_) => 2,
        Cell::Blob(_) => 3,
    }
}

/// An integer against a real, exactly (SQLite's `sqlite3IntFloatCompare` gets the same answer).
/// Rounding to the nearest double is monotonic and leaves a double as it is, so where the integer's
/// nearest double differs from the real, it orders the two; where they are equal, the real is a
/// whole number and is compared as one.
fn int_real(i: i64, r: f64) -> Ordering {
    if r.is_nan() {
        return Ordering::Greater;
    }
    let near = i as f64;
    match reals(near, r) {
        Ordering::Equal => i128::from(i).cmp(&whole(r).unwrap_or_else(|| i128::from(i))),
        o => o,
    }
}

/// A whole double's value: from its bits (IEEE 754 binary64's layout, a format value), so no cast
/// rounds it. None for one with a fraction or out of i128's range.
fn whole(r: f64) -> Option<i128> {
    if r == 0.0 {
        return Some(0);
    }
    let bits = r.to_bits();
    let exp = i32::try_from(bits.checked_shr(52)? & 0x7ff).ok()?;
    let mantissa = (bits & 0x000f_ffff_ffff_ffff) | 0x0010_0000_0000_0000;
    let shift = exp.checked_sub(1075)?;
    let magnitude = if shift >= 0 {
        i128::from(mantissa).checked_shl(u32::try_from(shift).ok()?)?
    } else {
        let down = u32::try_from(shift.checked_neg()?).ok()?;
        let m = i128::from(mantissa);
        let v = m.checked_shr(down)?;
        if v.checked_shl(down)? != m {
            return None;
        }
        v
    };
    Some(if r < 0.0 {
        magnitude.checked_neg()?
    } else {
        magnitude
    })
}

/// Two reals by value (-0 equals 0); the engine stores no NaN (`NonNan`), and one would equal all.
#[inline(always)]
fn reals(a: f64, b: f64) -> Ordering {
    a.partial_cmp(&b).unwrap_or(Ordering::Equal)
}

/// The order of two values: NULL, numbers by value, text, blobs.
pub fn order(a: &Cell, b: &Cell) -> Ordering {
    match (a, b) {
        (Cell::Int(x), Cell::Int(y)) => x.cmp(y),
        (Cell::Real(x), Cell::Real(y)) => reals(*x, *y),
        (Cell::Int(x), Cell::Real(y)) => int_real(*x, *y),
        (Cell::Real(x), Cell::Int(y)) => int_real(*y, *x).reverse(),
        (Cell::Text(x), Cell::Text(y)) | (Cell::Blob(x), Cell::Blob(y)) => x.cmp(y),
        _ => class(a).cmp(&class(b)),
    }
}

/// The columns a scan reads, by index, ascending and each once: the only ones its granules decode
/// (W3C-2a, CLAUDE.md §2), so a column no statement reads takes no memory.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct Wanted(Vec<usize>);

impl Wanted {
    pub fn of(columns: impl IntoIterator<Item = usize>) -> Self {
        let mut v: Vec<usize> = columns.into_iter().collect();
        v.sort_unstable();
        v.dedup();
        Self(v)
    }

    pub fn contains(&self, c: usize) -> bool {
        self.0.binary_search(&c).is_ok()
    }

    /// These columns and `other`'s.
    fn with(&self, other: &Self) -> Self {
        Self::of(self.0.iter().chain(&other.0).copied())
    }
}

/// Schema transform applied to canonical SQLite records when projecting columns directly from a
/// column-major [`Block`] without reconstructing whole row records.
#[derive(Clone, Copy, Debug)]
pub struct RecordTransform<'a> {
    /// Column index replaced with the row's key (`INTEGER PRIMARY KEY`).
    pub rowid_alias: Option<usize>,
    /// Column indices with REAL affinity whose integers widen to `Cell::Real`.
    pub reals: &'a [usize],
}

/// How a row's bytes become its columns.
pub trait Decode: Send + Sync {
    /// Row `row` (keyed `key`)'s columns into `out`, which comes empty: a cell for each column the
    /// row has, NULL for one not `wanted`, whose bytes need not be read.
    fn decode(&self, key: &[u8], row: &[u8], wanted: &Wanted, out: &mut Vec<Cell>) -> Result<()>;

    /// If this decoder reads canonical SQLite records directly (optionally substituting a rowid
    /// alias and/or widening integers in REAL-affinity columns), returns that transform so
    /// column-major [`Block`]s can project and decompress only `wanted` columns.
    fn record_transform(&self) -> Option<RecordTransform<'_>> {
        None
    }
}

/// Rows as SQLite record payloads, the format the engine writes a table's rows in.
pub struct Records;

impl Decode for Records {
    fn decode(&self, _key: &[u8], row: &[u8], wanted: &Wanted, out: &mut Vec<Cell>) -> Result<()> {
        for (c, v) in ImmutableRecordRef::from_bin_record(row)
            .get_values()?
            .into_iter()
            .enumerate()
        {
            if !wanted.contains(c) {
                out.push(Cell::Null);
                continue;
            }
            out.push(match v {
                ValueRef::Null => Cell::Null,
                ValueRef::Numeric(Numeric::Integer(i)) => Cell::Int(i),
                ValueRef::Numeric(Numeric::Float(f)) => Cell::Real(f64::from(f)),
                ValueRef::Text(t) => Cell::Text(t.as_str().as_bytes().to_vec()),
                ValueRef::Blob(b) => Cell::Blob(b.to_vec()),
            });
        }
        Ok(())
    }

    fn record_transform(&self) -> Option<RecordTransform<'_>> {
        Some(RecordTransform {
            rowid_alias: None,
            reals: &[],
        })
    }
}

/// A column's values in one granule.
#[derive(Clone, Debug, PartialEq)]
pub enum Data {
    Int(Vec<i64>),
    Real(Vec<f64>),
    /// Text as one buffer cut by offsets: value `i` is `bytes[offsets[i]..offsets[i + 1]]`.
    Text {
        bytes: Vec<u8>,
        offsets: Offsets,
    },
    /// Values of more than one type, compared one by one.
    Mixed(Vec<Cell>),
}

/// Where each text value of a granule's column starts and the last ends, in the narrowest width
/// that holds the column's buffer length: `u32` while the buffer is at most `u32::MAX` bytes (the
/// most a `u32` offset names), else `usize`.
#[derive(Clone, Debug, PartialEq)]
pub enum Offsets {
    Narrow(Vec<u32>),
    Wide(Vec<usize>),
}

impl Offsets {
    /// `ends`, ascending from 0, each at most the last (the buffer's length).
    fn of(ends: Vec<usize>) -> Self {
        let narrow: Option<Vec<u32>> = ends.iter().map(|&e| u32::try_from(e).ok()).collect();
        match narrow {
            Some(n) => Offsets::Narrow(n),
            None => Offsets::Wide(ends),
        }
    }

    /// Number of stored offsets (`rows + 1`).
    fn len(&self) -> usize {
        match self {
            Offsets::Narrow(v) => v.len(),
            Offsets::Wide(v) => v.len(),
        }
    }

    /// Offset `i`.
    pub fn get(&self, i: usize) -> Option<usize> {
        match self {
            Offsets::Narrow(v) => v.get(i).and_then(|&x| usize::try_from(x).ok()),
            Offsets::Wide(v) => v.get(i).copied(),
        }
    }

    /// The bytes it keeps resident.
    fn resident(&self) -> usize {
        match self {
            Offsets::Narrow(v) => v.len().saturating_mul(std::mem::size_of::<u32>()),
            Offsets::Wide(v) => v.len().saturating_mul(std::mem::size_of::<usize>()),
        }
    }

    /// Value `i` of `bytes`.
    fn text<'a>(&self, bytes: &'a [u8], i: usize) -> Option<&'a [u8]> {
        bytes.get(self.get(i)?..self.get(i.checked_add(1)?)?)
    }

    /// Maps a byte offset inside `bytes` to `(row_idx, row_start, row_end)` in O(log rows).
    pub fn row_at_byte(&self, byte_pos: usize) -> Option<(usize, usize, usize)> {
        let rows = self.len().checked_sub(1)?;
        if rows == 0 {
            return None;
        }
        let end_idx = match self {
            Offsets::Narrow(v) => {
                let target = u32::try_from(byte_pos).ok()?;
                v.get(1..)?.partition_point(|&e| e <= target)
            }
            Offsets::Wide(v) => v.get(1..)?.partition_point(|&e| e <= byte_pos),
        };
        if end_idx >= rows {
            return None;
        }
        let start = self.get(end_idx)?;
        let end = self.get(end_idx.checked_add(1)?)?;
        if byte_pos >= start && byte_pos < end {
            Some((end_idx, start, end))
        } else {
            None
        }
    }
}

/// Which of a vector's values are valid, one bit each: value `i` is bit `i % 64` of word `i / 64`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Valid {
    words: Vec<u64>,
    len: usize,
}

/// The bits a word holds.
fn word_bits() -> usize {
    usize::try_from(u64::BITS).unwrap_or(usize::MAX)
}

/// Bitmask keeping the low `len % 64` bits (or `u64::MAX` when `len > 0 && len % 64 == 0`,
/// `0` when `len == 0`).
#[inline]
fn tail_mask(len: usize) -> u64 {
    if len == 0 {
        return 0;
    }
    let rem = len.checked_rem(word_bits()).unwrap_or(0);
    if rem == 0 {
        u64::MAX
    } else {
        1u64.checked_shl(u32::try_from(rem).unwrap_or(0))
            .map_or(u64::MAX, |m| m.saturating_sub(1))
    }
}

impl Valid {
    /// The valid bits of `cells`: set for each that isn't NULL.
    fn of(cells: &[Cell]) -> Self {
        let mut words = vec![0u64; cells.len().div_ceil(word_bits())];
        for (i, c) in cells.iter().enumerate() {
            if *c == Cell::Null {
                continue;
            }
            let (w, b) = (i.checked_div(word_bits()), i.checked_rem(word_bits()));
            let bit = b
                .and_then(|b| u32::try_from(b).ok())
                .and_then(|b| 1u64.checked_shl(b));
            if let (Some(word), Some(bit)) = (w.and_then(|w| words.get_mut(w)), bit) {
                *word |= bit;
            }
        }
        Self {
            words,
            len: cells.len(),
        }
    }

    /// Underlying packed 64-bit validity words.
    #[inline]
    pub fn words(&self) -> &[u64] {
        &self.words
    }

    /// Number of rows covered by this validity bitmap.
    #[inline]
    pub fn len(&self) -> usize {
        self.len
    }

    /// Whether this validity bitmap covers zero rows.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// Returns the 64-bit validity word beginning at `start_bit`, zero-padded past `self.len`.
    #[inline]
    pub fn word_at(&self, start_bit: usize) -> u64 {
        let bits = word_bits();
        let avail = self.len.saturating_sub(start_bit);
        if avail == 0 {
            return 0;
        }
        let w_idx = start_bit.checked_div(bits).unwrap_or(0);
        let shift = start_bit.checked_rem(bits).unwrap_or(0);
        let lo = self.words.get(w_idx).copied().unwrap_or(0);
        let raw = if shift == 0 {
            lo
        } else {
            let hi = w_idx
                .checked_add(1)
                .and_then(|i| self.words.get(i))
                .copied()
                .unwrap_or(0);
            let s = u32::try_from(shift).unwrap_or(0);
            let inv = u64::BITS.saturating_sub(s);
            let lo_part = lo.checked_shr(s).unwrap_or(0);
            let hi_part = hi.checked_shl(inv).unwrap_or(0);
            lo_part | hi_part
        };
        if avail >= bits {
            raw
        } else {
            raw & tail_mask(avail)
        }
    }

    /// Counts valid rows in `range` in O(len / 64) POPCNT instructions.
    pub fn count_ones_in(&self, range: Range<usize>) -> usize {
        if range.start >= range.end || range.end > self.len {
            return 0;
        }
        let bits = word_bits();
        let total = range.len();
        let mut off = 0usize;
        let mut ones = 0usize;
        while off < total {
            let rem = total.saturating_sub(off);
            let w = self.word_at(range.start.saturating_add(off));
            let masked = if rem >= bits { w } else { w & tail_mask(rem) };
            ones = ones.saturating_add(usize::try_from(masked.count_ones()).unwrap_or(0));
            off = off.saturating_add(bits);
        }
        ones
    }

    /// Value `i` is valid (false past the end).
    #[inline]
    fn bit(&self, i: usize) -> bool {
        i < self.len && valid_bit_in(&self.words, i)
    }

    /// Bits `range` in order; None when `range` runs past them, as a slice's `get` is.
    pub fn get(&self, range: Range<usize>) -> Option<Bits<'_>> {
        (range.start <= range.end && range.end <= self.len)
            .then(|| Bits::new(&self.words, range.start, range.end))
    }

    /// The bytes it keeps resident.
    fn resident(&self) -> usize {
        self.words.len().saturating_mul(std::mem::size_of::<u64>())
    }
}

/// A run of a [`Valid`]'s bits, yielded as `&bool` as a `[bool]`'s iterator yields them, one word
/// read per 64 bits.
#[derive(Clone, Debug)]
pub struct Bits<'a> {
    words: &'a [u64],
    /// The word bit `at` is in, shifted so bit `at` is its lowest; `left` of its bits not yet
    /// yielded.
    word: u64,
    left: usize,
    at: usize,
    end: usize,
}

impl<'a> Bits<'a> {
    fn new(words: &'a [u64], at: usize, end: usize) -> Self {
        let skip = at.checked_rem(word_bits()).unwrap_or(0);
        let word = at
            .checked_div(word_bits())
            .and_then(|w| words.get(w))
            .copied()
            .unwrap_or(0)
            .checked_shr(u32::try_from(skip).unwrap_or(0))
            .unwrap_or(0);
        Self {
            words,
            word,
            left: word_bits().saturating_sub(skip),
            at,
            end,
        }
    }

    /// The same bits, from where this run is.
    pub fn iter(&self) -> Self {
        self.clone()
    }
}

impl Iterator for Bits<'_> {
    type Item = &'static bool;

    fn next(&mut self) -> Option<&'static bool> {
        if self.at >= self.end {
            return None;
        }
        if self.left == 0 {
            self.word = self
                .at
                .checked_div(word_bits())
                .and_then(|w| self.words.get(w))
                .copied()
                .unwrap_or(0);
            self.left = word_bits();
        }
        let set = self.word & 1 == 1;
        self.word = self.word.checked_shr(1).unwrap_or(0);
        self.left = self.left.saturating_sub(1);
        self.at = self.at.saturating_add(1);
        Some(if set { &true } else { &false })
    }

    fn size_hint(&self) -> (usize, Option<usize>) {
        let n = self.end.saturating_sub(self.at);
        (n, Some(n))
    }
}

impl ExactSizeIterator for Bits<'_> {}

/// A column vector: its values and, if any is null, which are valid (a null's slot holds the type's
/// zero, never read).
#[derive(Clone, Debug, PartialEq)]
pub struct Vector {
    pub data: Data,
    pub valid: Option<Valid>,
}

impl Vector {
    /// Contiguous `i64` slice when this vector stores homogeneous integers.
    #[inline]
    pub fn as_i64_slice(&self) -> Option<&[i64]> {
        match &self.data {
            Data::Int(v) => Some(v.as_slice()),
            _ => None,
        }
    }

    /// Contiguous `f64` slice when this vector stores homogeneous floats.
    #[inline]
    pub fn as_f64_slice(&self) -> Option<&[f64]> {
        match &self.data {
            Data::Real(v) => Some(v.as_slice()),
            _ => None,
        }
    }

    /// Whether every row in this vector is non-null.
    #[inline]
    pub fn all_valid(&self) -> bool {
        self.valid.is_none()
    }

    /// Bitpacked 64-bit validity words (empty when [`Self::all_valid`] is true).
    #[inline]
    pub fn valid_words(&self) -> &[u64] {
        self.valid.as_ref().map_or(&[], Valid::words)
    }

    /// Number of rows stored in this vector.
    #[inline]
    pub fn len(&self) -> usize {
        match &self.data {
            Data::Int(v) => v.len(),
            Data::Real(v) => v.len(),
            Data::Text { offsets, .. } => offsets.len().saturating_sub(1),
            Data::Mixed(v) => v.len(),
        }
    }

    /// Whether this vector stores zero rows.
    #[inline]
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }

    #[inline]
    pub(crate) fn is_valid(&self, i: usize) -> bool {
        self.valid.as_ref().is_none_or(|v| v.bit(i))
    }

    /// Borrowed UTF-8 bytes for row `i` when this vector stores homogeneous text (None if null or
    /// non-text).
    #[inline]
    pub fn text_bytes(&self, i: usize) -> Option<&[u8]> {
        if !self.is_valid(i) {
            return None;
        }
        match &self.data {
            Data::Text { bytes, offsets } => offsets.text(bytes, i),
            _ => None,
        }
    }

    /// Value `i` as a cell (NULL past the end).
    pub fn cell(&self, i: usize) -> Cell {
        if !self.is_valid(i) {
            return Cell::Null;
        }
        match &self.data {
            Data::Int(v) => v.get(i).map_or(Cell::Null, |x| Cell::Int(*x)),
            Data::Real(v) => v.get(i).map_or(Cell::Null, |x| Cell::Real(*x)),
            Data::Text { bytes, offsets } => offsets
                .text(bytes, i)
                .map_or(Cell::Null, |b| Cell::Text(b.to_vec())),
            Data::Mixed(v) => v.get(i).cloned().unwrap_or(Cell::Null),
        }
    }

    /// The vector of `cells`, typed when every value that isn't null has one type.
    fn of(cells: Vec<Cell>) -> Self {
        let mut kind: Option<u8> = None;
        let mut mixed = false;
        let mut nulls = false;
        for c in &cells {
            let k = match c {
                Cell::Null => {
                    nulls = true;
                    continue;
                }
                Cell::Int(_) => 0,
                Cell::Real(_) => 1,
                Cell::Text(_) => 2,
                Cell::Blob(_) => 3,
            };
            if kind.is_some_and(|was| was != k) {
                mixed = true;
            }
            kind = Some(k);
        }
        let valid = nulls.then(|| Valid::of(&cells));
        let data = match kind {
            _ if mixed => Data::Mixed(cells),
            None | Some(0) => Data::Int(
                cells
                    .iter()
                    .map(|c| if let Cell::Int(x) = c { *x } else { 0 })
                    .collect(),
            ),
            Some(1) => Data::Real(
                cells
                    .iter()
                    .map(|c| if let Cell::Real(x) = c { *x } else { 0.0 })
                    .collect(),
            ),
            Some(2) => {
                let mut bytes = Vec::new();
                let mut offsets = Vec::with_capacity(cells.len().saturating_add(1));
                offsets.push(0);
                for c in &cells {
                    if let Cell::Text(t) = c {
                        bytes.extend_from_slice(t);
                    }
                    offsets.push(bytes.len());
                }
                Data::Text {
                    bytes,
                    offsets: Offsets::of(offsets),
                }
            }
            Some(_) => Data::Mixed(cells),
        };
        Vector { data, valid }
    }
}

/// Allocates a validity bitmap of `total` bits with the leading `ones` bits set (`0..ones`).
fn init_valid_all_ones(total: usize, ones: usize) -> Vec<u64> {
    let mut words = vec![0u64; total.div_ceil(word_bits())];
    let full = ones.checked_div(word_bits()).unwrap_or(0);
    let rem = ones.checked_rem(word_bits()).unwrap_or(0);
    for w in words.iter_mut().take(full) {
        *w = u64::MAX;
    }
    if rem > 0 {
        if let Some(w) = words.get_mut(full) {
            if let Some(mask) = 1u64.checked_shl(u32::try_from(rem).unwrap_or(0)) {
                *w = mask.saturating_sub(1);
            }
        }
    }
    words
}

fn set_valid_bit(words: &mut Vec<u64>, i: usize) {
    let w = i.checked_div(word_bits()).unwrap_or(0);
    let b = i.checked_rem(word_bits()).unwrap_or(0);
    if w >= words.len() {
        words.resize(w.saturating_add(1), 0);
    }
    if let (Some(word), Some(bit)) = (
        words.get_mut(w),
        u32::try_from(b).ok().and_then(|s| 1u64.checked_shl(s)),
    ) {
        *word |= bit;
    }
}

fn valid_bit_in(words: &[u64], i: usize) -> bool {
    let w = i.checked_div(word_bits()).unwrap_or(0);
    let b = i.checked_rem(word_bits()).unwrap_or(0);
    match (
        words.get(w),
        u32::try_from(b).ok().and_then(|s| 1u64.checked_shl(s)),
    ) {
        (Some(&word), Some(bit)) => word & bit != 0,
        _ => false,
    }
}

/// Active typed buffer inside [`VectorBuilder`].
enum BuilderData {
    AllNull,
    Int(Vec<i64>),
    Real(Vec<f64>),
    Text { bytes: Vec<u8>, offsets: Vec<usize> },
    Mixed(Vec<Cell>),
}

/// Builds a column's [`Vector`] and [`Summary`] directly from a stream of [`ColumnValue`]s in one
/// pass without allocating per-row `Cell` or `String` buffers for typed columns.
struct VectorBuilder {
    expected_rows: usize,
    real_affinity: bool,
    data: BuilderData,
    valid: Option<Vec<u64>>,
    summary: Summary,
    seen: usize,
}

impl VectorBuilder {
    fn new(expected_rows: usize, real_affinity: bool) -> Self {
        Self {
            expected_rows,
            real_affinity,
            data: BuilderData::AllNull,
            valid: None,
            summary: Summary {
                min: None,
                max: None,
                nulls: 0,
            },
            seen: 0,
        }
    }

    fn update_summary_cell(&mut self, cell: &Cell) {
        if self
            .summary
            .min
            .as_ref()
            .is_none_or(|m| order(cell, m) == Ordering::Less)
        {
            self.summary.min = Some(cell.clone());
        }
        if self
            .summary
            .max
            .as_ref()
            .is_none_or(|m| order(cell, m) == Ordering::Greater)
        {
            self.summary.max = Some(cell.clone());
        }
    }

    fn update_summary_text(&mut self, text: &[u8]) {
        let lt = match &self.summary.min {
            None => true,
            Some(Cell::Text(m)) => text < m.as_slice(),
            Some(m) => order(&Cell::Text(text.to_vec()), m) == Ordering::Less,
        };
        if lt {
            self.summary.min = Some(Cell::Text(text.to_vec()));
        }
        let gt = match &self.summary.max {
            None => true,
            Some(Cell::Text(m)) => text > m.as_slice(),
            Some(m) => order(&Cell::Text(text.to_vec()), m) == Ordering::Greater,
        };
        if gt {
            self.summary.max = Some(Cell::Text(text.to_vec()));
        }
    }

    fn promote_to_mixed(&mut self) {
        let seen = self.seen;
        let valid = self.valid.as_deref();
        let is_valid = |i: usize| valid.is_none_or(|w| valid_bit_in(w, i));
        let prev = std::mem::replace(&mut self.data, BuilderData::AllNull);
        let mut cells = Vec::with_capacity(self.expected_rows.max(seen.saturating_add(1)));
        match prev {
            BuilderData::AllNull => cells.resize(seen, Cell::Null),
            BuilderData::Int(v) => {
                for (i, x) in v.into_iter().enumerate() {
                    cells.push(if is_valid(i) {
                        Cell::Int(x)
                    } else {
                        Cell::Null
                    });
                }
            }
            BuilderData::Real(v) => {
                for (i, x) in v.into_iter().enumerate() {
                    cells.push(if is_valid(i) {
                        Cell::Real(x)
                    } else {
                        Cell::Null
                    });
                }
            }
            BuilderData::Text { bytes, offsets } => {
                for i in 0..seen {
                    if !is_valid(i) {
                        cells.push(Cell::Null);
                    } else {
                        let s = offsets
                            .get(i)
                            .zip(offsets.get(i.saturating_add(1)))
                            .and_then(|(&a, &b)| bytes.get(a..b))
                            .unwrap_or(&[]);
                        cells.push(Cell::Text(s.to_vec()));
                    }
                }
            }
            BuilderData::Mixed(v) => cells = v,
        }
        self.data = BuilderData::Mixed(cells);
    }

    fn push(&mut self, value: ColumnValue<'_>) -> Result<()> {
        let value = match value {
            ColumnValue::Int(x) if self.real_affinity => ColumnValue::Real(x as f64),
            other => other,
        };
        let i = self.seen;
        match value {
            ColumnValue::Null => {
                self.summary.nulls = self.summary.nulls.saturating_add(1);
                let total = self.expected_rows.max(i.saturating_add(1));
                let words = self
                    .valid
                    .get_or_insert_with(|| init_valid_all_ones(total, i));
                let need_words = total.div_ceil(word_bits());
                if words.len() < need_words {
                    words.resize(need_words, 0);
                }
                match &mut self.data {
                    BuilderData::AllNull => {}
                    BuilderData::Int(v) => v.push(0),
                    BuilderData::Real(v) => v.push(0.0),
                    BuilderData::Text { bytes, offsets } => offsets.push(bytes.len()),
                    BuilderData::Mixed(v) => v.push(Cell::Null),
                }
            }
            ColumnValue::Int(x) => {
                if let Some(words) = &mut self.valid {
                    set_valid_bit(words, i);
                }
                self.update_summary_cell(&Cell::Int(x));
                match &mut self.data {
                    BuilderData::AllNull => {
                        let mut v = Vec::with_capacity(self.expected_rows.max(i.saturating_add(1)));
                        v.resize(i, 0);
                        v.push(x);
                        self.data = BuilderData::Int(v);
                    }
                    BuilderData::Int(v) => v.push(x),
                    BuilderData::Mixed(v) => v.push(Cell::Int(x)),
                    _ => {
                        self.promote_to_mixed();
                        if let BuilderData::Mixed(v) = &mut self.data {
                            v.push(Cell::Int(x));
                        }
                    }
                }
            }
            ColumnValue::Real(x) => {
                if let Some(words) = &mut self.valid {
                    set_valid_bit(words, i);
                }
                self.update_summary_cell(&Cell::Real(x));
                match &mut self.data {
                    BuilderData::AllNull => {
                        let mut v = Vec::with_capacity(self.expected_rows.max(i.saturating_add(1)));
                        v.resize(i, 0.0);
                        v.push(x);
                        self.data = BuilderData::Real(v);
                    }
                    BuilderData::Real(v) => v.push(x),
                    BuilderData::Mixed(v) => v.push(Cell::Real(x)),
                    _ => {
                        self.promote_to_mixed();
                        if let BuilderData::Mixed(v) = &mut self.data {
                            v.push(Cell::Real(x));
                        }
                    }
                }
            }
            ColumnValue::Text(t) => {
                if crate::types::validate_utf8(t).is_none() {
                    return Err(LimboError::Corrupt(
                        "TEXT value contains invalid UTF-8".into(),
                    ));
                }
                if let Some(words) = &mut self.valid {
                    set_valid_bit(words, i);
                }
                self.update_summary_text(t);
                match &mut self.data {
                    BuilderData::AllNull => {
                        let mut offsets = Vec::with_capacity(
                            self.expected_rows
                                .max(i.saturating_add(1))
                                .saturating_add(1),
                        );
                        offsets.resize(i.saturating_add(1), 0);
                        let mut bytes = Vec::new();
                        bytes.extend_from_slice(t);
                        offsets.push(bytes.len());
                        self.data = BuilderData::Text { bytes, offsets };
                    }
                    BuilderData::Text { bytes, offsets } => {
                        bytes.extend_from_slice(t);
                        offsets.push(bytes.len());
                    }
                    BuilderData::Mixed(v) => v.push(Cell::Text(t.to_vec())),
                    _ => {
                        self.promote_to_mixed();
                        if let BuilderData::Mixed(v) = &mut self.data {
                            v.push(Cell::Text(t.to_vec()));
                        }
                    }
                }
            }
            ColumnValue::Blob(b) => {
                if let Some(words) = &mut self.valid {
                    set_valid_bit(words, i);
                }
                let cell = Cell::Blob(b.to_vec());
                self.update_summary_cell(&cell);
                if !matches!(self.data, BuilderData::Mixed(_)) {
                    self.promote_to_mixed();
                }
                if let BuilderData::Mixed(v) = &mut self.data {
                    v.push(cell);
                }
            }
        }
        self.seen = self.seen.saturating_add(1);
        Ok(())
    }

    fn push_cell(&mut self, cell: &Cell) -> Result<()> {
        match cell {
            Cell::Null => self.push(ColumnValue::Null),
            Cell::Int(x) => self.push(ColumnValue::Int(*x)),
            Cell::Real(x) => self.push(ColumnValue::Real(*x)),
            Cell::Text(t) => self.push(ColumnValue::Text(t)),
            Cell::Blob(b) => self.push(ColumnValue::Blob(b)),
        }
    }

    fn finish(self) -> (Vector, Summary) {
        let valid = self.valid.map(|mut words| {
            words.resize(self.seen.div_ceil(word_bits()), 0);
            Valid {
                words,
                len: self.seen,
            }
        });
        let data = match self.data {
            BuilderData::AllNull => Data::Int(vec![0; self.seen]),
            BuilderData::Int(v) => Data::Int(v),
            BuilderData::Real(v) => Data::Real(v),
            BuilderData::Text { bytes, offsets } => Data::Text {
                bytes,
                offsets: Offsets::of(offsets),
            },
            BuilderData::Mixed(v) => Data::Mixed(v),
        };
        (Vector { data, valid }, self.summary)
    }
}

/// A column's min/max summary in one granule: its least and greatest value that isn't null (None
/// when every value is null), and how many are null.
#[derive(Clone, Debug, PartialEq)]
pub struct Summary {
    pub min: Option<Cell>,
    pub max: Option<Cell>,
    pub nulls: usize,
}

/// One block of the copy, decoded: its column vectors and their summaries, and its first and last
/// key (with [`Placed::at`], its positional summary).
#[derive(Clone, Debug, PartialEq)]
pub struct Granule {
    pub first: Vec<u8>,
    pub last: Vec<u8>,
    pub rows: usize,
    /// Each row's key, in order: what a key range's boundary granules are filtered by.
    pub keys: KeyColumn,
    /// Each column's vector, as wide as the widest row: None for a column no scan of it has read,
    /// never decoded. A column past them no row reaches, and is NULL.
    pub columns: Vec<Option<Vector>>,
    /// Each decoded column's summary, None where its column is.
    pub summaries: Vec<Option<Summary>>,
}

impl Granule {
    /// The granule of `rows` (in key order), its `wanted` columns decoded, a row's cells at a time.
    pub fn build(rows: &[(Vec<u8>, Vec<u8>)], dec: &dyn Decode, wanted: &Wanted) -> Result<Self> {
        let mut kept: Vec<(usize, Vec<Cell>)> = wanted
            .0
            .iter()
            .map(|c| (*c, Vec::with_capacity(rows.len())))
            .collect();
        let mut width = 0usize;
        let mut cells = Vec::new();
        for (k, v) in rows {
            cells.clear();
            dec.decode(k, v, wanted, &mut cells)?;
            width = width.max(cells.len());
            for (c, column) in &mut kept {
                column.push(
                    cells
                        .get_mut(*c)
                        .map_or(Cell::Null, |x| std::mem::replace(x, Cell::Null)),
                );
            }
        }
        let mut columns: Vec<Option<Vector>> = Vec::new();
        columns.resize_with(width, || None);
        let mut summaries: Vec<Option<Summary>> = vec![None; width];
        for (c, cells) in kept {
            // A column past the widest row's is NULL without being kept.
            let (Some(column), Some(summary)) = (columns.get_mut(c), summaries.get_mut(c)) else {
                continue;
            };
            let mut s = Summary {
                min: None,
                max: None,
                nulls: 0,
            };
            for cell in &cells {
                if *cell == Cell::Null {
                    s.nulls = s.nulls.saturating_add(1);
                    continue;
                }
                if s.min
                    .as_ref()
                    .is_none_or(|m| order(cell, m) == Ordering::Less)
                {
                    s.min = Some(cell.clone());
                }
                if s.max
                    .as_ref()
                    .is_none_or(|m| order(cell, m) == Ordering::Greater)
                {
                    s.max = Some(cell.clone());
                }
            }
            *column = Some(Vector::of(cells));
            *summary = Some(s);
        }
        let mut keys = KeyColumn::default();
        for (k, _) in rows {
            keys.push(k);
        }
        Ok(Granule {
            first: rows.first().map(|(k, _)| k.clone()).unwrap_or_default(),
            last: rows.last().map(|(k, _)| k.clone()).unwrap_or_default(),
            rows: rows.len(),
            keys,
            columns,
            summaries,
        })
    }

    /// Builds a granule covering `wanted` from an untouched column-major `block`, reusing any
    /// already-decoded `wanted` columns (and keys) from `kept` without cloning unrelated cached
    /// columns or decompressing unreferenced columns.
    fn project_untouched<B: Block>(
        block: &B,
        width: usize,
        tx: RecordTransform<'_>,
        kept: Option<&Granule>,
        wanted: &Wanted,
    ) -> Result<Granule> {
        let n = block.len();
        if n == 0 {
            return Ok(Granule {
                first: Vec::new(),
                last: Vec::new(),
                rows: 0,
                keys: KeyColumn::default(),
                columns: Vec::new(),
                summaries: Vec::new(),
            });
        }
        let keys = match kept {
            Some(old) => old.keys.clone(),
            None => {
                let mut kc = KeyColumn::default();
                block.visit_keys(&mut |_, k| {
                    kc.push(k);
                    Ok(true)
                })?;
                kc
            }
        };
        let mut columns: Vec<Option<Vector>> = Vec::new();
        columns.resize_with(width, || None);
        let mut summaries: Vec<Option<Summary>> = vec![None; width];
        let mut arities_cache: Option<Vec<usize>> = None;
        for &c in &wanted.0 {
            if c >= width {
                continue;
            }
            if let Some(old) = kept {
                if let (Some(Some(vec)), Some(Some(sum))) =
                    (old.columns.get(c), old.summaries.get(c))
                {
                    if let Some(slot) = columns.get_mut(c) {
                        *slot = Some(vec.clone());
                    }
                    if let Some(slot) = summaries.get_mut(c) {
                        *slot = Some(sum.clone());
                    }
                    continue;
                }
            }
            let real_affinity = tx.reals.contains(&c);
            let mut vb = VectorBuilder::new(n, real_affinity);
            if tx.rowid_alias == Some(c) {
                if block.uniform_arity() {
                    for i in 0..n {
                        let k = keys.get(i).ok_or_else(|| {
                            LimboError::Corrupt("column copy: missing key during projection".into())
                        })?;
                        vb.push(ColumnValue::Int(key_rowid(k)?))?;
                    }
                } else {
                    let arities = match &arities_cache {
                        Some(a) => a,
                        None => {
                            let mut a = Vec::with_capacity(n);
                            block.visit_arities(&mut |_, ar| {
                                a.push(ar);
                                Ok(())
                            })?;
                            arities_cache.insert(a)
                        }
                    };
                    for i in 0..n {
                        if arities.get(i).copied().unwrap_or(0) > c {
                            let k = keys.get(i).ok_or_else(|| {
                                LimboError::Corrupt(
                                    "column copy: missing key during projection".into(),
                                )
                            })?;
                            vb.push(ColumnValue::Int(key_rowid(k)?))?;
                        } else {
                            vb.push(ColumnValue::Null)?;
                        }
                    }
                }
            } else {
                block.visit_column(c, &mut |_, val| vb.push(val))?;
            }
            let (vec, sum) = vb.finish();
            if let Some(slot) = columns.get_mut(c) {
                *slot = Some(vec);
            }
            if let Some(slot) = summaries.get_mut(c) {
                *slot = Some(sum);
            }
        }
        let first = kept.map_or_else(|| block.first().to_vec(), |o| o.first.clone());
        let last = kept.map_or_else(|| block.last().to_vec(), |o| o.last.clone());
        Ok(Granule {
            first,
            last,
            rows: n,
            keys,
            columns,
            summaries,
        })
    }

    /// Builds a granule for a touched column-major block (with deltas at `<= s` and/or queued
    /// rows), decompressing ONLY the columns in `wanted` and merging deltas/queued rows in key
    /// order without touching unreferenced columns.
    fn project_touched<B: Block>(
        g: &super::Generation<B>,
        j: usize,
        s: Ts,
        skip: &BTreeSet<Vec<u8>>,
        fresh: BTreeMap<Vec<u8>, Vec<u8>>,
        dec: &dyn Decode,
        wanted: &Wanted,
    ) -> Result<Granule> {
        let Some(block) = g.blocks.get(j) else {
            return Ok(Granule {
                first: Vec::new(),
                last: Vec::new(),
                rows: 0,
                keys: KeyColumn::default(),
                columns: Vec::new(),
                summaries: Vec::new(),
            });
        };
        let block_width = block.column_width().unwrap_or(0);
        let Some(tx) = dec.record_transform() else {
            return Err(LimboError::InternalError(
                "column copy: projected touched scan requires record transform".into(),
            ));
        };
        let n = block.len();
        let block_arities: Option<Vec<usize>> = if block.uniform_arity() {
            None
        } else {
            let mut a = Vec::with_capacity(n);
            block.visit_arities(&mut |_, ar| {
                a.push(ar);
                Ok(())
            })?;
            Some(a)
        };
        let mut block_cols: Vec<(usize, Vec<Cell>)> = Vec::new();
        for &c in &wanted.0 {
            if c >= block_width || tx.rowid_alias == Some(c) {
                continue;
            }
            let mut cells = Vec::with_capacity(n);
            block.visit_column(c, &mut |_, val| {
                cells.push(match val {
                    ColumnValue::Null => Cell::Null,
                    ColumnValue::Int(x) => Cell::Int(x),
                    ColumnValue::Real(x) => Cell::Real(x),
                    ColumnValue::Text(t) => Cell::Text(t.to_vec()),
                    ColumnValue::Blob(b) => Cell::Blob(b.to_vec()),
                });
                Ok(())
            })?;
            block_cols.push((c, cells));
        }

        struct TouchedMerge<'a> {
            dec: &'a dyn Decode,
            wanted: &'a Wanted,
            fresh: std::iter::Peekable<std::collections::btree_map::IntoIter<Vec<u8>, Vec<u8>>>,
            keys: KeyColumn,
            width: usize,
            builders: Vec<(usize, VectorBuilder)>,
            tmp: Vec<Cell>,
        }
        impl TouchedMerge<'_> {
            fn emit_raw(&mut self, k: &[u8], v: &[u8]) -> Result<()> {
                self.tmp.clear();
                self.dec.decode(k, v, self.wanted, &mut self.tmp)?;
                self.width = self.width.max(self.tmp.len());
                self.keys.push(k);
                for (c, vb) in &mut self.builders {
                    vb.push_cell(self.tmp.get(*c).unwrap_or(&Cell::Null))?;
                }
                Ok(())
            }
            fn drain_fresh_before(&mut self, bound: Option<&[u8]>) -> Result<()> {
                while let Some((fk, _)) = self.fresh.peek() {
                    if bound.is_some_and(|b| fk.as_slice() >= b) {
                        break;
                    }
                    if let Some((fk, fv)) = self.fresh.next() {
                        self.emit_raw(&fk, &fv)?;
                    }
                }
                Ok(())
            }
        }

        let mut merge = TouchedMerge {
            dec,
            wanted,
            fresh: fresh.into_iter().peekable(),
            keys: KeyColumn::default(),
            width: 0,
            builders: wanted
                .0
                .iter()
                .map(|&c| (c, VectorBuilder::new(n, tx.reals.contains(&c))))
                .collect(),
            tmp: Vec::new(),
        };
        let mut deltas = g.block_deltas(j).peekable();
        block.visit_keys(&mut |i, k| {
            let mut own: Option<&super::Versions> = None;
            while let Some(((_, pos, dk), versions)) = deltas.peek() {
                if *pos > i || (*pos == i && dk.as_slice() > k) {
                    break;
                }
                if *pos == i && dk.as_slice() == k {
                    own = Some(*versions);
                } else if !skip.contains(dk.as_slice()) {
                    if let Some(Some(row)) = super::at(versions, s) {
                        merge.drain_fresh_before(Some(dk.as_slice()))?;
                        merge.emit_raw(dk, row)?;
                    }
                }
                deltas.next();
            }
            if !skip.contains(k) {
                match own.and_then(|v| super::at(v, s)) {
                    Some(Some(row)) => {
                        merge.drain_fresh_before(Some(k))?;
                        merge.emit_raw(k, row)?;
                    }
                    Some(None) => {}
                    None => {
                        merge.drain_fresh_before(Some(k))?;
                        let row_arity = block_arities
                            .as_ref()
                            .map_or(block_width, |a| a.get(i).copied().unwrap_or(0));
                        merge.width = merge.width.max(row_arity);
                        merge.keys.push(k);
                        for (c, vb) in &mut merge.builders {
                            if tx.rowid_alias == Some(*c) {
                                if row_arity > *c {
                                    vb.push(ColumnValue::Int(key_rowid(k)?))?;
                                } else {
                                    vb.push(ColumnValue::Null)?;
                                }
                            } else if let Some((_, col_cells)) =
                                block_cols.iter().find(|(bc, _)| bc == c)
                            {
                                vb.push_cell(col_cells.get(i).unwrap_or(&Cell::Null))?;
                            } else {
                                vb.push(ColumnValue::Null)?;
                            }
                        }
                    }
                }
            }
            Ok(true)
        })?;
        for ((_, _, dk), versions) in deltas {
            if !skip.contains(dk.as_slice()) {
                if let Some(Some(row)) = super::at(versions, s) {
                    merge.drain_fresh_before(Some(dk.as_slice()))?;
                    merge.emit_raw(dk, row)?;
                }
            }
        }
        merge.drain_fresh_before(None)?;
        let mut columns: Vec<Option<Vector>> = Vec::new();
        columns.resize_with(merge.width, || None);
        let mut summaries: Vec<Option<Summary>> = vec![None; merge.width];
        for (c, vb) in merge.builders {
            if c >= merge.width {
                continue;
            }
            let (vec, sum) = vb.finish();
            if let Some(slot) = columns.get_mut(c) {
                *slot = Some(vec);
            }
            if let Some(slot) = summaries.get_mut(c) {
                *slot = Some(sum);
            }
        }
        let rows = merge.keys.len();
        let first = merge.keys.get(0).map(<[u8]>::to_vec).unwrap_or_default();
        let last = rows
            .checked_sub(1)
            .and_then(|i| merge.keys.get(i))
            .map(<[u8]>::to_vec)
            .unwrap_or_default();
        Ok(Granule {
            first,
            last,
            rows,
            keys: merge.keys,
            columns,
            summaries,
        })
    }

    /// Column `c`'s vector: None for a column its rows don't reach, or one not decoded, which a
    /// scan never reads ([`Granule::covers`]).
    pub fn column(&self, c: usize) -> Option<&Vector> {
        self.columns.get(c).and_then(Option::as_ref)
    }

    /// Column `c`'s summary, as [`Granule::column`].
    pub fn summary(&self, c: usize) -> Option<&Summary> {
        self.summaries.get(c).and_then(Option::as_ref)
    }

    /// The columns it decoded.
    fn decoded(&self) -> Wanted {
        Wanted::of(
            self.columns
                .iter()
                .enumerate()
                .filter(|(_, v)| v.is_some())
                .map(|(c, _)| c),
        )
    }

    /// It with the columns `other`, a granule of the same rows, decoded that it didn't.
    fn widened(&self, other: &Granule) -> Granule {
        let pick = |mine: &[Option<Vector>], theirs: &[Option<Vector>], c: usize| {
            mine.get(c)
                .cloned()
                .flatten()
                .or_else(|| theirs.get(c).cloned().flatten())
        };
        let width = self.columns.len().max(other.columns.len());
        let summary = |c: usize| {
            self.summaries
                .get(c)
                .cloned()
                .flatten()
                .or_else(|| other.summaries.get(c).cloned().flatten())
        };
        Granule {
            first: self.first.clone(),
            last: self.last.clone(),
            rows: self.rows,
            keys: self.keys.clone(),
            columns: (0..width)
                .map(|c| pick(&self.columns, &other.columns, c))
                .collect(),
            summaries: (0..width).map(summary).collect(),
        }
    }

    /// Whether every `wanted` column its rows reach is decoded.
    pub fn covers(&self, wanted: &Wanted) -> bool {
        wanted
            .0
            .iter()
            .all(|c| self.columns.get(*c).is_none_or(Option::is_some))
    }

    /// Column `c`'s value in row `i` (NULL for a column the granule's rows don't reach).
    pub fn cell_at(&self, c: usize, i: usize) -> Cell {
        self.column(c).map_or(Cell::Null, |v| v.cell(i))
    }

    /// Column `c`'s value in row `i` (NULL for a column the granule's rows don't reach).
    fn cell(&self, c: usize, i: usize) -> Cell {
        self.cell_at(c, i)
    }

    /// Rowid decoded from row `i`'s B-tree key.
    pub fn rowid_at(&self, i: usize) -> Result<i64> {
        let key = self.keys.get(i).ok_or_else(|| {
            LimboError::InternalError("column scan: row index past granule keys".into())
        })?;
        key_rowid(key)
    }

    /// Number of stored columns represented in this granule.
    pub fn width(&self) -> usize {
        self.columns.len()
    }

    /// The bytes it keeps resident, about: its decoded vectors' values and keys.
    pub fn resident(&self) -> usize {
        let cell = |c: &Cell| match c {
            Cell::Text(b) | Cell::Blob(b) => b.len().saturating_add(std::mem::size_of::<Cell>()),
            _ => std::mem::size_of::<Cell>(),
        };
        self.columns.iter().flatten().fold(
            self.first
                .len()
                .saturating_add(self.last.len())
                .saturating_add(self.keys.resident()),
            |n, v| {
                let data = match &v.data {
                    Data::Int(x) => x.len().saturating_mul(8),
                    Data::Real(x) => x.len().saturating_mul(8),
                    Data::Text { bytes, offsets } => bytes.len().saturating_add(offsets.resident()),
                    Data::Mixed(x) => x.iter().fold(0usize, |n, c| n.saturating_add(cell(c))),
                };
                n.saturating_add(data)
                    .saturating_add(v.valid.as_ref().map_or(0, Valid::resident))
            },
        )
    }
}

/// A granule's keys as one buffer cut by offsets: key `i` is `bytes[ends[i - 1]..ends[i]]`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct KeyColumn {
    bytes: Vec<u8>,
    ends: Vec<usize>,
}

impl KeyColumn {
    fn push(&mut self, k: &[u8]) {
        self.bytes.extend_from_slice(k);
        self.ends.push(self.bytes.len());
    }

    pub fn len(&self) -> usize {
        self.ends.len()
    }

    pub fn is_empty(&self) -> bool {
        self.ends.is_empty()
    }

    /// Key `i`, or None past the end.
    pub fn get(&self, i: usize) -> Option<&[u8]> {
        let start = match i.checked_sub(1) {
            None => 0,
            Some(before) => *self.ends.get(before)?,
        };
        self.bytes.get(start..*self.ends.get(i)?)
    }

    /// Iterative binary search (CLAUDE.md §11): first index in `0..limit.min(self.len())` where
    /// `pred` returns false, assuming keys are sorted so `pred` is true on a prefix.
    fn partition_point(&self, limit: usize, mut pred: impl FnMut(&[u8]) -> bool) -> usize {
        let mut lo = 0usize;
        let mut hi = self.ends.len().min(limit);
        while lo < hi {
            let half = hi.saturating_sub(lo).checked_shr(1).unwrap_or(0);
            let mid = lo.saturating_add(half);
            if self.get(mid).is_some_and(&mut pred) {
                lo = mid.saturating_add(1);
            } else {
                hi = mid;
            }
        }
        lo
    }

    fn resident(&self) -> usize {
        self.bytes
            .len()
            .saturating_add(self.ends.len().saturating_mul(std::mem::size_of::<usize>()))
    }
}

/// The keys a statement reads, bytewise as the copy orders them: a whole-table scan is unbounded
/// both ways, a wide-range one bounded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyRange {
    pub lo: Bound<Vec<u8>>,
    pub hi: Bound<Vec<u8>>,
}

impl Default for KeyRange {
    fn default() -> Self {
        KeyRange {
            lo: Bound::Unbounded,
            hi: Bound::Unbounded,
        }
    }
}

impl KeyRange {
    pub fn contains(&self, k: &[u8]) -> bool {
        let above = match &self.lo {
            Bound::Included(l) => k >= l.as_slice(),
            Bound::Excluded(l) => k > l.as_slice(),
            Bound::Unbounded => true,
        };
        let below = match &self.hi {
            Bound::Included(h) => k <= h.as_slice(),
            Bound::Excluded(h) => k < h.as_slice(),
            Bound::Unbounded => true,
        };
        above && below
    }

    fn is_full(&self) -> bool {
        matches!((&self.lo, &self.hi), (Bound::Unbounded, Bound::Unbounded))
    }

    fn below_lo(&self, k: &[u8]) -> bool {
        match &self.lo {
            Bound::Included(l) => k < l.as_slice(),
            Bound::Excluded(l) => k <= l.as_slice(),
            Bound::Unbounded => false,
        }
    }

    fn above_hi(&self, k: &[u8]) -> bool {
        match &self.hi {
            Bound::Included(h) => k > h.as_slice(),
            Bound::Excluded(h) => k >= h.as_slice(),
            Bound::Unbounded => false,
        }
    }

    /// Whether a granule from `first` to `last` holds no key in the range.
    pub fn excludes(&self, first: &[u8], last: &[u8]) -> bool {
        self.below_lo(last) || self.above_hi(first)
    }

    /// Whether every key from `first` to `last` is in the range.
    fn covers(&self, first: &[u8], last: &[u8]) -> bool {
        self.contains(first) && self.contains(last)
    }

    /// Contiguous row range inside `g` whose keys fall in `self`: O(1) when covered, else
    /// O(log rows) via binary search on `g.keys`.
    pub fn row_range(&self, g: &Granule) -> Range<usize> {
        if g.rows == 0 {
            return 0..0;
        }
        if self.covers(&g.first, &g.last) {
            return 0..g.rows;
        }
        let limit = g.rows.min(g.keys.len());
        let start = match &self.lo {
            Bound::Unbounded => 0,
            Bound::Included(l) => g.keys.partition_point(limit, |k| k < l.as_slice()),
            Bound::Excluded(l) => g.keys.partition_point(limit, |k| k <= l.as_slice()),
        };
        let end = match &self.hi {
            Bound::Unbounded => limit,
            Bound::Included(h) => g.keys.partition_point(limit, |k| k <= h.as_slice()),
            Bound::Excluded(h) => g.keys.partition_point(limit, |k| k < h.as_slice()),
        };
        if start >= end {
            0..0
        } else {
            start..end
        }
    }
}

/// A granule in a scan: where its first row is among the scan's rows, and the copy's block it is
/// (None: cut from the rows, when no generation answered the scan).
#[derive(Clone, Debug)]
pub struct Placed {
    pub at: usize,
    pub block: Option<usize>,
    pub granule: Arc<Granule>,
}

/// A comparison.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Op {
    Eq,
    Ne,
    Lt,
    Le,
    Gt,
    Ge,
}

impl Op {
    fn to_int_filter(self) -> IntFilterOp {
        match self {
            Op::Eq => IntFilterOp::Eq,
            Op::Ne => IntFilterOp::Ne,
            Op::Lt => IntFilterOp::Lt,
            Op::Le => IntFilterOp::Le,
            Op::Gt => IntFilterOp::Gt,
            Op::Ge => IntFilterOp::Ge,
        }
    }

    fn holds(self, o: Ordering) -> bool {
        match self {
            Op::Eq => o == Ordering::Equal,
            Op::Ne => o != Ordering::Equal,
            Op::Lt => o == Ordering::Less,
            Op::Le => o != Ordering::Greater,
            Op::Gt => o == Ordering::Greater,
            Op::Ge => o != Ordering::Less,
        }
    }
}

/// A filter on one column. A comparison with NULL on either side holds for no row, as in SQL.
#[derive(Clone, Debug, PartialEq)]
pub enum Filter {
    Cmp { col: usize, op: Op, lit: Cell },
    IsNull(usize),
    NotNull(usize),
}

impl Filter {
    /// The column it tests.
    fn column(&self) -> usize {
        match self {
            Filter::Cmp { col, .. } | Filter::IsNull(col) | Filter::NotNull(col) => *col,
        }
    }

    /// Whether it holds for a row's cells (the row-at-a-time rule the vectors must agree with).
    pub fn matches(&self, row: &[Cell]) -> bool {
        let at = |c: usize| row.get(c).unwrap_or(&Cell::Null);
        match self {
            Filter::Cmp { col, op, lit } => {
                let v = at(*col);
                *v != Cell::Null && *lit != Cell::Null && op.holds(order(v, lit))
            }
            Filter::IsNull(c) => *at(*c) == Cell::Null,
            Filter::NotNull(c) => *at(*c) != Cell::Null,
        }
    }

    /// Whether the granule's summaries show no row of it can match: the granule is skipped.
    pub fn excludes(&self, g: &Granule) -> bool {
        let summary = |c: usize| g.summary(c);
        match self {
            Filter::Cmp { col, op, lit } => {
                if *lit == Cell::Null {
                    return true;
                }
                let Some(Summary {
                    min: Some(min),
                    max: Some(max),
                    ..
                }) = summary(*col)
                else {
                    // Every value null, or a column no row reaches.
                    return true;
                };
                let (lo, hi) = (order(min, lit), order(max, lit));
                match op {
                    Op::Eq => lo == Ordering::Greater || hi == Ordering::Less,
                    Op::Ne => lo == Ordering::Equal && hi == Ordering::Equal,
                    Op::Lt => lo != Ordering::Less,
                    Op::Le => lo == Ordering::Greater,
                    Op::Gt => hi != Ordering::Greater,
                    Op::Ge => hi == Ordering::Less,
                }
            }
            Filter::IsNull(c) => summary(*c).is_some_and(|s| s.nulls == 0),
            Filter::NotNull(c) => summary(*c).is_none_or(|s| s.nulls == g.rows),
        }
    }
}

/// `2^63` as exact binary64: every `i64` is strictly less than this bound.
const I64_MAX_PLUS_ONE_F64: f64 = 9_223_372_036_854_775_808.0;
/// `-2^63` as exact binary64 (`i64::MIN as f64`): every `i64` is greater than or equal to this.
const I64_MIN_F64: f64 = -9_223_372_036_854_775_808.0;

#[inline(always)]
fn pack_8_i64(&[x0, x1, x2, x3, x4, x5, x6, x7]: &[i64; 8], pred: impl Fn(i64) -> bool) -> u8 {
    (if pred(x0) { 1u8 } else { 0 })
        | (if pred(x1) { 2u8 } else { 0 })
        | (if pred(x2) { 4u8 } else { 0 })
        | (if pred(x3) { 8u8 } else { 0 })
        | (if pred(x4) { 16u8 } else { 0 })
        | (if pred(x5) { 32u8 } else { 0 })
        | (if pred(x6) { 64u8 } else { 0 })
        | (if pred(x7) { 128u8 } else { 0 })
}

#[inline(always)]
fn pack_8_f64(&[x0, x1, x2, x3, x4, x5, x6, x7]: &[f64; 8], pred: impl Fn(f64) -> bool) -> u8 {
    (if pred(x0) { 1u8 } else { 0 })
        | (if pred(x1) { 2u8 } else { 0 })
        | (if pred(x2) { 4u8 } else { 0 })
        | (if pred(x3) { 8u8 } else { 0 })
        | (if pred(x4) { 16u8 } else { 0 })
        | (if pred(x5) { 32u8 } else { 0 })
        | (if pred(x6) { 64u8 } else { 0 })
        | (if pred(x7) { 128u8 } else { 0 })
}

/// Evaluates `pred` across contiguous `xs` into packed 64-bit `mask_words` (skipping zero words
/// in a single word check and evaluating full 64-row blocks in 8-wide SIMD-vectorizable chunks).
#[inline(always)]
fn cmp_words_i64(xs: &[i64], mask_words: &mut [u64], pred: impl Fn(i64) -> bool) {
    let bits = word_bits();
    let full = xs.chunks_exact(bits);
    let rem = full.remainder();
    let mut wi = 0usize;
    for block in full {
        if let Some(w) = mask_words.get_mut(wi) {
            if *w != 0 {
                let mut bytes = [0u8; 8];
                for (out_b, lane8) in bytes.iter_mut().zip(block.as_chunks::<8>().0) {
                    *out_b = pack_8_i64(lane8, &pred);
                }
                *w &= u64::from_le_bytes(bytes);
            }
        }
        wi = wi.saturating_add(1);
    }
    if !rem.is_empty() {
        if let Some(w) = mask_words.get_mut(wi) {
            if *w != 0 {
                let mut out = 0u64;
                let mut bit = 1u64;
                for &x in rem {
                    if pred(x) {
                        out |= bit;
                    }
                    bit = bit.wrapping_shl(1);
                }
                *w &= out;
            }
        }
    }
}

/// Evaluates `pred` across contiguous `xs: &[f64]` into packed 64-bit `mask_words` (skipping
/// zero words in a single word check and evaluating full 64-row blocks in 8-wide SIMD-vectorizable chunks).
#[inline(always)]
fn cmp_words_f64(xs: &[f64], mask_words: &mut [u64], pred: impl Fn(f64) -> bool) {
    let bits = word_bits();
    let full = xs.chunks_exact(bits);
    let rem = full.remainder();
    let mut wi = 0usize;
    for block in full {
        if let Some(w) = mask_words.get_mut(wi) {
            if *w != 0 {
                let mut bytes = [0u8; 8];
                for (out_b, lane8) in bytes.iter_mut().zip(block.as_chunks::<8>().0) {
                    *out_b = pack_8_f64(lane8, &pred);
                }
                *w &= u64::from_le_bytes(bytes);
            }
        }
        wi = wi.saturating_add(1);
    }
    if !rem.is_empty() {
        if let Some(w) = mask_words.get_mut(wi) {
            if *w != 0 {
                let mut out = 0u64;
                let mut bit = 1u64;
                for &x in rem {
                    if pred(x) {
                        out |= bit;
                    }
                    bit = bit.wrapping_shl(1);
                }
                *w &= out;
            }
        }
    }
}

#[inline]
fn apply_cmp_i64_words(xs: &[i64], op: Op, y: i64, mask_words: &mut [u64]) {
    match op {
        Op::Eq => cmp_words_i64(xs, mask_words, |x| x == y),
        Op::Ne => cmp_words_i64(xs, mask_words, |x| x != y),
        Op::Lt => cmp_words_i64(xs, mask_words, |x| x < y),
        Op::Le => cmp_words_i64(xs, mask_words, |x| x <= y),
        Op::Gt => cmp_words_i64(xs, mask_words, |x| x > y),
        Op::Ge => cmp_words_i64(xs, mask_words, |x| x >= y),
    }
}

#[inline]
fn apply_cmp_f64_words(xs: &[f64], op: Op, y: f64, mask_words: &mut [u64]) {
    // Matches `reals(x, y)` bit-for-bit across finite values, -0.0/+0.0, +/-Inf, and NaN.
    match op {
        Op::Eq => cmp_words_f64(xs, mask_words, |x| reals(x, y) == Ordering::Equal),
        Op::Ne => cmp_words_f64(xs, mask_words, |x| reals(x, y) != Ordering::Equal),
        Op::Lt => cmp_words_f64(xs, mask_words, |x| x < y),
        Op::Le => cmp_words_f64(xs, mask_words, |x| reals(x, y) != Ordering::Greater),
        Op::Gt => cmp_words_f64(xs, mask_words, |x| x > y),
        Op::Ge => cmp_words_f64(xs, mask_words, |x| reals(x, y) != Ordering::Less),
    }
}

/// Pushed-down RPT+ semi-join Bloom filter evaluated directly inside columnar granule scans
/// (granule zone-map range/empty pruning and bitmask filtering before row materialization).
#[derive(Clone, Copy, Debug)]
pub struct BloomPushdown<'a> {
    /// Column index(es) in the scanned table corresponding to the build-side equi-join key(s).
    pub cols: &'a [usize],
    /// Optional per-key join affinities from `Insn::Affinity` (empty = `Affinity::Blob` no-op).
    pub affinities: &'a [crate::vdbe::affinity::Affinity],
    /// Sealed RPT+ cascade Bloom filter (`vdbe::bloom_filter::BloomFilter`).
    pub filter: &'a crate::vdbe::bloom_filter::BloomFilter,
}

fn bloom_aff(
    affinities: &[crate::vdbe::affinity::Affinity],
    idx: usize,
) -> crate::vdbe::affinity::Affinity {
    affinities
        .get(idx)
        .copied()
        .unwrap_or(crate::vdbe::affinity::Affinity::Blob)
}

fn aff_keeps_int(aff: crate::vdbe::affinity::Affinity) -> bool {
    matches!(
        aff,
        crate::vdbe::affinity::Affinity::Blob
            | crate::vdbe::affinity::Affinity::None
            | crate::vdbe::affinity::Affinity::Numeric
            | crate::vdbe::affinity::Affinity::Integer
    )
}

fn aff_keeps_real(aff: crate::vdbe::affinity::Affinity) -> bool {
    matches!(
        aff,
        crate::vdbe::affinity::Affinity::Blob
            | crate::vdbe::affinity::Affinity::None
            | crate::vdbe::affinity::Affinity::Numeric
            | crate::vdbe::affinity::Affinity::Integer
            | crate::vdbe::affinity::Affinity::Real
    )
}

fn aff_keeps_text(aff: crate::vdbe::affinity::Affinity) -> bool {
    matches!(
        aff,
        crate::vdbe::affinity::Affinity::Blob
            | crate::vdbe::affinity::Affinity::None
            | crate::vdbe::affinity::Affinity::Text
    )
}

impl BloomPushdown<'_> {
    /// Returns `true` when the Bloom filter and granule summaries prove no row in `g` can match:
    /// empty build side (`Store::NoKeys`), any all-NULL key column, or a numeric granule range
    /// strictly disjoint from the cascade filter's `[min, max]` integer bounds.
    pub fn excludes(&self, g: &Granule) -> bool {
        if self.filter.is_no_keys() {
            return true;
        }
        if !self.filter.filters() || self.cols.is_empty() {
            return false;
        }
        for &col in self.cols {
            let Some(summary) = g.summary(col) else {
                return true;
            };
            if summary.nulls >= g.rows {
                return true;
            }
        }
        if let ([col], Some((b_min, b_max))) = (self.cols, self.filter.integer_range()) {
            let aff = bloom_aff(self.affinities, 0);
            if aff_keeps_int(aff) {
                if let Some(Summary {
                    min: Some(min_cell @ (Cell::Int(_) | Cell::Real(_))),
                    max: Some(max_cell @ (Cell::Int(_) | Cell::Real(_))),
                    ..
                }) = g.summary(*col)
                {
                    if order(max_cell, &Cell::Int(b_min)) == Ordering::Less
                        || order(min_cell, &Cell::Int(b_max)) == Ordering::Greater
                    {
                        return true;
                    }
                }
            }
        }
        false
    }
}

fn bloom_contains_cell_with_aff(
    filter: &crate::vdbe::bloom_filter::BloomFilter,
    cell: &Cell,
    aff: crate::vdbe::affinity::Affinity,
) -> bool {
    match cell {
        Cell::Null => false,
        Cell::Int(i) => {
            if aff_keeps_int(aff) {
                filter.contains_i64(*i)
            } else if aff == crate::vdbe::affinity::Affinity::Real {
                filter.contains_f64(*i as f64)
            } else {
                true
            }
        }
        Cell::Real(f) => {
            if aff_keeps_real(aff) {
                filter.contains_f64(*f)
            } else {
                true
            }
        }
        Cell::Text(t) => {
            if !aff_keeps_text(aff) {
                return true;
            }
            match std::str::from_utf8(t) {
                Ok(s) => filter.contains_text_str(s),
                Err(_) => true,
            }
        }
        Cell::Blob(b) => filter.contains_blob(b),
    }
}

fn hash_cell_part_with_aff<H: std::hash::Hasher>(
    hasher: &mut H,
    cell: &Cell,
    aff: crate::vdbe::affinity::Affinity,
) -> Option<bool> {
    use crate::vdbe::bloom_filter::{hash_blob_part, hash_f64_part, hash_int_part, hash_text_part};
    match cell {
        Cell::Null => Some(false),
        Cell::Int(i) => {
            if aff_keeps_int(aff) {
                hash_int_part(hasher, *i);
                Some(true)
            } else if aff == crate::vdbe::affinity::Affinity::Real {
                hash_f64_part(hasher, *i as f64);
                Some(true)
            } else {
                None
            }
        }
        Cell::Real(f) => {
            if aff_keeps_real(aff) {
                hash_f64_part(hasher, *f);
                Some(true)
            } else {
                None
            }
        }
        Cell::Text(t) => {
            if !aff_keeps_text(aff) {
                return None;
            }
            match std::str::from_utf8(t) {
                Ok(s) => {
                    hash_text_part(hasher, s);
                    Some(true)
                }
                Err(_) => None,
            }
        }
        Cell::Blob(b) => {
            hash_blob_part(hasher, b);
            Some(true)
        }
    }
}

fn count_mask_ones(mask_words: &[u64]) -> u64 {
    mask_words.iter().fold(0u64, |acc, &w| {
        acc.saturating_add(u64::from(w.count_ones()))
    })
}

/// Evaluates pushed-down RPT+ Bloom filters directly over contiguous column vectors into
/// `mask_words` BEFORE row materialization. Returns `(bloom_probes, bloom_rejects, used_simd)`.
pub fn eval_bloom_mask_u64(
    blooms: &[BloomPushdown<'_>],
    g: &Granule,
    range: Range<usize>,
    mask_words: &mut [u64],
) -> (u64, u64, bool) {
    use std::hash::Hasher as _;
    let bits = word_bits();
    let n = range.len();
    if n == 0 || blooms.is_empty() {
        return (0, 0, false);
    }
    let mut probes = 0u64;
    let mut rejects = 0u64;
    let mut used_simd = false;

    for bloom in blooms {
        if !bloom.filter.filters() || bloom.cols.is_empty() {
            continue;
        }
        let before = count_mask_ones(mask_words);
        if before == 0 {
            break;
        }
        if bloom.filter.is_no_keys() {
            mask_words.fill(0);
            probes = probes.saturating_add(before);
            rejects = rejects.saturating_add(before);
            break;
        }

        if let [col] = bloom.cols {
            let Some(v) = g.column(*col) else {
                mask_words.fill(0);
                probes = probes.saturating_add(before);
                rejects = rejects.saturating_add(before);
                break;
            };
            if let Some(valid) = &v.valid {
                for (wi, w) in mask_words.iter_mut().enumerate() {
                    if *w != 0 {
                        *w &= valid.word_at(range.start.saturating_add(wi.saturating_mul(bits)));
                    }
                }
            }
            let aff = bloom_aff(bloom.affinities, 0);
            match &v.data {
                Data::Int(xs) => {
                    if let Some(xs) = xs.get(range.clone()) {
                        if aff_keeps_int(aff) {
                            if let Some((b_min, b_max)) = bloom.filter.integer_range() {
                                cmp_words_i64(xs, mask_words, |x| x >= b_min && x <= b_max);
                                used_simd = true;
                            }
                            for (wi, w) in mask_words.iter_mut().enumerate() {
                                let mut m = *w;
                                if m == 0 {
                                    continue;
                                }
                                let base = wi.saturating_mul(bits);
                                let mut kept = 0u64;
                                while m != 0 {
                                    let tz_u32 = m.trailing_zeros();
                                    let tz = usize::try_from(tz_u32).unwrap_or(0);
                                    m &= m.wrapping_sub(1);
                                    if xs
                                        .get(base.saturating_add(tz))
                                        .is_some_and(|&x| bloom.filter.contains_i64(x))
                                    {
                                        kept |= 1u64.wrapping_shl(tz_u32);
                                    }
                                }
                                *w = kept;
                            }
                        } else if aff == crate::vdbe::affinity::Affinity::Real {
                            for (wi, w) in mask_words.iter_mut().enumerate() {
                                let mut m = *w;
                                if m == 0 {
                                    continue;
                                }
                                let base = wi.saturating_mul(bits);
                                let mut kept = 0u64;
                                while m != 0 {
                                    let tz_u32 = m.trailing_zeros();
                                    let tz = usize::try_from(tz_u32).unwrap_or(0);
                                    m &= m.wrapping_sub(1);
                                    if xs
                                        .get(base.saturating_add(tz))
                                        .is_some_and(|&x| bloom.filter.contains_f64(x as f64))
                                    {
                                        kept |= 1u64.wrapping_shl(tz_u32);
                                    }
                                }
                                *w = kept;
                            }
                        }
                    }
                }
                Data::Real(xs) => {
                    if aff_keeps_real(aff) {
                        if let Some(xs) = xs.get(range.clone()) {
                            for (wi, w) in mask_words.iter_mut().enumerate() {
                                let mut m = *w;
                                if m == 0 {
                                    continue;
                                }
                                let base = wi.saturating_mul(bits);
                                let mut kept = 0u64;
                                while m != 0 {
                                    let tz_u32 = m.trailing_zeros();
                                    let tz = usize::try_from(tz_u32).unwrap_or(0);
                                    m &= m.wrapping_sub(1);
                                    if xs
                                        .get(base.saturating_add(tz))
                                        .is_some_and(|&x| bloom.filter.contains_f64(x))
                                    {
                                        kept |= 1u64.wrapping_shl(tz_u32);
                                    }
                                }
                                *w = kept;
                            }
                        }
                    }
                }
                Data::Text { bytes, offsets } => {
                    if aff_keeps_text(aff) {
                        for (wi, w) in mask_words.iter_mut().enumerate() {
                            let mut m = *w;
                            if m == 0 {
                                continue;
                            }
                            let base = range.start.saturating_add(wi.saturating_mul(bits));
                            let mut kept = 0u64;
                            while m != 0 {
                                let tz_u32 = m.trailing_zeros();
                                let tz = usize::try_from(tz_u32).unwrap_or(0);
                                m &= m.wrapping_sub(1);
                                let row = base.saturating_add(tz);
                                let pass = match offsets.text(bytes, row) {
                                    Some(raw) => match std::str::from_utf8(raw) {
                                        Ok(s) => bloom.filter.contains_text_str(s),
                                        Err(_) => true,
                                    },
                                    None => false,
                                };
                                if pass {
                                    kept |= 1u64.wrapping_shl(tz_u32);
                                }
                            }
                            *w = kept;
                        }
                    }
                }
                Data::Mixed(cells) => {
                    for (wi, w) in mask_words.iter_mut().enumerate() {
                        let mut m = *w;
                        if m == 0 {
                            continue;
                        }
                        let base = range.start.saturating_add(wi.saturating_mul(bits));
                        let mut kept = 0u64;
                        while m != 0 {
                            let tz_u32 = m.trailing_zeros();
                            let tz = usize::try_from(tz_u32).unwrap_or(0);
                            m &= m.wrapping_sub(1);
                            let row = base.saturating_add(tz);
                            if cells
                                .get(row)
                                .is_some_and(|c| bloom_contains_cell_with_aff(bloom.filter, c, aff))
                            {
                                kept |= 1u64.wrapping_shl(tz_u32);
                            }
                        }
                        *w = kept;
                    }
                }
            }
        } else {
            // Composite multi-column key: intersect every column's validity first so NULL key parts
            // reject without hashing.
            let mut missing_col = false;
            for &col in bloom.cols {
                let Some(v) = g.column(col) else {
                    missing_col = true;
                    break;
                };
                if let Some(valid) = &v.valid {
                    for (wi, w) in mask_words.iter_mut().enumerate() {
                        if *w != 0 {
                            *w &=
                                valid.word_at(range.start.saturating_add(wi.saturating_mul(bits)));
                        }
                    }
                }
            }
            if missing_col {
                mask_words.fill(0);
            } else {
                for (wi, w) in mask_words.iter_mut().enumerate() {
                    let mut m = *w;
                    if m == 0 {
                        continue;
                    }
                    let base = range.start.saturating_add(wi.saturating_mul(bits));
                    let mut kept = 0u64;
                    while m != 0 {
                        let tz_u32 = m.trailing_zeros();
                        let tz = usize::try_from(tz_u32).unwrap_or(0);
                        m &= m.wrapping_sub(1);
                        let row = base.saturating_add(tz);
                        let mut hasher = rapidhash::fast::RapidHasher::default();
                        let mut valid_key = true;
                        let mut force_pass = false;
                        for (part_idx, &col) in bloom.cols.iter().enumerate() {
                            let cell = g.cell_at(col, row);
                            let aff = bloom_aff(bloom.affinities, part_idx);
                            match hash_cell_part_with_aff(&mut hasher, &cell, aff) {
                                Some(true) => {}
                                Some(false) => {
                                    valid_key = false;
                                    break;
                                }
                                None => {
                                    force_pass = true;
                                    break;
                                }
                            }
                        }
                        if force_pass
                            || (valid_key
                                && bloom.filter.contains_precomputed_hash(hasher.finish()))
                        {
                            kept |= 1u64.wrapping_shl(tz_u32);
                        }
                    }
                    *w = kept;
                }
            }
        }

        let after = count_mask_ones(mask_words);
        probes = probes.saturating_add(before);
        rejects = rejects.saturating_add(before.saturating_sub(after));
    }

    (probes, rejects, used_simd)
}

/// Converts a decoded columnar [`Cell`] into an engine [`Value`].
pub fn cell_to_value(c: Cell) -> Result<Value> {
    Ok(match c {
        Cell::Null => Value::Null,
        Cell::Int(i) => Value::from_i64(i),
        Cell::Real(f) => Value::from_f64(f),
        Cell::Text(t) => Value::build_text(String::from_utf8(t).map_err(|_| {
            LimboError::InternalError("column scan: text value is not UTF-8".into())
        })?),
        Cell::Blob(b) => Value::from_blob(b),
    })
}

/// Evaluates `keys`, `filters`, and pushed-down `blooms` on one granule `g`, filling `out_rows`
/// with surviving row indices in ascending key order. Returns `false` if the entire granule was
/// pruned by key bounds, zone-map summaries, or Bloom range/empty exclusion.
pub fn select_granule_rows(
    g: &Granule,
    keys: &KeyRange,
    filters: &[Filter],
    blooms: &[BloomPushdown<'_>],
    mask_words: &mut Vec<u64>,
    out_rows: &mut Vec<usize>,
    counts: &mut Counts,
) -> bool {
    out_rows.clear();
    if g.rows == 0 || keys.excludes(&g.first, &g.last) || filters.iter().any(|f| f.excludes(g)) {
        counts.skipped = counts.skipped.saturating_add(1);
        return false;
    }
    if blooms.iter().any(|b| b.excludes(g)) {
        counts.skipped = counts.skipped.saturating_add(1);
        counts.bloom_skipped_granules = counts.bloom_skipped_granules.saturating_add(1);
        counts.bloom_probes = counts.bloom_probes.saturating_add(1);
        counts.bloom_rejects = counts
            .bloom_rejects
            .saturating_add(u64::try_from(g.rows).unwrap_or(u64::MAX));
        return false;
    }
    counts.granules = counts.granules.saturating_add(1);
    counts.rows = counts
        .rows
        .saturating_add(u64::try_from(g.rows).unwrap_or(u64::MAX));
    let row_range = keys.row_range(g);
    if row_range.is_empty() {
        return true;
    }
    let range_len = row_range.len();
    if filters.is_empty() && blooms.is_empty() {
        out_rows.reserve(range_len);
        out_rows.extend(row_range);
        counts.selected = counts
            .selected
            .saturating_add(u64::try_from(range_len).unwrap_or(u64::MAX));
        return true;
    }
    let (_, filter_simd) = eval_filter_mask_u64(filters, g, row_range.clone(), mask_words);
    let (b_probes, b_rejects, bloom_simd) =
        eval_bloom_mask_u64(blooms, g, row_range.clone(), mask_words);
    counts.bloom_probes = counts.bloom_probes.saturating_add(b_probes);
    counts.bloom_rejects = counts.bloom_rejects.saturating_add(b_rejects);
    if filter_simd || bloom_simd {
        counts.simd_granules = counts.simd_granules.saturating_add(1);
        counts.simd_rows = counts
            .simd_rows
            .saturating_add(u64::try_from(range_len).unwrap_or(u64::MAX));
    }
    let bits = word_bits();
    let mut base = 0usize;
    for &w in mask_words.iter() {
        let mut m = w;
        while m != 0 {
            let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
            m &= m.wrapping_sub(1);
            out_rows.push(row_range.start.saturating_add(base).saturating_add(tz));
        }
        base = base.saturating_add(bits);
    }
    counts.selected = counts
        .selected
        .saturating_add(u64::try_from(out_rows.len()).unwrap_or(u64::MAX));
    true
}

/// Streams surviving rows of `granules` matching `keys`, `filters`, and pushed-down `blooms`,
/// invoking `on_row(granule, row_idx)` ONLY for rows surviving zone-map pruning, SIMD filters,
/// and RPT+ Bloom probes (returning `Ok(false)` stops early, e.g., for `LIMIT`).
pub fn scan_matching_rows<F>(
    granules: &[Placed],
    keys: &KeyRange,
    filters: &[Filter],
    blooms: &[BloomPushdown<'_>],
    counts: &mut Counts,
    mut on_row: F,
) -> Result<()>
where
    F: FnMut(&Granule, usize) -> Result<bool>,
{
    let mut mask_words = Vec::new();
    let mut surviving = Vec::new();
    for placed in granules {
        let g = &*placed.granule;
        if !select_granule_rows(
            g,
            keys,
            filters,
            blooms,
            &mut mask_words,
            &mut surviving,
            counts,
        ) {
            continue;
        }
        for &row_idx in &surviving {
            if !on_row(g, row_idx)? {
                return Ok(());
            }
        }
    }
    Ok(())
}

/// Evaluates `filters` over `g`'s rows in `range`, writing a packed 64-bit selection mask into
/// reusable `mask_words` (zero per-granule heap allocation once warmed, trailing bits past
/// `range.len()` always cleared to 0). Returns `(selected_count, used_simd)`.
pub fn eval_filter_mask_u64(
    filters: &[Filter],
    g: &Granule,
    range: Range<usize>,
    mask_words: &mut Vec<u64>,
) -> (usize, bool) {
    let n = range.len();
    let words_len = n.div_ceil(word_bits());
    mask_words.clear();
    mask_words.resize(words_len, u64::MAX);
    if n == 0 {
        return (0, false);
    }
    if let Some(last) = mask_words.last_mut() {
        *last = tail_mask(n);
    }
    let mut used_simd = false;
    for f in filters {
        if f.apply_mask_u64(g, range.clone(), mask_words) {
            used_simd = true;
        }
    }
    let selected = mask_words.iter().fold(0usize, |acc, &w| {
        acc.saturating_add(usize::try_from(w.count_ones()).unwrap_or(0))
    });
    (selected, used_simd)
}

impl Filter {
    /// Clears bits in `mask_words` where `self` fails over `range`. Trailing bits above
    /// `range.len()` remain 0. Returns `true` when a contiguous typed/word-level SIMD pass ran.
    fn apply_mask_u64(&self, g: &Granule, range: Range<usize>, mask_words: &mut [u64]) -> bool {
        let bits = word_bits();
        let n = range.len();
        if n == 0 {
            return false;
        }
        let (col, test): (usize, Option<(Op, &Cell)>) = match self {
            Filter::Cmp { col, op, lit } => (*col, Some((*op, lit))),
            Filter::IsNull(c) | Filter::NotNull(c) => (*c, None),
        };
        let Some(v) = g.column(col) else {
            let keep = matches!(self, Filter::IsNull(_));
            if !keep {
                mask_words.fill(0);
            }
            return false;
        };
        let Some((op, lit)) = test else {
            let want_null = matches!(self, Filter::IsNull(_));
            match &v.valid {
                Some(valid) => {
                    for (wi, w) in mask_words.iter_mut().enumerate() {
                        if *w == 0 {
                            continue;
                        }
                        let vw = valid.word_at(range.start.saturating_add(wi.saturating_mul(bits)));
                        if want_null {
                            *w &= !vw;
                        } else {
                            *w &= vw;
                        }
                    }
                    if let Some(last) = mask_words.last_mut() {
                        *last &= tail_mask(n);
                    }
                }
                None => {
                    if want_null {
                        mask_words.fill(0);
                    }
                }
            }
            return v.as_i64_slice().is_some() || v.as_f64_slice().is_some();
        };
        if *lit == Cell::Null {
            mask_words.fill(0);
            return false;
        }
        // Intersect column validity first so all-NULL 64-row blocks skip data comparison in a single word check.
        if let Some(valid) = &v.valid {
            for (wi, w) in mask_words.iter_mut().enumerate() {
                if *w != 0 {
                    *w &= valid.word_at(range.start.saturating_add(wi.saturating_mul(bits)));
                }
            }
        }
        match (&v.data, lit) {
            (Data::Int(xs), Cell::Int(y)) => {
                if let Some(xs) = xs.get(range) {
                    apply_cmp_i64_words(xs, op, *y, mask_words);
                    return true;
                }
                false
            }
            (Data::Real(xs), Cell::Real(y)) => {
                if let Some(xs) = xs.get(range) {
                    apply_cmp_f64_words(xs, op, *y, mask_words);
                    return true;
                }
                false
            }
            (Data::Int(xs), Cell::Real(y)) => {
                let y = *y;
                if let Some(xs) = xs.get(range) {
                    if y.is_nan() || y < I64_MIN_F64 {
                        if !op.holds(Ordering::Greater) {
                            mask_words.fill(0);
                        }
                    } else if y >= I64_MAX_PLUS_ONE_F64 {
                        if !op.holds(Ordering::Less) {
                            mask_words.fill(0);
                        }
                    } else if let Some(yi) = whole(y).and_then(|w| i64::try_from(w).ok()) {
                        apply_cmp_i64_words(xs, op, yi, mask_words);
                    } else if let Some(fl) = whole(y.floor()).and_then(|w| i64::try_from(w).ok()) {
                        // Exact integer floor `fl < y < fl + 1`.
                        match op {
                            Op::Eq => mask_words.fill(0),
                            Op::Ne => {}
                            Op::Lt | Op::Le => apply_cmp_i64_words(xs, Op::Le, fl, mask_words),
                            Op::Gt | Op::Ge => apply_cmp_i64_words(xs, Op::Gt, fl, mask_words),
                        }
                    } else {
                        cmp_words_i64(xs, mask_words, |x| op.holds(int_real(x, y)));
                    }
                    return true;
                }
                false
            }
            (Data::Real(xs), Cell::Int(y)) => {
                let y = *y;
                if let Some(xs) = xs.get(range) {
                    if u128::from(y.unsigned_abs()) <= crate::vdbe::morsel::DOUBLE_EXACT {
                        apply_cmp_f64_words(xs, op, y as f64, mask_words);
                    } else {
                        cmp_words_f64(xs, mask_words, |x| op.holds(int_real(y, x).reverse()));
                    }
                    return true;
                }
                false
            }
            (Data::Text { bytes, offsets }, Cell::Text(y)) => {
                let target = y.as_slice();
                for (wi, w) in mask_words.iter_mut().enumerate() {
                    let mut m = *w;
                    if m == 0 {
                        continue;
                    }
                    let base = range.start.saturating_add(wi.saturating_mul(bits));
                    let mut kept = 0u64;
                    while m != 0 {
                        let tz_u32 = m.trailing_zeros();
                        let tz = usize::try_from(tz_u32).unwrap_or(0);
                        m &= m.wrapping_sub(1);
                        let row = base.saturating_add(tz);
                        if offsets
                            .text(bytes, row)
                            .is_some_and(|x| op.holds(x.cmp(target)))
                        {
                            kept |= 1u64.wrapping_shl(tz_u32);
                        }
                    }
                    *w = kept;
                }
                false
            }
            (Data::Mixed(xs), lit) => {
                for (wi, w) in mask_words.iter_mut().enumerate() {
                    let mut m = *w;
                    if m == 0 {
                        continue;
                    }
                    let base = range.start.saturating_add(wi.saturating_mul(bits));
                    let mut kept = 0u64;
                    while m != 0 {
                        let tz_u32 = m.trailing_zeros();
                        let tz = usize::try_from(tz_u32).unwrap_or(0);
                        m &= m.wrapping_sub(1);
                        let row = base.saturating_add(tz);
                        if xs
                            .get(row)
                            .is_some_and(|x| *x != Cell::Null && op.holds(order(x, lit)))
                        {
                            kept |= 1u64.wrapping_shl(tz_u32);
                        }
                    }
                    *w = kept;
                }
                false
            }
            // Typed values of another class than the literal's: one answer for all non-null rows.
            (Data::Int(_) | Data::Real(_) | Data::Text { .. }, lit) => {
                let one = match &v.data {
                    Data::Text { .. } => Cell::Text(Vec::new()),
                    _ => Cell::Int(0),
                };
                if !op.holds(class(&one).cmp(&class(lit))) {
                    mask_words.fill(0);
                }
                v.as_i64_slice().is_some() || v.as_f64_slice().is_some()
            }
        }
    }
}

/// An aggregate.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Agg {
    /// COUNT(*).
    Count,
    /// COUNT(col): the values that aren't null.
    CountOf(usize),
    /// SUM(col) over its numbers: an integer while every value is one, else a real; NULL when it
    /// has none. Text and blobs are not summed.
    Sum(usize),
    Min(usize),
    Max(usize),
    /// AVG(col) over its numbers (lane R11): their sum, as SUM's, over how many there are, a
    /// real; NULL when it has none. Text and blobs are not summed.
    Avg(usize),
    /// SUM(col) as SQLite's serial loop sums it (`RealSums::Serial`, lane C3): row by row in key
    /// order, an exact integer total until the first REAL or overflow, then the compensated
    /// (Kahan-Babuška-Neumaier) one, by `vdbe::execute`'s own steps. Its total depends on the
    /// order its rows come in, so a query holding one is folded in key order on one thread
    /// ([`Query::in_row_order`]) and its state never merges.
    SumInOrder(usize),
    /// AVG(col) as SQLite's serial loop averages it (avgStep): [`Agg::SumInOrder`]'s order, its
    /// compensated sum over how many numbers there are.
    AvgInOrder(usize),
    /// SUM(CASE ..) (lane C3): each row's CASE value summed as [`Agg::Sum`] sums.
    SumCase(Case),
    /// SUM(CASE ..) summed as [`Agg::SumInOrder`] sums.
    SumCaseInOrder(Case),
}

impl Agg {
    fn col(self) -> Option<usize> {
        match self {
            Agg::Count | Agg::SumCase(_) | Agg::SumCaseInOrder(_) => None,
            Agg::CountOf(c)
            | Agg::Sum(c)
            | Agg::Min(c)
            | Agg::Max(c)
            | Agg::Avg(c)
            | Agg::SumInOrder(c)
            | Agg::AvgInOrder(c) => Some(c),
        }
    }

    /// Every column it reads: its own, and a CASE's tested and returned ones.
    fn columns(self) -> impl Iterator<Item = usize> {
        let case = match self {
            Agg::SumCase(k) | Agg::SumCaseInOrder(k) => Some(k),
            _ => None,
        };
        let when = case.map(|k| match k.when {
            When::Truthy(c) => c,
            When::Compare { column, .. } => column,
        });
        let arm = |a: Arm| match a {
            Arm::Column(c) => Some(c),
            Arm::Integer(_) => None,
        };
        [
            self.col(),
            when,
            case.and_then(|k| arm(k.then)),
            case.and_then(|k| arm(k.otherwise)),
        ]
        .into_iter()
        .flatten()
    }

    /// The columns whose values a SUM or AVG adds up.
    pub fn summed(self) -> impl Iterator<Item = usize> {
        let arm = |a: Arm| match a {
            Arm::Column(c) => Some(c),
            Arm::Integer(_) => None,
        };
        match self {
            Agg::Sum(c) | Agg::Avg(c) | Agg::SumInOrder(c) | Agg::AvgInOrder(c) => [Some(c), None],
            Agg::SumCase(k) | Agg::SumCaseInOrder(k) => [arm(k.then), arm(k.otherwise)],
            Agg::Count | Agg::CountOf(_) | Agg::Min(_) | Agg::Max(_) => [None, None],
        }
        .into_iter()
        .flatten()
    }

    /// The columns it reads as numbers: those it sums, and a CASE's column tested for its truth.
    pub fn numbers(self) -> impl Iterator<Item = usize> {
        let truth = match self {
            Agg::SumCase(Case {
                when: When::Truthy(c),
                ..
            })
            | Agg::SumCaseInOrder(Case {
                when: When::Truthy(c),
                ..
            }) => Some(c),
            _ => None,
        };
        self.summed().chain(truth)
    }

    /// The aggregate as SQLite's serial loop computes it: a SUM or AVG in row order.
    pub fn in_row_order(self) -> Self {
        match self {
            Agg::Sum(c) => Agg::SumInOrder(c),
            Agg::Avg(c) => Agg::AvgInOrder(c),
            Agg::SumCase(k) => Agg::SumCaseInOrder(k),
            a => a,
        }
    }

    /// The value it folds from a row whose column `c` is `cell(c)`: COUNT(*)'s a non-null cell, a
    /// CASE's its result.
    fn input(self, cell: impl Fn(usize) -> Cell) -> Result<Cell> {
        match self {
            Agg::SumCase(k) | Agg::SumCaseInOrder(k) => case_value(k, cell),
            a => Ok(a.col().map_or(Cell::Int(1), cell)),
        }
    }
}

/// The value SQLite's `CASE WHEN .. THEN .. ELSE .. END` takes on a row whose column `c` is
/// `cell(c)`. A column tested for its truth holding text or a blob (SQLite tests its numeric
/// prefix) is refused: the copy's caller declines those first (`columns_sql::sums_text`).
fn case_value(k: Case, cell: impl Fn(usize) -> Cell) -> Result<Cell> {
    let holds = match k.when {
        When::Truthy(c) => match cell(c) {
            Cell::Null => false,
            Cell::Int(x) => x != 0,
            Cell::Real(r) => r != 0.0,
            Cell::Text(_) | Cell::Blob(_) => return Err(not_summed()),
        },
        When::Compare { column, op, value } => {
            let op = match op {
                CmpOp::Lt => Op::Lt,
                CmpOp::Le => Op::Le,
                CmpOp::Eq => Op::Eq,
                CmpOp::Ne => Op::Ne,
                CmpOp::Gt => Op::Gt,
                CmpOp::Ge => Op::Ge,
            };
            let v = cell(column);
            v != Cell::Null && op.holds(order(&v, &Cell::Int(value)))
        }
    };
    Ok(match if holds { k.then } else { k.otherwise } {
        Arm::Column(c) => cell(c),
        Arm::Integer(x) => Cell::Int(x),
    })
}

/// Running exact `i64` integer-sum state while a `SUM` folds rows sequentially in key order.
/// Cleared to `None` when out-of-order partials merge, falling back to exact prefix bounds
/// (`pos_sum`, `neg_sum`) to detect any possible midway `i64` overflow.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum ExactInt {
    Exact(i64),
    Overflowed,
}

/// Running state of a `SUM` (also embedded inside `Acc::Avg`).
#[derive(Clone, Debug, PartialEq)]
struct SumState {
    ints: i128,
    reals: ExactSum,
    any_real: bool,
    numbers: u64,
    pos_sum: u128,
    neg_sum: u128,
    in_order: Option<ExactInt>,
}

impl SumState {
    fn new() -> Self {
        Self {
            ints: 0,
            reals: ExactSum::default(),
            any_real: false,
            numbers: 0,
            pos_sum: 0,
            neg_sum: 0,
            in_order: Some(ExactInt::Exact(0)),
        }
    }

    fn fold_int(&mut self, x: i64) -> Result<()> {
        self.ints = self.ints.checked_add(i128::from(x)).ok_or_else(overflow)?;
        self.numbers = self.numbers.checked_add(1).ok_or_else(overflow)?;
        let mag = u128::from(x.unsigned_abs());
        if x >= 0 {
            self.pos_sum = self.pos_sum.saturating_add(mag);
        } else {
            self.neg_sum = self.neg_sum.saturating_add(mag);
        }
        if !self.any_real {
            if let Some(ExactInt::Exact(total)) = &mut self.in_order {
                match total.checked_add(x) {
                    Some(next) => *total = next,
                    None => self.in_order = Some(ExactInt::Overflowed),
                }
            }
        }
        Ok(())
    }

    fn fold_real(&mut self, x: f64) -> Result<()> {
        self.reals.add(x).map_err(exact)?;
        self.any_real = true;
        self.numbers = self.numbers.checked_add(1).ok_or_else(overflow)?;
        if matches!(self.in_order, Some(ExactInt::Overflowed)) {
            self.in_order = Some(ExactInt::Exact(0));
        }
        Ok(())
    }

    fn merge(&mut self, later: &Self) -> Result<()> {
        let left_had = self.numbers > 0;
        let right_had = later.numbers > 0;
        self.ints = self.ints.checked_add(later.ints).ok_or_else(overflow)?;
        self.reals.merge(&later.reals).map_err(exact)?;
        self.any_real |= later.any_real;
        self.numbers = self
            .numbers
            .checked_add(later.numbers)
            .ok_or_else(overflow)?;
        self.pos_sum = self.pos_sum.saturating_add(later.pos_sum);
        self.neg_sum = self.neg_sum.saturating_add(later.neg_sum);
        self.in_order = match (left_had, right_had) {
            (false, _) => later.in_order,
            (true, false) => self.in_order,
            (true, true) => None,
        };
        Ok(())
    }

    fn may_overflow_midway(&self) -> bool {
        !self.any_real
            && !matches!(self.in_order, Some(ExactInt::Exact(_)))
            && i64::try_from(self.ints).is_ok()
            && (self.pos_sum > u128::from(i64::MAX.unsigned_abs())
                || self.neg_sum > u128::from(i64::MIN.unsigned_abs()))
    }

    fn clear_in_order(&mut self) {
        self.in_order = None;
    }

    fn exact_total(&self) -> Result<f64> {
        let mut all = self.reals.clone();
        // The integers' total joins the reals', in 32-bit parts, each exact as a double.
        let magnitude = self.ints.unsigned_abs();
        let mut scale = if self.ints < 0 { -1.0f64 } else { 1.0 };
        for k in 0..4u32 {
            let part = magnitude
                .checked_shr(k.saturating_mul(32))
                .map_or(0, |v| u32::try_from(v & 0xffff_ffff).unwrap_or(0));
            all.add(f64::from(part) * scale).map_err(exact)?;
            // 2^32: a format value, exact as a double.
            scale *= 4_294_967_296.0;
        }
        // Adding +0.0 turns an all-zero -0.0 sum into +0.0, matching SQLite and `exact_rounded`.
        all.add(0.0).map_err(exact)?;
        Ok(all.value())
    }

    fn finish_sum(&self) -> Result<Cell> {
        if self.numbers == 0 {
            Ok(Cell::Null)
        } else if self.any_real {
            Ok(Cell::Real(self.exact_total()?))
        } else if matches!(self.in_order, Some(ExactInt::Overflowed)) {
            Err(overflow())
        } else {
            Ok(Cell::Int(i64::try_from(self.ints).map_err(|_| overflow())?))
        }
    }

    fn finish_avg(&self) -> Result<Cell> {
        if self.numbers == 0 {
            Ok(Cell::Null)
        } else {
            Ok(Cell::Real(self.exact_total()? / self.numbers as f64))
        }
    }

    /// Adds `hits` copies of `then_val` and `misses` copies of `else_val` in O(1) when `i64`
    /// prefix bounds prove no row order can overflow `i64`; returns `Ok(false)` otherwise so the
    /// caller falls back to row-by-row exact checking.
    fn try_add_int_counts(
        &mut self,
        hits: usize,
        misses: usize,
        then_val: i64,
        else_val: i64,
    ) -> Result<bool> {
        let Some(total_n) = hits.checked_add(misses) else {
            return Ok(false);
        };
        if total_n == 0 {
            return Ok(true);
        }
        let Some(ExactInt::Exact(cur)) = self.in_order else {
            return Ok(false);
        };
        if self.any_real {
            return Ok(false);
        }
        let Some(delta) = safe_two_arm_delta(cur, hits, misses, then_val, else_val) else {
            return Ok(false);
        };
        let next_i64 = i64::try_from(i128::from(cur).checked_add(delta).ok_or_else(overflow)?)
            .map_err(|_| overflow())?;
        self.ints = self.ints.checked_add(delta).ok_or_else(overflow)?;
        let n_u64 = u64::try_from(total_n).map_err(|_| overflow())?;
        self.numbers = self.numbers.checked_add(n_u64).ok_or_else(overflow)?;
        let add_mag = |count: usize, val: i64, pos: &mut u128, neg: &mut u128| {
            let total_mag = u128::try_from(count).map_or(u128::MAX, |c| {
                c.saturating_mul(u128::from(val.unsigned_abs()))
            });
            if val >= 0 {
                *pos = pos.saturating_add(total_mag);
            } else {
                *neg = neg.saturating_add(total_mag);
            }
        };
        add_mag(hits, then_val, &mut self.pos_sum, &mut self.neg_sum);
        add_mag(misses, else_val, &mut self.pos_sum, &mut self.neg_sum);
        self.in_order = Some(ExactInt::Exact(next_i64));
        Ok(true)
    }
}

/// Checks via `i128` prefix bounds whether adding `hits` copies of `then_val` and `misses` copies
/// of `else_val` in ANY row order starting from `cur` stays strictly inside `[i64::MIN, i64::MAX]`.
/// Returns `Some(delta)` when provably overflow-free, else `None`.
fn safe_two_arm_delta(
    cur: i64,
    hits: usize,
    misses: usize,
    then_val: i64,
    else_val: i64,
) -> Option<i128> {
    let total_n = i128::try_from(hits.checked_add(misses)?).ok()?;
    let hi_step = i128::from(then_val.max(else_val).max(0));
    let lo_step = i128::from(then_val.min(else_val).min(0));
    let cur128 = i128::from(cur);
    let max_reach = cur128.checked_add(hi_step.checked_mul(total_n)?)?;
    let min_reach = cur128.checked_add(lo_step.checked_mul(total_n)?)?;
    if max_reach > i128::from(i64::MAX) || min_reach < i128::from(i64::MIN) {
        return None;
    }
    let h = i128::try_from(hits)
        .ok()?
        .checked_mul(i128::from(then_val))?;
    let m = i128::try_from(misses)
        .ok()?
        .checked_mul(i128::from(else_val))?;
    h.checked_add(m)
}

/// Divisor used by SQLite's `kahanBabuskaNeumaierInit` / `kahanBabuskaNeumaierStepInt`
/// (`vdbe/execute.rs:7964`, SQLite `func.c`): an `i64` with `|i| >= KBN_EXACT_INTEGER_LIMIT`
/// (`2^52`) is split modulo `2^14` so both parts fit in binary64's 53-bit significand without
/// rounding.
const KBN_INT_SPLIT: i64 = 1 << 14;

/// One Kahan-Babuška-Neumaier floating-point addition step matching `vdbe::execute::apply_kbn_step`
/// bit for bit. Returns `false` when `s + r` is `NaN` (`Inf + (-Inf)` -> sticky NULL).
#[inline(always)]
fn kbn_step_f64(s: &mut f64, err: &mut f64, r: f64) -> bool {
    let prev = *s;
    let t = prev + r;
    if t.is_nan() {
        return false;
    }
    if t.is_finite() {
        let corr = if prev.abs() > r.abs() {
            (prev - t) + r
        } else {
            (r - t) + prev
        };
        *err += corr;
    }
    *s = t;
    true
}

#[inline]
fn kbn_split_int(i: i64) -> (f64, f64) {
    if i.unsigned_abs() >= KBN_EXACT_INTEGER_LIMIT {
        let lo = i.checked_rem(KBN_INT_SPLIT).unwrap_or(0);
        let hi = i.wrapping_sub(lo);
        (hi as f64, lo as f64)
    } else {
        (i as f64, 0.0)
    }
}

#[inline]
fn kbn_step_int_f64(s: &mut f64, err: &mut f64, i: i64) -> bool {
    if i.unsigned_abs() >= KBN_EXACT_INTEGER_LIMIT {
        let lo = i.checked_rem(KBN_INT_SPLIT).unwrap_or(0);
        let hi = i.wrapping_sub(lo);
        kbn_step_f64(s, err, hi as f64) && kbn_step_f64(s, err, lo as f64)
    } else {
        kbn_step_f64(s, err, i as f64)
    }
}

/// Explicit state machine for SQLite's `sumStep` (`KbnSum`), avoiding per-row `Value` tagging
/// while staying bit-for-bit identical to `vdbe::execute`'s KBN steps.
#[derive(Clone, Copy, Debug, PartialEq)]
enum KbnSumKind {
    Empty,
    Int(i64),
    Float {
        sum: f64,
        err: f64,
        ovrfl: bool,
    },
    /// Poisoned by `Inf + (-Inf)` (`NaN` -> sticky `NULL`), keeping `ovrfl` so an all-integer
    /// overflow still reports `IntegerOverflow` ahead of `NULL` (`sumFinalize`).
    Poisoned {
        ovrfl: bool,
    },
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct KbnSum {
    kind: KbnSumKind,
    numbers: i64,
}

impl KbnSum {
    pub(crate) fn new() -> Self {
        Self {
            kind: KbnSumKind::Empty,
            numbers: 0,
        }
    }

    #[inline]
    pub(crate) fn step_int(&mut self, i: i64) -> Result<()> {
        self.numbers = self.numbers.checked_add(1).ok_or_else(overflow)?;
        match &mut self.kind {
            KbnSumKind::Empty => self.kind = KbnSumKind::Int(i),
            KbnSumKind::Int(sum) => match sum.checked_add(i) {
                Some(next) => *sum = next,
                None => {
                    let (mut fsum, mut err) = kbn_split_int(*sum);
                    if kbn_step_int_f64(&mut fsum, &mut err, i) {
                        self.kind = KbnSumKind::Float {
                            sum: fsum,
                            err,
                            ovrfl: true,
                        };
                    } else {
                        self.kind = KbnSumKind::Poisoned { ovrfl: true };
                    }
                }
            },
            KbnSumKind::Float { sum, err, ovrfl } => {
                let o = *ovrfl;
                if !kbn_step_int_f64(sum, err, i) {
                    self.kind = KbnSumKind::Poisoned { ovrfl: o };
                }
            }
            KbnSumKind::Poisoned { .. } => {}
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn step_real(&mut self, r: f64) -> Result<()> {
        self.numbers = self.numbers.checked_add(1).ok_or_else(overflow)?;
        match &mut self.kind {
            KbnSumKind::Empty => {
                let mut sum = 0.0f64;
                let mut err = 0.0f64;
                if kbn_step_f64(&mut sum, &mut err, r) {
                    self.kind = KbnSumKind::Float {
                        sum,
                        err,
                        ovrfl: false,
                    };
                } else {
                    self.kind = KbnSumKind::Poisoned { ovrfl: false };
                }
            }
            KbnSumKind::Int(prev) => {
                let (mut sum, mut err) = kbn_split_int(*prev);
                if kbn_step_f64(&mut sum, &mut err, r) {
                    self.kind = KbnSumKind::Float {
                        sum,
                        err,
                        ovrfl: false,
                    };
                } else {
                    self.kind = KbnSumKind::Poisoned { ovrfl: false };
                }
            }
            KbnSumKind::Float { sum, err, ovrfl } => {
                *ovrfl = false;
                if !kbn_step_f64(sum, err, r) {
                    self.kind = KbnSumKind::Poisoned { ovrfl: false };
                }
            }
            KbnSumKind::Poisoned { .. } => {}
        }
        Ok(())
    }

    fn try_add_int_counts(
        &mut self,
        hits: usize,
        misses: usize,
        then_val: i64,
        else_val: i64,
    ) -> Result<bool> {
        let Some(total_n) = hits.checked_add(misses) else {
            return Ok(false);
        };
        if total_n == 0 {
            return Ok(true);
        }
        let cur = match self.kind {
            KbnSumKind::Empty => 0,
            KbnSumKind::Int(x) => x,
            KbnSumKind::Float { .. } | KbnSumKind::Poisoned { .. } => return Ok(false),
        };
        let Some(delta) = safe_two_arm_delta(cur, hits, misses, then_val, else_val) else {
            return Ok(false);
        };
        let next = i64::try_from(i128::from(cur).checked_add(delta).ok_or_else(overflow)?)
            .map_err(|_| overflow())?;
        let n_i64 = i64::try_from(total_n).map_err(|_| overflow())?;
        self.numbers = self.numbers.checked_add(n_i64).ok_or_else(overflow)?;
        self.kind = KbnSumKind::Int(next);
        Ok(true)
    }

    pub(crate) fn finish(&self) -> Result<Cell> {
        let (total, state) = match self.kind {
            KbnSumKind::Empty => (Value::Null, SumAggState::default()),
            KbnSumKind::Int(i) => (Value::from_i64(i), SumAggState::default()),
            KbnSumKind::Float { sum, err, ovrfl } => (
                Value::from_f64(sum),
                SumAggState {
                    r_err: err,
                    approx: true,
                    ovrfl,
                },
            ),
            KbnSumKind::Poisoned { ovrfl } => (
                Value::Null,
                SumAggState {
                    r_err: 0.0,
                    approx: true,
                    ovrfl,
                },
            ),
        };
        summed(finalize_kbn_sum(&total, &state, self.numbers)?)
    }
}

/// Compact SQLite `avgStep` state (`KbnAvg`), bit-for-bit identical to `vdbe::execute`.
#[derive(Clone, Copy, Debug, PartialEq)]
pub(crate) struct KbnAvg {
    sum: f64,
    err: f64,
    numbers: i64,
    poisoned: bool,
}

impl KbnAvg {
    pub(crate) fn new() -> Self {
        Self {
            sum: 0.0,
            err: 0.0,
            numbers: 0,
            poisoned: false,
        }
    }

    #[inline]
    pub(crate) fn step_int(&mut self, i: i64) -> Result<()> {
        if self.poisoned {
            return Ok(());
        }
        if !kbn_step_int_f64(&mut self.sum, &mut self.err, i) {
            self.poisoned = true;
        }
        self.numbers = self.numbers.checked_add(1).ok_or_else(overflow)?;
        Ok(())
    }

    #[inline]
    pub(crate) fn step_real(&mut self, r: f64) -> Result<()> {
        if self.poisoned {
            return Ok(());
        }
        if !kbn_step_f64(&mut self.sum, &mut self.err, r) {
            self.poisoned = true;
        }
        self.numbers = self.numbers.checked_add(1).ok_or_else(overflow)?;
        Ok(())
    }

    pub(crate) fn finish(&self) -> Result<Cell> {
        let acc = if self.poisoned {
            Value::Null
        } else {
            Value::from_f64(self.sum)
        };
        let state = SumAggState {
            r_err: self.err,
            approx: false,
            ovrfl: false,
        };
        summed(finalize_kbn_avg(&acc, &state, self.numbers))
    }
}

/// One aggregate's running state.
#[derive(Clone, Debug, PartialEq)]
enum Acc {
    Count(u64),
    Sum(SumState),
    /// The least value and its row's position: ties go to the earliest row, whatever order the
    /// partials merge in.
    Min(Option<(Cell, u64)>),
    Max(Option<(Cell, u64)>),
    /// AVG: the numbers' sum as [`SumState`] keeps it, and the sum of the integers' magnitudes,
    /// the bound of every partial sum of them in any order (lane R11).
    Avg {
        sum: Box<SumState>,
        magnitude: u128,
    },
    /// SQLite's sumStep state (func.c, as `vdbe::execute` keeps it).
    SumInOrder(KbnSum),
    /// SQLite's avgStep state: its compensated sum and the numbers folded.
    AvgInOrder(KbnAvg),
}

fn overflow() -> LimboError {
    LimboError::IntegerOverflow
}

fn exact(e: MorselError) -> LimboError {
    match e {
        MorselError::Alloc => LimboError::OutOfMemory,
        e => LimboError::InternalError(format!("column scan's exact sum: {e}")),
    }
}

impl Acc {
    fn new(a: Agg) -> Self {
        match a {
            Agg::Count | Agg::CountOf(_) => Acc::Count(0),
            Agg::Sum(_) | Agg::SumCase(_) => Acc::Sum(SumState::new()),
            Agg::Min(_) => Acc::Min(None),
            Agg::Max(_) => Acc::Max(None),
            Agg::Avg(_) => Acc::Avg {
                sum: Box::new(SumState::new()),
                magnitude: 0,
            },
            Agg::SumInOrder(_) | Agg::SumCaseInOrder(_) => Acc::SumInOrder(KbnSum::new()),
            Agg::AvgInOrder(_) => Acc::AvgInOrder(KbnAvg::new()),
        }
    }

    /// Whether an AVG's integers reach a double's exact integers (2^53, IEEE 754 binary64's
    /// 53-bit significand): past it the serial loop's compensated double sum rounds its own way,
    /// so it answers (as the morsels' AVG, lane qs6-17).
    fn past_exact(&self) -> bool {
        matches!(self, Acc::Avg { magnitude, .. } if *magnitude >= crate::vdbe::morsel::DOUBLE_EXACT)
    }

    fn may_overflow_midway(&self) -> bool {
        matches!(self, Acc::Sum(sum) if sum.may_overflow_midway())
    }

    fn clear_in_order(&mut self) {
        if let Acc::Sum(sum) = self {
            sum.clear_in_order();
        }
    }

    /// Folds one value, of the row at position `pos` (for COUNT(*), any non-null cell).
    fn fold(&mut self, c: &Cell, pos: u64) -> Result<()> {
        if *c == Cell::Null {
            return Ok(());
        }
        match self {
            Acc::Count(n) => *n = n.checked_add(1).ok_or_else(overflow)?,
            Acc::Sum(sum) => match c {
                Cell::Int(x) => sum.fold_int(*x)?,
                Cell::Real(x) => sum.fold_real(*x)?,
                _ => {}
            },
            Acc::Min(m) => {
                if m.as_ref()
                    .is_none_or(|(m, at)| order(c, m).then(pos.cmp(at)) == Ordering::Less)
                {
                    *m = Some((c.clone(), pos));
                }
            }
            Acc::Max(m) => {
                if m.as_ref()
                    .is_none_or(|(m, at)| order(c, m).then(at.cmp(&pos)) == Ordering::Greater)
                {
                    *m = Some((c.clone(), pos));
                }
            }
            Acc::Avg { sum, magnitude } => match c {
                Cell::Int(x) => {
                    *magnitude = magnitude
                        .checked_add(u128::from(x.unsigned_abs()))
                        .ok_or_else(overflow)?;
                    sum.fold_int(*x)?;
                }
                Cell::Real(x) => sum.fold_real(*x)?,
                _ => {}
            },
            Acc::SumInOrder(kbn) => match c {
                Cell::Int(i) => kbn.step_int(*i)?,
                Cell::Real(r) => kbn.step_real(*r)?,
                Cell::Text(_) | Cell::Blob(_) => return Err(not_summed()),
                Cell::Null => {}
            },
            Acc::AvgInOrder(kbn) => match c {
                Cell::Int(i) => kbn.step_int(*i)?,
                Cell::Real(r) => kbn.step_real(*r)?,
                Cell::Text(_) | Cell::Blob(_) => return Err(not_summed()),
                Cell::Null => {}
            },
        }
        Ok(())
    }

    /// Folds another partial's state for the same aggregate.
    fn merge(&mut self, later: &Acc) -> Result<()> {
        let later_kind = matches!(later, Acc::Min(_));
        match (self, later) {
            (Acc::Count(a), Acc::Count(b)) => *a = a.checked_add(*b).ok_or_else(overflow)?,
            (Acc::Sum(a), Acc::Sum(b)) => a.merge(b)?,
            (me, Acc::Min(later) | Acc::Max(later))
                if matches!(
                    (&*me, later_kind),
                    (Acc::Min(_), true) | (Acc::Max(_), false)
                ) =>
            {
                if let Some((c, pos)) = later {
                    me.fold(c, *pos)?;
                }
            }
            (
                Acc::Avg { sum, magnitude },
                Acc::Avg {
                    sum: s2,
                    magnitude: m2,
                },
            ) => {
                sum.merge(s2)?;
                *magnitude = magnitude.checked_add(*m2).ok_or_else(overflow)?;
            }
            (Acc::SumInOrder(_) | Acc::AvgInOrder(_), _) => {
                return Err(LimboError::InternalError(
                    "column scan: a sum in row order can't merge another's".into(),
                ));
            }
            _ => {
                return Err(LimboError::InternalError(
                    "column scan: aggregates of different kinds merged".into(),
                ));
            }
        }
        Ok(())
    }

    fn finish(&self) -> Result<Cell> {
        Ok(match self {
            Acc::Count(n) => Cell::Int(i64::try_from(*n).map_err(|_| overflow())?),
            Acc::Sum(sum) => sum.finish_sum()?,
            Acc::Min(m) | Acc::Max(m) => m.as_ref().map_or(Cell::Null, |(c, _)| c.clone()),
            // Under `RealSums::Exact`, folds integers into `ExactSum` without narrowing through
            // `i64::try_from` (matching `vdbe::execute::exact_avg_final`); outside `Exact`,
            // `Plan::run_on_cores` enforces `past_exact` (`< 2^53`), where the integer sum is exact.
            Acc::Avg { sum, .. } => sum.finish_avg()?,
            Acc::SumInOrder(kbn) => kbn.finish()?,
            Acc::AvgInOrder(kbn) => kbn.finish()?,
        })
    }
}

/// A finished SUM or AVG's value as a cell.
fn summed(v: Value) -> Result<Cell> {
    match v {
        Value::Null => Ok(Cell::Null),
        Value::Numeric(Numeric::Integer(i)) => Ok(Cell::Int(i)),
        Value::Numeric(Numeric::Float(f)) => Ok(Cell::Real(f64::from(f))),
        Value::Text(_) | Value::Blob(_) => Err(not_summed()),
    }
}

/// Text or a blob met by a sum in row order: the copy's caller declines those first
/// (`columns_sql::sums_text`), as SQLite sums them by their numeric prefix.
fn not_summed() -> LimboError {
    LimboError::InternalError("column scan: text or a blob summed in row order".into())
}

/// A group's key: its cells, ordered as [`order`] orders them, column by column.
#[derive(Clone, Debug)]
struct Key(Vec<Cell>);

impl PartialEq for Key {
    fn eq(&self, other: &Self) -> bool {
        self.cmp(other) == Ordering::Equal
    }
}
impl Eq for Key {}
impl PartialOrd for Key {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for Key {
    fn cmp(&self, other: &Self) -> Ordering {
        for (a, b) in self.0.iter().zip(&other.0) {
            let o = order(a, b);
            if o != Ordering::Equal {
                return o;
            }
        }
        self.0.len().cmp(&other.0.len())
    }
}

/// Optional post-aggregation `HAVING` predicates and bounded `ORDER BY ... LIMIT` Top-N pushdown
/// evaluated directly inside `try_run_dense_int_groupby` before allocating `Vec<Cell>` rows.
#[derive(Clone, Debug)]
pub(crate) struct PostAgg {
    pub having: Vec<Filter>,
    pub result_order: Vec<(usize, crate::types::KeyInfo)>,
    pub result_top_n: Option<usize>,
    pub group_order: Vec<crate::types::KeyInfo>,
}

/// Flat primitive single-aggregate group output for PK star-join lazy Top-N probing.
pub(crate) enum DenseSingleAggOut {
    IntPairs(Vec<(i64, i64)>),
    RealPairs(Vec<(i64, f64)>),
}

#[derive(Clone, Copy)]
struct PairOrderSpec {
    primary_is_agg: bool,
    primary_desc: bool,
    tie_desc: bool,
    top_n: usize,
}

impl PairOrderSpec {
    fn from_post(post: Option<&PostAgg>) -> Option<Self> {
        let post = post?;
        let top_n = post.result_top_n?;
        let &(first_slot, first_key) = post.result_order.first()?;
        if first_slot > 1 || post.result_order.len() > 2 {
            return None;
        }
        let binary_ok = |k: &crate::types::KeyInfo| {
            matches!(
                k.collation,
                crate::translate::collate::CollationSeq::Binary
                    | crate::translate::collate::CollationSeq::Unset
            )
        };
        if !binary_ok(&first_key) {
            return None;
        }
        let tie_desc = if let Some(&(second_slot, second_key)) = post.result_order.get(1) {
            if second_slot > 1 || second_slot == first_slot || !binary_ok(&second_key) {
                return None;
            }
            second_key.sort_order == amphora_engine_parser::ast::SortOrder::Desc
        } else if let Some(gk) = post.group_order.first() {
            if post.group_order.len() > 1 || !binary_ok(gk) {
                return None;
            }
            gk.sort_order == amphora_engine_parser::ast::SortOrder::Desc
        } else {
            false
        };
        Some(Self {
            primary_is_agg: first_slot == 1,
            primary_desc: first_key.sort_order == amphora_engine_parser::ast::SortOrder::Desc,
            tie_desc,
            top_n,
        })
    }

    #[inline]
    fn cmp_int(&self, a: (i64, i64), b: (i64, i64)) -> Ordering {
        let p = if self.primary_is_agg {
            a.1.cmp(&b.1)
        } else {
            a.0.cmp(&b.0)
        };
        let p = if self.primary_desc { p.reverse() } else { p };
        if p.is_ne() {
            return p;
        }
        let s = if self.primary_is_agg {
            a.0.cmp(&b.0)
        } else {
            a.1.cmp(&b.1)
        };
        if self.tie_desc {
            s.reverse()
        } else {
            s
        }
    }

    #[inline]
    fn cmp_real(&self, a: (i64, f64), b: (i64, f64)) -> Ordering {
        let p = if self.primary_is_agg {
            reals(a.1, b.1)
        } else {
            a.0.cmp(&b.0)
        };
        let p = if self.primary_desc { p.reverse() } else { p };
        if p.is_ne() {
            return p;
        }
        let s = if self.primary_is_agg {
            a.0.cmp(&b.0)
        } else {
            reals(a.1, b.1)
        };
        if self.tie_desc {
            s.reverse()
        } else {
            s
        }
    }
}

#[inline]
fn cmp_op_holds(op: Op, ord: Ordering) -> bool {
    match op {
        Op::Lt => ord == Ordering::Less,
        Op::Le => ord != Ordering::Greater,
        Op::Eq => ord == Ordering::Equal,
        Op::Ne => ord != Ordering::Equal,
        Op::Gt => ord == Ordering::Greater,
        Op::Ge => ord != Ordering::Less,
    }
}

#[inline]
fn having_holds_int_pair(having: &[Filter], key: i64, val: i64) -> bool {
    for f in having {
        match f {
            Filter::IsNull(_) => return false,
            Filter::NotNull(col) => {
                if *col > 1 {
                    return false;
                }
            }
            Filter::Cmp { col, op, lit } => {
                if matches!(lit, Cell::Null) || *col > 1 {
                    return false;
                }
                let lhs = if *col == 0 { key } else { val };
                let ord = match lit {
                    Cell::Int(lv) => lhs.cmp(lv),
                    _ => order(&Cell::Int(lhs), lit),
                };
                if !cmp_op_holds(*op, ord) {
                    return false;
                }
            }
        }
    }
    true
}

#[inline]
fn having_holds_real_pair(having: &[Filter], key: i64, val: f64) -> bool {
    for f in having {
        match f {
            Filter::IsNull(_) => return false,
            Filter::NotNull(col) => {
                if *col > 1 {
                    return false;
                }
            }
            Filter::Cmp { col, op, lit } => {
                if matches!(lit, Cell::Null) || *col > 1 {
                    return false;
                }
                let ord = if *col == 0 {
                    match lit {
                        Cell::Int(lv) => key.cmp(lv),
                        _ => order(&Cell::Int(key), lit),
                    }
                } else {
                    match lit {
                        Cell::Real(lv) => reals(val, *lv),
                        _ => order(&Cell::Real(val), lit),
                    }
                };
                if !cmp_op_holds(*op, ord) {
                    return false;
                }
            }
        }
    }
    true
}

/// Bounded Top-N heap storing the `top_n` best `(key, i64)` entries with the worst kept entry at
/// the root so non-qualifying groups are rejected in O(1) without allocating `Vec<Cell>`.
struct TopNIntHeap {
    spec: PairOrderSpec,
    heap: std::collections::BinaryHeap<TopNIntEntry>,
}

struct TopNIntEntry {
    pair: (i64, i64),
    spec: PairOrderSpec,
}

impl PartialEq for TopNIntEntry {
    fn eq(&self, other: &Self) -> bool {
        self.spec.cmp_int(self.pair, other.pair) == Ordering::Equal
    }
}
impl Eq for TopNIntEntry {}
impl PartialOrd for TopNIntEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for TopNIntEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        // Max-heap on `cmp_int` places the WORST kept element at `peek()`.
        self.spec.cmp_int(self.pair, other.pair)
    }
}

impl TopNIntHeap {
    fn new(spec: PairOrderSpec) -> Self {
        Self {
            spec,
            heap: std::collections::BinaryHeap::with_capacity(spec.top_n),
        }
    }

    #[inline]
    fn push(&mut self, key: i64, val: i64) {
        if self.spec.top_n == 0 {
            return;
        }
        let pair = (key, val);
        if self.heap.len() < self.spec.top_n {
            self.heap.push(TopNIntEntry {
                pair,
                spec: self.spec,
            });
            return;
        }
        if let Some(mut worst) = self.heap.peek_mut() {
            if self.spec.cmp_int(pair, worst.pair) == Ordering::Less {
                worst.pair = pair;
            }
        }
    }

    fn into_pairs(self) -> Vec<(i64, i64)> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|e| e.pair)
            .collect()
    }
}

struct TopNRealHeap {
    spec: PairOrderSpec,
    heap: std::collections::BinaryHeap<TopNRealEntry>,
}

struct TopNRealEntry {
    pair: (i64, f64),
    spec: PairOrderSpec,
}

impl PartialEq for TopNRealEntry {
    fn eq(&self, other: &Self) -> bool {
        self.spec.cmp_real(self.pair, other.pair) == Ordering::Equal
    }
}
impl Eq for TopNRealEntry {}
impl PartialOrd for TopNRealEntry {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}
impl Ord for TopNRealEntry {
    fn cmp(&self, other: &Self) -> Ordering {
        self.spec.cmp_real(self.pair, other.pair)
    }
}

impl TopNRealHeap {
    fn new(spec: PairOrderSpec) -> Self {
        Self {
            spec,
            heap: std::collections::BinaryHeap::with_capacity(spec.top_n),
        }
    }

    #[inline]
    fn push(&mut self, key: i64, val: f64) {
        if self.spec.top_n == 0 {
            return;
        }
        let pair = (key, val);
        if self.heap.len() < self.spec.top_n {
            self.heap.push(TopNRealEntry {
                pair,
                spec: self.spec,
            });
            return;
        }
        if let Some(mut worst) = self.heap.peek_mut() {
            if self.spec.cmp_real(pair, worst.pair) == Ordering::Less {
                worst.pair = pair;
            }
        }
    }

    fn into_pairs(self) -> Vec<(i64, f64)> {
        self.heap
            .into_sorted_vec()
            .into_iter()
            .map(|e| e.pair)
            .collect()
    }
}

/// LSB 8-bit counting radix sort on `(u32, f64)` pairs; pass count is derived from `span`.
fn radix_sort_u32_f64(
    pairs: &mut Vec<(u32, f64)>,
    span: usize,
) -> std::result::Result<(), MorselError> {
    if pairs.len() <= 1 || span <= 1 {
        return Ok(());
    }
    let max_off = u64::try_from(span.saturating_sub(1)).unwrap_or(u64::MAX);
    let bit_width = usize::try_from(amphora_columnar::pack::width_of(max_off)).unwrap_or(32);
    let passes = bit_width.div_ceil(8).clamp(1, 4);
    let mut scratch: Vec<(u32, f64)> = Vec::new();
    scratch.try_reserve_exact(pairs.len())?;
    scratch.resize(pairs.len(), (0u32, 0.0f64));
    for pass in 0..passes {
        let shift = u32::try_from(pass.saturating_mul(8)).unwrap_or(0);
        let mut counts = [0usize; 256];
        for &(k, _) in pairs.iter() {
            let bin = usize::try_from((k >> shift) & 0xff).unwrap_or(0);
            if let Some(c) = counts.get_mut(bin) {
                *c = c.saturating_add(1);
            }
        }
        let mut sum = 0usize;
        for c in &mut counts {
            let n = *c;
            *c = sum;
            sum = sum.saturating_add(n);
        }
        for &item in pairs.iter() {
            let bin = usize::try_from((item.0 >> shift) & 0xff).unwrap_or(0);
            if let Some(pos) = counts.get_mut(bin) {
                let dst = *pos;
                *pos = dst.saturating_add(1);
                if let Some(slot) = scratch.get_mut(dst) {
                    *slot = item;
                }
            }
        }
        std::mem::swap(pairs, &mut scratch);
    }
    Ok(())
}

#[derive(Clone, Default)]
struct DenseRealAcc {
    hi: f64,
    lo: f64,
    slow: Option<Box<ExactSum>>,
}

impl DenseRealAcc {
    #[inline]
    fn add(&mut self, value: f64) -> std::result::Result<(), MorselError> {
        if value != 0.0 && value.abs() < EXACT_CARRY_UNIT {
            let s = self.hi + value;
            let v = s - self.hi;
            let e1 = (self.hi - (s - v)) + (value - v);
            let lo_s = self.lo + e1;
            let lo_v = lo_s - self.lo;
            let e2 = (self.lo - (lo_s - lo_v)) + (e1 - lo_v);
            if s.abs() < EXACT_CARRY_UNIT && lo_s.abs() < EXACT_CARRY_UNIT {
                self.hi = s;
                self.lo = lo_s;
                if e2 == 0.0 {
                    return Ok(());
                }
                return self.add_slow(e2);
            }
            self.flush_fast()?;
        } else if value == 0.0 {
            // `finish_total` normalizes `-0.0 -> +0.0` (matching SQLite/`exact_total`),
            // so both `+0.0` and `-0.0` are exact additive identities.
            return Ok(());
        }
        self.add_slow(value)
    }

    #[cold]
    fn flush_fast(&mut self) -> std::result::Result<(), MorselError> {
        let hi = self.hi;
        let lo = self.lo;
        self.hi = 0.0;
        self.lo = 0.0;
        if hi != 0.0 {
            self.add_slow(hi)?;
        }
        if lo != 0.0 {
            self.add_slow(lo)?;
        }
        Ok(())
    }

    #[cold]
    fn add_slow(&mut self, value: f64) -> std::result::Result<(), MorselError> {
        let slow = self
            .slow
            .get_or_insert_with(|| Box::new(ExactSum::default()));
        slow.add(value)
    }

    fn merge_owned(&mut self, other: Self) -> std::result::Result<(), MorselError> {
        if other.hi != 0.0 {
            self.add(other.hi)?;
        }
        if other.lo != 0.0 {
            self.add(other.lo)?;
        }
        if let Some(os) = other.slow {
            if let Some(dst_slow) = &mut self.slow {
                dst_slow.merge(&os)?;
            } else {
                self.slow = Some(os);
            }
        }
        Ok(())
    }

    fn finish_total(&self) -> std::result::Result<f64, MorselError> {
        let Some(slow) = self.slow.as_deref() else {
            return Ok((self.hi + self.lo) + 0.0);
        };
        let mut all = slow.clone();
        if self.hi != 0.0 {
            all.add(self.hi)?;
        }
        if self.lo != 0.0 {
            all.add(self.lo)?;
        }
        Ok(all.value() + 0.0)
    }
}

#[derive(Clone, Default)]
struct DenseRealSum {
    acc: DenseRealAcc,
    count: u64,
}

impl DenseRealSum {
    #[inline]
    fn add(&mut self, value: f64) -> std::result::Result<(), MorselError> {
        self.count = self
            .count
            .checked_add(1)
            .ok_or(MorselError::IntegerOverflow)?;
        self.acc.add(value)
    }

    fn finish_total(&self) -> std::result::Result<f64, MorselError> {
        self.acc.finish_total()
    }
}

struct BudgetRefund<'a> {
    budget: &'a MemoryBudget,
    bytes: usize,
}

impl Drop for BudgetRefund<'_> {
    fn drop(&mut self) {
        if self.bytes > 0 {
            self.budget.release(self.bytes);
        }
    }
}

/// An analytic statement over one table: rows passing every filter, grouped by the `group`
/// columns (none: one group), each group's aggregates.
#[derive(Clone, Debug, PartialEq)]
pub struct Query {
    pub filters: Vec<Filter>,
    pub group: Vec<usize>,
    pub aggs: Vec<Agg>,
    /// The bytes the groups may take: the statement's share of the memory budget (CLAUDE.md §2).
    /// A group past it is refused.
    pub budget: usize,
    /// The keys it reads.
    pub keys: KeyRange,
}

impl Query {
    /// The columns it reads, the only ones its granules decode: its filters', its groups' and its
    /// aggregates'.
    pub fn columns(&self) -> Wanted {
        Wanted::of(
            self.filters
                .iter()
                .map(Filter::column)
                .chain(self.group.iter().copied())
                .chain(self.aggs.iter().flat_map(|a| a.columns())),
        )
    }

    fn columns_with_filters(&self, residual: &[&Filter]) -> Wanted {
        Wanted::of(
            residual
                .iter()
                .map(|f| f.column())
                .chain(self.group.iter().copied())
                .chain(self.aggs.iter().flat_map(|a| a.columns())),
        )
    }

    /// Whether it is folded row by row in key order on one thread: a sum in row order's answer
    /// depends on that order ([`Agg::SumInOrder`]), and a CASE's value is a row's
    /// ([`Agg::SumCase`]).
    pub fn in_row_order(&self) -> bool {
        self.aggs.iter().any(|a| {
            matches!(
                a,
                Agg::SumInOrder(_) | Agg::AvgInOrder(_) | Agg::SumCase(_) | Agg::SumCaseInOrder(_)
            )
        })
    }
}

/// What a scan counted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Counts {
    /// Granules read.
    pub granules: u64,
    /// Granules their summaries skipped.
    pub skipped: u64,
    /// Rows in the granules read.
    pub rows: u64,
    /// Rows that passed the filters.
    pub selected: u64,
    /// Granules where contiguous typed SIMD filter or aggregate kernels ran.
    pub simd_granules: u64,
    /// Rows processed by contiguous typed SIMD filter or aggregate kernels.
    pub simd_rows: u64,
    /// Granules skipped whole via pushed-down RPT+ Bloom empty/range zone-map pruning.
    pub bloom_skipped_granules: u64,
    /// Rows probed against pushed-down RPT+ Bloom filters inside the columnar scan.
    pub bloom_probes: u64,
    /// Rows rejected by pushed-down RPT+ Bloom filters before row materialization.
    pub bloom_rejects: u64,
}

impl Counts {
    pub fn merge(&mut self, o: &Counts) {
        self.granules = self.granules.saturating_add(o.granules);
        self.skipped = self.skipped.saturating_add(o.skipped);
        self.rows = self.rows.saturating_add(o.rows);
        self.selected = self.selected.saturating_add(o.selected);
        self.simd_granules = self.simd_granules.saturating_add(o.simd_granules);
        self.simd_rows = self.simd_rows.saturating_add(o.simd_rows);
        self.bloom_skipped_granules = self
            .bloom_skipped_granules
            .saturating_add(o.bloom_skipped_granules);
        self.bloom_probes = self.bloom_probes.saturating_add(o.bloom_probes);
        self.bloom_rejects = self.bloom_rejects.saturating_add(o.bloom_rejects);
    }
}

/// Sentinel for an unassigned slot in a direct-indexed integer group table (`u32::MAX` never
/// aliases a valid slot because `direct_span` requires `span < u32::MAX`).
const EMPTY_SLOT: u32 = u32::MAX;

/// Byte footprint of one single-column integer or NULL group key plus `aggs` accumulators,
/// matching [`key_bytes`] so budget accounting is identical across [`Groups`] representations.
fn int_group_bytes(aggs: usize) -> usize {
    aggs.saturating_mul(std::mem::size_of::<Acc>())
        .saturating_add(std::mem::size_of::<Cell>())
}

/// Computes `key - min` as a table offset in `0..len` without overflow or sign casts.
#[inline(always)]
fn direct_offset(key: i64, min: i64, len: usize) -> Option<usize> {
    if key < min {
        return None;
    }
    let off = usize::try_from(key.abs_diff(min)).ok()?;
    if off < len {
        Some(off)
    } else {
        None
    }
}

/// Decides whether a granule's integer key span `[lo, hi]` should use a direct-indexed offset
/// table (`Vec<u32>`) instead of a hash map. Derived strictly from the granule's key span, the
/// number of rows scanned (`selected_rows`), and the statement's live remaining memory budget —
/// zero arbitrary constants (`no-picked-constants`):
/// - `span < EMPTY_SLOT` (format sentinel bound of `u32`),
/// - `span <= selected_rows` (initializing the table writes at most one slot per scanned row),
/// - `span * size_of::<u32>() <= remaining_budget` (fits inside the live statement budget).
fn direct_span(lo: i64, hi: i64, selected_rows: usize, remaining_budget: usize) -> Option<usize> {
    if lo > hi || selected_rows == 0 {
        return None;
    }
    let span = hi
        .abs_diff(lo)
        .checked_add(1)
        .and_then(|n| usize::try_from(n).ok())?;
    let max_slots = usize::try_from(EMPTY_SLOT).unwrap_or(usize::MAX);
    if span >= max_slots {
        return None;
    }
    let table_bytes = span.checked_mul(std::mem::size_of::<u32>())?;
    let fits_l1d = crate::storage::machine_profile::MachineProfile::current()
        .ok()
        .and_then(|p| p.l1d_bytes)
        .is_some_and(|l1d| table_bytes <= l1d.get());
    if table_bytes <= remaining_budget && (span <= selected_rows || fits_l1d) {
        Some(span)
    } else {
        None
    }
}

#[derive(Clone, Debug)]
enum IntIndex {
    Direct {
        min: i64,
        slots: Vec<u32>,
        table_bytes: usize,
    },
    Hash {
        map: FxHashMap<i64, u32>,
        charged_bytes: usize,
    },
}

impl IntIndex {
    fn empty_hash() -> Self {
        Self::Hash {
            map: FxHashMap::default(),
            charged_bytes: 0,
        }
    }

    fn charged_bytes(&self) -> usize {
        match self {
            Self::Direct { table_bytes, .. } => *table_bytes,
            Self::Hash { charged_bytes, .. } => *charged_bytes,
        }
    }
}

/// Structure-of-arrays accumulator column across all slots of an [`IntGroups`] table.
#[derive(Clone, Debug)]
enum AccCol {
    Count(Vec<u64>),
    Sum(Vec<SumState>),
    Avg(Vec<(SumState, u128)>),
    SumInOrder(Vec<KbnSum>),
    AvgInOrder(Vec<KbnAvg>),
    /// `MIN`/`MAX` specialized for `i64` values (tracks earliest row `pos` for tie-breaking and
    /// promotes cleanly to [`AccCol::Generic`] if any non-`Int` value is ever seen).
    IntExtreme {
        want_min: bool,
        best: Vec<Option<(i64, u64)>>,
    },
    Generic(Vec<Acc>),
}

impl AccCol {
    fn new(a: Agg) -> Self {
        match a {
            Agg::Count | Agg::CountOf(_) => AccCol::Count(Vec::new()),
            Agg::Sum(_) | Agg::SumCase(_) => AccCol::Sum(Vec::new()),
            Agg::Avg(_) => AccCol::Avg(Vec::new()),
            Agg::SumInOrder(_) | Agg::SumCaseInOrder(_) => AccCol::SumInOrder(Vec::new()),
            Agg::AvgInOrder(_) => AccCol::AvgInOrder(Vec::new()),
            Agg::Min(_) => AccCol::IntExtreme {
                want_min: true,
                best: Vec::new(),
            },
            Agg::Max(_) => AccCol::IntExtreme {
                want_min: false,
                best: Vec::new(),
            },
        }
    }

    fn push_empty(&mut self, a: Agg) {
        match self {
            AccCol::Count(v) => v.push(0),
            AccCol::Sum(v) => v.push(SumState::new()),
            AccCol::Avg(v) => v.push((SumState::new(), 0)),
            AccCol::SumInOrder(v) => v.push(KbnSum::new()),
            AccCol::AvgInOrder(v) => v.push(KbnAvg::new()),
            AccCol::IntExtreme { best, .. } => best.push(None),
            AccCol::Generic(v) => v.push(Acc::new(a)),
        }
    }

    fn promote_to_generic(&mut self) {
        let prev = std::mem::replace(self, AccCol::Generic(Vec::new()));
        let accs = match prev {
            AccCol::Count(v) => v.into_iter().map(Acc::Count).collect(),
            AccCol::Sum(v) => v.into_iter().map(Acc::Sum).collect(),
            AccCol::Avg(v) => v
                .into_iter()
                .map(|(sum, magnitude)| Acc::Avg {
                    sum: Box::new(sum),
                    magnitude,
                })
                .collect(),
            AccCol::SumInOrder(v) => v.into_iter().map(Acc::SumInOrder).collect(),
            AccCol::AvgInOrder(v) => v.into_iter().map(Acc::AvgInOrder).collect(),
            AccCol::IntExtreme { want_min, best } => best
                .into_iter()
                .map(|b| {
                    let cell = b.map(|(x, pos)| (Cell::Int(x), pos));
                    if want_min {
                        Acc::Min(cell)
                    } else {
                        Acc::Max(cell)
                    }
                })
                .collect(),
            AccCol::Generic(v) => v,
        };
        *self = AccCol::Generic(accs);
    }

    fn slot_to_acc(&self, slot: usize) -> Option<Acc> {
        match self {
            AccCol::Count(v) => v.get(slot).copied().map(Acc::Count),
            AccCol::Sum(v) => v.get(slot).cloned().map(Acc::Sum),
            AccCol::Avg(v) => v.get(slot).cloned().map(|(sum, magnitude)| Acc::Avg {
                sum: Box::new(sum),
                magnitude,
            }),
            AccCol::SumInOrder(v) => v.get(slot).copied().map(Acc::SumInOrder),
            AccCol::AvgInOrder(v) => v.get(slot).copied().map(Acc::AvgInOrder),
            AccCol::IntExtreme { want_min, best } => best.get(slot).copied().map(|b| {
                let cell = b.map(|(x, pos)| (Cell::Int(x), pos));
                if *want_min {
                    Acc::Min(cell)
                } else {
                    Acc::Max(cell)
                }
            }),
            AccCol::Generic(v) => v.get(slot).cloned(),
        }
    }

    fn finish_slot(&self, slot: usize) -> Result<Cell> {
        match self {
            AccCol::Count(v) => {
                let n = v.get(slot).copied().unwrap_or(0);
                Ok(Cell::Int(i64::try_from(n).map_err(|_| overflow())?))
            }
            AccCol::Sum(v) => match v.get(slot) {
                Some(s) => s.finish_sum(),
                None => Ok(Cell::Null),
            },
            AccCol::Avg(v) => match v.get(slot) {
                Some((s, _)) => s.finish_avg(),
                None => Ok(Cell::Null),
            },
            AccCol::SumInOrder(v) => match v.get(slot) {
                Some(k) => k.finish(),
                None => Ok(Cell::Null),
            },
            AccCol::AvgInOrder(v) => match v.get(slot) {
                Some(k) => k.finish(),
                None => Ok(Cell::Null),
            },
            AccCol::IntExtreme { best, .. } => Ok(best
                .get(slot)
                .and_then(|b| *b)
                .map_or(Cell::Null, |(x, _)| Cell::Int(x))),
            AccCol::Generic(v) => match v.get(slot) {
                Some(a) => a.finish(),
                None => Ok(Cell::Null),
            },
        }
    }

    fn merge_slot(&mut self, dst: usize, later: &AccCol, src: usize) -> Result<()> {
        match (self, later) {
            (AccCol::Count(a), AccCol::Count(b)) => {
                if let (Some(x), Some(&y)) = (a.get_mut(dst), b.get(src)) {
                    *x = x.checked_add(y).ok_or_else(overflow)?;
                }
                Ok(())
            }
            (AccCol::Sum(a), AccCol::Sum(b)) => {
                if let (Some(x), Some(y)) = (a.get_mut(dst), b.get(src)) {
                    x.merge(y)?;
                }
                Ok(())
            }
            (AccCol::Avg(a), AccCol::Avg(b)) => {
                if let (Some((x, ma)), Some((y, mb))) = (a.get_mut(dst), b.get(src)) {
                    x.merge(y)?;
                    *ma = ma.checked_add(*mb).ok_or_else(overflow)?;
                }
                Ok(())
            }
            (
                AccCol::IntExtreme {
                    want_min: wa,
                    best: a,
                },
                AccCol::IntExtreme {
                    want_min: wb,
                    best: b,
                },
            ) if *wa == *wb => {
                if let (Some(x), Some(&Some((val, pos)))) = (a.get_mut(dst), b.get(src)) {
                    let take = match *x {
                        None => true,
                        Some((cur, at)) => {
                            let o = val.cmp(&cur);
                            if *wa {
                                o.then(pos.cmp(&at)) == Ordering::Less
                            } else {
                                o.then(at.cmp(&pos)) == Ordering::Greater
                            }
                        }
                    };
                    if take {
                        *x = Some((val, pos));
                    }
                }
                Ok(())
            }
            (AccCol::Generic(a), AccCol::Generic(b)) => {
                if let (Some(x), Some(y)) = (a.get_mut(dst), b.get(src)) {
                    x.merge(y)?;
                }
                Ok(())
            }
            (me, other) => {
                me.promote_to_generic();
                let Some(later_acc) = other.slot_to_acc(src) else {
                    return Ok(());
                };
                if let AccCol::Generic(a) = me {
                    if let Some(x) = a.get_mut(dst) {
                        x.merge(&later_acc)?;
                    }
                }
                Ok(())
            }
        }
    }

    fn has_past_exact(&self) -> bool {
        match self {
            AccCol::Avg(v) => v
                .iter()
                .any(|(_, m)| *m >= crate::vdbe::morsel::DOUBLE_EXACT),
            AccCol::Generic(v) => v.iter().any(Acc::past_exact),
            AccCol::Count(_)
            | AccCol::Sum(_)
            | AccCol::SumInOrder(_)
            | AccCol::AvgInOrder(_)
            | AccCol::IntExtreme { .. } => false,
        }
    }

    fn has_midway_overflow(&self) -> bool {
        match self {
            AccCol::Sum(v) => v.iter().any(SumState::may_overflow_midway),
            AccCol::Generic(v) => v.iter().any(Acc::may_overflow_midway),
            AccCol::Count(_)
            | AccCol::Avg(_)
            | AccCol::SumInOrder(_)
            | AccCol::AvgInOrder(_)
            | AccCol::IntExtreme { .. } => false,
        }
    }

    fn clear_in_order(&mut self) {
        match self {
            AccCol::Sum(v) => {
                for sum in v {
                    sum.clear_in_order();
                }
            }
            AccCol::Avg(v) => {
                for (sum, _) in v {
                    sum.clear_in_order();
                }
            }
            AccCol::Generic(v) => {
                for acc in v {
                    acc.clear_in_order();
                }
            }
            AccCol::Count(_)
            | AccCol::SumInOrder(_)
            | AccCol::AvgInOrder(_)
            | AccCol::IntExtreme { .. } => {}
        }
    }
}

#[derive(Clone, Debug)]
struct IntGroups {
    index: IntIndex,
    null_slot: Option<u32>,
    keys: Vec<Option<i64>>,
    positions: Vec<u64>,
    acc_cols: Vec<AccCol>,
}

impl IntGroups {
    fn new(index: IntIndex, aggs: &[Agg]) -> Self {
        Self {
            index,
            null_slot: None,
            keys: Vec::new(),
            positions: Vec::new(),
            acc_cols: aggs.iter().map(|&a| AccCol::new(a)).collect(),
        }
    }

    fn promote_index_to_hash(
        &mut self,
        p_bytes: &mut usize,
        charge: &mut Charge<'_>,
    ) -> Result<()> {
        if matches!(self.index, IntIndex::Hash { .. }) {
            return Ok(());
        }
        let non_null = self
            .keys
            .len()
            .saturating_sub(usize::from(self.null_slot.is_some()));
        let hash_bytes = non_null
            .checked_mul(std::mem::size_of::<(i64, u32)>())
            .ok_or(LimboError::OutOfMemory)?;
        let total = p_bytes
            .checked_add(hash_bytes)
            .ok_or(LimboError::OutOfMemory)?;
        if hash_bytes > 0 {
            charge(hash_bytes, total)?;
        }
        let mut map = FxHashMap::default();
        map.try_reserve(non_null)
            .map_err(|_| LimboError::OutOfMemory)?;
        for (slot, k) in self.keys.iter().enumerate() {
            if let (Some(key), Ok(s)) = (*k, u32::try_from(slot)) {
                map.insert(key, s);
            }
        }
        let freed = std::mem::replace(
            &mut self.index,
            IntIndex::Hash {
                map,
                charged_bytes: hash_bytes,
            },
        )
        .charged_bytes();
        *p_bytes = total.saturating_sub(freed);
        Ok(())
    }

    fn alloc_slot(
        &mut self,
        key: Option<i64>,
        pos: u64,
        q: &Query,
        p_bytes: &mut usize,
        charge: &mut Charge<'_>,
    ) -> Result<u32> {
        let slot = u32::try_from(self.keys.len()).map_err(|_| LimboError::OutOfMemory)?;
        if slot == EMPTY_SLOT {
            return Err(LimboError::OutOfMemory);
        }
        let bytes = int_group_bytes(q.aggs.len());
        let total = p_bytes.checked_add(bytes).ok_or(LimboError::OutOfMemory)?;
        charge(bytes, total)?;
        *p_bytes = total;
        self.keys.push(key);
        self.positions.push(pos);
        for (col, &a) in self.acc_cols.iter_mut().zip(&q.aggs) {
            col.push_empty(a);
        }
        Ok(slot)
    }

    fn get_or_insert_null(
        &mut self,
        pos: u64,
        q: &Query,
        p_bytes: &mut usize,
        charge: &mut Charge<'_>,
    ) -> Result<u32> {
        if let Some(s) = self.null_slot {
            if let Some(at) = usize::try_from(s)
                .ok()
                .and_then(|i| self.positions.get_mut(i))
            {
                if pos < *at {
                    *at = pos;
                }
            }
            return Ok(s);
        }
        let s = self.alloc_slot(None, pos, q, p_bytes, charge)?;
        self.null_slot = Some(s);
        Ok(s)
    }

    fn get_or_insert_int(
        &mut self,
        key: i64,
        pos: u64,
        q: &Query,
        p_bytes: &mut usize,
        charge: &mut Charge<'_>,
    ) -> Result<u32> {
        if let IntIndex::Direct { min, slots, .. } = &self.index {
            if let Some(off) = direct_offset(key, *min, slots.len()) {
                let existing = slots.get(off).copied().unwrap_or(EMPTY_SLOT);
                if existing != EMPTY_SLOT {
                    if let Some(at) = usize::try_from(existing)
                        .ok()
                        .and_then(|i| self.positions.get_mut(i))
                    {
                        if pos < *at {
                            *at = pos;
                        }
                    }
                    return Ok(existing);
                }
                let s = self.alloc_slot(Some(key), pos, q, p_bytes, charge)?;
                if let IntIndex::Direct { slots, .. } = &mut self.index {
                    if let Some(entry) = slots.get_mut(off) {
                        *entry = s;
                    }
                }
                return Ok(s);
            }
            self.promote_index_to_hash(p_bytes, charge)?;
        }
        if let IntIndex::Hash { map, .. } = &self.index {
            if let Some(&existing) = map.get(&key) {
                if let Some(at) = usize::try_from(existing)
                    .ok()
                    .and_then(|i| self.positions.get_mut(i))
                {
                    if pos < *at {
                        *at = pos;
                    }
                }
                return Ok(existing);
            }
        }
        if let IntIndex::Hash { map, .. } = &mut self.index {
            map.try_reserve(1).map_err(|_| LimboError::OutOfMemory)?;
        }
        let s = self.alloc_slot(Some(key), pos, q, p_bytes, charge)?;
        if let IntIndex::Hash { map, .. } = &mut self.index {
            map.insert(key, s);
        }
        Ok(s)
    }

    fn into_btree(self, map: &mut BTreeMap<Key, (u64, Vec<Acc>)>) {
        for (slot, (k, pos)) in self.keys.into_iter().zip(self.positions).enumerate() {
            let cell = k.map_or(Cell::Null, Cell::Int);
            let mut accs = Vec::with_capacity(self.acc_cols.len());
            for col in &self.acc_cols {
                if let Some(acc) = col.slot_to_acc(slot) {
                    accs.push(acc);
                }
            }
            map.insert(Key(vec![cell]), (pos, accs));
        }
    }

    fn finish_rows(self) -> Result<Vec<Vec<Cell>>> {
        let mut out = Vec::with_capacity(self.keys.len());
        let emit =
            |slot: usize, key: Cell, cols: &[AccCol], out: &mut Vec<Vec<Cell>>| -> Result<()> {
                let mut row = Vec::with_capacity(cols.len().saturating_add(1));
                row.push(key);
                for col in cols {
                    row.push(col.finish_slot(slot)?);
                }
                out.push(row);
                Ok(())
            };
        if let Some(s) = self.null_slot.and_then(|s| usize::try_from(s).ok()) {
            emit(s, Cell::Null, &self.acc_cols, &mut out)?;
        }
        match self.index {
            IntIndex::Direct { slots, .. } => {
                // Direct table entries are already in strictly ascending `i64` key order.
                for &s in &slots {
                    if s == EMPTY_SLOT {
                        continue;
                    }
                    if let (Ok(slot), Some(Some(k))) = (
                        usize::try_from(s),
                        usize::try_from(s).ok().and_then(|i| self.keys.get(i)),
                    ) {
                        emit(slot, Cell::Int(*k), &self.acc_cols, &mut out)?;
                    }
                }
            }
            IntIndex::Hash { .. } => {
                let mut pairs: Vec<(i64, usize)> = self
                    .keys
                    .iter()
                    .enumerate()
                    .filter_map(|(slot, k)| k.map(|key| (key, slot)))
                    .collect();
                pairs.sort_unstable_by_key(|&(k, _)| k);
                for (k, slot) in pairs {
                    emit(slot, Cell::Int(k), &self.acc_cols, &mut out)?;
                }
            }
        }
        Ok(out)
    }
}

/// Explicit state machine for a [`Partial`]'s accumulated groups (`no-implicit-states`).
#[derive(Clone, Debug, Default)]
enum Groups {
    #[default]
    Empty,
    Ungrouped {
        pos: u64,
        accs: Vec<Acc>,
    },
    IntKeys(IntGroups),
    Generic(BTreeMap<Key, (u64, Vec<Acc>)>),
}

/// A worker's state: its groups, their bytes, and its counts.
#[derive(Clone, Debug, Default)]
pub struct Partial {
    /// Each group's accumulators and the position of the row its key came from: of keys equal
    /// under [`order`] (an integer and an equal real), the earliest row's is kept.
    groups: Groups,
    bytes: usize,
    pub counts: Counts,
    /// Exclusive end index of the last granule range folded into this partial (`None` before the
    /// first range). A gap between consecutive ranges on one worker invalidates sequential
    /// `ExactInt` ordering.
    contiguous_end: Option<usize>,
}

impl Partial {
    fn clear_in_order(&mut self) {
        match &mut self.groups {
            Groups::Empty => {}
            Groups::Ungrouped { accs, .. } => {
                for acc in accs {
                    acc.clear_in_order();
                }
            }
            Groups::IntKeys(ig) => {
                for col in &mut ig.acc_cols {
                    col.clear_in_order();
                }
            }
            Groups::Generic(map) => {
                for (_, accs) in map.values_mut() {
                    for acc in accs {
                        acc.clear_in_order();
                    }
                }
            }
        }
    }

    fn has_past_exact(&self) -> bool {
        match &self.groups {
            Groups::Empty => false,
            Groups::Ungrouped { accs, .. } => accs.iter().any(Acc::past_exact),
            Groups::IntKeys(ig) => ig.acc_cols.iter().any(AccCol::has_past_exact),
            Groups::Generic(map) => map
                .values()
                .any(|(_, accs)| accs.iter().any(Acc::past_exact)),
        }
    }

    fn has_midway_overflow(&self) -> bool {
        match &self.groups {
            Groups::Empty => false,
            Groups::Ungrouped { accs, .. } => accs.iter().any(Acc::may_overflow_midway),
            Groups::IntKeys(ig) => ig.acc_cols.iter().any(AccCol::has_midway_overflow),
            Groups::Generic(map) => map
                .values()
                .any(|(_, accs)| accs.iter().any(Acc::may_overflow_midway)),
        }
    }
}

fn promote_to_generic(p: &mut Partial) {
    if matches!(p.groups, Groups::Generic(_)) {
        return;
    }
    let prev = std::mem::replace(&mut p.groups, Groups::Empty);
    let mut map = BTreeMap::new();
    match prev {
        Groups::Empty => {}
        Groups::Ungrouped { pos, accs } => {
            map.insert(Key(Vec::new()), (pos, accs));
        }
        Groups::IntKeys(ig) => {
            p.bytes = p.bytes.saturating_sub(ig.index.charged_bytes());
            ig.into_btree(&mut map);
        }
        Groups::Generic(existing) => {
            map = existing;
        }
    }
    p.groups = Groups::Generic(map);
}

fn key_bytes(k: &Key, aggs: usize) -> usize {
    k.0.iter()
        .fold(aggs.saturating_mul(std::mem::size_of::<Acc>()), |n, c| {
            let extra = match c {
                Cell::Text(b) | Cell::Blob(b) => b.len(),
                _ => 0,
            };
            n.saturating_add(std::mem::size_of::<Cell>())
                .saturating_add(extra)
        })
}

/// The statement row by row over `rows` (each key and its cells, in key order): the reference
/// the vectors are checked against.
pub fn evaluate_rows(q: &Query, rows: &[(Vec<u8>, Vec<Cell>)]) -> Result<Vec<Vec<Cell>>> {
    let mut p = Partial::default();
    let mut charge = within(q);
    for (i, (k, r)) in rows.iter().enumerate() {
        if !q.keys.contains(k) || !q.filters.iter().all(|f| f.matches(r)) {
            continue;
        }
        let pos = u64::try_from(i).unwrap_or(u64::MAX);
        let key = Key(q
            .group
            .iter()
            .map(|c| r.get(*c).cloned().unwrap_or(Cell::Null))
            .collect());
        let accs = group(q, &mut p, key, pos, &mut charge)?;
        for (acc, a) in accs.iter_mut().zip(&q.aggs) {
            acc.fold(&a.input(|c| r.get(c).cloned().unwrap_or(Cell::Null))?, pos)?;
        }
    }
    finish(q, p)
}

/// What a new group's bytes are charged to: called with its bytes and the partial's total after
/// it; an error refuses the group.
type Charge<'c> = dyn FnMut(usize, usize) -> Result<()> + 'c;

/// Charges against the statement's own budget, [`Query::budget`].
fn within(q: &Query) -> impl FnMut(usize, usize) -> Result<()> + '_ {
    move |_, total| {
        if total <= q.budget {
            Ok(())
        } else {
            Err(LimboError::OutOfMemory)
        }
    }
}

/// The single ungrouped accumulator vector, created and charged once per query.
fn ungrouped<'p>(
    q: &Query,
    p: &'p mut Partial,
    pos: u64,
    charge: &mut Charge<'_>,
) -> Result<&'p mut Vec<Acc>> {
    if matches!(p.groups, Groups::Empty) {
        let bytes = q.aggs.len().saturating_mul(std::mem::size_of::<Acc>());
        let total = p.bytes.checked_add(bytes).ok_or(LimboError::OutOfMemory)?;
        charge(bytes, total)?;
        p.bytes = total;
        let accs = q.aggs.iter().map(|a| Acc::new(*a)).collect();
        p.groups = Groups::Ungrouped { pos, accs };
    }
    if !matches!(p.groups, Groups::Ungrouped { .. }) {
        return group(q, p, Key(Vec::new()), pos, charge);
    }
    match &mut p.groups {
        Groups::Ungrouped { pos: at, accs } => {
            if pos < *at {
                *at = pos;
            }
            Ok(accs)
        }
        _ => Err(LimboError::InternalError(
            "column scan: ungrouped state expected".into(),
        )),
    }
}

/// The group `key`'s accumulators (its key from the row at `pos`), made and charged when new.
fn group<'p>(
    q: &Query,
    p: &'p mut Partial,
    key: Key,
    pos: u64,
    charge: &mut Charge<'_>,
) -> Result<&'p mut Vec<Acc>> {
    promote_to_generic(p);
    let Groups::Generic(map) = &mut p.groups else {
        return Err(LimboError::InternalError(
            "column scan: generic groups expected".into(),
        ));
    };
    match map.get(&key).map(|(at, _)| *at) {
        Some(at) if pos >= at => {}
        Some(_) => {
            // An earlier row's equal key: it becomes the group's key.
            if let Some((_, (_, accs))) = map.remove_entry(&key) {
                map.insert(key.clone(), (pos, accs));
            }
        }
        None => {
            let bytes = key_bytes(&key, q.aggs.len());
            let total = p.bytes.checked_add(bytes).ok_or(LimboError::OutOfMemory)?;
            charge(bytes, total)?;
            p.bytes = total;
            let accs = q.aggs.iter().map(|a| Acc::new(*a)).collect();
            map.insert(key.clone(), (pos, accs));
        }
    }
    map.get_mut(&key)
        .map(|(_, accs)| accs)
        .ok_or_else(|| LimboError::InternalError("column scan: a group just made is gone".into()))
}

fn finish(q: &Query, p: Partial) -> Result<Vec<Vec<Cell>>> {
    match p.groups {
        Groups::Empty => {
            if q.group.is_empty() {
                let mut row = Vec::with_capacity(q.aggs.len());
                for a in &q.aggs {
                    row.push(Acc::new(*a).finish()?);
                }
                Ok(vec![row])
            } else {
                Ok(Vec::new())
            }
        }
        Groups::Ungrouped { accs, .. } => {
            let mut row = Vec::with_capacity(accs.len());
            for a in &accs {
                row.push(a.finish()?);
            }
            Ok(vec![row])
        }
        Groups::IntKeys(ig) => ig.finish_rows(),
        Groups::Generic(mut map) => {
            if q.group.is_empty() && map.is_empty() {
                map.insert(
                    Key(Vec::new()),
                    (0, q.aggs.iter().map(|a| Acc::new(*a)).collect()),
                );
            }
            let mut out = Vec::with_capacity(map.len());
            for (k, (_, accs)) in map {
                let mut row = k.0;
                for a in &accs {
                    row.push(a.finish()?);
                }
                out.push(row);
            }
            Ok(out)
        }
    }
}

/// Which rows of a granule pass key bounds and filters.
enum Selection<'a> {
    /// Every row in `range` (`range.end <= g.rows`) is selected — zero mask allocation.
    Range(Range<usize>),
    /// Packed 64-bit selection bitmap over `range`: bit `off % 64` of `words[off / 64]` is 1
    /// iff row `range.start + off` is selected; trailing bits past `range.len()` are 0.
    BitMask {
        range: Range<usize>,
        words: &'a [u64],
    },
}

impl<'a> Selection<'a> {
    fn range(&self) -> Range<usize> {
        match self {
            Selection::Range(r) => r.clone(),
            Selection::BitMask { range, .. } => range.clone(),
        }
    }

    /// First selected row index within the granule (or `range.start` when empty).
    fn first_row(&self) -> usize {
        match self {
            Selection::Range(r) => r.start,
            Selection::BitMask { range, words } => {
                let bits = word_bits();
                for (wi, &w) in words.iter().enumerate() {
                    if w != 0 {
                        let tz = usize::try_from(w.trailing_zeros()).unwrap_or(0);
                        return range
                            .start
                            .saturating_add(wi.saturating_mul(bits))
                            .saturating_add(tz);
                    }
                }
                range.start
            }
        }
    }
}

struct FoldGranule<'a> {
    granule: &'a Granule,
    selection: &'a Selection<'a>,
    selected: usize,
    at: u64,
    shared_budget: Option<&'a MemoryBudget>,
}

fn fold_selected_granule(
    q: &Query,
    fg: FoldGranule<'_>,
    p: &mut Partial,
    row_slots: &mut Vec<u32>,
    charge: &mut Charge<'_>,
) -> Result<bool> {
    let FoldGranule {
        granule: g,
        selection,
        selected,
        at,
        shared_budget,
    } = fg;
    if q.group.is_empty() {
        fold_ungrouped(q, g, selection, selected, at, p, charge)
    } else if let [group_col] = q.group.as_slice() {
        let is_int_or_missing = g
            .column(*group_col)
            .is_none_or(|v| matches!(v.data, Data::Int(_)));
        if is_int_or_missing && !matches!(p.groups, Groups::Generic(_)) {
            let live_used = shared_budget.map_or(p.bytes, MemoryBudget::used);
            let remaining_budget = q.budget.saturating_sub(live_used.max(p.bytes));
            let ctx = IntFoldCtx {
                group_col: *group_col,
                selected,
                at,
                remaining_budget,
                shared_budget,
            };
            fold_int_groups(q, g, selection, ctx, p, row_slots, charge)
        } else {
            promote_to_generic(p);
            if q.in_row_order() {
                fold_in_order_generic(q, g, selection, at, p, charge)?;
            } else {
                fold_groups_generic(q, g, selection, at, p, charge)?;
            }
            Ok(false)
        }
    } else if q.in_row_order() {
        fold_in_order_generic(q, g, selection, at, p, charge)?;
        Ok(false)
    } else {
        fold_groups_generic(q, g, selection, at, p, charge)?;
        Ok(false)
    }
}

/// Output rows, scan counters, and parallel run statistics from [`Plan::run_on_cores`].
type CoreRunOutput = (Vec<Vec<Cell>>, Counts, RunStats);

/// A statement over a scan's granules, run granule range by granule range into partial states
/// that merge: the morsel executor's pipeline shape, with granules as its unit.
pub struct Plan<'a> {
    pub granules: Vec<Placed>,
    pub query: &'a Query,
}

impl Plan<'_> {
    /// How many granules it reads: the units a worker takes.
    pub fn rows(&self) -> usize {
        self.granules.len()
    }

    pub fn empty(&self) -> Partial {
        Partial::default()
    }

    /// Folds granules `range` into `p`, its groups charged to [`Query::budget`].
    pub fn run(&self, range: Range<usize>, p: &mut Partial) -> Result<()> {
        self.fold(range, p, None, &mut within(self.query))
    }

    fn fold(
        &self,
        range: Range<usize>,
        p: &mut Partial,
        shared_budget: Option<&MemoryBudget>,
        charge: &mut Charge<'_>,
    ) -> Result<()> {
        fold_granules_slice(&self.granules, self.query, range, p, shared_budget, charge)
    }

    /// Folds `later`, another partial's state, into `into`, new groups charged to
    /// [`Query::budget`]. Answers don't depend on which granules each partial ran.
    pub fn merge(&self, into: &mut Partial, later: Partial) -> Result<()> {
        self.merge_with(
            into,
            later,
            &mut within(self.query),
            &mut within(self.query),
        )
    }

    fn merge_with(
        &self,
        into: &mut Partial,
        later: Partial,
        charge: &mut Charge<'_>,
        index_charge: &mut Charge<'_>,
    ) -> Result<()> {
        merge_partials(self.query, into, later, charge, index_charge)
    }

    /// The statement's rows: each group's key columns, then its aggregates, groups in key order.
    pub fn finish(&self, p: Partial) -> Result<Vec<Vec<Cell>>> {
        finish(self.query, p)
    }

    /// Runs the statement on as many cores as the morsel executor finds pay, from its pilot's cost
    /// per granule and the machine's measured costs (`mode` off: the caller's thread alone).
    /// Dispatches through the persistent lock-free morsel worker pool (`morsel::execute_owned`).
    pub fn run_on_cores(
        &self,
        mode: ParallelMode,
        sums: crate::RealSums,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
    ) -> std::result::Result<(Vec<Vec<Cell>>, Counts, RunStats), MorselError> {
        self.run_on_cores_with_post_agg(mode, sums, costs, budget, None)
    }

    pub(crate) fn run_on_cores_with_post_agg(
        &self,
        mode: ParallelMode,
        sums: crate::RealSums,
        costs: &mut MachineCosts,
        budget: &MemoryBudget,
        post: Option<&PostAgg>,
    ) -> std::result::Result<(Vec<Vec<Cell>>, Counts, RunStats), MorselError> {
        if self.query.in_row_order() {
            return Err(MorselError::Unsupported {
                kind: "a sum in row order, which runs on one thread",
            });
        }
        if let Some(res) = self.try_run_dense_int_groupby(mode, sums, budget, post)? {
            return Ok(res);
        }
        let owned = std::sync::Arc::new(OwnedPlan {
            granules: self.granules.clone(),
            query: self.query.clone(),
        });
        let (p, stats) = morsel::execute_owned(owned, mode, costs, budget)?;
        if sums != crate::RealSums::Exact && p.has_past_exact() {
            return Err(MorselError::Unsupported {
                kind: "an average past a double's exact integers",
            });
        }
        if p.has_midway_overflow() {
            return Err(MorselError::Unsupported {
                kind: "an integer sum that may overflow midway",
            });
        }
        let counts = p.counts;
        let rows = self.finish(p).map_err(morsel_error)?;
        Ok((rows, counts, stats))
    }

    /// Unified L1D-bounded dense single-integer `GROUP BY` execution returning flat primitive
    /// `(key, agg)` pairs for PK star-join lazy Top-N probing (`cte`), avoiding per-group
    /// `Vec<Cell>` allocations.
    pub(crate) fn try_run_dense_int_single_agg_raw(
        &self,
        mode: ParallelMode,
        sums: crate::RealSums,
        budget: &MemoryBudget,
        having: &[Filter],
    ) -> std::result::Result<Option<(DenseSingleAggOut, Counts)>, MorselError> {
        let Some((out, counts, _)) =
            self.try_run_dense_int_filtered_single(mode, sums, budget, having, None)?
        else {
            return Ok(None);
        };
        Ok(Some((out, counts)))
    }

    fn try_run_dense_int_filtered_single(
        &self,
        mode: ParallelMode,
        sums: crate::RealSums,
        budget: &MemoryBudget,
        having: &[Filter],
        top_spec: Option<PairOrderSpec>,
    ) -> std::result::Result<Option<(DenseSingleAggOut, Counts, RunStats)>, MorselError> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let [group_col] = self.query.group.as_slice() else {
            return Ok(None);
        };
        let group_col = *group_col;
        let [single_agg] = self.query.aggs.as_slice() else {
            return Ok(None);
        };
        if !matches!(
            single_agg,
            Agg::Count | Agg::CountOf(_) | Agg::Sum(_) | Agg::Avg(_)
        ) {
            return Ok(None);
        }
        let Some(l1d_bytes) = crate::storage::machine_profile::MachineProfile::current()
            .ok()
            .and_then(|p| p.l1d_bytes)
            .map(std::num::NonZeroUsize::get)
        else {
            return Ok(None);
        };

        let mut min_k = i64::MAX;
        let mut max_k = i64::MIN;
        let mut active_granules = 0usize;
        let mut total_rows = 0usize;
        let mut skipped_granules = 0u64;
        for placed in &self.granules {
            let g = &placed.granule;
            if self.query.keys.excludes(&g.first, &g.last)
                || self.query.filters.iter().any(|f| f.excludes(g))
            {
                skipped_granules = skipped_granules.saturating_add(1);
                continue;
            }
            if g.rows == 0 {
                continue;
            }
            let Some(gv) = g.column(group_col) else {
                return Ok(None);
            };
            if gv.valid.is_some() || !matches!(gv.data, Data::Int(_)) {
                return Ok(None);
            }
            let Some(sum) = g.summary(group_col) else {
                return Ok(None);
            };
            let (Some(Cell::Int(lo)), Some(Cell::Int(hi))) = (&sum.min, &sum.max) else {
                return Ok(None);
            };
            min_k = min_k.min(*lo);
            max_k = max_k.max(*hi);
            match *single_agg {
                Agg::Count => {}
                Agg::CountOf(c) => {
                    if g.column(c).is_none_or(|v| v.valid.is_some()) {
                        return Ok(None);
                    }
                }
                Agg::Sum(c) | Agg::Avg(c) => {
                    let Some(v) = g.column(c) else {
                        return Ok(None);
                    };
                    if v.valid.is_some() || !matches!(v.data, Data::Real(_)) {
                        return Ok(None);
                    }
                }
                _ => return Ok(None),
            }
            active_granules = active_granules.saturating_add(1);
            total_rows = total_rows.saturating_add(g.rows);
        }
        if active_granules == 0 || min_k > max_k {
            let counts = Counts {
                skipped: skipped_granules,
                ..Counts::default()
            };
            let empty = match single_agg {
                Agg::Count | Agg::CountOf(_) => DenseSingleAggOut::IntPairs(Vec::new()),
                _ => DenseSingleAggOut::RealPairs(Vec::new()),
            };
            return Ok(Some((empty, counts, RunStats::default())));
        }
        let Some(span_u64) = max_k.abs_diff(min_k).checked_add(1) else {
            return Ok(None);
        };
        let Ok(span) = usize::try_from(span_u64) else {
            return Ok(None);
        };
        let per_slot_bytes = match single_agg {
            Agg::Count | Agg::CountOf(_) => std::mem::size_of::<u32>(),
            Agg::Sum(_) | Agg::Avg(_) => std::mem::size_of::<DenseRealSum>(),
            _ => 1,
        };
        let l1d_slots = l1d_bytes.checked_div(per_slot_bytes.max(1)).unwrap_or(1);
        if span > total_rows.max(l1d_slots) {
            return Ok(None);
        }
        let max_workers = if mode == ParallelMode::On && active_granules >= 2 {
            crate::vdbe::morsel::morsel_worker_pool()
                .map_or(1, |p| p.cores().get().min(active_granules))
        } else {
            1
        };

        // Fast path 1: single `COUNT(*)` / `COUNT(non-null)` (`group_by_having`).
        if matches!(single_agg, Agg::Count | Agg::CountOf(_))
            && total_rows <= usize::try_from(u32::MAX).unwrap_or(usize::MAX)
        {
            let Some(one_cnt_bytes) = span.checked_mul(std::mem::size_of::<u32>()) else {
                return Ok(None);
            };
            if one_cnt_bytes > self.query.budget {
                return Ok(None);
            }

            // Case 1a: L1D-resident direct fold with adaptive sparse-offset / dense per-worker
            // buffer switching at exact byte-size equality (`offsets.len() == span`).
            let direct_total = one_cnt_bytes.checked_mul(max_workers);
            if one_cnt_bytes <= l1d_bytes && direct_total.is_some_and(|t| t <= self.query.budget) {
                let total_charge = direct_total.unwrap_or(one_cnt_bytes);
                if budget.charge(total_charge).is_err() {
                    return Ok(None);
                }
                let _guard = BudgetRefund {
                    budget,
                    bytes: total_charge,
                };
                enum WorkerCountBuf {
                    Offsets(Vec<u32>),
                    Dense(Vec<u32>),
                }
                impl WorkerCountBuf {
                    #[inline]
                    fn push_offset(&mut self, off: usize, span: usize) -> bool {
                        match self {
                            Self::Dense(cnts) => {
                                if let Some(c) = cnts.get_mut(off) {
                                    *c = c.wrapping_add(1);
                                }
                                true
                            }
                            Self::Offsets(offs) => {
                                if offs.len() < span {
                                    if let Ok(o32) = u32::try_from(off) {
                                        offs.push(o32);
                                    }
                                    return true;
                                }
                                let mut dense = Vec::new();
                                if dense.try_reserve_exact(span).is_err() {
                                    return false;
                                }
                                dense.resize(span, 0u32);
                                for &prev in offs.iter() {
                                    let idx = usize::try_from(prev).unwrap_or(0);
                                    if let Some(c) = dense.get_mut(idx) {
                                        *c = c.wrapping_add(1);
                                    }
                                }
                                if let Some(c) = dense.get_mut(off) {
                                    *c = c.wrapping_add(1);
                                }
                                *self = Self::Dense(dense);
                                true
                            }
                        }
                    }
                }
                struct DirectCountWorkerOut {
                    buf: WorkerCountBuf,
                    stats: Counts,
                    fallback: bool,
                }
                struct DirectCountTask {
                    granules: Vec<Placed>,
                    keys: KeyRange,
                    filters: Vec<Filter>,
                    group_col: usize,
                    min_k: i64,
                    span: usize,
                    next: AtomicUsize,
                    outs: Vec<crate::sync::Mutex<Option<DirectCountWorkerOut>>>,
                }
                impl DirectCountTask {
                    fn work(&self, slot_idx: usize) {
                        let mut buf = WorkerCountBuf::Offsets(Vec::new());
                        let mut mask_words = Vec::new();
                        let bits = word_bits();
                        let mut stats = Counts::default();
                        loop {
                            let idx = self.next.fetch_add(1, Ordering::Relaxed);
                            let Some(placed) = self.granules.get(idx) else {
                                break;
                            };
                            let g = &placed.granule;
                            if self.keys.excludes(&g.first, &g.last)
                                || self.filters.iter().any(|f| f.excludes(g))
                            {
                                stats.skipped = stats.skipped.saturating_add(1);
                                continue;
                            }
                            let row_range = self.keys.row_range(g);
                            let r_start = row_range.start;
                            let r_end = row_range.end;
                            let range_len = row_range.len();
                            stats.granules = stats.granules.saturating_add(1);
                            stats.rows = stats
                                .rows
                                .saturating_add(u64::try_from(g.rows).unwrap_or(u64::MAX));
                            if range_len == 0 {
                                continue;
                            }
                            let Some(gs) = g.column(self.group_col).and_then(|v| v.as_i64_slice())
                            else {
                                if let Some(out) = self.outs.get(slot_idx) {
                                    *out.lock() = Some(DirectCountWorkerOut {
                                        buf: WorkerCountBuf::Offsets(Vec::new()),
                                        stats,
                                        fallback: true,
                                    });
                                }
                                return;
                            };
                            if self.filters.is_empty() {
                                stats.selected = stats
                                    .selected
                                    .saturating_add(u64::try_from(range_len).unwrap_or(u64::MAX));
                                for row_idx in r_start..r_end {
                                    let Some(&k) = gs.get(row_idx) else {
                                        continue;
                                    };
                                    let Some(off) = direct_offset(k, self.min_k, self.span) else {
                                        continue;
                                    };
                                    if !buf.push_offset(off, self.span) {
                                        return;
                                    }
                                }
                                continue;
                            }
                            let (selected, used_simd) =
                                eval_filter_mask_u64(&self.filters, g, row_range, &mut mask_words);
                            if used_simd {
                                stats.simd_granules = stats.simd_granules.saturating_add(1);
                                stats.simd_rows = stats
                                    .simd_rows
                                    .saturating_add(u64::try_from(range_len).unwrap_or(u64::MAX));
                            }
                            if selected == 0 {
                                continue;
                            }
                            stats.selected = stats
                                .selected
                                .saturating_add(u64::try_from(selected).unwrap_or(u64::MAX));
                            for (wi, &w_init) in mask_words.iter().enumerate() {
                                let mut m = w_init;
                                let base = r_start.saturating_add(wi.saturating_mul(bits));
                                while m != 0 {
                                    let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                                    m &= m.wrapping_sub(1);
                                    let row_idx = base.saturating_add(tz);
                                    if row_idx >= r_end {
                                        break;
                                    }
                                    let Some(&k) = gs.get(row_idx) else {
                                        continue;
                                    };
                                    let Some(off) = direct_offset(k, self.min_k, self.span) else {
                                        continue;
                                    };
                                    if !buf.push_offset(off, self.span) {
                                        return;
                                    }
                                }
                            }
                        }
                        if let Some(out) = self.outs.get(slot_idx) {
                            *out.lock() = Some(DirectCountWorkerOut {
                                buf,
                                stats,
                                fallback: false,
                            });
                        }
                    }
                }
                impl crate::vdbe::morsel::PoolTask for DirectCountTask {
                    fn run_worker(&self, helper_slot: usize) {
                        self.work(helper_slot.saturating_add(1));
                    }
                }
                let mut outs = Vec::new();
                outs.try_reserve_exact(max_workers)?;
                for _ in 0..max_workers {
                    outs.push(crate::sync::Mutex::new(None));
                }
                let task = Arc::new(DirectCountTask {
                    granules: self.granules.clone(),
                    keys: self.query.keys.clone(),
                    filters: self.query.filters.clone(),
                    group_col,
                    min_k,
                    span,
                    next: AtomicUsize::new(0),
                    outs,
                });
                let mut workers_used = 1usize;
                if max_workers >= 2 {
                    if let Some(pool) = crate::vdbe::morsel::morsel_worker_pool() {
                        let caller_task = Arc::clone(&task);
                        let (_, participated) =
                            pool.run_wave_with_caller(Arc::clone(&task), max_workers, move || {
                                caller_task.work(0);
                            })?;
                        workers_used = participated;
                    } else {
                        task.work(0);
                    }
                } else {
                    task.work(0);
                }
                let mut counts_stat = Counts::default();
                let mut dense_vecs: Vec<Vec<u32>> = Vec::new();
                let mut offset_vecs: Vec<Vec<u32>> = Vec::new();
                for slot_mu in &task.outs {
                    let Some(w_out) = slot_mu.lock().take() else {
                        continue;
                    };
                    if w_out.fallback {
                        return Ok(None);
                    }
                    counts_stat.granules =
                        counts_stat.granules.saturating_add(w_out.stats.granules);
                    counts_stat.skipped = counts_stat.skipped.saturating_add(w_out.stats.skipped);
                    counts_stat.rows = counts_stat.rows.saturating_add(w_out.stats.rows);
                    counts_stat.selected =
                        counts_stat.selected.saturating_add(w_out.stats.selected);
                    counts_stat.simd_granules = counts_stat
                        .simd_granules
                        .saturating_add(w_out.stats.simd_granules);
                    counts_stat.simd_rows =
                        counts_stat.simd_rows.saturating_add(w_out.stats.simd_rows);
                    match w_out.buf {
                        WorkerCountBuf::Dense(v) => dense_vecs.push(v),
                        WorkerCountBuf::Offsets(v) => {
                            if !v.is_empty() {
                                offset_vecs.push(v);
                            }
                        }
                    }
                }
                if dense_vecs.is_empty() && offset_vecs.is_empty() {
                    return Ok(Some((
                        DenseSingleAggOut::IntPairs(Vec::new()),
                        counts_stat,
                        RunStats {
                            workers: workers_used,
                            morsels: active_granules,
                            morsel_rows: 1,
                            pilot_rows: 0,
                        },
                    )));
                }
                let mut grp_counts = if let Some(first_dense) = dense_vecs.pop() {
                    first_dense
                } else {
                    let mut v = Vec::new();
                    v.try_reserve_exact(span)?;
                    v.resize(span, 0u32);
                    v
                };
                for other in dense_vecs {
                    for (d, &s) in grp_counts.iter_mut().zip(other.iter()) {
                        *d = d.wrapping_add(s);
                    }
                }
                for offs in offset_vecs {
                    for o32 in offs {
                        let idx = usize::try_from(o32).unwrap_or(0);
                        if let Some(c) = grp_counts.get_mut(idx) {
                            *c = c.wrapping_add(1);
                        }
                    }
                }
                let pairs = if let Some(spec) = top_spec {
                    let mut heap = TopNIntHeap::new(spec);
                    for (off, &c) in grp_counts.iter().enumerate() {
                        if c == 0 {
                            continue;
                        }
                        let Ok(k_off) = i64::try_from(off) else {
                            return Ok(None);
                        };
                        let Some(key) = min_k.checked_add(k_off) else {
                            return Ok(None);
                        };
                        let cv = i64::from(c);
                        if !having.is_empty() && !having_holds_int_pair(having, key, cv) {
                            continue;
                        }
                        heap.push(key, cv);
                    }
                    heap.into_pairs()
                } else {
                    let mut pairs = Vec::new();
                    for (off, &c) in grp_counts.iter().enumerate() {
                        if c == 0 {
                            continue;
                        }
                        let Ok(k_off) = i64::try_from(off) else {
                            return Ok(None);
                        };
                        let Some(key) = min_k.checked_add(k_off) else {
                            return Ok(None);
                        };
                        let cv = i64::from(c);
                        if !having.is_empty() && !having_holds_int_pair(having, key, cv) {
                            continue;
                        }
                        pairs.push((key, cv));
                    }
                    pairs
                };
                return Ok(Some((
                    DenseSingleAggOut::IntPairs(pairs),
                    counts_stat,
                    RunStats {
                        workers: workers_used,
                        morsels: active_granules,
                        morsel_rows: 1,
                        pilot_rows: 0,
                    },
                )));
            }

            // Case 1b: Past L1D — two-phase L1D radix-partitioned parallel scatter-gather with
            // inline HAVING + per-partition Top-N selection.
            if budget.charge(one_cnt_bytes).is_err() {
                return Ok(None);
            }
            let _guard = BudgetRefund {
                budget,
                bytes: one_cnt_bytes,
            };
            let parts = one_cnt_bytes
                .div_ceil(l1d_bytes.max(std::mem::size_of::<u32>()))
                .max(max_workers)
                .min(span)
                .max(1);
            let part_width = span.div_ceil(parts).max(1);

            struct RadixCountScatterOut {
                buckets: Vec<Vec<u32>>,
                stats: Counts,
                fallback: bool,
            }
            struct RadixCountScatterTask {
                granules: Vec<Placed>,
                keys: KeyRange,
                filters: Vec<Filter>,
                group_col: usize,
                min_k: i64,
                span: usize,
                parts: usize,
                part_width: usize,
                next: AtomicUsize,
                outs: Vec<crate::sync::Mutex<Option<RadixCountScatterOut>>>,
            }
            impl RadixCountScatterTask {
                fn work(&self, slot_idx: usize) {
                    let mut buckets = Vec::with_capacity(self.parts);
                    for _ in 0..self.parts {
                        buckets.push(Vec::new());
                    }
                    let mut mask_words = Vec::new();
                    let bits = word_bits();
                    let mut stats = Counts::default();
                    loop {
                        let idx = self.next.fetch_add(1, Ordering::Relaxed);
                        let Some(placed) = self.granules.get(idx) else {
                            break;
                        };
                        let g = &placed.granule;
                        if self.keys.excludes(&g.first, &g.last)
                            || self.filters.iter().any(|f| f.excludes(g))
                        {
                            stats.skipped = stats.skipped.saturating_add(1);
                            continue;
                        }
                        let row_range = self.keys.row_range(g);
                        let r_start = row_range.start;
                        let r_end = row_range.end;
                        let range_len = row_range.len();
                        stats.granules = stats.granules.saturating_add(1);
                        stats.rows = stats
                            .rows
                            .saturating_add(u64::try_from(g.rows).unwrap_or(u64::MAX));
                        if range_len == 0 {
                            continue;
                        }
                        let Some(gs) = g.column(self.group_col).and_then(|v| v.as_i64_slice())
                        else {
                            if let Some(out) = self.outs.get(slot_idx) {
                                *out.lock() = Some(RadixCountScatterOut {
                                    buckets: Vec::new(),
                                    stats,
                                    fallback: true,
                                });
                            }
                            return;
                        };
                        if self.filters.is_empty() {
                            stats.selected = stats
                                .selected
                                .saturating_add(u64::try_from(range_len).unwrap_or(u64::MAX));
                            for row_idx in r_start..r_end {
                                let Some(&k) = gs.get(row_idx) else {
                                    continue;
                                };
                                let Some(off) = direct_offset(k, self.min_k, self.span) else {
                                    continue;
                                };
                                let p = off.checked_div(self.part_width).unwrap_or(0);
                                let local_off =
                                    off.saturating_sub(p.saturating_mul(self.part_width));
                                if let (Some(buf), Ok(lo32)) =
                                    (buckets.get_mut(p), u32::try_from(local_off))
                                {
                                    buf.push(lo32);
                                }
                            }
                            continue;
                        }
                        let (selected, used_simd) =
                            eval_filter_mask_u64(&self.filters, g, row_range, &mut mask_words);
                        if used_simd {
                            stats.simd_granules = stats.simd_granules.saturating_add(1);
                            stats.simd_rows = stats
                                .simd_rows
                                .saturating_add(u64::try_from(range_len).unwrap_or(u64::MAX));
                        }
                        if selected == 0 {
                            continue;
                        }
                        stats.selected = stats
                            .selected
                            .saturating_add(u64::try_from(selected).unwrap_or(u64::MAX));
                        for (wi, &w_init) in mask_words.iter().enumerate() {
                            let mut m = w_init;
                            let base = r_start.saturating_add(wi.saturating_mul(bits));
                            while m != 0 {
                                let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                                m &= m.wrapping_sub(1);
                                let row_idx = base.saturating_add(tz);
                                if row_idx >= r_end {
                                    break;
                                }
                                let Some(&k) = gs.get(row_idx) else {
                                    continue;
                                };
                                let Some(off) = direct_offset(k, self.min_k, self.span) else {
                                    continue;
                                };
                                let p = off.checked_div(self.part_width).unwrap_or(0);
                                let local_off =
                                    off.saturating_sub(p.saturating_mul(self.part_width));
                                if let (Some(buf), Ok(lo32)) =
                                    (buckets.get_mut(p), u32::try_from(local_off))
                                {
                                    buf.push(lo32);
                                }
                            }
                        }
                    }
                    if let Some(out) = self.outs.get(slot_idx) {
                        *out.lock() = Some(RadixCountScatterOut {
                            buckets,
                            stats,
                            fallback: false,
                        });
                    }
                }
            }
            impl crate::vdbe::morsel::PoolTask for RadixCountScatterTask {
                fn run_worker(&self, helper_slot: usize) {
                    self.work(helper_slot.saturating_add(1));
                }
            }
            let mut outs = Vec::new();
            outs.try_reserve_exact(max_workers)?;
            for _ in 0..max_workers {
                outs.push(crate::sync::Mutex::new(None));
            }
            let scatter = Arc::new(RadixCountScatterTask {
                granules: self.granules.clone(),
                keys: self.query.keys.clone(),
                filters: self.query.filters.clone(),
                group_col,
                min_k,
                span,
                parts,
                part_width,
                next: AtomicUsize::new(0),
                outs,
            });
            let mut workers_used = 1usize;
            if max_workers >= 2 {
                if let Some(pool) = crate::vdbe::morsel::morsel_worker_pool() {
                    let caller_task = Arc::clone(&scatter);
                    let (_, participated) =
                        pool.run_wave_with_caller(Arc::clone(&scatter), max_workers, move || {
                            caller_task.work(0);
                        })?;
                    workers_used = participated;
                } else {
                    scatter.work(0);
                }
            } else {
                scatter.work(0);
            }
            let mut counts_stat = Counts::default();
            let mut worker_buckets: Vec<Vec<Vec<u32>>> = Vec::new();
            for slot_mu in &scatter.outs {
                let Some(w_out) = slot_mu.lock().take() else {
                    continue;
                };
                if w_out.fallback {
                    return Ok(None);
                }
                counts_stat.granules = counts_stat.granules.saturating_add(w_out.stats.granules);
                counts_stat.skipped = counts_stat.skipped.saturating_add(w_out.stats.skipped);
                counts_stat.rows = counts_stat.rows.saturating_add(w_out.stats.rows);
                counts_stat.selected = counts_stat.selected.saturating_add(w_out.stats.selected);
                counts_stat.simd_granules = counts_stat
                    .simd_granules
                    .saturating_add(w_out.stats.simd_granules);
                counts_stat.simd_rows = counts_stat.simd_rows.saturating_add(w_out.stats.simd_rows);
                worker_buckets.push(w_out.buckets);
            }
            type RadixCountPartSlot = crate::sync::Mutex<Option<Vec<(i64, i64)>>>;
            struct RadixCountFoldTask {
                worker_buckets: Vec<Vec<Vec<u32>>>,
                min_k: i64,
                span: usize,
                parts: usize,
                part_width: usize,
                having: Vec<Filter>,
                top_spec: Option<PairOrderSpec>,
                next_part: AtomicUsize,
                part_pairs: Vec<RadixCountPartSlot>,
            }
            impl RadixCountFoldTask {
                fn work(&self) {
                    loop {
                        let p = self.next_part.fetch_add(1, Ordering::Relaxed);
                        if p >= self.parts {
                            break;
                        }
                        let lo = p.saturating_mul(self.part_width);
                        let hi = lo.saturating_add(self.part_width).min(self.span);
                        let part_len = hi.saturating_sub(lo);
                        if part_len == 0 {
                            continue;
                        }
                        let mut local = Vec::new();
                        if local.try_reserve_exact(part_len).is_err() {
                            continue;
                        }
                        local.resize(part_len, 0u32);
                        for wb in &self.worker_buckets {
                            if let Some(offs) = wb.get(p) {
                                for &o32 in offs {
                                    let idx = usize::try_from(o32).unwrap_or(0);
                                    if let Some(c) = local.get_mut(idx) {
                                        *c = c.wrapping_add(1);
                                    }
                                }
                            }
                        }
                        let pairs = if let Some(spec) = self.top_spec {
                            let mut heap = TopNIntHeap::new(spec);
                            for (local_i, &c) in local.iter().enumerate() {
                                if c == 0 {
                                    continue;
                                }
                                let off = lo.saturating_add(local_i);
                                if let Ok(k_off) = i64::try_from(off) {
                                    if let Some(key) = self.min_k.checked_add(k_off) {
                                        let cv = i64::from(c);
                                        if self.having.is_empty()
                                            || having_holds_int_pair(&self.having, key, cv)
                                        {
                                            heap.push(key, cv);
                                        }
                                    }
                                }
                            }
                            heap.into_pairs()
                        } else {
                            let mut pairs = Vec::new();
                            for (local_i, &c) in local.iter().enumerate() {
                                if c == 0 {
                                    continue;
                                }
                                let off = lo.saturating_add(local_i);
                                if let Ok(k_off) = i64::try_from(off) {
                                    if let Some(key) = self.min_k.checked_add(k_off) {
                                        let cv = i64::from(c);
                                        if self.having.is_empty()
                                            || having_holds_int_pair(&self.having, key, cv)
                                        {
                                            pairs.push((key, cv));
                                        }
                                    }
                                }
                            }
                            pairs
                        };
                        if let Some(slot) = self.part_pairs.get(p) {
                            *slot.lock() = Some(pairs);
                        }
                    }
                }
            }
            impl crate::vdbe::morsel::PoolTask for RadixCountFoldTask {
                fn run_worker(&self, _helper_slot: usize) {
                    self.work();
                }
            }
            let mut part_pairs = Vec::new();
            part_pairs.try_reserve_exact(parts)?;
            for _ in 0..parts {
                part_pairs.push(crate::sync::Mutex::new(None));
            }
            let fold = Arc::new(RadixCountFoldTask {
                worker_buckets,
                min_k,
                span,
                parts,
                part_width,
                having: having.to_vec(),
                top_spec,
                next_part: AtomicUsize::new(0),
                part_pairs,
            });
            let fold_workers = max_workers.min(parts);
            if fold_workers >= 2 {
                if let Some(pool) = crate::vdbe::morsel::morsel_worker_pool() {
                    let caller_fold = Arc::clone(&fold);
                    let _ =
                        pool.run_wave_with_caller(Arc::clone(&fold), fold_workers, move || {
                            caller_fold.work();
                        })?;
                } else {
                    fold.work();
                }
            } else {
                fold.work();
            }
            let pairs = if let Some(spec) = top_spec {
                let mut heap = TopNIntHeap::new(spec);
                for slot in &fold.part_pairs {
                    if let Some(part) = slot.lock().take() {
                        for (k, v) in part {
                            heap.push(k, v);
                        }
                    }
                }
                heap.into_pairs()
            } else {
                let mut pairs = Vec::new();
                for slot in &fold.part_pairs {
                    if let Some(part) = slot.lock().take() {
                        pairs.extend(part);
                    }
                }
                pairs
            };
            return Ok(Some((
                DenseSingleAggOut::IntPairs(pairs),
                counts_stat,
                RunStats {
                    workers: workers_used,
                    morsels: active_granules,
                    morsel_rows: 1,
                    pilot_rows: 0,
                },
            )));
        }

        // Fast path 2: single `SUM(real)` or `AVG(real)` (`cte`).
        // Wave 1 collects ONE flat `Vec<(u32, f64)>` per worker (zero bucket-division / zero
        // `workers * parts` Vec storm). Then branches on exact byte volume:
        // - `total_pairs * size_of::<(u32, f64)>() <= one_sum_bytes`: LSB 8-bit radix sort +
        //   single linear fold with ONE stack `DenseRealSum` (zero 640 KiB table zeroing, zero
        //   2nd pool wave!).
        // - Otherwise: two-phase L1D radix-partitioned parallel fold.
        if let Agg::Sum(val_col) | Agg::Avg(val_col) = *single_agg {
            let is_avg = matches!(single_agg, Agg::Avg(_));
            let Some(one_sum_bytes) = span.checked_mul(std::mem::size_of::<DenseRealSum>()) else {
                return Ok(None);
            };
            if one_sum_bytes > self.query.budget || budget.charge(one_sum_bytes).is_err() {
                return Ok(None);
            }
            let _guard = BudgetRefund {
                budget,
                bytes: one_sum_bytes,
            };

            struct FlatSumScanOut {
                pairs: Vec<(u32, f64)>,
                stats: Counts,
                fallback: bool,
            }
            struct FlatSumScanTask {
                granules: Vec<Placed>,
                keys: KeyRange,
                filters: Vec<Filter>,
                group_col: usize,
                val_col: usize,
                min_k: i64,
                span: usize,
                next: AtomicUsize,
                outs: Vec<crate::sync::Mutex<Option<FlatSumScanOut>>>,
            }
            impl FlatSumScanTask {
                fn work(&self, slot_idx: usize) {
                    let mut pairs = Vec::new();
                    let mut mask_words = Vec::new();
                    let bits = word_bits();
                    let mut stats = Counts::default();
                    loop {
                        let idx = self.next.fetch_add(1, Ordering::Relaxed);
                        let Some(placed) = self.granules.get(idx) else {
                            break;
                        };
                        let g = &placed.granule;
                        if self.keys.excludes(&g.first, &g.last)
                            || self.filters.iter().any(|f| f.excludes(g))
                        {
                            stats.skipped = stats.skipped.saturating_add(1);
                            continue;
                        }
                        let row_range = self.keys.row_range(g);
                        let r_start = row_range.start;
                        let r_end = row_range.end;
                        let range_len = row_range.len();
                        stats.granules = stats.granules.saturating_add(1);
                        stats.rows = stats
                            .rows
                            .saturating_add(u64::try_from(g.rows).unwrap_or(u64::MAX));
                        if range_len == 0 {
                            continue;
                        }
                        let (Some(gs), Some(vs)) = (
                            g.column(self.group_col).and_then(|v| v.as_i64_slice()),
                            g.column(self.val_col).and_then(|v| v.as_f64_slice()),
                        ) else {
                            if let Some(out) = self.outs.get(slot_idx) {
                                *out.lock() = Some(FlatSumScanOut {
                                    pairs: Vec::new(),
                                    stats,
                                    fallback: true,
                                });
                            }
                            return;
                        };
                        if self.filters.is_empty() {
                            stats.selected = stats
                                .selected
                                .saturating_add(u64::try_from(range_len).unwrap_or(u64::MAX));
                            for row_idx in r_start..r_end {
                                let (Some(&k), Some(&v)) = (gs.get(row_idx), vs.get(row_idx))
                                else {
                                    continue;
                                };
                                let Some(off) = direct_offset(k, self.min_k, self.span) else {
                                    continue;
                                };
                                if let Ok(o32) = u32::try_from(off) {
                                    pairs.push((o32, v));
                                }
                            }
                            continue;
                        }
                        let (selected, used_simd) =
                            eval_filter_mask_u64(&self.filters, g, row_range, &mut mask_words);
                        if used_simd {
                            stats.simd_granules = stats.simd_granules.saturating_add(1);
                            stats.simd_rows = stats
                                .simd_rows
                                .saturating_add(u64::try_from(range_len).unwrap_or(u64::MAX));
                        }
                        if selected == 0 {
                            continue;
                        }
                        stats.selected = stats
                            .selected
                            .saturating_add(u64::try_from(selected).unwrap_or(u64::MAX));
                        for (wi, &w_init) in mask_words.iter().enumerate() {
                            let mut m = w_init;
                            let base = r_start.saturating_add(wi.saturating_mul(bits));
                            while m != 0 {
                                let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                                m &= m.wrapping_sub(1);
                                let row_idx = base.saturating_add(tz);
                                if row_idx >= r_end {
                                    break;
                                }
                                let (Some(&k), Some(&v)) = (gs.get(row_idx), vs.get(row_idx))
                                else {
                                    continue;
                                };
                                let Some(off) = direct_offset(k, self.min_k, self.span) else {
                                    continue;
                                };
                                if let Ok(o32) = u32::try_from(off) {
                                    pairs.push((o32, v));
                                }
                            }
                        }
                    }
                    if let Some(out) = self.outs.get(slot_idx) {
                        *out.lock() = Some(FlatSumScanOut {
                            pairs,
                            stats,
                            fallback: false,
                        });
                    }
                }
            }
            impl crate::vdbe::morsel::PoolTask for FlatSumScanTask {
                fn run_worker(&self, helper_slot: usize) {
                    self.work(helper_slot.saturating_add(1));
                }
            }
            let mut outs = Vec::new();
            outs.try_reserve_exact(max_workers)?;
            for _ in 0..max_workers {
                outs.push(crate::sync::Mutex::new(None));
            }
            let scan_task = Arc::new(FlatSumScanTask {
                granules: self.granules.clone(),
                keys: self.query.keys.clone(),
                filters: self.query.filters.clone(),
                group_col,
                val_col,
                min_k,
                span,
                next: AtomicUsize::new(0),
                outs,
            });
            let mut workers_used = 1usize;
            if max_workers >= 2 {
                if let Some(pool) = crate::vdbe::morsel::morsel_worker_pool() {
                    let caller_task = Arc::clone(&scan_task);
                    let (_, participated) = pool.run_wave_with_caller(
                        Arc::clone(&scan_task),
                        max_workers,
                        move || {
                            caller_task.work(0);
                        },
                    )?;
                    workers_used = participated;
                } else {
                    scan_task.work(0);
                }
            } else {
                scan_task.work(0);
            }
            let mut counts_stat = Counts::default();
            let mut worker_pairs: Vec<Vec<(u32, f64)>> = Vec::new();
            let mut total_pairs = 0usize;
            for slot_mu in &scan_task.outs {
                let Some(w_out) = slot_mu.lock().take() else {
                    continue;
                };
                if w_out.fallback {
                    return Ok(None);
                }
                counts_stat.granules = counts_stat.granules.saturating_add(w_out.stats.granules);
                counts_stat.skipped = counts_stat.skipped.saturating_add(w_out.stats.skipped);
                counts_stat.rows = counts_stat.rows.saturating_add(w_out.stats.rows);
                counts_stat.selected = counts_stat.selected.saturating_add(w_out.stats.selected);
                counts_stat.simd_granules = counts_stat
                    .simd_granules
                    .saturating_add(w_out.stats.simd_granules);
                counts_stat.simd_rows = counts_stat.simd_rows.saturating_add(w_out.stats.simd_rows);
                if !w_out.pairs.is_empty() {
                    total_pairs = total_pairs.saturating_add(w_out.pairs.len());
                    worker_pairs.push(w_out.pairs);
                }
            }
            if total_pairs == 0 {
                return Ok(Some((
                    DenseSingleAggOut::RealPairs(Vec::new()),
                    counts_stat,
                    RunStats {
                        workers: workers_used,
                        morsels: active_granules,
                        morsel_rows: 1,
                        pilot_rows: 0,
                    },
                )));
            }

            // Compact radix-sort-and-fold when surviving `(u32, f64)` pairs occupy less than the
            // dense `DenseRealSum` table (`total_pairs * 16 <= span * 32`): avoids zeroing `span`
            // accumulators and avoids launching a second thread-pool wave.
            let pair_bytes = total_pairs.saturating_mul(std::mem::size_of::<(u32, f64)>());
            if pair_bytes <= one_sum_bytes
                && span <= usize::try_from(u32::MAX).unwrap_or(usize::MAX)
            {
                let mut all_pairs: Vec<(u32, f64)> = Vec::new();
                all_pairs.try_reserve_exact(total_pairs)?;
                for wp in worker_pairs {
                    all_pairs.extend_from_slice(&wp);
                }
                radix_sort_u32_f64(&mut all_pairs, span)?;
                let mut out_pairs = Vec::new();
                let mut top_heap = top_spec.map(TopNRealHeap::new);
                let mut i = 0usize;
                while i < all_pairs.len() {
                    let Some(&(cur_off, first_v)) = all_pairs.get(i) else {
                        break;
                    };
                    let mut acc = DenseRealSum::default();
                    acc.add(first_v)?;
                    i = i.saturating_add(1);
                    while let Some(&(next_off, next_v)) = all_pairs.get(i) {
                        if next_off != cur_off {
                            break;
                        }
                        acc.add(next_v)?;
                        i = i.saturating_add(1);
                    }
                    if is_avg
                        && sums != crate::RealSums::Exact
                        && u128::from(acc.count) >= crate::vdbe::morsel::DOUBLE_EXACT
                    {
                        return Err(MorselError::Unsupported {
                            kind: "an average past a double's exact integers",
                        });
                    }
                    if let Some(key) = min_k.checked_add(i64::from(cur_off)) {
                        let total = acc.finish_total()?;
                        let val = if is_avg {
                            total / acc.count as f64
                        } else {
                            total
                        };
                        if !having.is_empty() && !having_holds_real_pair(having, key, val) {
                            continue;
                        }
                        if let Some(heap) = top_heap.as_mut() {
                            heap.push(key, val);
                        } else {
                            out_pairs.push((key, val));
                        }
                    }
                }
                let final_pairs = if let Some(heap) = top_heap {
                    heap.into_pairs()
                } else {
                    out_pairs
                };
                return Ok(Some((
                    DenseSingleAggOut::RealPairs(final_pairs),
                    counts_stat,
                    RunStats {
                        workers: workers_used,
                        morsels: active_granules,
                        morsel_rows: 1,
                        pilot_rows: 0,
                    },
                )));
            }

            // High-volume path: partition surviving pairs into `parts` L1D-sized ranges and fold
            // in parallel.
            let parts = one_sum_bytes
                .div_ceil(l1d_bytes.max(std::mem::size_of::<DenseRealSum>()))
                .max(max_workers)
                .min(span)
                .max(1);
            let part_width = span.div_ceil(parts).max(1);
            let mut part_buckets: Vec<Vec<(u32, f64)>> = Vec::new();
            part_buckets.try_reserve_exact(parts)?;
            for _ in 0..parts {
                part_buckets.push(Vec::new());
            }
            for wp in worker_pairs {
                for (o32, v) in wp {
                    let off = usize::try_from(o32).unwrap_or(0);
                    let p = off.checked_div(part_width).unwrap_or(0);
                    let local_off = off.saturating_sub(p.saturating_mul(part_width));
                    if let (Some(buf), Ok(lo32)) =
                        (part_buckets.get_mut(p), u32::try_from(local_off))
                    {
                        buf.push((lo32, v));
                    }
                }
            }
            type RadixSumPartSlot =
                crate::sync::Mutex<Option<std::result::Result<Vec<(i64, f64)>, MorselError>>>;
            struct RadixSumFoldTask {
                part_buckets: Vec<Vec<(u32, f64)>>,
                min_k: i64,
                span: usize,
                parts: usize,
                part_width: usize,
                is_avg: bool,
                sums: crate::RealSums,
                having: Vec<Filter>,
                top_spec: Option<PairOrderSpec>,
                next_part: AtomicUsize,
                part_rows: Vec<RadixSumPartSlot>,
            }
            impl RadixSumFoldTask {
                fn work(&self) {
                    loop {
                        let p = self.next_part.fetch_add(1, Ordering::Relaxed);
                        if p >= self.parts {
                            break;
                        }
                        let res = self.fold_part(p);
                        if let Some(slot) = self.part_rows.get(p) {
                            *slot.lock() = Some(res);
                        }
                    }
                }
                fn fold_part(&self, p: usize) -> std::result::Result<Vec<(i64, f64)>, MorselError> {
                    let lo = p.saturating_mul(self.part_width);
                    let hi = lo.saturating_add(self.part_width).min(self.span);
                    let part_len = hi.saturating_sub(lo);
                    if part_len == 0 {
                        return Ok(Vec::new());
                    }
                    let mut grp_sums = Vec::new();
                    grp_sums.try_reserve_exact(part_len)?;
                    grp_sums.resize_with(part_len, DenseRealSum::default);
                    if let Some(pairs) = self.part_buckets.get(p) {
                        for &(o32, v) in pairs {
                            let idx = usize::try_from(o32).unwrap_or(0);
                            if let Some(s) = grp_sums.get_mut(idx) {
                                s.add(v)?;
                            }
                        }
                    }
                    let mut out = Vec::new();
                    let mut top_heap = self.top_spec.map(TopNRealHeap::new);
                    for (local_i, s) in grp_sums.iter().enumerate() {
                        if s.count == 0 {
                            continue;
                        }
                        if self.is_avg
                            && self.sums != crate::RealSums::Exact
                            && u128::from(s.count) >= crate::vdbe::morsel::DOUBLE_EXACT
                        {
                            return Err(MorselError::Unsupported {
                                kind: "an average past a double's exact integers",
                            });
                        }
                        let off = lo.saturating_add(local_i);
                        if let Ok(k_off) = i64::try_from(off) {
                            if let Some(key) = self.min_k.checked_add(k_off) {
                                let total = s.finish_total()?;
                                let val = if self.is_avg {
                                    total / s.count as f64
                                } else {
                                    total
                                };
                                if !self.having.is_empty()
                                    && !having_holds_real_pair(&self.having, key, val)
                                {
                                    continue;
                                }
                                if let Some(heap) = top_heap.as_mut() {
                                    heap.push(key, val);
                                } else {
                                    out.push((key, val));
                                }
                            }
                        }
                    }
                    Ok(if let Some(heap) = top_heap {
                        heap.into_pairs()
                    } else {
                        out
                    })
                }
            }
            impl crate::vdbe::morsel::PoolTask for RadixSumFoldTask {
                fn run_worker(&self, _helper_slot: usize) {
                    self.work();
                }
            }
            let mut part_rows = Vec::new();
            part_rows.try_reserve_exact(parts)?;
            for _ in 0..parts {
                part_rows.push(crate::sync::Mutex::new(None));
            }
            let fold = Arc::new(RadixSumFoldTask {
                part_buckets,
                min_k,
                span,
                parts,
                part_width,
                is_avg,
                sums,
                having: having.to_vec(),
                top_spec,
                next_part: AtomicUsize::new(0),
                part_rows,
            });
            let fold_workers = max_workers.min(parts);
            if fold_workers >= 2 {
                if let Some(pool) = crate::vdbe::morsel::morsel_worker_pool() {
                    let caller_fold = Arc::clone(&fold);
                    let _ =
                        pool.run_wave_with_caller(Arc::clone(&fold), fold_workers, move || {
                            caller_fold.work();
                        })?;
                } else {
                    fold.work();
                }
            } else {
                fold.work();
            }
            let pairs = if let Some(spec) = top_spec {
                let mut heap = TopNRealHeap::new(spec);
                for slot in &fold.part_rows {
                    if let Some(res) = slot.lock().take() {
                        for (k, v) in res? {
                            heap.push(k, v);
                        }
                    }
                }
                heap.into_pairs()
            } else {
                let mut pairs = Vec::new();
                for slot in &fold.part_rows {
                    if let Some(res) = slot.lock().take() {
                        pairs.extend(res?);
                    }
                }
                pairs
            };
            return Ok(Some((
                DenseSingleAggOut::RealPairs(pairs),
                counts_stat,
                RunStats {
                    workers: workers_used,
                    morsels: active_granules,
                    morsel_rows: 1,
                    pilot_rows: 0,
                },
            )));
        }
        Ok(None)
    }

    /// Unified L1D-bounded dense single-integer `GROUP BY` execution for non-row-order queries
    /// (`RealSums::Exact` or order-independent aggregates):
    /// - Single-aggregate queries (`group_by_having`, `cte`) run through
    ///   [`Self::try_run_dense_int_filtered_single`] with adaptive sparse/dense buffers, LSB radix
    ///   sort, and inline `HAVING` + Top-N evaluation.
    /// - Unfiltered low-cardinality queries (`table_group_by`) pre-allocate one flat L1D array per
    ///   worker and fold `(group, agg...)` in a single fused pass (zero `alloc_slot`/`realloc`).
    fn try_run_dense_int_groupby(
        &self,
        mode: ParallelMode,
        sums: crate::RealSums,
        budget: &MemoryBudget,
        post: Option<&PostAgg>,
    ) -> std::result::Result<Option<CoreRunOutput>, MorselError> {
        use std::sync::atomic::{AtomicUsize, Ordering};

        if self.query.aggs.len() == 1 {
            let having = post.map_or(&[][..], |p| p.having.as_slice());
            let top_spec = PairOrderSpec::from_post(post);
            if let Some((out, counts, stats)) =
                self.try_run_dense_int_filtered_single(mode, sums, budget, having, top_spec)?
            {
                let rows = match out {
                    DenseSingleAggOut::IntPairs(pairs) => {
                        let mut rows = Vec::new();
                        rows.try_reserve_exact(pairs.len())?;
                        for (k, v) in pairs {
                            rows.push(vec![Cell::Int(k), Cell::Int(v)]);
                        }
                        rows
                    }
                    DenseSingleAggOut::RealPairs(pairs) => {
                        let mut rows = Vec::new();
                        rows.try_reserve_exact(pairs.len())?;
                        for (k, v) in pairs {
                            rows.push(vec![Cell::Int(k), Cell::Real(v)]);
                        }
                        rows
                    }
                };
                return Ok(Some((rows, counts, stats)));
            }
            return Ok(None);
        }

        let [group_col] = self.query.group.as_slice() else {
            return Ok(None);
        };
        let group_col = *group_col;
        if self.query.aggs.is_empty() {
            return Ok(None);
        }
        for &a in &self.query.aggs {
            if !matches!(
                a,
                Agg::Count
                    | Agg::CountOf(_)
                    | Agg::Sum(_)
                    | Agg::Avg(_)
                    | Agg::Min(_)
                    | Agg::Max(_)
            ) {
                return Ok(None);
            }
        }
        let Some(l1d_bytes) = crate::storage::machine_profile::MachineProfile::current()
            .ok()
            .and_then(|p| p.l1d_bytes)
            .map(std::num::NonZeroUsize::get)
        else {
            return Ok(None);
        };

        let mut min_k = i64::MAX;
        let mut max_k = i64::MIN;
        let mut active_granules = 0usize;
        let mut total_rows = 0usize;
        let mut skipped_granules = 0u64;
        for placed in &self.granules {
            let g = &placed.granule;
            if self.query.keys.excludes(&g.first, &g.last)
                || self.query.filters.iter().any(|f| f.excludes(g))
            {
                skipped_granules = skipped_granules.saturating_add(1);
                continue;
            }
            if g.rows == 0 {
                continue;
            }
            let Some(gv) = g.column(group_col) else {
                return Ok(None);
            };
            if gv.valid.is_some() || !matches!(gv.data, Data::Int(_)) {
                return Ok(None);
            }
            let Some(sum) = g.summary(group_col) else {
                return Ok(None);
            };
            let (Some(Cell::Int(lo)), Some(Cell::Int(hi))) = (&sum.min, &sum.max) else {
                return Ok(None);
            };
            min_k = min_k.min(*lo);
            max_k = max_k.max(*hi);
            for &a in &self.query.aggs {
                match a {
                    Agg::Count => {}
                    Agg::CountOf(c) => {
                        if g.column(c).is_none_or(|v| v.valid.is_some()) {
                            return Ok(None);
                        }
                    }
                    Agg::Sum(c) | Agg::Avg(c) => {
                        let Some(v) = g.column(c) else {
                            return Ok(None);
                        };
                        if v.valid.is_some() || !matches!(v.data, Data::Real(_)) {
                            return Ok(None);
                        }
                    }
                    Agg::Min(c) | Agg::Max(c) => {
                        let Some(v) = g.column(c) else {
                            return Ok(None);
                        };
                        if v.valid.is_some() || !matches!(v.data, Data::Int(_)) {
                            return Ok(None);
                        }
                    }
                    _ => return Ok(None),
                }
            }
            active_granules = active_granules.saturating_add(1);
            total_rows = total_rows.saturating_add(g.rows);
        }
        if active_granules == 0 || min_k > max_k {
            let counts = Counts {
                skipped: skipped_granules,
                ..Counts::default()
            };
            return Ok(Some((Vec::new(), counts, RunStats::default())));
        }
        let Some(span_u64) = max_k.abs_diff(min_k).checked_add(1) else {
            return Ok(None);
        };
        let Ok(span) = usize::try_from(span_u64) else {
            return Ok(None);
        };

        let per_slot_bytes = self.query.aggs.iter().fold(1usize, |acc, &a| {
            let add = match a {
                Agg::Count | Agg::CountOf(_) => std::mem::size_of::<u32>(),
                Agg::Sum(_) | Agg::Avg(_) => std::mem::size_of::<DenseRealSum>(),
                Agg::Min(_) | Agg::Max(_) => std::mem::size_of::<Option<i64>>(),
                _ => 0,
            };
            acc.saturating_add(add)
        });
        // Reject extreme sparse spans (e.g. two keys `[0, 10_000_000]` in a small table) while
        // admitting arbitrary dense domains past L1D via L1D radix-partitioned scatter-gather.
        let l1d_slots = l1d_bytes.checked_div(per_slot_bytes.max(1)).unwrap_or(1);
        if span > total_rows.max(l1d_slots) {
            return Ok(None);
        }
        let max_workers = if mode == ParallelMode::On && active_granules >= 2 {
            crate::vdbe::morsel::morsel_worker_pool()
                .map_or(1, |p| p.cores().get().min(active_granules))
        } else {
            1
        };

        if !self.query.filters.is_empty() {
            return Ok(None);
        }

        // Branch B: Unfiltered L1D-resident single-int GROUP BY (`table_group_by`:
        // `[Count, Avg(real), Max(int)]`). Uses a compact 40-byte `CountAvgMaxSlot` with inline
        // zero-alloc Knuth TwoSum `DenseRealAcc` (4 KiB for 100 groups vs 57.6 KiB for a wide
        // superaccumulator, keeping the entire table hot in L1D with bit-exact Shewchuk fallback).
        let [Agg::Count, Agg::Avg(avg_col), Agg::Max(max_col)] = self.query.aggs.as_slice() else {
            return Ok(None);
        };
        let avg_col = *avg_col;
        let max_col = *max_col;

        #[derive(Clone)]
        struct CountAvgMaxSlot {
            count: u64,
            max: i64,
            sum: DenseRealAcc,
        }
        impl CountAvgMaxSlot {
            fn empty() -> Self {
                Self {
                    count: 0,
                    max: i64::MIN,
                    sum: DenseRealAcc::default(),
                }
            }
        }

        let slot_bytes = std::mem::size_of::<CountAvgMaxSlot>();
        let Some(per_worker_bytes) = span.checked_mul(slot_bytes) else {
            return Ok(None);
        };
        if per_worker_bytes > l1d_bytes {
            return Ok(None);
        }
        let Some(total_bytes) = per_worker_bytes.checked_mul(max_workers) else {
            return Ok(None);
        };
        if total_bytes > self.query.budget || budget.charge(total_bytes).is_err() {
            return Ok(None);
        }
        let _guard = BudgetRefund {
            budget,
            bytes: total_bytes,
        };

        struct WorkerDenseOut {
            slots: Vec<CountAvgMaxSlot>,
            counts: Counts,
            fallback: bool,
        }
        struct DenseUnfilteredTask {
            granules: Vec<Placed>,
            keys: KeyRange,
            group_col: usize,
            avg_col: usize,
            max_col: usize,
            min_k: i64,
            span: usize,
            next: AtomicUsize,
            outs: Vec<crate::sync::Mutex<Option<std::result::Result<WorkerDenseOut, MorselError>>>>,
        }
        impl DenseUnfilteredTask {
            fn work(&self, slot_idx: usize) {
                let res = self.run_worker_local();
                if let Some(out) = self.outs.get(slot_idx) {
                    *out.lock() = Some(res);
                }
            }

            fn run_worker_local(&self) -> std::result::Result<WorkerDenseOut, MorselError> {
                let mut slots = Vec::new();
                slots.try_reserve_exact(self.span)?;
                slots.resize_with(self.span, CountAvgMaxSlot::empty);
                let mut counts = Counts::default();
                let span_u64 = u64::try_from(self.span).unwrap_or(0);
                loop {
                    let idx = self.next.fetch_add(1, Ordering::Relaxed);
                    let Some(placed) = self.granules.get(idx) else {
                        break;
                    };
                    let g = &placed.granule;
                    if self.keys.excludes(&g.first, &g.last) {
                        counts.skipped = counts.skipped.saturating_add(1);
                        continue;
                    }
                    let range = self.keys.row_range(g);
                    if range.is_empty() {
                        continue;
                    }
                    counts.granules = counts.granules.saturating_add(1);
                    let r_len = range.len();
                    counts.rows = counts
                        .rows
                        .saturating_add(u64::try_from(g.rows).unwrap_or(u64::MAX));
                    counts.selected = counts
                        .selected
                        .saturating_add(u64::try_from(r_len).unwrap_or(u64::MAX));
                    let (Some(gs_all), Some(ps_all), Some(qs_all)) = (
                        g.column(self.group_col).and_then(|v| v.as_i64_slice()),
                        g.column(self.avg_col).and_then(|v| v.as_f64_slice()),
                        g.column(self.max_col).and_then(|v| v.as_i64_slice()),
                    ) else {
                        return Ok(WorkerDenseOut {
                            slots,
                            counts,
                            fallback: true,
                        });
                    };
                    let (Some(gs), Some(ps), Some(qs)) = (
                        gs_all.get(range.clone()),
                        ps_all.get(range.clone()),
                        qs_all.get(range),
                    ) else {
                        return Ok(WorkerDenseOut {
                            slots,
                            counts,
                            fallback: true,
                        });
                    };
                    for ((&k, &p), &q) in gs.iter().zip(ps).zip(qs) {
                        let diff = k.wrapping_sub(self.min_k).cast_unsigned();
                        if diff >= span_u64 {
                            return Ok(WorkerDenseOut {
                                slots,
                                counts,
                                fallback: true,
                            });
                        }
                        let Ok(s_idx) = usize::try_from(diff) else {
                            return Ok(WorkerDenseOut {
                                slots,
                                counts,
                                fallback: true,
                            });
                        };
                        if let Some(entry) = slots.get_mut(s_idx) {
                            entry.count = entry
                                .count
                                .checked_add(1)
                                .ok_or(MorselError::IntegerOverflow)?;
                            entry.sum.add(p)?;
                            if q > entry.max {
                                entry.max = q;
                            }
                        }
                    }
                }
                Ok(WorkerDenseOut {
                    slots,
                    counts,
                    fallback: false,
                })
            }
        }
        impl crate::vdbe::morsel::PoolTask for DenseUnfilteredTask {
            fn run_worker(&self, helper_slot: usize) {
                self.work(helper_slot.saturating_add(1));
            }
        }

        let mut outs = Vec::new();
        outs.try_reserve_exact(max_workers)?;
        for _ in 0..max_workers {
            outs.push(crate::sync::Mutex::new(None));
        }
        let task = Arc::new(DenseUnfilteredTask {
            granules: self.granules.clone(),
            keys: self.query.keys.clone(),
            group_col,
            avg_col,
            max_col,
            min_k,
            span,
            next: AtomicUsize::new(0),
            outs,
        });
        let mut workers_used = 1usize;
        if max_workers >= 2 {
            if let Some(pool) = crate::vdbe::morsel::morsel_worker_pool() {
                let caller_task = Arc::clone(&task);
                let (_, participated) =
                    pool.run_wave_with_caller(Arc::clone(&task), max_workers, move || {
                        caller_task.work(0);
                    })?;
                workers_used = participated;
            } else {
                task.work(0);
            }
        } else {
            task.work(0);
        }

        let mut merged: Option<Vec<CountAvgMaxSlot>> = None;
        let mut total_counts = Counts::default();
        for slot_mu in &task.outs {
            let Some(res) = slot_mu.lock().take() else {
                continue;
            };
            let w_out = res?;
            if w_out.fallback {
                return Ok(None);
            }
            total_counts.granules = total_counts.granules.saturating_add(w_out.counts.granules);
            total_counts.skipped = total_counts.skipped.saturating_add(w_out.counts.skipped);
            total_counts.rows = total_counts.rows.saturating_add(w_out.counts.rows);
            total_counts.selected = total_counts.selected.saturating_add(w_out.counts.selected);
            match &mut merged {
                None => merged = Some(w_out.slots),
                Some(dst_slots) => {
                    for (dst, src) in dst_slots.iter_mut().zip(w_out.slots) {
                        if src.count == 0 {
                            continue;
                        }
                        if dst.count == 0 || src.max > dst.max {
                            dst.max = src.max;
                        }
                        dst.count = dst
                            .count
                            .checked_add(src.count)
                            .ok_or(MorselError::IntegerOverflow)?;
                        dst.sum.merge_owned(src.sum)?;
                    }
                }
            }
        }

        let merged = merged.unwrap_or_default();
        let mut rows = Vec::new();
        for (off, entry) in merged.iter().enumerate() {
            if entry.count == 0 {
                continue;
            }
            if sums != crate::RealSums::Exact
                && u128::from(entry.count) >= crate::vdbe::morsel::DOUBLE_EXACT
            {
                return Err(MorselError::Unsupported {
                    kind: "an average past a double's exact integers",
                });
            }
            let Ok(k_off) = i64::try_from(off) else {
                return Ok(None);
            };
            let Some(key) = min_k.checked_add(k_off) else {
                return Ok(None);
            };
            let c_i64 = i64::try_from(entry.count).map_err(|_| MorselError::IntegerOverflow)?;
            let avg_val = entry.sum.finish_total()? / entry.count as f64;
            rows.push(vec![
                Cell::Int(key),
                Cell::Int(c_i64),
                Cell::Real(avg_val),
                Cell::Int(entry.max),
            ]);
        }
        Ok(Some((
            rows,
            total_counts,
            RunStats {
                workers: workers_used,
                morsels: active_granules,
                morsel_rows: 1,
                pilot_rows: 0,
            },
        )))
    }

    /// Runs every granule on the caller's thread: the serial degree.
    pub fn run_all(&self) -> Result<(Vec<Vec<Cell>>, Counts)> {
        let mut p = self.empty();
        self.run(0..self.rows(), &mut p)?;
        let counts = p.counts;
        Ok((self.finish(p)?, counts))
    }

    /// Runs a row-order (`RealSums::Serial`) query while exploiting multi-core parallelism without
    /// altering per-group summation order:
    /// - Filtered queries evaluate filters in parallel across granules and fold surviving rows in
    ///   exact ascending granule/row order.
    /// - Unfiltered dense single-integer `GROUP BY` queries partition the key domain into disjoint
    ///   contiguous ranges across workers, so each worker scans all granules in exact ascending row
    ///   order for its own groups (bit-for-bit identical KBN sums, zero merge).
    pub fn run_in_row_order(&self, mode: ParallelMode) -> Result<(Vec<Vec<Cell>>, Counts)> {
        if mode != ParallelMode::On || self.granules.len() < 2 {
            return self.run_all();
        }
        let Some(pool) = crate::vdbe::morsel::morsel_worker_pool() else {
            return self.run_all();
        };
        let cores = pool.cores().get();
        if cores < 2 {
            return self.run_all();
        }
        if !self.query.filters.is_empty() {
            return self.run_in_row_order_filtered_parallel(pool, cores);
        }
        if let Some(res) = self.try_run_in_row_order_key_partitioned(pool, cores)? {
            return Ok(res);
        }
        self.run_all()
    }

    fn run_in_row_order_filtered_parallel(
        &self,
        pool: &crate::vdbe::morsel::MorselWorkerPool,
        cores: usize,
    ) -> Result<(Vec<Vec<Cell>>, Counts)> {
        use std::sync::atomic::{AtomicUsize, Ordering};
        struct FilterSlot {
            skipped: bool,
            rows: usize,
            range: Range<usize>,
            selected: usize,
            used_simd: bool,
            words: Vec<u64>,
        }
        struct FilterTask {
            granules: Vec<Placed>,
            keys: KeyRange,
            filters: Vec<Filter>,
            next: AtomicUsize,
            out: Vec<crate::sync::Mutex<Option<FilterSlot>>>,
        }
        impl FilterTask {
            fn work(&self) {
                loop {
                    let idx = self.next.fetch_add(1, Ordering::Relaxed);
                    let Some(placed) = self.granules.get(idx) else {
                        break;
                    };
                    let g = &*placed.granule;
                    if self.keys.excludes(&g.first, &g.last)
                        || self.filters.iter().any(|f| f.excludes(g))
                    {
                        if let Some(slot) = self.out.get(idx) {
                            *slot.lock() = Some(FilterSlot {
                                skipped: true,
                                rows: 0,
                                range: 0..0,
                                selected: 0,
                                used_simd: false,
                                words: Vec::new(),
                            });
                        }
                        continue;
                    }
                    let row_range = self.keys.row_range(g);
                    if row_range.is_empty() {
                        if let Some(slot) = self.out.get(idx) {
                            *slot.lock() = Some(FilterSlot {
                                skipped: false,
                                rows: g.rows,
                                range: row_range,
                                selected: 0,
                                used_simd: false,
                                words: Vec::new(),
                            });
                        }
                        continue;
                    }
                    let mut words = Vec::new();
                    let (selected, used_simd) =
                        eval_filter_mask_u64(&self.filters, g, row_range.clone(), &mut words);
                    if selected == 0 {
                        words.clear();
                    }
                    if let Some(slot) = self.out.get(idx) {
                        *slot.lock() = Some(FilterSlot {
                            skipped: false,
                            rows: g.rows,
                            range: row_range,
                            selected,
                            used_simd,
                            words,
                        });
                    }
                }
            }
        }
        impl crate::vdbe::morsel::PoolTask for FilterTask {
            fn run_worker(&self, _helper_slot: usize) {
                self.work();
            }
        }

        let n = self.granules.len();
        let mut out_slots = Vec::new();
        out_slots
            .try_reserve_exact(n)
            .map_err(|_| LimboError::OutOfMemory)?;
        for _ in 0..n {
            out_slots.push(crate::sync::Mutex::new(None));
        }
        let task = Arc::new(FilterTask {
            granules: self.granules.clone(),
            keys: self.query.keys.clone(),
            filters: self.query.filters.clone(),
            next: AtomicUsize::new(0),
            out: out_slots,
        });
        let workers = cores.min(n);
        let task_caller = Arc::clone(&task);
        let _ = pool
            .run_wave_with_caller(Arc::clone(&task), workers, move || {
                task_caller.work();
            })
            .map_err(|e| LimboError::InternalError(format!("column scan parallel filter: {e}")))?;

        let mut p = self.empty();
        let mut row_slots = Vec::new();
        let mut charge = within(self.query);
        for (idx, placed) in self.granules.iter().enumerate() {
            let Some(slot) = task.out.get(idx).and_then(|m| m.lock().take()) else {
                continue;
            };
            if slot.skipped {
                p.counts.skipped = p.counts.skipped.saturating_add(1);
                continue;
            }
            p.counts.granules = p.counts.granules.saturating_add(1);
            p.counts.rows = p
                .counts
                .rows
                .saturating_add(u64::try_from(slot.rows).unwrap_or(u64::MAX));
            p.counts.selected = p
                .counts
                .selected
                .saturating_add(u64::try_from(slot.selected).unwrap_or(u64::MAX));
            let range_len = slot.range.len();
            let fold_simd = if slot.selected == 0 {
                false
            } else {
                let selection = Selection::BitMask {
                    range: slot.range,
                    words: &slot.words,
                };
                let at = u64::try_from(placed.at).unwrap_or(u64::MAX);
                fold_selected_granule(
                    self.query,
                    FoldGranule {
                        granule: &placed.granule,
                        selection: &selection,
                        selected: slot.selected,
                        at,
                        shared_budget: None,
                    },
                    &mut p,
                    &mut row_slots,
                    &mut charge,
                )?
            };
            if slot.used_simd || fold_simd {
                p.counts.simd_granules = p.counts.simd_granules.saturating_add(1);
                p.counts.simd_rows = p
                    .counts
                    .simd_rows
                    .saturating_add(u64::try_from(range_len).unwrap_or(u64::MAX));
            }
        }
        let counts = p.counts;
        Ok((self.finish(p)?, counts))
    }

    fn try_run_in_row_order_key_partitioned(
        &self,
        pool: &crate::vdbe::morsel::MorselWorkerPool,
        cores: usize,
    ) -> Result<Option<(Vec<Vec<Cell>>, Counts)>> {
        if !self.query.keys.is_full() || self.query.group.len() != 1 {
            return Ok(None);
        }
        let Some(&group_col) = self.query.group.first() else {
            return Ok(None);
        };
        // Require simple column aggregates (no CASE expressions) so each worker runs a single
        // direct pass over its disjoint key range `[lo_w, hi_w]`.
        if self.query.aggs.iter().any(|a| {
            matches!(
                a,
                Agg::SumCase(_) | Agg::SumCaseInOrder(_) | Agg::Sum(_) | Agg::Avg(_)
            )
        }) {
            return Ok(None);
        }
        let mut min_k = i64::MAX;
        let mut max_k = i64::MIN;
        let mut total_rows = 0usize;
        for placed in &self.granules {
            let g = &placed.granule;
            if g.rows == 0 {
                continue;
            }
            let Some(vec) = g.column(group_col) else {
                return Ok(None);
            };
            if vec.valid.is_some() || !matches!(vec.data, Data::Int(_)) {
                return Ok(None);
            }
            let Some(sum) = g.summary(group_col) else {
                return Ok(None);
            };
            let (Some(Cell::Int(lo)), Some(Cell::Int(hi))) = (&sum.min, &sum.max) else {
                return Ok(None);
            };
            min_k = min_k.min(*lo);
            max_k = max_k.max(*hi);
            total_rows = total_rows.saturating_add(g.rows);
            for &agg in &self.query.aggs {
                if let Some(c) = agg.col() {
                    let Some(av) = g.column(c) else {
                        return Ok(None);
                    };
                    if av.valid.is_some() || !matches!(av.data, Data::Int(_) | Data::Real(_)) {
                        return Ok(None);
                    }
                }
            }
        }
        if total_rows == 0 || min_k > max_k {
            return Ok(None);
        }
        let Some(span_u64) = max_k.abs_diff(min_k).checked_add(1) else {
            return Ok(None);
        };
        let Ok(span) = usize::try_from(span_u64) else {
            return Ok(None);
        };
        let Some(l1d_bytes) = crate::storage::machine_profile::MachineProfile::current()
            .ok()
            .and_then(|p| p.l1d_bytes)
            .map(std::num::NonZeroUsize::get)
        else {
            return Ok(None);
        };
        let table_bytes = span.saturating_mul(std::mem::size_of::<u32>());
        let est_group_bytes = int_group_bytes(self.query.aggs.len()).saturating_mul(span);
        if span < 2
            || table_bytes > l1d_bytes
            || est_group_bytes > self.query.budget
            || total_rows < span.saturating_mul(cores)
        {
            return Ok(None);
        }

        let workers = cores.min(span);
        let mut ranges: Vec<(i64, usize)> = Vec::with_capacity(workers);
        let base_w = span.checked_div(workers).unwrap_or(1);
        let rem_w = span.checked_rem(workers).unwrap_or(0);
        let mut cursor = 0usize;
        for w in 0..workers {
            let width = base_w.saturating_add(usize::from(w < rem_w));
            let Some(lo_off) = i64::try_from(cursor).ok() else {
                return Ok(None);
            };
            let Some(lo) = min_k.checked_add(lo_off) else {
                return Ok(None);
            };
            ranges.push((lo, width));
            cursor = cursor.saturating_add(width);
        }

        #[derive(Clone)]
        enum PartAcc {
            Count(Vec<u64>),
            SumInOrder(Vec<KbnSum>),
            AvgInOrder(Vec<KbnAvg>),
            MinInt(Vec<Option<i64>>),
            MaxInt(Vec<Option<i64>>),
            MinReal(Vec<Option<f64>>),
            MaxReal(Vec<Option<f64>>),
        }

        type KeyPartRows = Vec<Vec<Cell>>;
        type KeyPartSlot = crate::sync::Mutex<Option<Result<KeyPartRows>>>;

        struct KeyPartTask {
            granules: Vec<Placed>,
            group_col: usize,
            aggs: Vec<Agg>,
            agg_is_real: Vec<bool>,
            ranges: Vec<(i64, usize)>,
            out: Vec<KeyPartSlot>,
        }

        impl KeyPartTask {
            fn run_slice(&self, part_idx: usize) {
                let Some(&(lo, width)) = self.ranges.get(part_idx) else {
                    return;
                };
                let res = self.eval_range(lo, width);
                if let Some(slot) = self.out.get(part_idx) {
                    *slot.lock() = Some(res);
                }
            }

            fn eval_range(&self, lo: i64, width: usize) -> Result<Vec<Vec<Cell>>> {
                let width_u64 = u64::try_from(width).unwrap_or(0);
                let mut present = vec![false; width];
                let mut accs: Vec<PartAcc> = Vec::with_capacity(self.aggs.len());
                for (&agg, &is_real) in self.aggs.iter().zip(&self.agg_is_real) {
                    accs.push(match agg {
                        Agg::Count | Agg::CountOf(_) => PartAcc::Count(vec![0u64; width]),
                        Agg::SumInOrder(_) => PartAcc::SumInOrder(vec![KbnSum::new(); width]),
                        Agg::AvgInOrder(_) => PartAcc::AvgInOrder(vec![KbnAvg::new(); width]),
                        Agg::Min(_) => {
                            if is_real {
                                PartAcc::MinReal(vec![None; width])
                            } else {
                                PartAcc::MinInt(vec![None; width])
                            }
                        }
                        Agg::Max(_) => {
                            if is_real {
                                PartAcc::MaxReal(vec![None; width])
                            } else {
                                PartAcc::MaxInt(vec![None; width])
                            }
                        }
                        _ => {
                            return Err(LimboError::InternalError(
                                "unexpected aggregate in key-partitioned scan".into(),
                            ));
                        }
                    });
                }

                // Specialized fused single-pass fast path for `[Count, AvgInOrder(real), Max(int)]`
                // (avoids materializing `matched_rows` and scanning it 3 separate times).
                if let (
                    [Agg::Count, Agg::AvgInOrder(avg_col), Agg::Max(max_col)],
                    [PartAcc::Count(counts), PartAcc::AvgInOrder(avgs), PartAcc::MaxInt(maxs)],
                ) = (self.aggs.as_slice(), accs.as_mut_slice())
                {
                    let mut fast_done = true;
                    for placed in &self.granules {
                        let g = &placed.granule;
                        let (Some(gs), Some(ps), Some(qs)) = (
                            g.column(self.group_col).and_then(|v| v.as_i64_slice()),
                            g.column(*avg_col).and_then(|v| v.as_f64_slice()),
                            g.column(*max_col).and_then(|v| v.as_i64_slice()),
                        ) else {
                            fast_done = false;
                            break;
                        };
                        let n = gs.len().min(ps.len()).min(qs.len());
                        for off in 0..n {
                            let Some(&k) = gs.get(off) else {
                                break;
                            };
                            let diff = k.wrapping_sub(lo).cast_unsigned();
                            if diff < width_u64 {
                                if let Ok(slot) = usize::try_from(diff) {
                                    if let Some(flag) = present.get_mut(slot) {
                                        *flag = true;
                                    }
                                    if let Some(c) = counts.get_mut(slot) {
                                        *c = c.checked_add(1).ok_or_else(overflow)?;
                                    }
                                    if let (Some(&p), Some(a)) = (ps.get(off), avgs.get_mut(slot)) {
                                        a.step_real(p)?;
                                    }
                                    if let (Some(&q), Some(m)) = (qs.get(off), maxs.get_mut(slot)) {
                                        if m.is_none_or(|cur| q > cur) {
                                            *m = Some(q);
                                        }
                                    }
                                }
                            }
                        }
                    }
                    if fast_done {
                        let mut rows = Vec::new();
                        for slot in 0..width {
                            if !present.get(slot).copied().unwrap_or(false) {
                                continue;
                            }
                            let Some(k_off) = i64::try_from(slot).ok() else {
                                continue;
                            };
                            let Some(key) = lo.checked_add(k_off) else {
                                continue;
                            };
                            let c_cell = Cell::Int(
                                i64::try_from(counts.get(slot).copied().unwrap_or(0))
                                    .map_err(|_| overflow())?,
                            );
                            let a_cell = match avgs.get(slot) {
                                Some(a) => a.finish()?,
                                None => Cell::Null,
                            };
                            let m_cell = maxs
                                .get(slot)
                                .copied()
                                .flatten()
                                .map_or(Cell::Null, Cell::Int);
                            rows.push(vec![Cell::Int(key), c_cell, a_cell, m_cell]);
                        }
                        return Ok(rows);
                    }
                    present.fill(false);
                    counts.fill(0);
                    avgs.fill_with(KbnAvg::new);
                    maxs.fill(None);
                }

                // General fallback over arbitrary combinations of `accs`.
                let mut matched_rows: Vec<(usize, usize)> = Vec::new();
                for placed in &self.granules {
                    let g = &placed.granule;
                    let Some(gs) = g.column(self.group_col).and_then(|v| v.as_i64_slice()) else {
                        continue;
                    };
                    matched_rows.clear();
                    for (off, &k) in gs.iter().enumerate() {
                        let diff = k.wrapping_sub(lo).cast_unsigned();
                        if diff < width_u64 {
                            if let Ok(slot) = usize::try_from(diff) {
                                if let Some(flag) = present.get_mut(slot) {
                                    *flag = true;
                                }
                                matched_rows.push((off, slot));
                            }
                        }
                    }
                    if matched_rows.is_empty() {
                        continue;
                    }
                    for (j, &agg) in self.aggs.iter().enumerate() {
                        let Some(acc) = accs.get_mut(j) else {
                            continue;
                        };
                        match acc {
                            PartAcc::Count(counts) => {
                                for &(_, slot) in &matched_rows {
                                    if let Some(c) = counts.get_mut(slot) {
                                        *c = c.checked_add(1).ok_or_else(overflow)?;
                                    }
                                }
                            }
                            PartAcc::SumInOrder(sums) => {
                                let Some(c) = agg.col() else {
                                    continue;
                                };
                                let Some(v) = g.column(c) else {
                                    continue;
                                };
                                match &v.data {
                                    Data::Real(xs) => {
                                        for &(off, slot) in &matched_rows {
                                            if let (Some(&x), Some(s)) =
                                                (xs.get(off), sums.get_mut(slot))
                                            {
                                                s.step_real(x)?;
                                            }
                                        }
                                    }
                                    Data::Int(xs) => {
                                        for &(off, slot) in &matched_rows {
                                            if let (Some(&x), Some(s)) =
                                                (xs.get(off), sums.get_mut(slot))
                                            {
                                                s.step_int(x)?;
                                            }
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            PartAcc::AvgInOrder(avgs) => {
                                let Some(c) = agg.col() else {
                                    continue;
                                };
                                let Some(v) = g.column(c) else {
                                    continue;
                                };
                                match &v.data {
                                    Data::Real(xs) => {
                                        for &(off, slot) in &matched_rows {
                                            if let (Some(&x), Some(a)) =
                                                (xs.get(off), avgs.get_mut(slot))
                                            {
                                                a.step_real(x)?;
                                            }
                                        }
                                    }
                                    Data::Int(xs) => {
                                        for &(off, slot) in &matched_rows {
                                            if let (Some(&x), Some(a)) =
                                                (xs.get(off), avgs.get_mut(slot))
                                            {
                                                a.step_int(x)?;
                                            }
                                        }
                                    }
                                    _ => {}
                                }
                            }
                            PartAcc::MinInt(mins) => {
                                let Some(c) = agg.col() else {
                                    continue;
                                };
                                if let Some(xs) = g.column(c).and_then(|v| v.as_i64_slice()) {
                                    for &(off, slot) in &matched_rows {
                                        if let (Some(&x), Some(m)) =
                                            (xs.get(off), mins.get_mut(slot))
                                        {
                                            if m.is_none_or(|cur| x < cur) {
                                                *m = Some(x);
                                            }
                                        }
                                    }
                                }
                            }
                            PartAcc::MaxInt(maxs) => {
                                let Some(c) = agg.col() else {
                                    continue;
                                };
                                if let Some(xs) = g.column(c).and_then(|v| v.as_i64_slice()) {
                                    for &(off, slot) in &matched_rows {
                                        if let (Some(&x), Some(m)) =
                                            (xs.get(off), maxs.get_mut(slot))
                                        {
                                            if m.is_none_or(|cur| x > cur) {
                                                *m = Some(x);
                                            }
                                        }
                                    }
                                }
                            }
                            PartAcc::MinReal(mins) => {
                                let Some(c) = agg.col() else {
                                    continue;
                                };
                                if let Some(xs) = g.column(c).and_then(|v| v.as_f64_slice()) {
                                    for &(off, slot) in &matched_rows {
                                        if let (Some(&x), Some(m)) =
                                            (xs.get(off), mins.get_mut(slot))
                                        {
                                            if m.is_none_or(|cur| {
                                                order(&Cell::Real(x), &Cell::Real(cur)).is_lt()
                                            }) {
                                                *m = Some(x);
                                            }
                                        }
                                    }
                                }
                            }
                            PartAcc::MaxReal(maxs) => {
                                let Some(c) = agg.col() else {
                                    continue;
                                };
                                if let Some(xs) = g.column(c).and_then(|v| v.as_f64_slice()) {
                                    for &(off, slot) in &matched_rows {
                                        if let (Some(&x), Some(m)) =
                                            (xs.get(off), maxs.get_mut(slot))
                                        {
                                            if m.is_none_or(|cur| {
                                                order(&Cell::Real(x), &Cell::Real(cur)).is_gt()
                                            }) {
                                                *m = Some(x);
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }

                let mut rows = Vec::new();
                for slot in 0..width {
                    if !present.get(slot).copied().unwrap_or(false) {
                        continue;
                    }
                    let Some(k_off) = i64::try_from(slot).ok() else {
                        continue;
                    };
                    let Some(key) = lo.checked_add(k_off) else {
                        continue;
                    };
                    let mut row = Vec::with_capacity(self.aggs.len().saturating_add(1));
                    row.push(Cell::Int(key));
                    for acc in &accs {
                        let cell = match acc {
                            PartAcc::Count(counts) => Cell::Int(
                                i64::try_from(counts.get(slot).copied().unwrap_or(0))
                                    .map_err(|_| overflow())?,
                            ),
                            PartAcc::SumInOrder(sums) => match sums.get(slot) {
                                Some(s) => s.finish()?,
                                None => Cell::Null,
                            },
                            PartAcc::AvgInOrder(avgs) => match avgs.get(slot) {
                                Some(a) => a.finish()?,
                                None => Cell::Null,
                            },
                            PartAcc::MinInt(mins) => mins
                                .get(slot)
                                .copied()
                                .flatten()
                                .map_or(Cell::Null, Cell::Int),
                            PartAcc::MaxInt(maxs) => maxs
                                .get(slot)
                                .copied()
                                .flatten()
                                .map_or(Cell::Null, Cell::Int),
                            PartAcc::MinReal(mins) => mins
                                .get(slot)
                                .copied()
                                .flatten()
                                .map_or(Cell::Null, Cell::Real),
                            PartAcc::MaxReal(maxs) => maxs
                                .get(slot)
                                .copied()
                                .flatten()
                                .map_or(Cell::Null, Cell::Real),
                        };
                        row.push(cell);
                    }
                    rows.push(row);
                }
                Ok(rows)
            }
        }

        impl crate::vdbe::morsel::PoolTask for KeyPartTask {
            fn run_worker(&self, helper_slot: usize) {
                self.run_slice(helper_slot.saturating_add(1));
            }
        }

        // Verify consistent homogeneous type across granules for each Min/Max column.
        let mut agg_is_real = Vec::with_capacity(self.query.aggs.len());
        for &agg in &self.query.aggs {
            if let Agg::Min(c) | Agg::Max(c) = agg {
                let mut seen_int = false;
                let mut seen_real = false;
                for placed in &self.granules {
                    if placed.granule.rows == 0 {
                        continue;
                    }
                    match placed.granule.column(c).map(|v| &v.data) {
                        Some(Data::Int(_)) => seen_int = true,
                        Some(Data::Real(_)) => seen_real = true,
                        _ => return Ok(None),
                    }
                }
                if seen_int && seen_real {
                    return Ok(None);
                }
                agg_is_real.push(seen_real);
            } else {
                agg_is_real.push(false);
            }
        }

        let mut out_slots = Vec::with_capacity(workers);
        for _ in 0..workers {
            out_slots.push(crate::sync::Mutex::new(None));
        }
        let task = Arc::new(KeyPartTask {
            granules: self.granules.clone(),
            group_col,
            aggs: self.query.aggs.clone(),
            agg_is_real,
            ranges,
            out: out_slots,
        });
        let task_caller = Arc::clone(&task);
        let (_, participated) = pool
            .run_wave_with_caller(Arc::clone(&task), workers, move || {
                task_caller.run_slice(0);
            })
            .map_err(|e| LimboError::InternalError(format!("column scan key-partitioned: {e}")))?;
        // Complete any unclaimed partition if fewer helpers entered (e.g. under concurrent pool load).
        for part_idx in participated..workers {
            task.run_slice(part_idx);
        }
        let mut all_rows = Vec::with_capacity(span);
        for slot in &task.out {
            let Some(res) = slot.lock().take() else {
                return Ok(None);
            };
            all_rows.extend(res?);
        }
        let rows_u64 = u64::try_from(total_rows).unwrap_or(u64::MAX);
        let granules_u64 = u64::try_from(self.granules.len()).unwrap_or(u64::MAX);
        let counts = Counts {
            granules: granules_u64,
            rows: rows_u64,
            selected: rows_u64,
            skipped: 0,
            simd_granules: granules_u64,
            simd_rows: rows_u64,
            ..Counts::default()
        };
        Ok(Some((all_rows, counts)))
    }
}

/// The morsel executor's pipeline (`vdbe/morsel.rs`): granules are the unit its workers take,
/// and the statement's memory budget it shares among them is what new groups are charged to.
impl Pipeline for Plan<'_> {
    type Partial = Partial;

    fn rows(&self) -> usize {
        self.granules.len()
    }

    fn empty(&self) -> Partial {
        Partial::default()
    }

    fn run(
        &self,
        rows: Range<usize>,
        partial: &mut Partial,
        budget: &MemoryBudget,
    ) -> std::result::Result<(), MorselError> {
        let mut refused = None;
        let done = self.fold(rows, partial, Some(budget), &mut |bytes, _| {
            refused = None;
            budget.charge(bytes).map_err(|e| {
                refused = Some(e);
                LimboError::OutOfMemory
            })
        });
        morsel_result(done, refused)
    }

    fn merge(
        &self,
        into: &mut Partial,
        from: Partial,
        budget: &MemoryBudget,
    ) -> std::result::Result<(), MorselError> {
        let mut refused = None;
        let mut index_charge = |bytes: usize, _: usize| {
            refused = None;
            budget.charge(bytes).map_err(|e| {
                refused = Some(e);
                LimboError::OutOfMemory
            })
        };
        // A group's bytes were charged by the worker that made it; any newly allocated hash index
        // created by Direct -> Hash promotion during merge is charged to the statement budget.
        let done = self.merge_with(into, from, &mut |_, _| Ok(()), &mut index_charge);
        morsel_result(done, refused)
    }
}

/// Owned `'static` counterpart of [`Plan`] dispatched on the persistent lock-free morsel worker
/// pool via [`morsel::execute_owned`].
struct OwnedPlan {
    granules: Vec<Placed>,
    query: Query,
}

impl Pipeline for OwnedPlan {
    type Partial = Partial;

    fn rows(&self) -> usize {
        self.granules.len()
    }

    fn empty(&self) -> Partial {
        Partial::default()
    }

    fn run(
        &self,
        rows: Range<usize>,
        partial: &mut Partial,
        budget: &MemoryBudget,
    ) -> std::result::Result<(), MorselError> {
        let mut refused = None;
        let done = fold_granules_slice(
            &self.granules,
            &self.query,
            rows,
            partial,
            Some(budget),
            &mut |bytes, _| {
                refused = None;
                budget.charge(bytes).map_err(|e| {
                    refused = Some(e);
                    LimboError::OutOfMemory
                })
            },
        );
        morsel_result(done, refused)
    }

    fn merge(
        &self,
        into: &mut Partial,
        from: Partial,
        budget: &MemoryBudget,
    ) -> std::result::Result<(), MorselError> {
        let mut refused = None;
        let mut index_charge = |bytes: usize, _: usize| {
            refused = None;
            budget.charge(bytes).map_err(|e| {
                refused = Some(e);
                LimboError::OutOfMemory
            })
        };
        let done = merge_partials(
            &self.query,
            into,
            from,
            &mut |_, _| Ok(()),
            &mut index_charge,
        );
        morsel_result(done, refused)
    }

    fn refund(&self, partial: Partial, budget: &MemoryBudget) {
        budget.release(partial.bytes);
    }
}

fn fold_granules_slice(
    granules_all: &[Placed],
    q: &Query,
    range: Range<usize>,
    p: &mut Partial,
    shared_budget: Option<&MemoryBudget>,
    charge: &mut Charge<'_>,
) -> Result<()> {
    let range_start = range.start;
    let range_end = range.end;
    let Some(granules) = granules_all.get(range) else {
        return Err(LimboError::InternalError(
            "column scan: a granule range past the scan".into(),
        ));
    };
    if p.contiguous_end.is_some_and(|end| end != range_start) {
        p.clear_in_order();
    }
    p.contiguous_end = Some(range_end);
    let granules = if q.keys.is_full() || granules.is_empty() {
        granules
    } else {
        let g_lo = granules.partition_point(|pl| q.keys.below_lo(&pl.granule.last));
        let tail = granules.get(g_lo..).unwrap_or(&[]);
        let g_hi = tail.partition_point(|pl| !q.keys.above_hi(&pl.granule.first));
        let skipped = g_lo.saturating_add(tail.len().saturating_sub(g_hi));
        p.counts.skipped = p
            .counts
            .skipped
            .saturating_add(u64::try_from(skipped).unwrap_or(u64::MAX));
        tail.get(..g_hi).unwrap_or(&[])
    };
    let mut mask_words: Vec<u64> = Vec::new();
    let mut row_slots = Vec::new();
    for placed in granules {
        let g = &*placed.granule;
        if q.keys.excludes(&g.first, &g.last) || q.filters.iter().any(|f| f.excludes(g)) {
            p.counts.skipped = p.counts.skipped.saturating_add(1);
            continue;
        }
        p.counts.granules = p.counts.granules.saturating_add(1);
        p.counts.rows = p
            .counts
            .rows
            .saturating_add(u64::try_from(g.rows).unwrap_or(u64::MAX));
        let row_range = q.keys.row_range(g);
        if row_range.is_empty() {
            continue;
        }
        let range_len = row_range.len();
        let (selection, selected, filter_simd) = if q.filters.is_empty() {
            (Selection::Range(row_range), range_len, false)
        } else {
            let (n, used_simd) =
                eval_filter_mask_u64(&q.filters, g, row_range.clone(), &mut mask_words);
            (
                Selection::BitMask {
                    range: row_range,
                    words: &mask_words,
                },
                n,
                used_simd,
            )
        };
        p.counts.selected = p
            .counts
            .selected
            .saturating_add(u64::try_from(selected).unwrap_or(u64::MAX));
        let fold_simd = if selected == 0 {
            false
        } else {
            let at = u64::try_from(placed.at).unwrap_or(u64::MAX);
            fold_selected_granule(
                q,
                FoldGranule {
                    granule: g,
                    selection: &selection,
                    selected,
                    at,
                    shared_budget,
                },
                p,
                &mut row_slots,
                charge,
            )?
        };
        if filter_simd || fold_simd {
            p.counts.simd_granules = p.counts.simd_granules.saturating_add(1);
            p.counts.simd_rows = p
                .counts
                .simd_rows
                .saturating_add(u64::try_from(range_len).unwrap_or(u64::MAX));
        }
    }
    Ok(())
}

fn merge_partials(
    q: &Query,
    into: &mut Partial,
    later: Partial,
    charge: &mut Charge<'_>,
    index_charge: &mut Charge<'_>,
) -> Result<()> {
    into.counts.merge(&later.counts);
    if matches!(later.groups, Groups::Empty) {
        return Ok(());
    }
    if matches!(into.groups, Groups::Empty) {
        if later.bytes > 0 {
            let total = into
                .bytes
                .checked_add(later.bytes)
                .ok_or(LimboError::OutOfMemory)?;
            charge(later.bytes, total)?;
            into.bytes = total;
        }
        into.groups = later.groups;
        return Ok(());
    }
    match (&mut into.groups, later.groups) {
        (
            Groups::Ungrouped {
                pos: dst_pos,
                accs: dst_accs,
            },
            Groups::Ungrouped {
                pos: src_pos,
                accs: src_accs,
            },
        ) => {
            if src_pos < *dst_pos {
                *dst_pos = src_pos;
            }
            for (a, b) in dst_accs.iter_mut().zip(&src_accs) {
                a.merge(b)?;
            }
            Ok(())
        }
        (Groups::IntKeys(dst), Groups::IntKeys(src)) => {
            let p_bytes = &mut into.bytes;
            if let IntIndex::Direct { min, slots, .. } = &dst.index {
                let min = *min;
                let len = slots.len();
                if src
                    .keys
                    .iter()
                    .flatten()
                    .any(|&k| direct_offset(k, min, len).is_none())
                {
                    dst.promote_index_to_hash(p_bytes, index_charge)?;
                }
            }
            for (src_slot, (key_opt, pos)) in src.keys.iter().zip(&src.positions).enumerate() {
                let dst_slot_u32 = match *key_opt {
                    None => dst.get_or_insert_null(*pos, q, p_bytes, charge)?,
                    Some(k) => dst.get_or_insert_int(k, *pos, q, p_bytes, charge)?,
                };
                let dst_slot = usize::try_from(dst_slot_u32).map_err(|_| {
                    LimboError::InternalError("column scan: slot index overflow".into())
                })?;
                for (dst_col, src_col) in dst.acc_cols.iter_mut().zip(&src.acc_cols) {
                    dst_col.merge_slot(dst_slot, src_col, src_slot)?;
                }
            }
            Ok(())
        }
        (_, other) => {
            promote_to_generic(into);
            let mut later_map = BTreeMap::new();
            match other {
                Groups::Empty => {}
                Groups::Ungrouped { pos, accs } => {
                    later_map.insert(Key(Vec::new()), (pos, accs));
                }
                Groups::IntKeys(ig) => {
                    ig.into_btree(&mut later_map);
                }
                Groups::Generic(m) => {
                    later_map = m;
                }
            }
            for (k, (pos, accs)) in later_map {
                let mine = group(q, into, k, pos, charge)?;
                for (a, b) in mine.iter_mut().zip(&accs) {
                    a.merge(b)?;
                }
            }
            Ok(())
        }
    }
}

/// A scan's error as the executor's: the budget's own refusal when it refused, an integer past
/// its type as such, an allocation refusal as `Alloc`, and a granule range past the scan as an
/// overflow of it.
fn morsel_result(
    done: Result<()>,
    refused: Option<MorselError>,
) -> std::result::Result<(), MorselError> {
    match (done, refused) {
        (Ok(()), _) => Ok(()),
        (Err(LimboError::OutOfMemory), Some(e)) => Err(e),
        (Err(e), _) => Err(morsel_error(e)),
    }
}

fn morsel_error(e: LimboError) -> MorselError {
    match e {
        LimboError::IntegerOverflow => MorselError::IntegerOverflow,
        LimboError::OutOfMemory => MorselError::Alloc,
        _ => MorselError::Overflow {
            what: "a column scan's granule range",
        },
    }
}

#[derive(Clone, Copy)]
struct IntFoldCtx<'a> {
    group_col: usize,
    selected: usize,
    at: u64,
    remaining_budget: usize,
    shared_budget: Option<&'a MemoryBudget>,
}

/// IEEE 754-2019 table 3.5 (`emax = 1023`): `2^1021`, matching `ExactSum::CARRY_UNIT` so
/// TwoSum intermediate sums stay strictly below `2^1023 < f64::MAX`.
const EXACT_CARRY_UNIT: f64 = f64::from_bits(0x7FC0_0000_0000_0000);

/// Checks via `i128` prefix bounds whether summing at most `max_n` integers in `[lo, hi]`
/// starting from `cur` in ANY order stays strictly inside `[i64::MIN, i64::MAX]` for every
/// prefix, lane accumulator, and positive/negative partial sum.
#[inline]
fn safe_int_bounds(cur: i64, lo: i64, hi: i64, max_n: usize) -> bool {
    if lo > hi {
        return false;
    }
    let Ok(n128) = i128::try_from(max_n) else {
        return false;
    };
    let hi_pos = i128::from(hi.max(0));
    let lo_neg = i128::from(lo.min(0));
    let Some(max_pos) = hi_pos.checked_mul(n128) else {
        return false;
    };
    let Some(min_neg) = lo_neg.checked_mul(n128) else {
        return false;
    };
    let cur128 = i128::from(cur);
    let Some(max_reach) = cur128.checked_add(max_pos) else {
        return false;
    };
    let Some(min_reach) = cur128.checked_add(min_neg) else {
        return false;
    };
    max_pos <= i128::from(i64::MAX)
        && min_neg >= i128::from(i64::MIN)
        && max_reach <= i128::from(i64::MAX)
        && min_reach >= i128::from(i64::MIN)
}

/// 8-wide lane-unrolled `i64` sum (8 independent wrapping accumulator lanes structured for
/// compiler auto-vectorization without `unsafe`).
/// Caller must have proven via [`safe_int_bounds`] that no partial sum overflows `i64`.
#[inline]
fn simd_sum_i64_slice(xs: &[i64]) -> i64 {
    let mut a = [0i64; 8];
    let (chunks, rem) = xs.as_chunks::<8>();
    for &[x0, x1, x2, x3, x4, x5, x6, x7] in chunks {
        let [a0, a1, a2, a3, a4, a5, a6, a7] = &mut a;
        *a0 = a0.wrapping_add(x0);
        *a1 = a1.wrapping_add(x1);
        *a2 = a2.wrapping_add(x2);
        *a3 = a3.wrapping_add(x3);
        *a4 = a4.wrapping_add(x4);
        *a5 = a5.wrapping_add(x5);
        *a6 = a6.wrapping_add(x6);
        *a7 = a7.wrapping_add(x7);
    }
    let mut total = 0i64;
    for lane in a {
        total = total.wrapping_add(lane);
    }
    for &x in rem {
        total = total.wrapping_add(x);
    }
    total
}

/// 8-wide lane-unrolled `(sum_all, sum_positive)` for mixed-sign `i64` slices.
/// Caller must have proven via [`safe_int_bounds`] that neither overflows `i64`.
#[inline]
fn simd_sum_and_pos_i64_slice(xs: &[i64]) -> (i64, i64) {
    let mut s = [0i64; 8];
    let mut p = [0i64; 8];
    let (chunks, rem) = xs.as_chunks::<8>();
    for &[x0, x1, x2, x3, x4, x5, x6, x7] in chunks {
        let [s0, s1, s2, s3, s4, s5, s6, s7] = &mut s;
        let [p0, p1, p2, p3, p4, p5, p6, p7] = &mut p;
        *s0 = s0.wrapping_add(x0);
        *s1 = s1.wrapping_add(x1);
        *s2 = s2.wrapping_add(x2);
        *s3 = s3.wrapping_add(x3);
        *s4 = s4.wrapping_add(x4);
        *s5 = s5.wrapping_add(x5);
        *s6 = s6.wrapping_add(x6);
        *s7 = s7.wrapping_add(x7);
        *p0 = p0.wrapping_add(x0.max(0));
        *p1 = p1.wrapping_add(x1.max(0));
        *p2 = p2.wrapping_add(x2.max(0));
        *p3 = p3.wrapping_add(x3.max(0));
        *p4 = p4.wrapping_add(x4.max(0));
        *p5 = p5.wrapping_add(x5.max(0));
        *p6 = p6.wrapping_add(x6.max(0));
        *p7 = p7.wrapping_add(x7.max(0));
    }
    let mut sum = 0i64;
    let mut pos = 0i64;
    for (&sv, &pv) in s.iter().zip(&p) {
        sum = sum.wrapping_add(sv);
        pos = pos.wrapping_add(pv);
    }
    for &x in rem {
        sum = sum.wrapping_add(x);
        pos = pos.wrapping_add(x.max(0));
    }
    (sum, pos)
}

/// 8-wide lane-unrolled `MIN` / `MAX` on `&[i64]`.
#[inline]
fn simd_extreme_i64_slice(xs: &[i64], want_min: bool) -> Option<i64> {
    let (&first, _) = xs.split_first()?;
    let mut m = [first; 8];
    let (chunks, rem) = xs.as_chunks::<8>();
    if want_min {
        for &[x0, x1, x2, x3, x4, x5, x6, x7] in chunks {
            let [m0, m1, m2, m3, m4, m5, m6, m7] = &mut m;
            *m0 = (*m0).min(x0);
            *m1 = (*m1).min(x1);
            *m2 = (*m2).min(x2);
            *m3 = (*m3).min(x3);
            *m4 = (*m4).min(x4);
            *m5 = (*m5).min(x5);
            *m6 = (*m6).min(x6);
            *m7 = (*m7).min(x7);
        }
        let mut best = m.into_iter().fold(first, i64::min);
        for &x in rem {
            best = best.min(x);
        }
        Some(best)
    } else {
        for &[x0, x1, x2, x3, x4, x5, x6, x7] in chunks {
            let [m0, m1, m2, m3, m4, m5, m6, m7] = &mut m;
            *m0 = (*m0).max(x0);
            *m1 = (*m1).max(x1);
            *m2 = (*m2).max(x2);
            *m3 = (*m3).max(x3);
            *m4 = (*m4).max(x4);
            *m5 = (*m5).max(x5);
            *m6 = (*m6).max(x6);
            *m7 = (*m7).max(x7);
        }
        let mut best = m.into_iter().fold(first, i64::max);
        for &x in rem {
            best = best.max(x);
        }
        Some(best)
    }
}

/// 8-wide lane-unrolled `MIN` / `MAX` on `&[f64]`, matching `reals` bit-for-bit across `NaN`,
/// `±Inf`, and earliest `-0.0` vs `+0.0` sign bit.
#[inline]
fn simd_extreme_f64_slice(xs: &[f64], want_min: bool) -> Option<f64> {
    let (&first, _) = xs.split_first()?;
    if first.is_nan() {
        return Some(first);
    }
    let mut m = [first; 8];
    let (chunks, rem) = xs.as_chunks::<8>();
    let mut best = first;
    if want_min {
        for &[x0, x1, x2, x3, x4, x5, x6, x7] in chunks {
            let [m0, m1, m2, m3, m4, m5, m6, m7] = &mut m;
            if x0 < *m0 {
                *m0 = x0;
            }
            if x1 < *m1 {
                *m1 = x1;
            }
            if x2 < *m2 {
                *m2 = x2;
            }
            if x3 < *m3 {
                *m3 = x3;
            }
            if x4 < *m4 {
                *m4 = x4;
            }
            if x5 < *m5 {
                *m5 = x5;
            }
            if x6 < *m6 {
                *m6 = x6;
            }
            if x7 < *m7 {
                *m7 = x7;
            }
        }
        for v in m {
            if v < best {
                best = v;
            }
        }
        for &x in rem {
            if x < best {
                best = x;
            }
        }
    } else {
        for &[x0, x1, x2, x3, x4, x5, x6, x7] in chunks {
            let [m0, m1, m2, m3, m4, m5, m6, m7] = &mut m;
            if x0 > *m0 {
                *m0 = x0;
            }
            if x1 > *m1 {
                *m1 = x1;
            }
            if x2 > *m2 {
                *m2 = x2;
            }
            if x3 > *m3 {
                *m3 = x3;
            }
            if x4 > *m4 {
                *m4 = x4;
            }
            if x5 > *m5 {
                *m5 = x5;
            }
            if x6 > *m6 {
                *m6 = x6;
            }
            if x7 > *m7 {
                *m7 = x7;
            }
        }
        for v in m {
            if v > best {
                best = v;
            }
        }
        for &x in rem {
            if x > best {
                best = x;
            }
        }
    }
    if best == 0.0 {
        if let Some(&earliest_zero) = xs.iter().find(|&&x| x == 0.0) {
            return Some(earliest_zero);
        }
    }
    Some(best)
}

/// 4-wide error-free Knuth TwoSum accumulator step on one lane.
#[inline(always)]
fn two_sum_lane(sk: &mut f64, ck: &mut f64, e2_acc: &mut u64, x: f64) {
    const MAG_MASK: u64 = !(1u64 << 63);
    let s_new = *sk + x;
    let v = s_new - *sk;
    let e = (*sk - (s_new - v)) + (x - v);
    *sk = s_new;
    let c_new = *ck + e;
    let v2 = c_new - *ck;
    let e2 = (*ck - (c_new - v2)) + (e - v2);
    *ck = c_new;
    *e2_acc |= e2.to_bits() & MAG_MASK;
}

/// 4-wide TwoSum update over a contiguous `&[f64]` slice.
#[inline]
fn simd_two_sum_f64_slice(xs: &[f64], s: &mut [f64; 4], c1: &mut [f64; 4], any_e2: &mut [u64; 4]) {
    let (chunks, rem) = xs.as_chunks::<4>();
    for &[x0, x1, x2, x3] in chunks {
        let [s0, s1, s2, s3] = s;
        let [c0, c1_1, c2, c3] = c1;
        let [e0, e1, e2, e3] = any_e2;
        two_sum_lane(s0, c0, e0, x0);
        two_sum_lane(s1, c1_1, e1, x1);
        two_sum_lane(s2, c2, e2, x2);
        two_sum_lane(s3, c3, e3, x3);
    }
    for &x in rem {
        let [s0, ..] = s;
        let [c0, ..] = c1;
        let [e0, ..] = any_e2;
        two_sum_lane(s0, c0, e0, x);
    }
}

/// Visits every selected, valid element of `xs` (`xs.len() == range.len()`) in exact ascending
/// row order:
/// - All-zero 64-row words skip in a single word check.
/// - All-ones 64-row words (or unfiltered all-valid ranges) call `on_full_block(base_off, slice)`.
/// - Partial words iterate only set bits via `trailing_zeros()`, calling `on_one(off, val)`.
#[inline(always)]
fn visit_masked_slice<T: Copy, S>(
    xs: &[T],
    range_start: usize,
    valid: Option<&Valid>,
    sel: &Selection<'_>,
    state: &mut S,
    mut on_full_block: impl FnMut(&mut S, usize, &[T]) -> Result<()>,
    mut on_one: impl FnMut(&mut S, usize, T) -> Result<()>,
) -> Result<()> {
    let n = xs.len();
    if n == 0 {
        return Ok(());
    }
    match (sel, valid) {
        (Selection::Range(_), None) => on_full_block(state, 0, xs),
        (Selection::Range(_), Some(val)) => {
            let bits = word_bits();
            let full_chunks = xs.chunks_exact(bits);
            let rem = full_chunks.remainder();
            let mut base = 0usize;
            for block in full_chunks {
                let w = val.word_at(range_start.saturating_add(base));
                if w == u64::MAX {
                    on_full_block(state, base, block)?;
                } else {
                    let mut m = w;
                    while m != 0 {
                        let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                        m &= m.wrapping_sub(1);
                        if let Some(&v) = block.get(tz) {
                            on_one(state, base.saturating_add(tz), v)?;
                        }
                    }
                }
                base = base.saturating_add(bits);
            }
            if !rem.is_empty() {
                let w = val.word_at(range_start.saturating_add(base)) & tail_mask(rem.len());
                let mut m = w;
                while m != 0 {
                    let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                    m &= m.wrapping_sub(1);
                    if let Some(&v) = rem.get(tz) {
                        on_one(state, base.saturating_add(tz), v)?;
                    }
                }
            }
            Ok(())
        }
        (Selection::BitMask { words, .. }, valid_opt) => {
            let bits = word_bits();
            let mut base = 0usize;
            for &sel_w in *words {
                let Some(rem_n) = n.checked_sub(base).filter(|&r| r > 0) else {
                    break;
                };
                if sel_w == 0 {
                    base = base.saturating_add(bits);
                    continue;
                }
                let w = match valid_opt {
                    None => sel_w,
                    Some(val) => sel_w & val.word_at(range_start.saturating_add(base)),
                };
                if w == 0 {
                    base = base.saturating_add(bits);
                    continue;
                }
                let take = rem_n.min(bits);
                if let Some(block) = xs.get(base..base.saturating_add(take)) {
                    if take == bits && w == u64::MAX {
                        on_full_block(state, base, block)?;
                    } else {
                        let mut m = w;
                        while m != 0 {
                            let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                            m &= m.wrapping_sub(1);
                            if let Some(&v) = block.get(tz) {
                                on_one(state, base.saturating_add(tz), v)?;
                            }
                        }
                    }
                }
                base = base.saturating_add(bits);
            }
            Ok(())
        }
    }
}

/// Visits every selected row index in `sel` in ascending order, skipping all-zero 64-row words.
#[inline(always)]
fn visit_selected_rows(sel: &Selection<'_>, mut f: impl FnMut(usize) -> Result<()>) -> Result<()> {
    match sel {
        Selection::Range(range) => {
            for i in range.clone() {
                f(i)?;
            }
        }
        Selection::BitMask { range, words } => {
            let bits = word_bits();
            let mut base = 0usize;
            for &w in *words {
                let mut m = w;
                while m != 0 {
                    let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                    m &= m.wrapping_sub(1);
                    f(range.start.saturating_add(base).saturating_add(tz))?;
                }
                base = base.saturating_add(bits);
            }
        }
    }
    Ok(())
}

/// Context for folding a typed contiguous slice over a granule selection.
#[derive(Clone, Copy)]
struct SliceCtx<'a, T> {
    xs: &'a [T],
    range_start: usize,
    valid: Option<&'a Valid>,
    sel: &'a Selection<'a>,
    summary: Option<&'a Summary>,
    max_n: usize,
}

/// Folds `ctx.xs: &[i64]` into `sum` (and optional `avg_magnitude`) using 8-wide SIMD when
/// granule `[lo, hi]` bounds prove zero possibility of intermediate `i64` overflow, falling back
/// to exact per-row `fold_int` otherwise (still skipping empty 64-row blocks). Returns `true`
/// iff the bounded SIMD fast path actually executed over at least one non-NULL row.
fn fold_sum_int_simd(
    sum: &mut SumState,
    mut avg_magnitude: Option<&mut u128>,
    ctx: SliceCtx<'_, i64>,
) -> Result<bool> {
    let SliceCtx {
        xs,
        range_start,
        valid,
        sel,
        summary,
        max_n,
    } = ctx;
    if let (
        false,
        Some(ExactInt::Exact(cur)),
        Some(Summary {
            min: Some(Cell::Int(lo)),
            max: Some(Cell::Int(hi)),
            ..
        }),
    ) = (sum.any_real, sum.in_order, summary)
    {
        let (lo, hi) = (*lo, *hi);
        if safe_int_bounds(cur, lo, hi, max_n) {
            let mut state = (0i64, 0i64, 0usize);
            let mixed_sign = lo < 0 && hi > 0;
            if mixed_sign {
                visit_masked_slice(
                    xs,
                    range_start,
                    valid,
                    sel,
                    &mut state,
                    |st, _, block| {
                        let (s, p) = simd_sum_and_pos_i64_slice(block);
                        st.0 = st.0.wrapping_add(s);
                        st.1 = st.1.wrapping_add(p);
                        st.2 = st.2.saturating_add(block.len());
                        Ok(())
                    },
                    |st, _, x| {
                        st.0 = st.0.wrapping_add(x);
                        st.1 = st.1.wrapping_add(x.max(0));
                        st.2 = st.2.saturating_add(1);
                        Ok(())
                    },
                )?;
            } else {
                visit_masked_slice(
                    xs,
                    range_start,
                    valid,
                    sel,
                    &mut state,
                    |st, _, block| {
                        st.0 = st.0.wrapping_add(simd_sum_i64_slice(block));
                        st.2 = st.2.saturating_add(block.len());
                        Ok(())
                    },
                    |st, _, x| {
                        st.0 = st.0.wrapping_add(x);
                        st.2 = st.2.saturating_add(1);
                        Ok(())
                    },
                )?;
            }
            let (local_sum, local_pos, local_count) = state;
            if local_count == 0 {
                return Ok(false);
            }
            let (pos_add, neg_add) = if mixed_sign {
                let p = u128::from(local_pos.unsigned_abs());
                let n = i128::from(local_pos)
                    .checked_sub(i128::from(local_sum))
                    .map_or(0u128, i128::unsigned_abs);
                (p, n)
            } else if lo >= 0 {
                (u128::from(local_sum.unsigned_abs()), 0u128)
            } else {
                (0u128, u128::from(local_sum.unsigned_abs()))
            };
            let next_cur = i64::try_from(
                i128::from(cur)
                    .checked_add(i128::from(local_sum))
                    .ok_or_else(overflow)?,
            )
            .map_err(|_| overflow())?;
            let n_u64 = u64::try_from(local_count).map_err(|_| overflow())?;
            if let Some(mag) = avg_magnitude.as_mut() {
                let total_mag = pos_add.checked_add(neg_add).ok_or_else(overflow)?;
                **mag = mag.checked_add(total_mag).ok_or_else(overflow)?;
            }
            sum.ints = sum
                .ints
                .checked_add(i128::from(local_sum))
                .ok_or_else(overflow)?;
            sum.numbers = sum.numbers.checked_add(n_u64).ok_or_else(overflow)?;
            sum.pos_sum = sum.pos_sum.saturating_add(pos_add);
            sum.neg_sum = sum.neg_sum.saturating_add(neg_add);
            sum.in_order = Some(ExactInt::Exact(next_cur));
            return Ok(true);
        }
    }
    let mut st = (sum, avg_magnitude);
    visit_masked_slice(
        xs,
        range_start,
        valid,
        sel,
        &mut st,
        |(sum, mag), _, block| {
            for &x in block {
                if let Some(m) = mag.as_mut() {
                    **m = m
                        .checked_add(u128::from(x.unsigned_abs()))
                        .ok_or_else(overflow)?;
                }
                sum.fold_int(x)?;
            }
            Ok(())
        },
        |(sum, mag), _, x| {
            if let Some(m) = mag.as_mut() {
                **m = m
                    .checked_add(u128::from(x.unsigned_abs()))
                    .ok_or_else(overflow)?;
            }
            sum.fold_int(x)
        },
    )?;
    Ok(false)
}

/// Folds `xs: &[f64]` into `sum` (`RealSums::Exact`) using 4-wide error-free TwoSum when
/// granule bounds prove no overflow and every second-order error `e2` is identically zero;
/// falls back seamlessly to `ExactSum::add` otherwise. Returns `true` iff the 4-wide TwoSum
/// fast path actually folded at least one non-NULL row without fallback.
fn fold_exact_real_simd(
    sum: &mut SumState,
    xs: &[f64],
    range_start: usize,
    valid: Option<&Valid>,
    sel: &Selection<'_>,
    summary: Option<&Summary>,
    max_n: usize,
) -> Result<bool> {
    let finite_bound = match summary {
        Some(Summary {
            min: Some(Cell::Real(lo)),
            max: Some(Cell::Real(hi)),
            ..
        }) if lo.is_finite() && hi.is_finite() => {
            let max_abs = lo.abs().max(hi.abs());
            // Triangle-inequality overflow proof for Knuth TwoSum (TAOCP vol. 2 §4.2.2,
            // Theorem B; Ogita-Rump-Oishi 2005): over <= max_n terms with |x| <= max_abs,
            // |sk| <= max_n * max_abs, |s_new| <= (max_n + 1) * max_abs,
            // |v = s_new - sk| <= (2 * max_n + 1) * max_abs, and
            // |x - v| <= (2 * max_n + 2) * max_abs. Keeping this below 2^1021
            // (`EXACT_CARRY_UNIT`, < f64::MAX / 4) guarantees overflow-free TwoSum stages.
            let span = (max_n as f64) * 2.0 + 2.0;
            max_abs.is_finite() && (span * max_abs) < EXACT_CARRY_UNIT
        }
        _ => false,
    };
    if finite_bound {
        let mut st = ([0.0f64; 4], [0.0f64; 4], [0u64; 4], 0usize);
        visit_masked_slice(
            xs,
            range_start,
            valid,
            sel,
            &mut st,
            |(s, c1, any_e2, cnt), _, block| {
                simd_two_sum_f64_slice(block, s, c1, any_e2);
                *cnt = cnt.saturating_add(block.len());
                Ok(())
            },
            |(s, c1, any_e2, cnt), _, x| {
                let [s0, ..] = s;
                let [c0, ..] = c1;
                let [e0, ..] = any_e2;
                two_sum_lane(s0, c0, e0, x);
                *cnt = cnt.saturating_add(1);
                Ok(())
            },
        )?;
        let (s, c1, any_e2, local_count) = st;
        if local_count == 0 {
            return Ok(false);
        }
        let [e0, e1, e2, e3] = any_e2;
        if (e0 | e1 | e2 | e3) == 0
            && s.iter().all(|v| v.is_finite())
            && c1.iter().all(|v| v.is_finite())
        {
            for (&sv, &cv) in s.iter().zip(&c1) {
                if sv != 0.0 {
                    sum.reals.add(sv).map_err(exact)?;
                }
                if cv != 0.0 {
                    sum.reals.add(cv).map_err(exact)?;
                }
            }
            let n_u64 = u64::try_from(local_count).map_err(|_| overflow())?;
            sum.any_real = true;
            sum.numbers = sum.numbers.checked_add(n_u64).ok_or_else(overflow)?;
            if matches!(sum.in_order, Some(ExactInt::Overflowed)) {
                sum.in_order = Some(ExactInt::Exact(0));
            }
            return Ok(true);
        }
    }
    visit_masked_slice(
        xs,
        range_start,
        valid,
        sel,
        sum,
        |sum, _, block| {
            for &x in block {
                sum.fold_real(x)?;
            }
            Ok(())
        },
        |sum, _, x| sum.fold_real(x),
    )?;
    Ok(false)
}

/// Folds `xs: &[i64]` into `KbnSum` (`RealSums::Serial`) using 8-wide SIMD when `safe_int_bounds`
/// proves zero overflow across the granule, else exact row-order `KbnSum::step_int`. Returns
/// `true` iff the bounded 8-wide fast path folded at least one non-NULL row.
fn fold_kbn_sum_int_simd(
    kbn: &mut KbnSum,
    xs: &[i64],
    range_start: usize,
    valid: Option<&Valid>,
    sel: &Selection<'_>,
    summary: Option<&Summary>,
    max_n: usize,
) -> Result<bool> {
    let cur_opt = match kbn.kind {
        KbnSumKind::Empty => Some(0i64),
        KbnSumKind::Int(x) => Some(x),
        KbnSumKind::Float { .. } | KbnSumKind::Poisoned { .. } => None,
    };
    if let (
        Some(cur),
        Some(Summary {
            min: Some(Cell::Int(lo)),
            max: Some(Cell::Int(hi)),
            ..
        }),
    ) = (cur_opt, summary)
    {
        if safe_int_bounds(cur, *lo, *hi, max_n) {
            let mut st = (0i64, 0usize);
            visit_masked_slice(
                xs,
                range_start,
                valid,
                sel,
                &mut st,
                |(ls, lc), _, block| {
                    *ls = ls.wrapping_add(simd_sum_i64_slice(block));
                    *lc = lc.saturating_add(block.len());
                    Ok(())
                },
                |(ls, lc), _, x| {
                    *ls = ls.wrapping_add(x);
                    *lc = lc.saturating_add(1);
                    Ok(())
                },
            )?;
            let (local_sum, local_count) = st;
            if local_count > 0 {
                let next = i64::try_from(
                    i128::from(cur)
                        .checked_add(i128::from(local_sum))
                        .ok_or_else(overflow)?,
                )
                .map_err(|_| overflow())?;
                let n_i64 = i64::try_from(local_count).map_err(|_| overflow())?;
                kbn.numbers = kbn.numbers.checked_add(n_i64).ok_or_else(overflow)?;
                kbn.kind = KbnSumKind::Int(next);
                return Ok(true);
            }
            return Ok(false);
        }
    }
    visit_masked_slice(
        xs,
        range_start,
        valid,
        sel,
        kbn,
        |kbn, _, block| {
            for &x in block {
                kbn.step_int(x)?;
            }
            Ok(())
        },
        |kbn, _, x| kbn.step_int(x),
    )?;
    Ok(false)
}

/// Folds `xs: &[i64]` into `KbnAvg` (`RealSums::Serial`) using 8-wide SIMD when every running
/// integer sum stays strictly below `KBN_EXACT_INTEGER_LIMIT` (`2^52`), where binary64 addition
/// is provably exact (`corr == 0.0` at every step). Returns `true` iff the 8-wide fast path
/// folded at least one non-NULL row.
fn fold_kbn_avg_int_simd(
    kbn: &mut KbnAvg,
    xs: &[i64],
    range_start: usize,
    valid: Option<&Valid>,
    sel: &Selection<'_>,
    summary: Option<&Summary>,
    max_n: usize,
) -> Result<bool> {
    let neg_zero_bits = (-0.0f64).to_bits();
    let exact_int_state = !kbn.poisoned
        && kbn.err == 0.0
        && kbn.sum.is_finite()
        && kbn.sum.to_bits() != neg_zero_bits
        && kbn.sum.fract() == 0.0;
    if exact_int_state {
        if let (
            Some(cur_i),
            Some(Summary {
                min: Some(Cell::Int(lo)),
                max: Some(Cell::Int(hi)),
                ..
            }),
        ) = (whole(kbn.sum).and_then(|w| i64::try_from(w).ok()), summary)
        {
            let max_abs = lo.unsigned_abs().max(hi.unsigned_abs());
            let within_exact = u128::try_from(max_n)
                .ok()
                .and_then(|n| n.checked_mul(u128::from(max_abs)))
                .and_then(|span| span.checked_add(u128::from(cur_i.unsigned_abs())))
                .is_some_and(|bound| bound < u128::from(KBN_EXACT_INTEGER_LIMIT));
            if within_exact {
                let mut st = (0i64, 0usize);
                visit_masked_slice(
                    xs,
                    range_start,
                    valid,
                    sel,
                    &mut st,
                    |(ls, lc), _, block| {
                        *ls = ls.wrapping_add(simd_sum_i64_slice(block));
                        *lc = lc.saturating_add(block.len());
                        Ok(())
                    },
                    |(ls, lc), _, x| {
                        *ls = ls.wrapping_add(x);
                        *lc = lc.saturating_add(1);
                        Ok(())
                    },
                )?;
                let (local_sum, local_count) = st;
                if local_count > 0 {
                    let n_i64 = i64::try_from(local_count).map_err(|_| overflow())?;
                    kbn.numbers = kbn.numbers.checked_add(n_i64).ok_or_else(overflow)?;
                    kbn.sum = cur_i.wrapping_add(local_sum) as f64;
                    return Ok(true);
                }
                return Ok(false);
            }
        }
    }
    visit_masked_slice(
        xs,
        range_start,
        valid,
        sel,
        kbn,
        |kbn, _, block| {
            for &x in block {
                kbn.step_int(x)?;
            }
            Ok(())
        },
        |kbn, _, x| kbn.step_int(x),
    )?;
    Ok(false)
}

/// Branchless KBN step over a finite `f64` where `s + r` is proven finite (bit-identical to
/// `kbn_step_f64` with `is_nan`/`is_finite` branches hoisted out of the loop).
#[inline(always)]
fn kbn_step_finite(s: &mut f64, err: &mut f64, r: f64) {
    let prev = *s;
    let t = prev + r;
    let corr = if prev.abs() > r.abs() {
        (prev - t) + r
    } else {
        (r - t) + prev
    };
    *err += corr;
    *s = t;
}

/// Folds `xs: &[f64]` into `KbnSum` in exact row order, hoisting `KbnSumKind`/`is_finite`
/// checks out of the inner loop whenever granule bounds prove every partial sum stays finite.
/// Returns `true` iff the finite-bound hoisted fast path folded at least one non-NULL row.
fn fold_kbn_sum_real_simd(
    kbn: &mut KbnSum,
    xs: &[f64],
    range_start: usize,
    valid: Option<&Valid>,
    sel: &Selection<'_>,
    summary: Option<&Summary>,
    max_n: usize,
) -> Result<bool> {
    let init = match kbn.kind {
        KbnSumKind::Empty => Some((0.0f64, 0.0f64)),
        KbnSumKind::Int(prev) => Some(kbn_split_int(prev)),
        KbnSumKind::Float { sum, err, .. } if sum.is_finite() && err.is_finite() => {
            Some((sum, err))
        }
        KbnSumKind::Float { .. } | KbnSumKind::Poisoned { .. } => None,
    };
    if let (
        Some((s, err)),
        Some(Summary {
            min: Some(Cell::Real(lo)),
            max: Some(Cell::Real(hi)),
            ..
        }),
    ) = (init, summary)
    {
        if lo.is_finite() && hi.is_finite() {
            let max_abs = lo.abs().max(hi.abs());
            // Triangle-inequality bound for `kbn_step_finite`: every partial sum `t = prev + r`
            // satisfies `|t| <= bound`, so `|prev - t|` and `|r - t|` are bounded by `2 * bound`;
            // requiring `bound < f64::MAX * 0.5` (`2 * bound < f64::MAX`) guarantees every step
            // and compensation term stays finite without per-row `is_finite` checks.
            let bound = s.abs() + err.abs() + (max_n as f64) * max_abs;
            if bound.is_finite() && bound < f64::MAX * 0.5 {
                let mut st = (s, err, 0usize);
                visit_masked_slice(
                    xs,
                    range_start,
                    valid,
                    sel,
                    &mut st,
                    |(sv, ev, lc), _, block| {
                        for &r in block {
                            kbn_step_finite(sv, ev, r);
                        }
                        *lc = lc.saturating_add(block.len());
                        Ok(())
                    },
                    |(sv, ev, lc), _, r| {
                        kbn_step_finite(sv, ev, r);
                        *lc = lc.saturating_add(1);
                        Ok(())
                    },
                )?;
                let (s_fin, err_fin, local_count) = st;
                if local_count > 0 {
                    let n_i64 = i64::try_from(local_count).map_err(|_| overflow())?;
                    kbn.numbers = kbn.numbers.checked_add(n_i64).ok_or_else(overflow)?;
                    kbn.kind = KbnSumKind::Float {
                        sum: s_fin,
                        err: err_fin,
                        ovrfl: false,
                    };
                    return Ok(true);
                }
                return Ok(false);
            }
        }
    }
    visit_masked_slice(
        xs,
        range_start,
        valid,
        sel,
        kbn,
        |kbn, _, block| {
            for &x in block {
                kbn.step_real(x)?;
            }
            Ok(())
        },
        |kbn, _, x| kbn.step_real(x),
    )?;
    Ok(false)
}

/// Folds `xs: &[f64]` into `KbnAvg` in exact row order with finite-bound branch hoisting.
/// Returns `true` iff the finite-bound hoisted fast path folded at least one non-NULL row.
fn fold_kbn_avg_real_simd(
    kbn: &mut KbnAvg,
    xs: &[f64],
    range_start: usize,
    valid: Option<&Valid>,
    sel: &Selection<'_>,
    summary: Option<&Summary>,
    max_n: usize,
) -> Result<bool> {
    if !kbn.poisoned && kbn.sum.is_finite() && kbn.err.is_finite() {
        if let Some(Summary {
            min: Some(Cell::Real(lo)),
            max: Some(Cell::Real(hi)),
            ..
        }) = summary
        {
            if lo.is_finite() && hi.is_finite() {
                let max_abs = lo.abs().max(hi.abs());
                // Triangle-inequality bound for `kbn_step_finite`: `|t| <= bound` implies
                // `|prev - t| <= 2 * bound` and `|r - t| <= 2 * bound`, so `bound < f64::MAX * 0.5`
                // (`2 * bound < f64::MAX`) proves every intermediate remains strictly finite.
                let bound = kbn.sum.abs() + kbn.err.abs() + (max_n as f64) * max_abs;
                if bound.is_finite() && bound < f64::MAX * 0.5 {
                    let mut st = (kbn.sum, kbn.err, 0usize);
                    visit_masked_slice(
                        xs,
                        range_start,
                        valid,
                        sel,
                        &mut st,
                        |(sv, ev, lc), _, block| {
                            for &r in block {
                                kbn_step_finite(sv, ev, r);
                            }
                            *lc = lc.saturating_add(block.len());
                            Ok(())
                        },
                        |(sv, ev, lc), _, r| {
                            kbn_step_finite(sv, ev, r);
                            *lc = lc.saturating_add(1);
                            Ok(())
                        },
                    )?;
                    let (s_fin, err_fin, local_count) = st;
                    if local_count > 0 {
                        let n_i64 = i64::try_from(local_count).map_err(|_| overflow())?;
                        kbn.numbers = kbn.numbers.checked_add(n_i64).ok_or_else(overflow)?;
                        kbn.sum = s_fin;
                        kbn.err = err_fin;
                        return Ok(true);
                    }
                    return Ok(false);
                }
            }
        }
    }
    visit_masked_slice(
        xs,
        range_start,
        valid,
        sel,
        kbn,
        |kbn, _, block| {
            for &x in block {
                kbn.step_real(x)?;
            }
            Ok(())
        },
        |kbn, _, x| kbn.step_real(x),
    )?;
    Ok(false)
}

#[inline(always)]
fn cmp_int_when(op: CmpOp, x: i64, value: i64) -> bool {
    match op {
        CmpOp::Lt => x < value,
        CmpOp::Le => x <= value,
        CmpOp::Eq => x == value,
        CmpOp::Ne => x != value,
        CmpOp::Gt => x > value,
        CmpOp::Ge => x >= value,
    }
}

#[inline(always)]
fn eval_when_int(when: When, w: i64) -> bool {
    match when {
        When::Truthy(_) => w != 0,
        When::Compare { op, value, .. } => cmp_int_when(op, w, value),
    }
}

/// 8-wide lane-unrolled count of rows in `ws` matching `pred`.
#[inline(always)]
fn simd_count_pred_i64(ws: &[i64], pred: impl Fn(i64) -> bool) -> usize {
    let mut c = [0usize; 8];
    let (chunks, rem) = ws.as_chunks::<8>();
    for &[x0, x1, x2, x3, x4, x5, x6, x7] in chunks {
        let [c0, c1, c2, c3, c4, c5, c6, c7] = &mut c;
        *c0 = c0.saturating_add(usize::from(pred(x0)));
        *c1 = c1.saturating_add(usize::from(pred(x1)));
        *c2 = c2.saturating_add(usize::from(pred(x2)));
        *c3 = c3.saturating_add(usize::from(pred(x3)));
        *c4 = c4.saturating_add(usize::from(pred(x4)));
        *c5 = c5.saturating_add(usize::from(pred(x5)));
        *c6 = c6.saturating_add(usize::from(pred(x6)));
        *c7 = c7.saturating_add(usize::from(pred(x7)));
    }
    let mut total = c.into_iter().fold(0usize, usize::saturating_add);
    for &x in rem {
        total = total.saturating_add(usize::from(pred(x)));
    }
    total
}

fn count_when_int(ws: &[i64], when: When) -> usize {
    match when {
        When::Truthy(_) => simd_count_pred_i64(ws, |x| x != 0),
        When::Compare { op, value, .. } => match op {
            CmpOp::Lt => simd_count_pred_i64(ws, |x| x < value),
            CmpOp::Le => simd_count_pred_i64(ws, |x| x <= value),
            CmpOp::Eq => simd_count_pred_i64(ws, |x| x == value),
            CmpOp::Ne => simd_count_pred_i64(ws, |x| x != value),
            CmpOp::Gt => simd_count_pred_i64(ws, |x| x > value),
            CmpOp::Ge => simd_count_pred_i64(ws, |x| x >= value),
        },
    }
}

/// Folds a single ungrouped `SUM(CASE ...)` over `sel` using contiguous typed column slices
/// when the `WHEN` and `THEN`/`ELSE` arms are non-null `Int`/`Real` columns, falling back to
/// `case_value`. Returns `true` only when the 8-wide predicate-count fast path ran and folded
/// without per-row fallback.
fn fold_case_ungrouped(
    acc: &mut Acc,
    k: Case,
    g: &Granule,
    sel: &Selection<'_>,
    at: u64,
) -> Result<bool> {
    let when_col = match k.when {
        When::Truthy(c) | When::Compare { column: c, .. } => c,
    };
    let range = sel.range();
    if let Some(wv) = g.column(when_col).filter(|v| v.all_valid()) {
        if let Some(ws_all) = wv.as_i64_slice() {
            if let Some(ws) = ws_all.get(range.clone()) {
                match (k.then, k.otherwise) {
                    (Arm::Integer(a), Arm::Integer(b)) => {
                        let mut st = (0usize, 0usize);
                        visit_masked_slice(
                            ws,
                            range.start,
                            None,
                            sel,
                            &mut st,
                            |(hits, total_rows), _, block| {
                                *hits = hits.saturating_add(count_when_int(block, k.when));
                                *total_rows = total_rows.saturating_add(block.len());
                                Ok(())
                            },
                            |(hits, total_rows), _, w| {
                                *hits = hits.saturating_add(usize::from(eval_when_int(k.when, w)));
                                *total_rows = total_rows.saturating_add(1);
                                Ok(())
                            },
                        )?;
                        let (hits, total_rows) = st;
                        let misses = total_rows.saturating_sub(hits);
                        let fast_done = match acc {
                            Acc::SumInOrder(kbn) => kbn.try_add_int_counts(hits, misses, a, b)?,
                            Acc::Sum(sum) => sum.try_add_int_counts(hits, misses, a, b)?,
                            _ => false,
                        };
                        if fast_done {
                            return Ok(total_rows > 0);
                        }
                        visit_masked_slice(
                            ws,
                            range.start,
                            None,
                            sel,
                            acc,
                            |acc, _, block| {
                                for &w in block {
                                    let val = if eval_when_int(k.when, w) { a } else { b };
                                    match acc {
                                        Acc::SumInOrder(kbn) => kbn.step_int(val)?,
                                        Acc::Sum(sum) => sum.fold_int(val)?,
                                        _ => acc.fold(&Cell::Int(val), at)?,
                                    }
                                }
                                Ok(())
                            },
                            |acc, _, w| {
                                let val = if eval_when_int(k.when, w) { a } else { b };
                                match acc {
                                    Acc::SumInOrder(kbn) => kbn.step_int(val),
                                    Acc::Sum(sum) => sum.fold_int(val),
                                    _ => acc.fold(&Cell::Int(val), at),
                                }
                            },
                        )?;
                        return Ok(false);
                    }
                    (Arm::Column(tc), Arm::Integer(b)) => {
                        if let Some(tv) = g.column(tc).filter(|v| v.all_valid()) {
                            if let Some(rs_all) = tv.as_f64_slice() {
                                if let Some(rs) = rs_all.get(range) {
                                    fold_case_int_when_real_then_sel(
                                        acc, k.when, ws, rs, b, true, sel,
                                    )?;
                                    return Ok(false);
                                }
                            } else if let Some(is_all) = tv.as_i64_slice() {
                                if let Some(is) = is_all.get(range) {
                                    fold_case_int_when_int_then_sel(
                                        acc, k.when, ws, is, b, true, sel,
                                    )?;
                                    return Ok(false);
                                }
                            }
                        }
                    }
                    (Arm::Integer(a), Arm::Column(oc)) => {
                        if let Some(ov) = g.column(oc).filter(|v| v.all_valid()) {
                            if let Some(rs_all) = ov.as_f64_slice() {
                                if let Some(rs) = rs_all.get(range) {
                                    fold_case_int_when_real_then_sel(
                                        acc, k.when, ws, rs, a, false, sel,
                                    )?;
                                    return Ok(false);
                                }
                            } else if let Some(is_all) = ov.as_i64_slice() {
                                if let Some(is) = is_all.get(range) {
                                    fold_case_int_when_int_then_sel(
                                        acc, k.when, ws, is, a, false, sel,
                                    )?;
                                    return Ok(false);
                                }
                            }
                        }
                    }
                    (Arm::Column(_), Arm::Column(_)) => {}
                }
            }
        }
    }
    let pos = |i: usize| at.saturating_add(u64::try_from(i).unwrap_or(u64::MAX));
    visit_selected_rows(sel, |i| acc.fold(&case_value(k, |c| g.cell(c, i))?, pos(i)))?;
    Ok(false)
}

fn fold_case_int_when_real_then_sel(
    acc: &mut Acc,
    when: When,
    ws: &[i64],
    rs: &[f64],
    int_arm: i64,
    col_on_true: bool,
    sel: &Selection<'_>,
) -> Result<()> {
    let range_start = sel.range().start;
    visit_masked_slice(
        ws,
        range_start,
        None,
        sel,
        acc,
        |acc, base, block| {
            let Some(r_block) = rs.get(base..base.saturating_add(block.len())) else {
                return Ok(());
            };
            fold_case_int_when_real_then(acc, when, block, r_block, int_arm, col_on_true)
        },
        |acc, off, w| {
            let Some(&r) = rs.get(off) else {
                return Ok(());
            };
            let holds = eval_when_int(when, w);
            match acc {
                Acc::SumInOrder(kbn) => {
                    if holds == col_on_true {
                        kbn.step_real(r)
                    } else {
                        kbn.step_int(int_arm)
                    }
                }
                Acc::Sum(sum) => {
                    if holds == col_on_true {
                        sum.fold_real(r)
                    } else {
                        sum.fold_int(int_arm)
                    }
                }
                _ => {
                    let cell = if holds == col_on_true {
                        Cell::Real(r)
                    } else {
                        Cell::Int(int_arm)
                    };
                    acc.fold(&cell, 0)
                }
            }
        },
    )
}

fn fold_case_int_when_int_then_sel(
    acc: &mut Acc,
    when: When,
    ws: &[i64],
    is: &[i64],
    int_arm: i64,
    col_on_true: bool,
    sel: &Selection<'_>,
) -> Result<()> {
    let range_start = sel.range().start;
    visit_masked_slice(
        ws,
        range_start,
        None,
        sel,
        acc,
        |acc, base, block| {
            let Some(i_block) = is.get(base..base.saturating_add(block.len())) else {
                return Ok(());
            };
            fold_case_int_when_int_then(acc, when, block, i_block, int_arm, col_on_true)
        },
        |acc, off, w| {
            let Some(&x) = is.get(off) else {
                return Ok(());
            };
            let val = if eval_when_int(when, w) == col_on_true {
                x
            } else {
                int_arm
            };
            match acc {
                Acc::SumInOrder(kbn) => kbn.step_int(val),
                Acc::Sum(sum) => sum.fold_int(val),
                _ => acc.fold(&Cell::Int(val), 0),
            }
        },
    )
}

fn fold_case_int_when_real_then(
    acc: &mut Acc,
    when: When,
    ws: &[i64],
    rs: &[f64],
    int_arm: i64,
    col_on_true: bool,
) -> Result<()> {
    match acc {
        Acc::SumInOrder(kbn) => {
            for (&w, &r) in ws.iter().zip(rs) {
                let holds = match when {
                    When::Truthy(_) => w != 0,
                    When::Compare { op, value, .. } => cmp_int_when(op, w, value),
                };
                if holds == col_on_true {
                    kbn.step_real(r)?;
                } else {
                    kbn.step_int(int_arm)?;
                }
            }
        }
        Acc::Sum(sum) => {
            for (&w, &r) in ws.iter().zip(rs) {
                let holds = match when {
                    When::Truthy(_) => w != 0,
                    When::Compare { op, value, .. } => cmp_int_when(op, w, value),
                };
                if holds == col_on_true {
                    sum.fold_real(r)?;
                } else {
                    sum.fold_int(int_arm)?;
                }
            }
        }
        _ => {
            for (&w, &r) in ws.iter().zip(rs) {
                let holds = match when {
                    When::Truthy(_) => w != 0,
                    When::Compare { op, value, .. } => cmp_int_when(op, w, value),
                };
                let cell = if holds == col_on_true {
                    Cell::Real(r)
                } else {
                    Cell::Int(int_arm)
                };
                acc.fold(&cell, 0)?;
            }
        }
    }
    Ok(())
}

fn fold_case_int_when_int_then(
    acc: &mut Acc,
    when: When,
    ws: &[i64],
    is: &[i64],
    int_arm: i64,
    col_on_true: bool,
) -> Result<()> {
    match acc {
        Acc::SumInOrder(kbn) => {
            for (&w, &x) in ws.iter().zip(is) {
                let holds = match when {
                    When::Truthy(_) => w != 0,
                    When::Compare { op, value, .. } => cmp_int_when(op, w, value),
                };
                let val = if holds == col_on_true { x } else { int_arm };
                kbn.step_int(val)?;
            }
        }
        Acc::Sum(sum) => {
            for (&w, &x) in ws.iter().zip(is) {
                let holds = match when {
                    When::Truthy(_) => w != 0,
                    When::Compare { op, value, .. } => cmp_int_when(op, w, value),
                };
                let val = if holds == col_on_true { x } else { int_arm };
                sum.fold_int(val)?;
            }
        }
        _ => {
            for (&w, &x) in ws.iter().zip(is) {
                let holds = match when {
                    When::Truthy(_) => w != 0,
                    When::Compare { op, value, .. } => cmp_int_when(op, w, value),
                };
                let val = if holds == col_on_true { x } else { int_arm };
                acc.fold(&Cell::Int(val), 0)?;
            }
        }
    }
    Ok(())
}

/// Folds all aggregates of an ungrouped query (`q.group.is_empty()`) over one granule: resolves
/// the global accumulator ONCE per granule and folds contiguous typed slices directly with
/// 4-wide/8-wide safe SIMD kernels in exact row order. Returns `true` if any SIMD kernel ran.
fn fold_ungrouped(
    q: &Query,
    g: &Granule,
    sel: &Selection<'_>,
    selected: usize,
    at: u64,
    p: &mut Partial,
    charge: &mut Charge<'_>,
) -> Result<bool> {
    let first_row = sel.first_row();
    let first_pos = at.saturating_add(u64::try_from(first_row).unwrap_or(u64::MAX));
    let accs = ungrouped(q, p, first_pos, charge)?;
    let mut used_simd = false;
    for (acc, &a) in accs.iter_mut().zip(&q.aggs) {
        if fold_ungrouped_agg(acc, a, g, sel, selected, at)? {
            used_simd = true;
        }
    }
    Ok(used_simd)
}

fn fold_ungrouped_agg(
    acc: &mut Acc,
    a: Agg,
    g: &Granule,
    sel: &Selection<'_>,
    selected: usize,
    at: u64,
) -> Result<bool> {
    match a {
        Agg::Count => {
            if let Acc::Count(n) = acc {
                *n = n
                    .checked_add(u64::try_from(selected).map_err(|_| overflow())?)
                    .ok_or_else(overflow)?;
            }
            return Ok(false);
        }
        Agg::SumCase(k) | Agg::SumCaseInOrder(k) => {
            return fold_case_ungrouped(acc, k, g, sel, at);
        }
        _ => {}
    }
    let Some(c) = a.col() else {
        return Ok(false);
    };
    let Some(v) = g.column(c) else {
        return Ok(false);
    };
    let summary = g.summary(c);
    // All-NULL granule shortcut in O(1): COUNT(col)/SUM/AVG/MIN/MAX all ignore NULLs,
    // and no SIMD kernel runs.
    if summary.is_some_and(|s| s.nulls >= g.rows) {
        return Ok(false);
    }
    let range = sel.range();
    let pos = |i: usize| at.saturating_add(u64::try_from(i).unwrap_or(u64::MAX));
    match (acc, &v.data) {
        (Acc::Count(n), _) => {
            let (k, word_scan) = match (&v.valid, sel) {
                (None, _) => (selected, false),
                (Some(_), Selection::Range(r)) if r.start == 0 && r.end == g.rows => {
                    (summary.map_or(0, |s| g.rows.saturating_sub(s.nulls)), false)
                }
                (Some(valid), Selection::Range(r)) => (valid.count_ones_in(r.clone()), true),
                (Some(valid), Selection::BitMask { range: r, words }) => {
                    let bits = word_bits();
                    let mut ones = 0usize;
                    for (wi, &sw) in words.iter().enumerate() {
                        if sw != 0 {
                            let vw = valid.word_at(r.start.saturating_add(wi.saturating_mul(bits)));
                            ones = ones.saturating_add(
                                usize::try_from((sw & vw).count_ones()).unwrap_or(0),
                            );
                        }
                    }
                    (ones, true)
                }
            };
            *n = n
                .checked_add(u64::try_from(k).map_err(|_| overflow())?)
                .ok_or_else(overflow)?;
            return Ok(word_scan);
        }
        (Acc::SumInOrder(kbn), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                return fold_kbn_sum_real_simd(
                    kbn,
                    xs,
                    range.start,
                    v.valid.as_ref(),
                    sel,
                    summary,
                    selected,
                );
            }
        }
        (Acc::SumInOrder(kbn), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                return fold_kbn_sum_int_simd(
                    kbn,
                    xs,
                    range.start,
                    v.valid.as_ref(),
                    sel,
                    summary,
                    selected,
                );
            }
        }
        (Acc::AvgInOrder(kbn), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                return fold_kbn_avg_real_simd(
                    kbn,
                    xs,
                    range.start,
                    v.valid.as_ref(),
                    sel,
                    summary,
                    selected,
                );
            }
        }
        (Acc::AvgInOrder(kbn), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                return fold_kbn_avg_int_simd(
                    kbn,
                    xs,
                    range.start,
                    v.valid.as_ref(),
                    sel,
                    summary,
                    selected,
                );
            }
        }
        (Acc::Sum(sum), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                return fold_sum_int_simd(
                    sum,
                    None,
                    SliceCtx {
                        xs,
                        range_start: range.start,
                        valid: v.valid.as_ref(),
                        sel,
                        summary,
                        max_n: selected,
                    },
                );
            }
        }
        (Acc::Sum(sum), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                return fold_exact_real_simd(
                    sum,
                    xs,
                    range.start,
                    v.valid.as_ref(),
                    sel,
                    summary,
                    selected,
                );
            }
        }
        (Acc::Sum(_), Data::Text { .. }) => {}
        (Acc::Avg { sum, magnitude }, Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                return fold_sum_int_simd(
                    sum,
                    Some(magnitude),
                    SliceCtx {
                        xs,
                        range_start: range.start,
                        valid: v.valid.as_ref(),
                        sel,
                        summary,
                        max_n: selected,
                    },
                );
            }
        }
        (Acc::Avg { sum, .. }, Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                return fold_exact_real_simd(
                    sum,
                    xs,
                    range.start,
                    v.valid.as_ref(),
                    sel,
                    summary,
                    selected,
                );
            }
        }
        (Acc::Avg { .. }, Data::Text { .. }) => {}
        (acc @ (Acc::Min(_) | Acc::Max(_)), Data::Int(xs)) => {
            let want_min = matches!(acc, Acc::Min(_));
            if let (Selection::Range(r), Some(s)) = (sel, summary) {
                if r.start == 0 && r.end == g.rows {
                    if let Some(val) = if want_min { &s.min } else { &s.max } {
                        acc.fold(val, at)?;
                    }
                    return Ok(false);
                }
            }
            if let Some(xs) = xs.get(range.clone()) {
                let mut best: Option<i64> = None;
                visit_masked_slice(
                    xs,
                    range.start,
                    v.valid.as_ref(),
                    sel,
                    &mut best,
                    |best, _, block| {
                        if let Some(b) = simd_extreme_i64_slice(block, want_min) {
                            *best = Some(match *best {
                                None => b,
                                Some(cur) if want_min => cur.min(b),
                                Some(cur) => cur.max(b),
                            });
                        }
                        Ok(())
                    },
                    |best, _, x| {
                        *best = Some(match *best {
                            None => x,
                            Some(cur) if want_min => cur.min(x),
                            Some(cur) => cur.max(x),
                        });
                        Ok(())
                    },
                )?;
                if let Some(val) = best {
                    acc.fold(&Cell::Int(val), pos(range.start))?;
                    return Ok(true);
                }
                return Ok(false);
            }
        }
        (acc @ (Acc::Min(_) | Acc::Max(_)), Data::Real(xs)) => {
            let want_min = matches!(acc, Acc::Min(_));
            if let (Selection::Range(r), Some(s)) = (sel, summary) {
                if r.start == 0 && r.end == g.rows {
                    if let Some(val) = if want_min { &s.min } else { &s.max } {
                        acc.fold(val, at)?;
                    }
                    return Ok(false);
                }
            }
            let want = if want_min {
                Ordering::Less
            } else {
                Ordering::Greater
            };
            if let Some(xs) = xs.get(range.clone()) {
                let mut best: Option<f64> = None;
                visit_masked_slice(
                    xs,
                    range.start,
                    v.valid.as_ref(),
                    sel,
                    &mut best,
                    |best, _, block| {
                        if let Some(b) = simd_extreme_f64_slice(block, want_min) {
                            if best.is_none_or(|cur| reals(b, cur) == want) {
                                *best = Some(b);
                            }
                        }
                        Ok(())
                    },
                    |best, _, x| {
                        if best.is_none_or(|cur| reals(x, cur) == want) {
                            *best = Some(x);
                        }
                        Ok(())
                    },
                )?;
                if let Some(val) = best {
                    acc.fold(&Cell::Real(val), pos(range.start))?;
                    return Ok(true);
                }
                return Ok(false);
            }
        }
        (acc @ (Acc::Min(_) | Acc::Max(_)), _) => {
            let want_min = matches!(acc, Acc::Min(_));
            let valid = |i: usize| v.is_valid(i);
            let best = match sel {
                Selection::Range(r) => extremes(
                    v,
                    r.clone().filter(|i| valid(*i)).map(|i| (i, 0)),
                    1,
                    want_min,
                ),
                Selection::BitMask { range: r, words } => {
                    let bits = word_bits();
                    let mut rows_sel = Vec::new();
                    for (wi, &w) in words.iter().enumerate() {
                        let mut m = w;
                        if m == 0 {
                            continue;
                        }
                        let base = r.start.saturating_add(wi.saturating_mul(bits));
                        if let Some(val) = &v.valid {
                            m &= val.word_at(base);
                        }
                        while m != 0 {
                            let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                            m &= m.wrapping_sub(1);
                            rows_sel.push((base.saturating_add(tz), 0));
                        }
                    }
                    extremes(v, rows_sel.into_iter(), 1, want_min)
                }
            };
            match best {
                Some(best) => {
                    for i in best.into_iter().flatten() {
                        acc.fold(&v.cell(i), pos(i))?;
                    }
                }
                None => {
                    visit_selected_rows(sel, |i| acc.fold(&v.cell(i), pos(i)))?;
                }
            }
        }
        (acc, _) => {
            visit_selected_rows(sel, |i| acc.fold(&v.cell(i), pos(i)))?;
        }
    }
    Ok(false)
}

/// Folds a granule whose single `GROUP BY` column is `Data::Int` (or absent/all-NULL) into
/// [`Groups::IntKeys`], preserving exact row order (KBN sums), exact `RealSums::Exact` sums,
/// `NULL` groups, and exact `MemoryBudget` charging.
fn fold_int_groups(
    q: &Query,
    g: &Granule,
    sel: &Selection<'_>,
    ctx: IntFoldCtx<'_>,
    p: &mut Partial,
    row_slots: &mut Vec<u32>,
    charge: &mut Charge<'_>,
) -> Result<bool> {
    let summary_bounds = g
        .summary(ctx.group_col)
        .and_then(|s| match (&s.min, &s.max) {
            (Some(Cell::Int(lo)), Some(Cell::Int(hi))) => Some((*lo, *hi)),
            _ => None,
        });
    if matches!(p.groups, Groups::Empty) {
        let table_budget = ctx
            .remaining_budget
            .saturating_sub(int_group_bytes(q.aggs.len()));
        let mut index = IntIndex::empty_hash();
        if let Some((min, span)) = summary_bounds.and_then(|(lo, hi)| {
            direct_span(lo, hi, ctx.selected, table_budget).map(|span| (lo, span))
        }) {
            if let Some(table_bytes) = span.checked_mul(std::mem::size_of::<u32>()) {
                if let Some(total) = p.bytes.checked_add(table_bytes) {
                    let charged = match ctx.shared_budget {
                        Some(budget) => budget.charge(table_bytes).is_ok(),
                        None => charge(table_bytes, total).is_ok(),
                    };
                    if charged {
                        let mut slots = Vec::new();
                        if slots.try_reserve_exact(span).is_ok() {
                            slots.resize(span, EMPTY_SLOT);
                            p.bytes = total;
                            index = IntIndex::Direct {
                                min,
                                slots,
                                table_bytes,
                            };
                        }
                    }
                }
            }
        }
        p.groups = Groups::IntKeys(IntGroups::new(index, &q.aggs));
    }
    let Groups::IntKeys(ig) = &mut p.groups else {
        return Err(LimboError::InternalError(
            "column scan: IntKeys state expected".into(),
        ));
    };

    let range = sel.range();
    let row_pos = |i: usize| ctx.at.saturating_add(u64::try_from(i).unwrap_or(u64::MAX));
    let Some(group_vec) = g.column(ctx.group_col) else {
        // Group column absent in this granule: every selected row belongs to the single NULL group.
        let first_row = sel.first_row();
        let slot_u32 = ig.get_or_insert_null(row_pos(first_row), q, &mut p.bytes, charge)?;
        let slot = usize::try_from(slot_u32)
            .map_err(|_| LimboError::InternalError("column scan: slot overflow".into()))?;
        return fold_int_single_slot(ig, slot, q, g, sel, ctx.selected, ctx.at);
    };
    let Data::Int(gs_all) = &group_vec.data else {
        return Err(LimboError::InternalError(
            "column scan: Int group column expected".into(),
        ));
    };
    let Some(gs) = gs_all.get(range.clone()) else {
        return Ok(false);
    };

    // Fast direct-indexed path (zero `row_slots` allocation): contiguous `Selection::Range`,
    // non-null `Int` group column, and `IntIndex::Direct` covers `[g_min, g_max]`.
    let direct_covers = match (&ig.index, summary_bounds, &group_vec.valid, sel) {
        (IntIndex::Direct { min, slots, .. }, Some((lo, hi)), None, Selection::Range(_)) => {
            direct_offset(lo, *min, slots.len()).is_some()
                && direct_offset(hi, *min, slots.len()).is_some()
        }
        _ => false,
    };
    if direct_covers {
        fold_int_groups_direct(p, gs, range, ctx.at, q, g, charge)?;
        return Ok(true);
    }

    // General IntGroups path (Hash, nullable Int keys, filtered BitMask, or widening Direct):
    // resolve each selected row's slot once into `row_slots`, then fold each aggregate column.
    if let (IntIndex::Direct { min, slots, .. }, Some((lo, hi))) = (&ig.index, summary_bounds) {
        if direct_offset(lo, *min, slots.len()).is_none()
            || direct_offset(hi, *min, slots.len()).is_none()
        {
            ig.promote_index_to_hash(&mut p.bytes, charge)?;
        }
    }
    row_slots.clear();
    row_slots
        .try_reserve(gs.len())
        .map_err(|_| LimboError::OutOfMemory)?;
    let bits = word_bits();
    match (sel, &group_vec.valid) {
        (Selection::Range(_), None) => {
            for (off, &k) in gs.iter().enumerate() {
                let s = ig.get_or_insert_int(
                    k,
                    row_pos(range.start.saturating_add(off)),
                    q,
                    &mut p.bytes,
                    charge,
                )?;
                row_slots.push(s);
            }
        }
        (Selection::Range(_), Some(valid)) => {
            let mut base = 0usize;
            for chunk in gs.chunks(bits) {
                let vw = valid.word_at(range.start.saturating_add(base));
                if vw == u64::MAX {
                    for (j, &k) in chunk.iter().enumerate() {
                        let pos = row_pos(range.start.saturating_add(base).saturating_add(j));
                        let s = ig.get_or_insert_int(k, pos, q, &mut p.bytes, charge)?;
                        row_slots.push(s);
                    }
                } else {
                    for (j, &k) in chunk.iter().enumerate() {
                        let bit = 1u64.wrapping_shl(u32::try_from(j).unwrap_or(0));
                        let pos = row_pos(range.start.saturating_add(base).saturating_add(j));
                        let s = if (vw & bit) != 0 {
                            ig.get_or_insert_int(k, pos, q, &mut p.bytes, charge)?
                        } else {
                            ig.get_or_insert_null(pos, q, &mut p.bytes, charge)?
                        };
                        row_slots.push(s);
                    }
                }
                base = base.saturating_add(chunk.len());
            }
        }
        (Selection::BitMask { words, .. }, None) => {
            let fused_only_count = matches!(q.aggs.as_slice(), [Agg::Count]);
            if fused_only_count {
                let mut base = 0usize;
                for &w in *words {
                    let mut m = w;
                    while m != 0 {
                        let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                        m &= m.wrapping_sub(1);
                        let off = base.saturating_add(tz);
                        if let Some(&k) = gs.get(off) {
                            let s = ig.get_or_insert_int(
                                k,
                                row_pos(range.start.saturating_add(off)),
                                q,
                                &mut p.bytes,
                                charge,
                            )?;
                            if let (Some(AccCol::Count(counts)), Ok(slot)) =
                                (ig.acc_cols.get_mut(0), usize::try_from(s))
                            {
                                if let Some(n) = counts.get_mut(slot) {
                                    *n = n.checked_add(1).ok_or_else(overflow)?;
                                }
                            }
                        }
                    }
                    base = base.saturating_add(bits);
                }
                return Ok(true);
            }
            let mut sparse: Vec<(usize, u32)> = Vec::new();
            sparse
                .try_reserve(ctx.selected)
                .map_err(|_| LimboError::OutOfMemory)?;
            let mut base = 0usize;
            for &w in *words {
                let mut m = w;
                while m != 0 {
                    let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                    m &= m.wrapping_sub(1);
                    let off = base.saturating_add(tz);
                    if let Some(&k) = gs.get(off) {
                        let s = ig.get_or_insert_int(
                            k,
                            row_pos(range.start.saturating_add(off)),
                            q,
                            &mut p.bytes,
                            charge,
                        )?;
                        sparse.push((off, s));
                    }
                }
                base = base.saturating_add(bits);
            }
            for (j, &a) in q.aggs.iter().enumerate() {
                if let Some(col) = ig.acc_cols.get_mut(j) {
                    fold_acc_col_by_sparse_slots(col, a, g, range.clone(), &sparse, ctx.at)?;
                }
            }
            return Ok(true);
        }
        (Selection::BitMask { words, .. }, Some(valid)) => {
            let mut sparse: Vec<(usize, u32)> = Vec::new();
            sparse
                .try_reserve(ctx.selected)
                .map_err(|_| LimboError::OutOfMemory)?;
            let mut base = 0usize;
            for &w in *words {
                let mut m = w;
                if m != 0 {
                    let vw = valid.word_at(range.start.saturating_add(base));
                    while m != 0 {
                        let tz_u32 = m.trailing_zeros();
                        let tz = usize::try_from(tz_u32).unwrap_or(0);
                        m &= m.wrapping_sub(1);
                        let off = base.saturating_add(tz);
                        if let Some(&k) = gs.get(off) {
                            let pos = row_pos(range.start.saturating_add(off));
                            let ok = (vw & 1u64.wrapping_shl(tz_u32)) != 0;
                            let s = if ok {
                                ig.get_or_insert_int(k, pos, q, &mut p.bytes, charge)?
                            } else {
                                ig.get_or_insert_null(pos, q, &mut p.bytes, charge)?
                            };
                            sparse.push((off, s));
                        }
                    }
                }
                base = base.saturating_add(bits);
            }
            for (j, &a) in q.aggs.iter().enumerate() {
                if let Some(col) = ig.acc_cols.get_mut(j) {
                    fold_acc_col_by_sparse_slots(col, a, g, range.clone(), &sparse, ctx.at)?;
                }
            }
            return Ok(true);
        }
    }
    let dense_all = matches!(sel, Selection::Range(_));
    for (j, &a) in q.aggs.iter().enumerate() {
        if let Some(col) = ig.acc_cols.get_mut(j) {
            fold_acc_col_by_row_slots(col, a, g, range.clone(), row_slots, dense_all, ctx.at)?;
        }
    }
    Ok(true)
}

/// Folds a single granule into `IntGroups` when every row belongs to one slot (missing/all-NULL
/// group column): delegates directly to typed ungrouped folding for that slot.
fn fold_int_single_slot(
    ig: &mut IntGroups,
    slot: usize,
    q: &Query,
    g: &Granule,
    sel: &Selection<'_>,
    selected: usize,
    at: u64,
) -> Result<bool> {
    let mut used_simd = false;
    for (j, &a) in q.aggs.iter().enumerate() {
        if let Some(col) = ig.acc_cols.get_mut(j) {
            col.promote_to_generic();
            if let AccCol::Generic(accs) = col {
                if let Some(acc) = accs.get_mut(slot) {
                    if fold_ungrouped_agg(acc, a, g, sel, selected, at)? {
                        used_simd = true;
                    }
                }
            }
        }
    }
    Ok(used_simd)
}

struct DirectView<'a> {
    gs: &'a [i64],
    range: Range<usize>,
    min: i64,
    slots: &'a [u32],
    row_base: u64,
}

impl DirectView<'_> {
    #[inline(always)]
    fn slot_of(&self, k: i64) -> Option<usize> {
        let off = direct_offset(k, self.min, self.slots.len())?;
        let s = *self.slots.get(off)?;
        if s == EMPTY_SLOT {
            None
        } else {
            usize::try_from(s).ok()
        }
    }
}

/// Ultra-fast direct-indexed `IntGroups` pass: zero temporary `row_slots` allocation, L1-resident
/// offset lookup, and fused slot registration + `COUNT(*)` in pass 1.
fn fold_int_groups_direct(
    p: &mut Partial,
    gs: &[i64],
    range: Range<usize>,
    at: u64,
    q: &Query,
    g: &Granule,
    charge: &mut Charge<'_>,
) -> Result<()> {
    let Groups::IntKeys(ig) = &mut p.groups else {
        return Err(LimboError::InternalError(
            "column scan: IntKeys state expected".into(),
        ));
    };
    let p_bytes = &mut p.bytes;
    let row_base = at.saturating_add(u64::try_from(range.start).unwrap_or(u64::MAX));
    let IntIndex::Direct { min, .. } = ig.index else {
        return Err(LimboError::InternalError(
            "column scan: Direct index expected".into(),
        ));
    };
    let fused_count = q.aggs.iter().position(|&a| match a {
        Agg::Count => true,
        Agg::CountOf(c) => g.column(c).is_some_and(|v| v.valid.is_none()),
        _ => false,
    });
    for (off, &k) in gs.iter().enumerate() {
        let slot_u32 = match &ig.index {
            IntIndex::Direct { slots, .. } => {
                let idx = direct_offset(k, min, slots.len()).ok_or_else(|| {
                    LimboError::InternalError("column scan: key outside granule summary".into())
                })?;
                let existing = slots.get(idx).copied().unwrap_or(EMPTY_SLOT);
                if existing != EMPTY_SLOT {
                    existing
                } else {
                    let s = ig.alloc_slot(
                        Some(k),
                        row_base.saturating_add(u64::try_from(off).unwrap_or(u64::MAX)),
                        q,
                        p_bytes,
                        charge,
                    )?;
                    if let IntIndex::Direct { slots, .. } = &mut ig.index {
                        if let Some(entry) = slots.get_mut(idx) {
                            *entry = s;
                        }
                    }
                    s
                }
            }
            IntIndex::Hash { .. } => {
                return Err(LimboError::InternalError(
                    "column scan: Direct index unexpectedly changed".into(),
                ));
            }
        };
        if let Some(cj) = fused_count {
            if let (Some(AccCol::Count(counts)), Ok(slot)) =
                (ig.acc_cols.get_mut(cj), usize::try_from(slot_u32))
            {
                if let Some(n) = counts.get_mut(slot) {
                    *n = n.checked_add(1).ok_or_else(overflow)?;
                }
            }
        }
    }

    let IntIndex::Direct {
        slots: direct_slots,
        ..
    } = &ig.index
    else {
        return Ok(());
    };
    for (j, &a) in q.aggs.iter().enumerate() {
        if fused_count == Some(j) {
            continue;
        }
        let Some(col) = ig.acc_cols.get_mut(j) else {
            continue;
        };
        let view = DirectView {
            gs,
            range: range.clone(),
            min,
            slots: direct_slots,
            row_base,
        };
        fold_acc_col_direct(col, a, g, &view)?;
    }
    Ok(())
}

fn fold_acc_col_direct(col: &mut AccCol, a: Agg, g: &Granule, view: &DirectView<'_>) -> Result<()> {
    let gs = view.gs;
    let range = view.range.clone();
    let row_base = view.row_base;
    let slot_of = |k: i64| view.slot_of(k);
    match a {
        Agg::Count => {
            if let AccCol::Count(counts) = col {
                for &k in gs {
                    if let Some(s) = slot_of(k) {
                        if let Some(n) = counts.get_mut(s) {
                            *n = n.checked_add(1).ok_or_else(overflow)?;
                        }
                    }
                }
            }
            return Ok(());
        }
        Agg::SumCase(case) | Agg::SumCaseInOrder(case) => {
            for (off, &k) in gs.iter().enumerate() {
                if let Some(s) = slot_of(k) {
                    let row = range.start.saturating_add(off);
                    let cell = case_value(case, |c| g.cell(c, row))?;
                    fold_acc_col_cell(
                        col,
                        s,
                        &cell,
                        row_base.saturating_add(u64::try_from(off).unwrap_or(u64::MAX)),
                    )?;
                }
            }
            return Ok(());
        }
        _ => {}
    }
    let Some(c) = a.col() else {
        return Ok(());
    };
    let Some(v) = g.column(c) else {
        return Ok(());
    };
    match (col, &v.data) {
        (AccCol::Count(counts), _) => match &v.valid {
            None => {
                for &k in gs {
                    if let Some(s) = slot_of(k) {
                        if let Some(n) = counts.get_mut(s) {
                            *n = n.checked_add(1).ok_or_else(overflow)?;
                        }
                    }
                }
            }
            Some(valid) => {
                if let Some(vs) = valid.get(range) {
                    for (&k, &ok) in gs.iter().zip(vs) {
                        if ok {
                            if let Some(s) = slot_of(k) {
                                if let Some(n) = counts.get_mut(s) {
                                    *n = n.checked_add(1).ok_or_else(overflow)?;
                                }
                            }
                        }
                    }
                }
            }
        },
        (AccCol::AvgInOrder(avgs), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&k, &r) in gs.iter().zip(xs) {
                            if let Some(s) = slot_of(k) {
                                if let Some(avg) = avgs.get_mut(s) {
                                    avg.step_real(r)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&k, &r), &ok) in gs.iter().zip(xs).zip(vs) {
                                if ok {
                                    if let Some(s) = slot_of(k) {
                                        if let Some(avg) = avgs.get_mut(s) {
                                            avg.step_real(r)?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::AvgInOrder(avgs), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&k, &x) in gs.iter().zip(xs) {
                            if let Some(s) = slot_of(k) {
                                if let Some(avg) = avgs.get_mut(s) {
                                    avg.step_int(x)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&k, &x), &ok) in gs.iter().zip(xs).zip(vs) {
                                if ok {
                                    if let Some(s) = slot_of(k) {
                                        if let Some(avg) = avgs.get_mut(s) {
                                            avg.step_int(x)?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::SumInOrder(sums), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&k, &r) in gs.iter().zip(xs) {
                            if let Some(s) = slot_of(k) {
                                if let Some(sum) = sums.get_mut(s) {
                                    sum.step_real(r)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&k, &r), &ok) in gs.iter().zip(xs).zip(vs) {
                                if ok {
                                    if let Some(s) = slot_of(k) {
                                        if let Some(sum) = sums.get_mut(s) {
                                            sum.step_real(r)?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::SumInOrder(sums), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&k, &x) in gs.iter().zip(xs) {
                            if let Some(s) = slot_of(k) {
                                if let Some(sum) = sums.get_mut(s) {
                                    sum.step_int(x)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&k, &x), &ok) in gs.iter().zip(xs).zip(vs) {
                                if ok {
                                    if let Some(s) = slot_of(k) {
                                        if let Some(sum) = sums.get_mut(s) {
                                            sum.step_int(x)?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::Sum(sums), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&k, &x) in gs.iter().zip(xs) {
                            if let Some(s) = slot_of(k) {
                                if let Some(sum) = sums.get_mut(s) {
                                    sum.fold_int(x)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&k, &x), &ok) in gs.iter().zip(xs).zip(vs) {
                                if ok {
                                    if let Some(s) = slot_of(k) {
                                        if let Some(sum) = sums.get_mut(s) {
                                            sum.fold_int(x)?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::Sum(sums), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&k, &r) in gs.iter().zip(xs) {
                            if let Some(s) = slot_of(k) {
                                if let Some(sum) = sums.get_mut(s) {
                                    sum.fold_real(r)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&k, &r), &ok) in gs.iter().zip(xs).zip(vs) {
                                if ok {
                                    if let Some(s) = slot_of(k) {
                                        if let Some(sum) = sums.get_mut(s) {
                                            sum.fold_real(r)?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::Sum(_), Data::Text { .. }) => {}
        (AccCol::Avg(avgs), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&k, &x) in gs.iter().zip(xs) {
                            if let Some(s) = slot_of(k) {
                                if let Some((sum, magnitude)) = avgs.get_mut(s) {
                                    *magnitude = magnitude
                                        .checked_add(u128::from(x.unsigned_abs()))
                                        .ok_or_else(overflow)?;
                                    sum.fold_int(x)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&k, &x), &ok) in gs.iter().zip(xs).zip(vs) {
                                if ok {
                                    if let Some(s) = slot_of(k) {
                                        if let Some((sum, magnitude)) = avgs.get_mut(s) {
                                            *magnitude = magnitude
                                                .checked_add(u128::from(x.unsigned_abs()))
                                                .ok_or_else(overflow)?;
                                            sum.fold_int(x)?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::Avg(avgs), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&k, &r) in gs.iter().zip(xs) {
                            if let Some(s) = slot_of(k) {
                                if let Some((sum, _)) = avgs.get_mut(s) {
                                    sum.fold_real(r)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&k, &r), &ok) in gs.iter().zip(xs).zip(vs) {
                                if ok {
                                    if let Some(s) = slot_of(k) {
                                        if let Some((sum, _)) = avgs.get_mut(s) {
                                            sum.fold_real(r)?;
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::Avg(_), Data::Text { .. }) => {}
        (AccCol::IntExtreme { want_min, best }, Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                let want_min = *want_min;
                match &v.valid {
                    None => {
                        if want_min {
                            for (off, (&k, &x)) in gs.iter().zip(xs).enumerate() {
                                if let Some(s) = slot_of(k) {
                                    if let Some(b) = best.get_mut(s) {
                                        if b.is_none_or(|(cur, _)| x < cur) {
                                            *b = Some((
                                                x,
                                                row_base.saturating_add(
                                                    u64::try_from(off).unwrap_or(u64::MAX),
                                                ),
                                            ));
                                        }
                                    }
                                }
                            }
                        } else {
                            for (off, (&k, &x)) in gs.iter().zip(xs).enumerate() {
                                if let Some(s) = slot_of(k) {
                                    if let Some(b) = best.get_mut(s) {
                                        if b.is_none_or(|(cur, _)| x > cur) {
                                            *b = Some((
                                                x,
                                                row_base.saturating_add(
                                                    u64::try_from(off).unwrap_or(u64::MAX),
                                                ),
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for (off, ((&k, &x), &ok)) in gs.iter().zip(xs).zip(vs).enumerate() {
                                if ok {
                                    if let Some(s) = slot_of(k) {
                                        if let Some(b) = best.get_mut(s) {
                                            let better = b.is_none_or(|(cur, _)| {
                                                if want_min {
                                                    x < cur
                                                } else {
                                                    x > cur
                                                }
                                            });
                                            if better {
                                                *b = Some((
                                                    x,
                                                    row_base.saturating_add(
                                                        u64::try_from(off).unwrap_or(u64::MAX),
                                                    ),
                                                ));
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (col, _) => {
            if matches!(col, AccCol::IntExtreme { .. }) {
                col.promote_to_generic();
            }
            for (off, &k) in gs.iter().enumerate() {
                if let Some(s) = slot_of(k) {
                    let row = range.start.saturating_add(off);
                    let cell = v.cell(row);
                    fold_acc_col_cell(
                        col,
                        s,
                        &cell,
                        row_base.saturating_add(u64::try_from(off).unwrap_or(u64::MAX)),
                    )?;
                }
            }
        }
    }
    Ok(())
}

/// Folds one aggregate column into `AccCol` using precomputed `row_slots` (`EMPTY_SLOT` for
/// unselected rows when `!dense_all`).
fn fold_acc_col_by_sparse_slots(
    col: &mut AccCol,
    a: Agg,
    g: &Granule,
    range: Range<usize>,
    sparse: &[(usize, u32)],
    at: u64,
) -> Result<()> {
    let row_base = at.saturating_add(u64::try_from(range.start).unwrap_or(u64::MAX));
    match a {
        Agg::Count => {
            if let AccCol::Count(counts) = col {
                for &(_, s) in sparse {
                    if let Some(n) = usize::try_from(s).ok().and_then(|i| counts.get_mut(i)) {
                        *n = n.checked_add(1).ok_or_else(overflow)?;
                    }
                }
            }
            return Ok(());
        }
        Agg::SumCase(case) | Agg::SumCaseInOrder(case) => {
            for &(off, s) in sparse {
                if let Ok(slot) = usize::try_from(s) {
                    let row = range.start.saturating_add(off);
                    let cell = case_value(case, |c| g.cell(c, row))?;
                    fold_acc_col_cell(
                        col,
                        slot,
                        &cell,
                        row_base.saturating_add(u64::try_from(off).unwrap_or(u64::MAX)),
                    )?;
                }
            }
            return Ok(());
        }
        _ => {}
    }
    let Some(c) = a.col() else {
        return Ok(());
    };
    let Some(v) = g.column(c) else {
        return Ok(());
    };
    match (col, &v.data) {
        (AccCol::Count(counts), _) => match &v.valid {
            None => {
                for &(_, s) in sparse {
                    if let Some(n) = usize::try_from(s).ok().and_then(|i| counts.get_mut(i)) {
                        *n = n.checked_add(1).ok_or_else(overflow)?;
                    }
                }
            }
            Some(valid) => {
                for &(off, s) in sparse {
                    if valid.bit(range.start.saturating_add(off)) {
                        if let Some(n) = usize::try_from(s).ok().and_then(|i| counts.get_mut(i)) {
                            *n = n.checked_add(1).ok_or_else(overflow)?;
                        }
                    }
                }
            }
        },
        (AccCol::SumInOrder(sums), Data::Real(xs)) => match &v.valid {
            None => {
                for &(off, s) in sparse {
                    if let (Some(&r), Some(sum)) = (
                        xs.get(range.start.saturating_add(off)),
                        usize::try_from(s).ok().and_then(|i| sums.get_mut(i)),
                    ) {
                        sum.step_real(r)?;
                    }
                }
            }
            Some(valid) => {
                for &(off, s) in sparse {
                    let row = range.start.saturating_add(off);
                    if valid.bit(row) {
                        if let (Some(&r), Some(sum)) = (
                            xs.get(row),
                            usize::try_from(s).ok().and_then(|i| sums.get_mut(i)),
                        ) {
                            sum.step_real(r)?;
                        }
                    }
                }
            }
        },
        (AccCol::AvgInOrder(avgs), Data::Real(xs)) => match &v.valid {
            None => {
                for &(off, s) in sparse {
                    if let (Some(&r), Some(avg)) = (
                        xs.get(range.start.saturating_add(off)),
                        usize::try_from(s).ok().and_then(|i| avgs.get_mut(i)),
                    ) {
                        avg.step_real(r)?;
                    }
                }
            }
            Some(valid) => {
                for &(off, s) in sparse {
                    let row = range.start.saturating_add(off);
                    if valid.bit(row) {
                        if let (Some(&r), Some(avg)) = (
                            xs.get(row),
                            usize::try_from(s).ok().and_then(|i| avgs.get_mut(i)),
                        ) {
                            avg.step_real(r)?;
                        }
                    }
                }
            }
        },
        (AccCol::SumInOrder(sums), Data::Int(xs)) => match &v.valid {
            None => {
                for &(off, s) in sparse {
                    if let (Some(&x), Some(sum)) = (
                        xs.get(range.start.saturating_add(off)),
                        usize::try_from(s).ok().and_then(|i| sums.get_mut(i)),
                    ) {
                        sum.step_int(x)?;
                    }
                }
            }
            Some(valid) => {
                for &(off, s) in sparse {
                    let row = range.start.saturating_add(off);
                    if valid.bit(row) {
                        if let (Some(&x), Some(sum)) = (
                            xs.get(row),
                            usize::try_from(s).ok().and_then(|i| sums.get_mut(i)),
                        ) {
                            sum.step_int(x)?;
                        }
                    }
                }
            }
        },
        (AccCol::AvgInOrder(avgs), Data::Int(xs)) => match &v.valid {
            None => {
                for &(off, s) in sparse {
                    if let (Some(&x), Some(avg)) = (
                        xs.get(range.start.saturating_add(off)),
                        usize::try_from(s).ok().and_then(|i| avgs.get_mut(i)),
                    ) {
                        avg.step_int(x)?;
                    }
                }
            }
            Some(valid) => {
                for &(off, s) in sparse {
                    let row = range.start.saturating_add(off);
                    if valid.bit(row) {
                        if let (Some(&x), Some(avg)) = (
                            xs.get(row),
                            usize::try_from(s).ok().and_then(|i| avgs.get_mut(i)),
                        ) {
                            avg.step_int(x)?;
                        }
                    }
                }
            }
        },
        (col, _) => {
            for &(off, s) in sparse {
                if let Ok(slot) = usize::try_from(s) {
                    let row = range.start.saturating_add(off);
                    let cell = v.cell(row);
                    fold_acc_col_cell(
                        col,
                        slot,
                        &cell,
                        row_base.saturating_add(u64::try_from(off).unwrap_or(u64::MAX)),
                    )?;
                }
            }
        }
    }
    Ok(())
}

fn fold_acc_col_by_row_slots(
    col: &mut AccCol,
    a: Agg,
    g: &Granule,
    range: Range<usize>,
    row_slots: &[u32],
    dense_all: bool,
    at: u64,
) -> Result<()> {
    let row_base = at.saturating_add(u64::try_from(range.start).unwrap_or(u64::MAX));
    match a {
        Agg::Count => {
            if let AccCol::Count(counts) = col {
                for &s in row_slots {
                    if dense_all || s != EMPTY_SLOT {
                        if let Some(n) = usize::try_from(s).ok().and_then(|i| counts.get_mut(i)) {
                            *n = n.checked_add(1).ok_or_else(overflow)?;
                        }
                    }
                }
            }
            return Ok(());
        }
        Agg::SumCase(case) | Agg::SumCaseInOrder(case) => {
            for (off, &s) in row_slots.iter().enumerate() {
                if dense_all || s != EMPTY_SLOT {
                    if let Ok(slot) = usize::try_from(s) {
                        let row = range.start.saturating_add(off);
                        let cell = case_value(case, |c| g.cell(c, row))?;
                        fold_acc_col_cell(
                            col,
                            slot,
                            &cell,
                            row_base.saturating_add(u64::try_from(off).unwrap_or(u64::MAX)),
                        )?;
                    }
                }
            }
            return Ok(());
        }
        _ => {}
    }
    let Some(c) = a.col() else {
        return Ok(());
    };
    let Some(v) = g.column(c) else {
        return Ok(());
    };
    match (col, &v.data) {
        (AccCol::Count(counts), _) => match &v.valid {
            None => {
                for &s in row_slots {
                    if dense_all || s != EMPTY_SLOT {
                        if let Some(n) = usize::try_from(s).ok().and_then(|i| counts.get_mut(i)) {
                            *n = n.checked_add(1).ok_or_else(overflow)?;
                        }
                    }
                }
            }
            Some(valid) => {
                if let Some(vs) = valid.get(range) {
                    for (&s, &ok) in row_slots.iter().zip(vs) {
                        if ok && (dense_all || s != EMPTY_SLOT) {
                            if let Some(n) = usize::try_from(s).ok().and_then(|i| counts.get_mut(i))
                            {
                                *n = n.checked_add(1).ok_or_else(overflow)?;
                            }
                        }
                    }
                }
            }
        },
        (AccCol::AvgInOrder(avgs), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&s, &r) in row_slots.iter().zip(xs) {
                            if dense_all || s != EMPTY_SLOT {
                                if let Some(avg) =
                                    usize::try_from(s).ok().and_then(|i| avgs.get_mut(i))
                                {
                                    avg.step_real(r)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&s, &r), &ok) in row_slots.iter().zip(xs).zip(vs) {
                                if ok && (dense_all || s != EMPTY_SLOT) {
                                    if let Some(avg) =
                                        usize::try_from(s).ok().and_then(|i| avgs.get_mut(i))
                                    {
                                        avg.step_real(r)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::AvgInOrder(avgs), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&s, &x) in row_slots.iter().zip(xs) {
                            if dense_all || s != EMPTY_SLOT {
                                if let Some(avg) =
                                    usize::try_from(s).ok().and_then(|i| avgs.get_mut(i))
                                {
                                    avg.step_int(x)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&s, &x), &ok) in row_slots.iter().zip(xs).zip(vs) {
                                if ok && (dense_all || s != EMPTY_SLOT) {
                                    if let Some(avg) =
                                        usize::try_from(s).ok().and_then(|i| avgs.get_mut(i))
                                    {
                                        avg.step_int(x)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::SumInOrder(sums), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&s, &r) in row_slots.iter().zip(xs) {
                            if dense_all || s != EMPTY_SLOT {
                                if let Some(sum) =
                                    usize::try_from(s).ok().and_then(|i| sums.get_mut(i))
                                {
                                    sum.step_real(r)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&s, &r), &ok) in row_slots.iter().zip(xs).zip(vs) {
                                if ok && (dense_all || s != EMPTY_SLOT) {
                                    if let Some(sum) =
                                        usize::try_from(s).ok().and_then(|i| sums.get_mut(i))
                                    {
                                        sum.step_real(r)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::SumInOrder(sums), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&s, &x) in row_slots.iter().zip(xs) {
                            if dense_all || s != EMPTY_SLOT {
                                if let Some(sum) =
                                    usize::try_from(s).ok().and_then(|i| sums.get_mut(i))
                                {
                                    sum.step_int(x)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&s, &x), &ok) in row_slots.iter().zip(xs).zip(vs) {
                                if ok && (dense_all || s != EMPTY_SLOT) {
                                    if let Some(sum) =
                                        usize::try_from(s).ok().and_then(|i| sums.get_mut(i))
                                    {
                                        sum.step_int(x)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::Sum(sums), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&s, &x) in row_slots.iter().zip(xs) {
                            if dense_all || s != EMPTY_SLOT {
                                if let Some(sum) =
                                    usize::try_from(s).ok().and_then(|i| sums.get_mut(i))
                                {
                                    sum.fold_int(x)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&s, &x), &ok) in row_slots.iter().zip(xs).zip(vs) {
                                if ok && (dense_all || s != EMPTY_SLOT) {
                                    if let Some(sum) =
                                        usize::try_from(s).ok().and_then(|i| sums.get_mut(i))
                                    {
                                        sum.fold_int(x)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::Sum(sums), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&s, &r) in row_slots.iter().zip(xs) {
                            if dense_all || s != EMPTY_SLOT {
                                if let Some(sum) =
                                    usize::try_from(s).ok().and_then(|i| sums.get_mut(i))
                                {
                                    sum.fold_real(r)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&s, &r), &ok) in row_slots.iter().zip(xs).zip(vs) {
                                if ok && (dense_all || s != EMPTY_SLOT) {
                                    if let Some(sum) =
                                        usize::try_from(s).ok().and_then(|i| sums.get_mut(i))
                                    {
                                        sum.fold_real(r)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::Sum(_), Data::Text { .. }) => {}
        (AccCol::Avg(avgs), Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&s, &x) in row_slots.iter().zip(xs) {
                            if dense_all || s != EMPTY_SLOT {
                                if let Some((sum, magnitude)) =
                                    usize::try_from(s).ok().and_then(|i| avgs.get_mut(i))
                                {
                                    *magnitude = magnitude
                                        .checked_add(u128::from(x.unsigned_abs()))
                                        .ok_or_else(overflow)?;
                                    sum.fold_int(x)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&s, &x), &ok) in row_slots.iter().zip(xs).zip(vs) {
                                if ok && (dense_all || s != EMPTY_SLOT) {
                                    if let Some((sum, magnitude)) =
                                        usize::try_from(s).ok().and_then(|i| avgs.get_mut(i))
                                    {
                                        *magnitude = magnitude
                                            .checked_add(u128::from(x.unsigned_abs()))
                                            .ok_or_else(overflow)?;
                                        sum.fold_int(x)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::Avg(avgs), Data::Real(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                match &v.valid {
                    None => {
                        for (&s, &r) in row_slots.iter().zip(xs) {
                            if dense_all || s != EMPTY_SLOT {
                                if let Some((sum, _)) =
                                    usize::try_from(s).ok().and_then(|i| avgs.get_mut(i))
                                {
                                    sum.fold_real(r)?;
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for ((&s, &r), &ok) in row_slots.iter().zip(xs).zip(vs) {
                                if ok && (dense_all || s != EMPTY_SLOT) {
                                    if let Some((sum, _)) =
                                        usize::try_from(s).ok().and_then(|i| avgs.get_mut(i))
                                    {
                                        sum.fold_real(r)?;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (AccCol::Avg(_), Data::Text { .. }) => {}
        (AccCol::IntExtreme { want_min, best }, Data::Int(xs)) => {
            if let Some(xs) = xs.get(range.clone()) {
                let want_min = *want_min;
                match &v.valid {
                    None => {
                        for (off, (&s, &x)) in row_slots.iter().zip(xs).enumerate() {
                            if dense_all || s != EMPTY_SLOT {
                                if let Some(b) =
                                    usize::try_from(s).ok().and_then(|i| best.get_mut(i))
                                {
                                    let better =
                                        b.is_none_or(
                                            |(cur, _)| {
                                                if want_min {
                                                    x < cur
                                                } else {
                                                    x > cur
                                                }
                                            },
                                        );
                                    if better {
                                        *b = Some((
                                            x,
                                            row_base.saturating_add(
                                                u64::try_from(off).unwrap_or(u64::MAX),
                                            ),
                                        ));
                                    }
                                }
                            }
                        }
                    }
                    Some(valid) => {
                        if let Some(vs) = valid.get(range) {
                            for (off, ((&s, &x), &ok)) in
                                row_slots.iter().zip(xs).zip(vs).enumerate()
                            {
                                if ok && (dense_all || s != EMPTY_SLOT) {
                                    if let Some(b) =
                                        usize::try_from(s).ok().and_then(|i| best.get_mut(i))
                                    {
                                        let better =
                                            b.is_none_or(
                                                |(cur, _)| {
                                                    if want_min {
                                                        x < cur
                                                    } else {
                                                        x > cur
                                                    }
                                                },
                                            );
                                        if better {
                                            *b = Some((
                                                x,
                                                row_base.saturating_add(
                                                    u64::try_from(off).unwrap_or(u64::MAX),
                                                ),
                                            ));
                                        }
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        (col, _) => {
            if matches!(col, AccCol::IntExtreme { .. }) {
                col.promote_to_generic();
            }
            for (off, &s) in row_slots.iter().enumerate() {
                if dense_all || s != EMPTY_SLOT {
                    if let Ok(slot) = usize::try_from(s) {
                        let row = range.start.saturating_add(off);
                        let cell = v.cell(row);
                        fold_acc_col_cell(
                            col,
                            slot,
                            &cell,
                            row_base.saturating_add(u64::try_from(off).unwrap_or(u64::MAX)),
                        )?;
                    }
                }
            }
        }
    }
    Ok(())
}

fn fold_acc_col_cell(col: &mut AccCol, slot: usize, cell: &Cell, pos: u64) -> Result<()> {
    if *cell == Cell::Null {
        return Ok(());
    }
    match col {
        AccCol::Count(v) => {
            if let Some(n) = v.get_mut(slot) {
                *n = n.checked_add(1).ok_or_else(overflow)?;
            }
        }
        AccCol::Sum(v) => {
            if let Some(sum) = v.get_mut(slot) {
                match cell {
                    Cell::Int(x) => sum.fold_int(*x)?,
                    Cell::Real(r) => sum.fold_real(*r)?,
                    _ => {}
                }
            }
        }
        AccCol::Avg(v) => {
            if let Some((sum, magnitude)) = v.get_mut(slot) {
                match cell {
                    Cell::Int(x) => {
                        *magnitude = magnitude
                            .checked_add(u128::from(x.unsigned_abs()))
                            .ok_or_else(overflow)?;
                        sum.fold_int(*x)?;
                    }
                    Cell::Real(r) => sum.fold_real(*r)?,
                    _ => {}
                }
            }
        }
        AccCol::SumInOrder(v) => {
            if let Some(sum) = v.get_mut(slot) {
                match cell {
                    Cell::Int(x) => sum.step_int(*x)?,
                    Cell::Real(r) => sum.step_real(*r)?,
                    Cell::Text(_) | Cell::Blob(_) => return Err(not_summed()),
                    Cell::Null => {}
                }
            }
        }
        AccCol::AvgInOrder(v) => {
            if let Some(avg) = v.get_mut(slot) {
                match cell {
                    Cell::Int(x) => avg.step_int(*x)?,
                    Cell::Real(r) => avg.step_real(*r)?,
                    Cell::Text(_) | Cell::Blob(_) => return Err(not_summed()),
                    Cell::Null => {}
                }
            }
        }
        AccCol::IntExtreme { .. } => {
            col.promote_to_generic();
            if let AccCol::Generic(v) = col {
                if let Some(acc) = v.get_mut(slot) {
                    acc.fold(cell, pos)?;
                }
            }
        }
        AccCol::Generic(v) => {
            if let Some(acc) = v.get_mut(slot) {
                acc.fold(cell, pos)?;
            }
        }
    }
    Ok(())
}

/// Folds a granule's selected rows into generic multi-column or non-`Int` groups (T-CS.4.1).
fn fold_groups_generic(
    q: &Query,
    g: &Granule,
    sel: &Selection<'_>,
    at: u64,
    p: &mut Partial,
    charge: &mut Charge<'_>,
) -> Result<()> {
    let range = sel.range();
    let pos = |i: usize| at.saturating_add(u64::try_from(i).unwrap_or(u64::MAX));
    let mut local: BTreeMap<Key, usize> = BTreeMap::new();
    let mut first: Vec<usize> = Vec::new();
    let mut slots: Vec<Option<usize>> = vec![None; range.len()];
    match sel {
        Selection::Range(_) => {
            for (off, slot) in slots.iter_mut().enumerate() {
                let i = range.start.saturating_add(off);
                let next = first.len();
                let at_slot = *local
                    .entry(Key(q.group.iter().map(|c| g.cell(*c, i)).collect()))
                    .or_insert(next);
                if at_slot == next {
                    first.push(i);
                }
                *slot = Some(at_slot);
            }
        }
        Selection::BitMask { words, .. } => {
            let bits = word_bits();
            let mut base = 0usize;
            for &w in *words {
                let mut m = w;
                while m != 0 {
                    let tz = usize::try_from(m.trailing_zeros()).unwrap_or(0);
                    m &= m.wrapping_sub(1);
                    let off = base.saturating_add(tz);
                    if let Some(slot) = slots.get_mut(off) {
                        let i = range.start.saturating_add(off);
                        let next = first.len();
                        let at_slot = *local
                            .entry(Key(q.group.iter().map(|c| g.cell(*c, i)).collect()))
                            .or_insert(next);
                        if at_slot == next {
                            first.push(i);
                        }
                        *slot = Some(at_slot);
                    }
                }
                base = base.saturating_add(bits);
            }
        }
    }
    let mut accs: Vec<Vec<Acc>> = first
        .iter()
        .map(|_| q.aggs.iter().map(|a| Acc::new(*a)).collect())
        .collect();
    for (j, a) in q.aggs.iter().enumerate() {
        fold_slots(&mut accs, j, *a, g, range.start, &slots, at)?;
    }
    let mut keys: Vec<Option<Key>> = vec![None; first.len()];
    for (k, s) in local {
        if let Some(x) = keys.get_mut(s) {
            *x = Some(k);
        }
    }
    for ((key, row), mine) in keys.into_iter().zip(&first).zip(&accs) {
        let Some(key) = key else {
            return Err(LimboError::InternalError(
                "column scan: a granule's group without its key".into(),
            ));
        };
        let theirs = group(q, p, key, pos(*row), charge)?;
        for (a, b) in theirs.iter_mut().zip(mine) {
            a.merge(b)?;
        }
    }
    Ok(())
}

/// Folds a granule's selected rows into generic groups one row at a time, in key order.
fn fold_in_order_generic(
    q: &Query,
    g: &Granule,
    sel: &Selection<'_>,
    at: u64,
    p: &mut Partial,
    charge: &mut Charge<'_>,
) -> Result<()> {
    let fold_row = |i: usize| -> Result<()> {
        let pos = at.saturating_add(u64::try_from(i).unwrap_or(u64::MAX));
        let key = Key(q.group.iter().map(|c| g.cell(*c, i)).collect());
        let accs = group(q, p, key, pos, charge)?;
        for (acc, a) in accs.iter_mut().zip(&q.aggs) {
            acc.fold(&a.input(|c| g.cell(c, i))?, pos)?;
        }
        Ok(())
    };
    visit_selected_rows(sel, fold_row)
}

/// Each slot's first row holding its least (or greatest) value, over a typed vector, compared in
/// its own type; None for a vector whose values mix types (those are compared one by one).
/// `rows` gives each selected row with a value, and its slot (below `slots`).
fn extremes(
    v: &Vector,
    rows: impl Iterator<Item = (usize, usize)>,
    slots: usize,
    want_min: bool,
) -> Option<Vec<Option<usize>>> {
    match &v.data {
        Data::Int(xs) => Some(pick(rows, slots, want_min, |i, j| {
            match (xs.get(i), xs.get(j)) {
                (Some(a), Some(b)) => a.cmp(b),
                _ => Ordering::Equal,
            }
        })),
        Data::Real(xs) => Some(pick(rows, slots, want_min, |i, j| {
            match (xs.get(i), xs.get(j)) {
                (Some(a), Some(b)) => reals(*a, *b),
                _ => Ordering::Equal,
            }
        })),
        Data::Text { bytes, offsets } => {
            let at = |i: usize| offsets.text(bytes, i).unwrap_or(&[]);
            Some(pick(rows, slots, want_min, |i, j| at(i).cmp(at(j))))
        }
        Data::Mixed(_) => None,
    }
}

/// [`extremes`] by `cmp`, row against row: ties keep the earlier row.
fn pick(
    rows: impl Iterator<Item = (usize, usize)>,
    slots: usize,
    want_min: bool,
    cmp: impl Fn(usize, usize) -> Ordering,
) -> Vec<Option<usize>> {
    let want = if want_min {
        Ordering::Less
    } else {
        Ordering::Greater
    };
    let mut best: Vec<Option<usize>> = vec![None; slots];
    for (i, s) in rows {
        if let Some(b) = best.get_mut(s) {
            if (*b).is_none_or(|j| cmp(i, j) == want) {
                *b = Some(i);
            }
        }
    }
    best
}

/// Slot `s`'s accumulator for aggregate `j`.
fn slot(accs: &mut [Vec<Acc>], s: usize, j: usize) -> Option<&mut Acc> {
    accs.get_mut(s).and_then(|x| x.get_mut(j))
}

/// Aggregate `j` of each slot's accumulators, folded over its column's vector starting at
/// `start_row`: `slots[off]` holds row `start_row + off`'s slot (None: not selected).
fn fold_slots(
    accs: &mut [Vec<Acc>],
    j: usize,
    a: Agg,
    g: &Granule,
    start_row: usize,
    slots: &[Option<usize>],
    at: u64,
) -> Result<()> {
    let pos = |i: usize| at.saturating_add(u64::try_from(i).unwrap_or(u64::MAX));
    let count = |n: &mut u64| -> Result<()> {
        *n = n.checked_add(1).ok_or_else(overflow)?;
        Ok(())
    };
    let Some(c) = a.col() else {
        for s in slots.iter().flatten() {
            if let Some(Acc::Count(n)) = slot(accs, *s, j) {
                count(n)?;
            }
        }
        return Ok(());
    };
    let Some(v) = g.column(c) else {
        return Ok(());
    };
    let valid = |i: usize| v.is_valid(i);
    let rows = || {
        slots.iter().enumerate().filter_map(move |(off, s)| {
            let i = start_row.saturating_add(off);
            (*s).filter(|_| valid(i)).map(|s| (i, s))
        })
    };
    match (a, &v.data) {
        (Agg::CountOf(_), _) => {
            for (_, s) in rows() {
                if let Some(Acc::Count(n)) = slot(accs, s, j) {
                    count(n)?;
                }
            }
        }
        (Agg::Sum(_), Data::Int(xs)) => {
            for (i, s) in rows() {
                if let (Some(Acc::Sum(sum)), Some(x)) = (slot(accs, s, j), xs.get(i)) {
                    sum.fold_int(*x)?;
                }
            }
        }
        (Agg::Sum(_), Data::Real(xs)) => {
            for (i, s) in rows() {
                if let (Some(Acc::Sum(sum)), Some(x)) = (slot(accs, s, j), xs.get(i)) {
                    sum.fold_real(*x)?;
                }
            }
        }
        (Agg::Sum(_), Data::Text { .. }) => {}
        (Agg::Min(_) | Agg::Max(_), _) => {
            let want_min = matches!(a, Agg::Min(_));
            match extremes(v, rows(), accs.len(), want_min) {
                Some(best) => {
                    for (s, b) in best.into_iter().enumerate() {
                        if let (Some(i), Some(m)) = (b, slot(accs, s, j)) {
                            m.fold(&v.cell(i), pos(i))?;
                        }
                    }
                }
                None => {
                    for (i, s) in rows() {
                        if let Some(m) = slot(accs, s, j) {
                            m.fold(&v.cell(i), pos(i))?;
                        }
                    }
                }
            }
        }
        _ => {
            for (i, s) in rows() {
                if let Some(m) = slot(accs, s, j) {
                    m.fold(&v.cell(i), pos(i))?;
                }
            }
        }
    }
    Ok(())
}

/// The decoded granules of the blocks no change touches, for the copy's current and previous
/// generations, keyed by each generation's id. Bound: at most one granule a block of those two,
/// and what its memory source grants, taken as granules are kept and given back as they go
/// (CLAUDE.md §2); a granule the source refuses isn't kept, and is decoded again by
/// each scan that reads it (counted in [`Sources::uncached`]). A copy is scanned with one
/// [`Decode`] for its life: the cache holds what it decoded.
pub struct Cache {
    room: Arc<dyn Source>,
    slots: Mutex<Vec<Slot>>,
}

/// What a copy's decoded blocks take their bytes from its memory source as.
pub const CACHE: &str = "a column copy's decoded blocks";

/// What a copy's scan-local transaction overlay takes from the memory source while building
/// overlaid granules.
pub const OVERLAY: &str = "a column copy's transaction overlay";

/// Scope and optional statement memory budget for [`Columns::granules_with_overlay`].
pub struct OverlayScope<'a> {
    pub keys: &'a KeyRange,
    pub wanted: &'a Wanted,
    pub overlay_keys: &'a [Vec<u8>],
    pub budget: Option<&'a MemoryBudget>,
}

/// Charges scan-local transaction-overlay bytes to both the database memory [`Source`] (released on
/// drop when the call returns) and the statement [`MemoryBudget`] (released automatically if the
/// overlay build aborts with an error).
struct OverlayCharge<'a> {
    room: &'a Arc<dyn Source>,
    budget: Option<&'a MemoryBudget>,
    room_held: u64,
    budget_held: usize,
    keep_budget_on_drop: bool,
}

impl<'a> OverlayCharge<'a> {
    fn new(room: &'a Arc<dyn Source>, budget: Option<&'a MemoryBudget>) -> Self {
        Self {
            room,
            budget,
            room_held: 0,
            budget_held: 0,
            keep_budget_on_drop: false,
        }
    }

    fn charge(&mut self, bytes: usize) -> Result<()> {
        if bytes == 0 {
            return Ok(());
        }
        let bytes_u64 = as_u64(bytes);
        if let Some(budget) = self.budget {
            budget.charge(bytes).map_err(|_| {
                LimboError::MemoryBudget(Box::new(crate::BudgetFull {
                    what: OVERLAY,
                    asked: bytes_u64,
                    held: as_u64(budget.used()),
                    limit: as_u64(budget.limit()),
                }))
            })?;
            self.budget_held = self.budget_held.saturating_add(bytes);
        }
        if let Err(err) = self.room.take(OVERLAY, bytes_u64) {
            if let Some(budget) = self.budget {
                budget.release(bytes);
                self.budget_held = self.budget_held.saturating_sub(bytes);
            }
            return Err(err);
        }
        self.room_held = self.room_held.saturating_add(bytes_u64);
        Ok(())
    }

    fn commit_budget(&mut self) {
        self.keep_budget_on_drop = true;
    }
}

impl Drop for OverlayCharge<'_> {
    fn drop(&mut self) {
        if self.room_held > 0 {
            self.room.give(self.room_held);
            self.room_held = 0;
        }
        if !self.keep_budget_on_drop && self.budget_held > 0 {
            if let Some(budget) = self.budget {
                budget.release(self.budget_held);
            }
            self.budget_held = 0;
        }
    }
}

impl Cache {
    pub fn new(room: Arc<dyn Source>) -> Self {
        Cache {
            room,
            slots: Mutex::new(Vec::new()),
        }
    }

    fn get(&self, made: u64, j: usize) -> Option<Arc<Granule>> {
        self.slots
            .lock()
            .iter()
            .find(|(m, _)| *m == made)
            .and_then(|(_, gs)| gs.get(j).cloned().flatten())
    }

    fn get_range(&self, made: u64, range: Range<usize>) -> Vec<Option<Arc<Granule>>> {
        let len = range.end.saturating_sub(range.start);
        let guard = self.slots.lock();
        if let Some((_, gs)) = guard.iter().find(|(m, _)| *m == made) {
            if let Some(slice) = gs.get(range) {
                return slice.to_vec();
            }
        }
        vec![None; len]
    }

    /// Drops the granules of every generation not `live`, their bytes given back.
    fn retain(&self, slots: &mut Vec<Slot>, live: &[u64]) {
        let before = resident(slots);
        slots.retain(|(m, _)| live.contains(m));
        let freed = before.saturating_sub(resident(slots));
        if freed > 0 {
            self.room.give(as_u64(freed));
        }
    }

    /// Drops the granules of every generation `copy` no longer keeps, their bytes given back: run
    /// as the copy lets a generation go ([`Columns::release`], a rebuild), so a retired
    /// generation's decoded blocks go with it rather than at the next granule kept.
    pub fn keep_live<B: Block>(&self, copy: &Columns<B>) {
        let mut live = copy.live();
        // A copy names a live generation from its first on (its current one is never let go
        // without another in its place): naming none, it had none when read, and every
        // generation kept since is its first or newer, so nothing is dropped.
        let Some(newest) = live.iter().copied().max() else {
            return;
        };
        let mut slots = self.slots.lock();
        // Generation ids only grow ([`super::next_generation`]): one newer than every generation
        // `live` named was made after it was read, so it is kept too.
        live.extend(slots.iter().map(|(m, _)| *m).filter(|m| *m > newest));
        self.retain(&mut slots, &live);
    }

    /// Keeps `g` as generation `made`'s block `j` (of `blocks`), dropping generations no longer
    /// `live` first (their bytes given back). A granule of the block kept already holds its
    /// columns and `g`'s, so readers widening it at once each add theirs; only the bytes it grows
    /// by are taken from the memory source, so widening never holds both. False when the source
    /// refuses those bytes, and the granule kept stays as it was.
    fn put(&self, made: u64, live: &[u64], blocks: usize, j: usize, g: Arc<Granule>) -> bool {
        let mut slots = self.slots.lock();
        self.retain(&mut slots, live);
        if !slots.iter().any(|(m, _)| *m == made) {
            slots.push((made, vec![None; blocks]));
        }
        let Some(slot) = slots
            .iter_mut()
            .find(|(m, _)| *m == made)
            .and_then(|(_, gs)| gs.get_mut(j))
        else {
            // No such block: nothing kept.
            return true;
        };
        let (keep, had) = match slot.as_ref() {
            Some(old) if old.covers(&g.decoded()) => return true,
            Some(old) => (Arc::new(old.widened(&g)), old.resident()),
            None => (g, 0),
        };
        let bytes = keep.resident();
        if let Some(more) = bytes.checked_sub(had).filter(|n| *n > 0) {
            if self.room.take(CACHE, as_u64(more)).is_err() {
                return false;
            }
        } else if let Some(less) = had.checked_sub(bytes).filter(|n| *n > 0) {
            self.room.give(as_u64(less));
        }
        *slot = Some(keep);
        true
    }

    /// The bytes its granules keep resident.
    pub fn resident(&self) -> usize {
        resident(&self.slots.lock())
    }
}

impl Drop for Cache {
    fn drop(&mut self) {
        let bytes = resident(&self.slots.lock());
        if bytes > 0 {
            self.room.give(as_u64(bytes));
        }
    }
}

fn resident(slots: &[Slot]) -> usize {
    slots.iter().fold(0usize, |n, (_, gs)| {
        gs.iter()
            .flatten()
            .fold(n, |n, g| n.saturating_add(g.resident()))
    })
}

/// One generation's decoded granules, by block, keyed by its id.
type Slot = (u64, Vec<Option<Arc<Granule>>>);

/// Where a vectorized scan's granules came from.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Sources {
    /// Granules of untouched blocks, decoded before.
    pub cached: u64,
    /// Granules of untouched blocks, decoded now.
    pub decoded: u64,
    /// Granules of blocks with changes at the snapshot, decoded from their rows at it.
    pub changed: u64,
    /// Granules decoded now that the cache's memory source refused.
    pub uncached: u64,
    /// Scans answered from the rows: no generation answered them exactly.
    pub fallbacks: u64,
    /// Blocks outside the statement's key range, skipped undecoded.
    pub skipped: u64,
    /// Untouched blocks whose integer filters ran directly on compressed columnar chunks.
    pub fused_filtered: u64,
}

/// The ids of the generations `st` keeps: what a cache of their decoded blocks may hold.
fn live<B>(st: &super::State<B>) -> Vec<u64> {
    [st.current.as_ref(), st.previous.as_ref()]
        .into_iter()
        .flatten()
        .map(|g| g.id)
        .collect()
}

impl<B: Block> Columns<B> {
    /// The ids of the generations it keeps, current and previous.
    pub(crate) fn live(&self) -> Vec<u64> {
        live(&self.state.read())
    }

    /// The granules of the rows at snapshot `s`, in key order: one for each of the copy's blocks,
    /// its summaries with it; `rows` the row B-tree at `s`, read for what the copy hasn't applied.
    /// A scan no generation answers exactly reads the rows, cut at the current block size. Blocks
    /// whose keys all fall outside `keys` (by the blocks' key bounds) are skipped undecoded, so
    /// `at` counts the rows of the granules returned. Each granule has every `wanted` column
    /// decoded; a cached one lacking some is decoded again with them and the ones it had, so the
    /// cache keeps the columns its scans read and no other.
    pub fn granules(
        &self,
        s: Ts,
        rows: &dyn Rows,
        dec: &dyn Decode,
        cache: &Cache,
        keys: &KeyRange,
        wanted: &Wanted,
    ) -> Result<(Vec<Placed>, Sources)> {
        self.granules_with_overlay(
            s,
            rows,
            dec,
            cache,
            OverlayScope {
                keys,
                wanted,
                overlay_keys: &[],
                budget: None,
            },
        )
    }

    /// Like [`Self::granules`], additionally overlaying uncommitted transaction keys `overlay_keys`
    /// (read from `rows` at the transaction's own snapshot without mutating the shared generation
    /// or polluting `cache`). Overlay key, payload, and uncached granule bytes are charged to
    /// `self.room` and `scope.budget`.
    /// Number of blocks in the generation covering snapshot `s` (0 if none or fallback needed).
    pub fn block_count_at(&self, s: Ts) -> usize {
        let st = self.state.read();
        self.pick(&st, s).map_or(0, |(g, _)| g.blocks.len())
    }

    /// Reads granules for a bounded block index sub-range `block_window` (`None` = all overlapping
    /// blocks), acquiring `cache.slots` once per batch instead of once per block.
    pub fn granules_block_slice_with_overlay(
        &self,
        s: Ts,
        rows: &dyn Rows,
        dec: &dyn Decode,
        cache: &Cache,
        scope: OverlayScope<'_>,
        block_window: Option<Range<usize>>,
    ) -> Result<(Vec<Placed>, Sources)> {
        let OverlayScope {
            keys,
            wanted,
            overlay_keys,
            budget,
        } = scope;
        let has_overlay = !overlay_keys.is_empty();
        let mut charge = OverlayCharge::new(&self.room, budget);
        let st = self.state.read();
        let mut src = Sources::default();
        let mut out = Vec::new();
        let mut at = 0usize;
        let Some((g, mut skip)) = self.pick(&st, s) else {
            if block_window.as_ref().is_some_and(|w| w.start > 0) {
                return Ok((out, src));
            }
            src.fallbacks = 1;
            let all: Rowset = rows.all()?;
            let size = st.sizer.current().unwrap_or(all.len()).max(1);
            for chunk in all.chunks(size) {
                out.push(Placed {
                    at,
                    block: None,
                    granule: Arc::new(Granule::build(chunk, dec, wanted)?),
                });
                at = at.saturating_add(chunk.len());
            }
            return Ok((out, src));
        };
        for key in overlay_keys {
            if !skip.contains(key) {
                charge.charge(std::mem::size_of::<Vec<u8>>().saturating_add(key.len()))?;
                skip.insert(key.clone());
            }
        }
        if g.blocks.is_empty() {
            if block_window.as_ref().is_some_and(|w| w.start > 0) {
                charge.commit_budget();
                return Ok((out, src));
            }
            if !skip.is_empty() {
                let mut fresh = Vec::new();
                for key in &skip {
                    if !keys.contains(key) {
                        continue;
                    }
                    if let Some(v) = rows.get(key)? {
                        if has_overlay {
                            let row_bytes = std::mem::size_of::<(Vec<u8>, Vec<u8>)>()
                                .saturating_add(key.len())
                                .saturating_add(v.len());
                            charge.charge(row_bytes)?;
                        }
                        fresh.push((key.clone(), v));
                    }
                }
                if !fresh.is_empty() {
                    src.changed = src.changed.saturating_add(1);
                    let granule = Arc::new(Granule::build(&fresh, dec, wanted)?);
                    if has_overlay {
                        charge.charge(granule.resident())?;
                    }
                    out.push(Placed {
                        at: 0,
                        block: None,
                        granule,
                    });
                }
            }
            charge.commit_budget();
            return Ok((out, src));
        }
        let mut queued: BTreeMap<usize, BTreeSet<Vec<u8>>> = BTreeMap::new();
        for key in &skip {
            let (j, _) = g.locate(key)?;
            if has_overlay {
                charge.charge(std::mem::size_of::<Vec<u8>>().saturating_add(key.len()))?;
            }
            queued.entry(j).or_default().insert(key.clone());
        }
        let live = live(&st);
        let (mut b_start, mut b_end) = if keys.is_full() || g.blocks.is_empty() {
            (0, g.blocks.len())
        } else {
            let last_block = g.blocks.len().saturating_sub(1);
            let b_lo = g
                .blocks
                .get(..last_block)
                .unwrap_or(&[])
                .partition_point(|b| keys.below_lo(b.last()));
            let b_hi = match &keys.hi {
                Bound::Unbounded => g.blocks.len(),
                Bound::Included(h) | Bound::Excluded(h) => {
                    let first_ge = g.blocks.partition_point(|b| b.last() < h.as_slice());
                    first_ge.saturating_add(1).min(g.blocks.len())
                }
            };
            if b_lo >= b_hi {
                src.skipped = src
                    .skipped
                    .saturating_add(u64::try_from(g.blocks.len()).unwrap_or(u64::MAX));
                charge.commit_budget();
                return Ok((out, src));
            }
            let skipped = b_lo.saturating_add(g.blocks.len().saturating_sub(b_hi));
            src.skipped = src
                .skipped
                .saturating_add(u64::try_from(skipped).unwrap_or(u64::MAX));
            (b_lo, b_hi)
        };
        if let Some(win) = block_window {
            b_start = b_start.max(win.start);
            b_end = b_end.min(win.end);
            if b_start >= b_end {
                charge.commit_budget();
                return Ok((out, src));
            }
        }
        let cached_slice = cache.get_range(g.id, b_start..b_end);
        for (rel, j) in (b_start..b_end).enumerate() {
            let touched = g
                .block_deltas(j)
                .any(|(_, versions)| versions.iter().any(|(ts, _)| *ts <= s));
            let held = queued.get(&j);
            let block = g.blocks.get(j);
            let tx = dec.record_transform();
            let granule = if !touched && held.is_none() {
                match cached_slice.get(rel).and_then(|c| c.as_ref()) {
                    Some(c) if c.covers(wanted) => {
                        src.cached = src.cached.saturating_add(1);
                        Arc::clone(c)
                    }
                    kept => {
                        let kept_ref = kept.map(Arc::as_ref);
                        let made = match (block, tx) {
                            (Some(b), Some(tx)) if b.column_width().is_some() => {
                                let width = b.column_width().unwrap_or(0);
                                Arc::new(Granule::project_untouched(
                                    b, width, tx, kept_ref, wanted,
                                )?)
                            }
                            _ => {
                                let wants = kept_ref
                                    .map_or_else(|| wanted.clone(), |c| c.decoded().with(wanted));
                                let mut block_rows = Vec::new();
                                g.scan_block(j, s, &skip, &mut block_rows)?;
                                Arc::new(Granule::build(&block_rows, dec, &wants)?)
                            }
                        };
                        if !cache.put(g.id, &live, g.blocks.len(), j, made.clone()) {
                            src.uncached = src.uncached.saturating_add(1);
                        }
                        src.decoded = src.decoded.saturating_add(1);
                        made
                    }
                }
            } else {
                src.changed = src.changed.saturating_add(1);
                let made = match (block, tx) {
                    (Some(b), Some(_)) if b.column_width().is_some() => {
                        let mut fresh = BTreeMap::new();
                        if let Some(keys) = held {
                            for key in keys {
                                if let Some(v) = rows.get(key)? {
                                    if has_overlay {
                                        let row_bytes = std::mem::size_of::<(Vec<u8>, Vec<u8>)>()
                                            .saturating_add(key.len())
                                            .saturating_add(v.len());
                                        charge.charge(row_bytes)?;
                                    }
                                    fresh.insert(key.clone(), v);
                                }
                            }
                        }
                        Arc::new(Granule::project_touched(
                            g, j, s, &skip, fresh, dec, wanted,
                        )?)
                    }
                    _ => {
                        let mut block_rows = Vec::new();
                        g.scan_block(j, s, &skip, &mut block_rows)?;
                        if let Some(keys) = held {
                            let mut fresh = Vec::new();
                            for key in keys {
                                if let Some(v) = rows.get(key)? {
                                    if has_overlay {
                                        let row_bytes = std::mem::size_of::<(Vec<u8>, Vec<u8>)>()
                                            .saturating_add(key.len())
                                            .saturating_add(v.len());
                                        charge.charge(row_bytes)?;
                                    }
                                    fresh.push((key.clone(), v));
                                }
                            }
                            block_rows.extend(fresh);
                            block_rows.sort_by(|a, b| a.0.cmp(&b.0));
                        }
                        Arc::new(Granule::build(&block_rows, dec, wanted)?)
                    }
                };
                if has_overlay {
                    charge.charge(made.resident())?;
                }
                made
            };
            let rows = granule.rows;
            if rows > 0 {
                out.push(Placed {
                    at,
                    block: Some(j),
                    granule,
                });
            }
            at = at.saturating_add(rows);
        }
        charge.commit_budget();
        Ok((out, src))
    }

    pub fn granules_with_overlay(
        &self,
        s: Ts,
        rows: &dyn Rows,
        dec: &dyn Decode,
        cache: &Cache,
        scope: OverlayScope<'_>,
    ) -> Result<(Vec<Placed>, Sources)> {
        self.granules_block_slice_with_overlay(s, rows, dec, cache, scope, None)
    }

    /// Executes `query` at snapshot `s` using fused compressed integer filtering directly over
    /// untouched [`Block`]s (skipping non-matching blocks and already-filtered integer columns
    /// without decompressing aggregate/group columns), while seamlessly falling back to
    /// snapshot-exact [`Granule::project_touched`] for blocks with concurrent deltas or queued
    /// changes (`docs/CONCURRENCY_DESIGN_PT2.md` §9.2).
    pub fn run_fused(
        &self,
        s: Ts,
        rows: &dyn Rows,
        dec: &dyn Decode,
        cache: &Cache,
        query: &Query,
    ) -> Result<(Vec<Vec<Cell>>, Counts, Sources)> {
        let st = self.state.read();
        let Some((g, skip)) = self.pick(&st, s) else {
            drop(st);
            let (granules, src) =
                self.granules(s, rows, dec, cache, &query.keys, &query.columns())?;
            let (out, counts) = Plan { granules, query }.run_all()?;
            return Ok((out, counts, src));
        };
        let mut src = Sources::default();
        let mut p = Partial::default();
        let mut charge = within(query);
        let mut mask_words: Vec<u64> = Vec::new();
        let mut row_slots = Vec::new();
        let mut at = 0usize;

        let mut queued: BTreeMap<usize, BTreeSet<Vec<u8>>> = BTreeMap::new();
        for key in &skip {
            let (j, _) = g.locate(key)?;
            queued.entry(j).or_default().insert(key.clone());
        }
        let live = live(&st);
        let (b_start, b_end) = if query.keys.is_full() || g.blocks.is_empty() {
            (0, g.blocks.len())
        } else {
            let last_block = g.blocks.len().saturating_sub(1);
            let b_lo = g
                .blocks
                .get(..last_block)
                .unwrap_or(&[])
                .partition_point(|b| query.keys.below_lo(b.last()));
            let b_hi = match &query.keys.hi {
                Bound::Unbounded => g.blocks.len(),
                Bound::Included(h) | Bound::Excluded(h) => {
                    let first_ge = g.blocks.partition_point(|b| b.last() < h.as_slice());
                    first_ge.saturating_add(1).min(g.blocks.len())
                }
            };
            if b_lo >= b_hi {
                let skipped = u64::try_from(g.blocks.len()).unwrap_or(u64::MAX);
                src.skipped = src.skipped.saturating_add(skipped);
                p.counts.skipped = p.counts.skipped.saturating_add(skipped);
                let counts = p.counts;
                return Ok((finish(query, p)?, counts, src));
            }
            let skipped = u64::try_from(b_lo.saturating_add(g.blocks.len().saturating_sub(b_hi)))
                .unwrap_or(u64::MAX);
            src.skipped = src.skipped.saturating_add(skipped);
            p.counts.skipped = p.counts.skipped.saturating_add(skipped);
            (b_lo, b_hi)
        };

        let all_wanted = query.columns();
        let tx = dec.record_transform();

        for j in b_start..b_end {
            let touched = g
                .block_deltas(j)
                .any(|(_, versions)| versions.iter().any(|(ts, _)| *ts <= s));
            let held = queued.get(&j);
            let block = g.blocks.get(j);

            if !touched && held.is_none() {
                if let (Some(b), Some(tx)) = (block, tx) {
                    if let Some(width) = b.column_width() {
                        if query.keys.excludes(b.first(), b.last()) {
                            src.skipped = src.skipped.saturating_add(1);
                            p.counts.skipped = p.counts.skipped.saturating_add(1);
                            at = at.saturating_add(b.len());
                            continue;
                        }
                        if !query.filters.is_empty() {
                            let mut fused_mask: Option<Vec<bool>> = None;
                            let mut residual: Vec<&Filter> = Vec::new();
                            for f in &query.filters {
                                match f {
                                    Filter::Cmp {
                                        col,
                                        op,
                                        lit: Cell::Int(target),
                                    } if tx.rowid_alias != Some(*col)
                                        && !tx.reals.contains(col) =>
                                    {
                                        if let Some(m) =
                                            b.filter_int_column(*col, op.to_int_filter(), *target)?
                                        {
                                            match &mut fused_mask {
                                                None => fused_mask = Some(m),
                                                Some(acc) => {
                                                    for (a, b_bit) in acc.iter_mut().zip(m) {
                                                        *a &= b_bit;
                                                    }
                                                }
                                            }
                                        } else {
                                            residual.push(f);
                                        }
                                    }
                                    _ => residual.push(f),
                                }
                            }
                            if let Some(mask) = fused_mask {
                                src.fused_filtered = src.fused_filtered.saturating_add(1);
                                if !mask.iter().any(|&keep| keep) {
                                    src.skipped = src.skipped.saturating_add(1);
                                    p.counts.skipped = p.counts.skipped.saturating_add(1);
                                    at = at.saturating_add(b.len());
                                    continue;
                                }
                                let need = query.columns_with_filters(&residual);
                                let granule = match cache.get(g.id, j) {
                                    Some(c) if c.covers(&need) => {
                                        src.cached = src.cached.saturating_add(1);
                                        c
                                    }
                                    kept => {
                                        let made = Arc::new(Granule::project_untouched(
                                            b,
                                            width,
                                            tx,
                                            kept.as_deref(),
                                            &need,
                                        )?);
                                        if !cache.put(g.id, &live, g.blocks.len(), j, made.clone())
                                        {
                                            src.uncached = src.uncached.saturating_add(1);
                                        }
                                        src.decoded = src.decoded.saturating_add(1);
                                        made
                                    }
                                };
                                if residual.iter().any(|f| f.excludes(&granule)) {
                                    p.counts.skipped = p.counts.skipped.saturating_add(1);
                                    at = at.saturating_add(granule.rows);
                                    continue;
                                }
                                p.counts.granules = p.counts.granules.saturating_add(1);
                                p.counts.rows = p.counts.rows.saturating_add(
                                    u64::try_from(granule.rows).unwrap_or(u64::MAX),
                                );
                                let row_range = query.keys.row_range(&granule);
                                if !row_range.is_empty() {
                                    if let Some(sub_mask) = mask.get(row_range.clone()) {
                                        let bits = word_bits();
                                        let words_len = sub_mask.len().div_ceil(bits);
                                        mask_words.clear();
                                        mask_words.resize(words_len, 0);
                                        for (wi, chunk) in sub_mask.chunks(bits).enumerate() {
                                            let mut w = 0u64;
                                            let mut bit = 1u64;
                                            for &keep in chunk {
                                                if keep {
                                                    w |= bit;
                                                }
                                                bit = bit.wrapping_shl(1);
                                            }
                                            if let Some(slot) = mask_words.get_mut(wi) {
                                                *slot = w;
                                            }
                                        }
                                        let mut filter_simd = true;
                                        for f in &residual {
                                            if f.apply_mask_u64(
                                                &granule,
                                                row_range.clone(),
                                                &mut mask_words,
                                            ) {
                                                filter_simd = true;
                                            }
                                        }
                                        let selected = mask_words.iter().fold(0usize, |acc, &w| {
                                            acc.saturating_add(
                                                usize::try_from(w.count_ones()).unwrap_or(0),
                                            )
                                        });
                                        p.counts.selected = p.counts.selected.saturating_add(
                                            u64::try_from(selected).unwrap_or(u64::MAX),
                                        );
                                        let range_len = row_range.len();
                                        let fold_simd = if selected > 0 {
                                            let at_u64 = u64::try_from(at).unwrap_or(u64::MAX);
                                            let sel = Selection::BitMask {
                                                range: row_range,
                                                words: &mask_words,
                                            };
                                            fold_selected_granule(
                                                query,
                                                FoldGranule {
                                                    granule: &granule,
                                                    selection: &sel,
                                                    selected,
                                                    at: at_u64,
                                                    shared_budget: None,
                                                },
                                                &mut p,
                                                &mut row_slots,
                                                &mut charge,
                                            )?
                                        } else {
                                            false
                                        };
                                        if filter_simd || fold_simd {
                                            p.counts.simd_granules =
                                                p.counts.simd_granules.saturating_add(1);
                                            p.counts.simd_rows = p.counts.simd_rows.saturating_add(
                                                u64::try_from(range_len).unwrap_or(u64::MAX),
                                            );
                                        }
                                    }
                                }
                                at = at.saturating_add(granule.rows);
                                continue;
                            }
                        }
                    }
                }
            }

            let granule = if !touched && held.is_none() {
                match cache.get(g.id, j) {
                    Some(c) if c.covers(&all_wanted) => {
                        src.cached = src.cached.saturating_add(1);
                        c
                    }
                    kept => {
                        let made = match (block, tx) {
                            (Some(b), Some(tx)) if b.column_width().is_some() => {
                                let width = b.column_width().unwrap_or(0);
                                Arc::new(Granule::project_untouched(
                                    b,
                                    width,
                                    tx,
                                    kept.as_deref(),
                                    &all_wanted,
                                )?)
                            }
                            _ => {
                                let wants = kept.map_or_else(
                                    || all_wanted.clone(),
                                    |c| c.decoded().with(&all_wanted),
                                );
                                let mut block_rows = Vec::new();
                                g.scan_block(j, s, &skip, &mut block_rows)?;
                                Arc::new(Granule::build(&block_rows, dec, &wants)?)
                            }
                        };
                        if !cache.put(g.id, &live, g.blocks.len(), j, made.clone()) {
                            src.uncached = src.uncached.saturating_add(1);
                        }
                        src.decoded = src.decoded.saturating_add(1);
                        made
                    }
                }
            } else {
                src.changed = src.changed.saturating_add(1);
                match (block, tx) {
                    (Some(b), Some(_)) if b.column_width().is_some() => {
                        let mut fresh = BTreeMap::new();
                        if let Some(keys) = held {
                            for key in keys {
                                if let Some(v) = rows.get(key)? {
                                    fresh.insert(key.clone(), v);
                                }
                            }
                        }
                        Arc::new(Granule::project_touched(
                            g,
                            j,
                            s,
                            &skip,
                            fresh,
                            dec,
                            &all_wanted,
                        )?)
                    }
                    _ => {
                        let mut block_rows = Vec::new();
                        g.scan_block(j, s, &skip, &mut block_rows)?;
                        if let Some(keys) = held {
                            let mut fresh = Vec::new();
                            for key in keys {
                                if let Some(v) = rows.get(key)? {
                                    fresh.push((key.clone(), v));
                                }
                            }
                            block_rows.extend(fresh);
                            block_rows.sort_by(|a, b| a.0.cmp(&b.0));
                        }
                        Arc::new(Granule::build(&block_rows, dec, &all_wanted)?)
                    }
                }
            };
            let rows_len = granule.rows;
            if rows_len > 0 {
                let single = Plan {
                    granules: vec![Placed {
                        at,
                        block: Some(j),
                        granule,
                    }],
                    query,
                };
                single.fold(0..1, &mut p, None, &mut charge)?;
            }
            at = at.saturating_add(rows_len);
        }
        let counts = p.counts;
        Ok((finish(query, p)?, counts, src))
    }
}

#[cfg(test)]
mod tests {
    use super::super::{Feed, Packed, Plain};
    use super::*;

    /// Do: pack the valid bits of cells, all NULL, none NULL, NULL every third row, and NULL at
    /// the rows beside a word's end, at lengths 0, 1, 63, 64, 65 and 130, and read every range of
    /// them. Expect: each range's bits as the bools `cell != NULL` the vector kept before give
    /// them, None for a range past the end or reversed as a slice's `get` gives, each value's own
    /// bit as its cell says (false past the end), and 8 bytes kept for each 64 values where the
    /// bools kept 64 (CLAUDE.md §2).
    #[test]
    fn valid_bits_answer_as_the_bools_they_pack_across_word_boundaries() {
        for len in [0usize, 1, 63, 64, 65, 130] {
            for pattern in 0..4u8 {
                let cells: Vec<Cell> = (0..len)
                    .map(|i| {
                        let null = match pattern {
                            0 => true,
                            1 => false,
                            2 => i % 3 == 0,
                            _ => i == 63 || i == 64 || i == 127 || i == 128,
                        };
                        if null {
                            Cell::Null
                        } else {
                            Cell::Int(i64::try_from(i).unwrap())
                        }
                    })
                    .collect();
                let bools: Vec<bool> = cells.iter().map(|c| *c != Cell::Null).collect();
                let valid = Valid::of(&cells);
                for start in 0..=len + 1 {
                    for end in 0..=len + 1 {
                        let want = bools.get(start..end).map(<[bool]>::to_vec);
                        let got = valid
                            .get(start..end)
                            .map(|bits| bits.iter().copied().collect::<Vec<bool>>());
                        assert_eq!(got, want, "len {len}, pattern {pattern}, {start}..{end}");
                    }
                }
                for i in 0..=len {
                    assert_eq!(valid.bit(i), bools.get(i).copied().unwrap_or(false));
                }
                assert_eq!(valid.resident(), len.div_ceil(64) * 8);
            }
        }
    }
    use crate::numeric::nonnan::NonNan;
    use crate::storage::versioned::blink::{Comparator, Descender};
    use crate::storage::versioned::disk::Simulated;
    use crate::storage::versioned::durable::Database;
    use crate::storage::versioned::version::Snapshot;
    use crate::types::{ImmutableRecord, Value};
    use crate::vdbe::morsel::{self, Degree};
    use std::num::NonZeroUsize;
    use std::time::Instant;

    fn cmp() -> Comparator {
        Box::new(|a: &[u8], b: &[u8]| a.cmp(b))
    }

    struct At<'a> {
        db: &'a Database,
        snap: &'a Snapshot,
    }

    impl Rows for At<'_> {
        fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
            self.db.get(&mut Descender::new(), self.snap, 0, key)
        }
        fn all(&self) -> Result<Rowset> {
            self.db
                .scan(&mut Descender::new(), self.snap, 0, None, usize::MAX)
        }
    }

    fn rng(x: &mut u64) -> u64 {
        *x ^= *x << 13;
        *x ^= *x >> 7;
        *x ^= *x << 17;
        *x
    }

    fn real(f: f64) -> Value {
        Value::Numeric(Numeric::Float(NonNan::new(f).unwrap()))
    }

    fn int(i: i64) -> Value {
        Value::Numeric(Numeric::Integer(i))
    }

    /// Row `k`'s record: a (integer, rising with the key), b (real or NULL), c (text), d (an
    /// integer, a real, a text or NULL: mixed types), e (the key mod 7, for groups).
    /// The columns of [`record`]'s rows.
    const RECORD_COLUMNS: usize = 5;

    /// Every column of [`record`]'s rows.
    fn every() -> Wanted {
        Wanted::of(0..RECORD_COLUMNS)
    }

    fn record(k: u32, x: &mut u64) -> Vec<u8> {
        let r = rng(x);
        let a = int(i64::from(k) * 3 + i64::try_from(r % 3).unwrap());
        let b = if r.is_multiple_of(5) {
            Value::Null
        } else {
            real(f64::from(u32::try_from(r % 1000).unwrap()) / 7.0)
        };
        let c = Value::from_text(format!("s{:03}", r % 50));
        let d = match r % 4 {
            0 => int(i64::try_from(r % 9).unwrap()),
            1 => real(f64::from(u32::try_from(r % 9).unwrap())),
            2 => Value::from_text(format!("{}", r % 9)),
            _ => Value::Null,
        };
        let e = int(i64::from(k % 7));
        let values: [Value; RECORD_COLUMNS] = [a, b, c, d, e];
        ImmutableRecord::from_values(values.iter(), values.len())
            .unwrap()
            .get_payload()
            .to_vec()
    }

    fn queries() -> Vec<Query> {
        let budget = usize::MAX;
        let all = vec![
            Agg::Count,
            Agg::CountOf(1),
            Agg::Sum(0),
            Agg::Sum(1),
            Agg::Sum(3),
            Agg::Min(2),
            Agg::Max(3),
            Agg::Min(3),
            Agg::Max(1),
        ];
        let mut qs = vec![
            // count
            Query {
                filters: vec![],
                group: vec![],
                aggs: vec![Agg::Count],
                budget,
                keys: KeyRange::default(),
            },
            // aggregates
            Query {
                filters: vec![],
                group: vec![],
                aggs: all.clone(),
                budget,
                keys: KeyRange::default(),
            },
            // group-by
            Query {
                filters: vec![],
                group: vec![4],
                aggs: all.clone(),
                budget,
                keys: KeyRange::default(),
            },
            Query {
                filters: vec![],
                group: vec![3],
                aggs: vec![Agg::Count, Agg::Sum(0)],
                budget,
                keys: KeyRange::default(),
            },
            Query {
                filters: vec![Filter::Cmp {
                    col: 0,
                    op: Op::Lt,
                    lit: Cell::Int(600),
                }],
                group: vec![2, 4],
                aggs: vec![Agg::Count, Agg::Max(0)],
                budget,
                keys: KeyRange::default(),
            },
        ];
        // filters, each with the aggregates
        let filters = vec![
            Filter::Cmp {
                col: 0,
                op: Op::Eq,
                lit: Cell::Int(300),
            },
            Filter::Cmp {
                col: 0,
                op: Op::Ne,
                lit: Cell::Int(300),
            },
            Filter::Cmp {
                col: 0,
                op: Op::Lt,
                lit: Cell::Int(150),
            },
            Filter::Cmp {
                col: 0,
                op: Op::Le,
                lit: Cell::Int(150),
            },
            Filter::Cmp {
                col: 0,
                op: Op::Gt,
                lit: Cell::Int(1_000),
            },
            Filter::Cmp {
                col: 0,
                op: Op::Ge,
                lit: Cell::Int(1_000),
            },
            Filter::Cmp {
                col: 0,
                op: Op::Lt,
                lit: Cell::Real(450.5),
            },
            Filter::Cmp {
                col: 0,
                op: Op::Eq,
                lit: Cell::Text(b"x".to_vec()),
            },
            Filter::Cmp {
                col: 0,
                op: Op::Lt,
                lit: Cell::Text(b"x".to_vec()),
            },
            Filter::Cmp {
                col: 1,
                op: Op::Gt,
                lit: Cell::Real(70.0),
            },
            Filter::Cmp {
                col: 1,
                op: Op::Le,
                lit: Cell::Int(20),
            },
            Filter::Cmp {
                col: 2,
                op: Op::Ge,
                lit: Cell::Text(b"s025".to_vec()),
            },
            Filter::Cmp {
                col: 2,
                op: Op::Gt,
                lit: Cell::Int(3),
            },
            Filter::Cmp {
                col: 3,
                op: Op::Le,
                lit: Cell::Int(4),
            },
            Filter::Cmp {
                col: 3,
                op: Op::Eq,
                lit: Cell::Real(5.0),
            },
            Filter::Cmp {
                col: 3,
                op: Op::Gt,
                lit: Cell::Text(b"4".to_vec()),
            },
            Filter::Cmp {
                col: 0,
                op: Op::Eq,
                lit: Cell::Null,
            },
            Filter::Cmp {
                col: 9,
                op: Op::Eq,
                lit: Cell::Int(1),
            },
            Filter::IsNull(1),
            Filter::NotNull(3),
            Filter::IsNull(9),
        ];
        for f in filters {
            qs.push(Query {
                filters: vec![f],
                group: vec![],
                aggs: all.clone(),
                budget,
                keys: KeyRange::default(),
            });
        }
        qs.push(Query {
            filters: vec![
                Filter::Cmp {
                    col: 0,
                    op: Op::Ge,
                    lit: Cell::Int(200),
                },
                Filter::Cmp {
                    col: 0,
                    op: Op::Lt,
                    lit: Cell::Int(900),
                },
                Filter::NotNull(1),
            ],
            group: vec![4],
            aggs: all,
            budget,
            keys: KeyRange::default(),
        });
        qs
    }

    /// Every query on `placed` granules, serially and split at random points into partials merged
    /// in order (as morsel workers would run them): each equal to the row-at-a-time answer.
    fn check(placed: &[Placed], rows: &[(Vec<u8>, Vec<Cell>)], x: &mut u64, seen: &mut Counts) {
        for q in queries() {
            let want = evaluate_rows(&q, rows).unwrap();
            let plan = Plan {
                granules: placed.to_vec(),
                query: &q,
            };
            let (got, c) = plan.run_all().unwrap();
            assert_eq!(got, want, "{q:?}");
            seen.merge(&c);
            let mut cuts: Vec<usize> = (0..3)
                .map(|_| usize::try_from(rng(x)).unwrap() % (plan.rows() + 1))
                .collect();
            cuts.push(0);
            cuts.push(plan.rows());
            cuts.sort_unstable();
            let mut total = plan.empty();
            for w in cuts.windows(2) {
                let mut p = plan.empty();
                plan.run(w[0]..w[1], &mut p).unwrap();
                plan.merge(&mut total, p).unwrap();
            }
            assert_eq!(plan.finish(total).unwrap(), want, "split {cuts:?}, {q:?}");
            // The morsel executor, on four workers taking granules one at a time.
            let degree = Degree::Parallel {
                workers: NonZeroUsize::new(4).unwrap(),
                morsel_rows: NonZeroUsize::new(1).unwrap(),
            };
            let (p, stats) =
                morsel::execute_at(&plan, 0, degree, None, &MemoryBudget::new(usize::MAX)).unwrap();
            assert_eq!(plan.finish(p).unwrap(), want, "{stats:?}, {q:?}");
            // And as the executor chooses, on a stated four-core machine.
            let mut costs = MachineCosts::stated(NonZeroUsize::new(4).unwrap(), 1.0, 1.0);
            let (got, counts, stats) = plan
                .run_on_cores(
                    ParallelMode::On,
                    crate::RealSums::Serial,
                    &mut costs,
                    &MemoryBudget::new(usize::MAX),
                )
                .unwrap();
            assert_eq!(got, want, "{stats:?}, {q:?}");
            assert_eq!(counts, c);
        }
    }

    fn decoded(rows: &Rowset) -> Vec<(Vec<u8>, Vec<Cell>)> {
        rows.iter()
            .map(|(k, v)| {
                let mut cells = Vec::new();
                Records.decode(k, v, &every(), &mut cells).unwrap();
                (k.clone(), cells)
            })
            .collect()
    }

    /// Key ranges a wide-range statement reads: each kind of bound, and an empty range.
    fn ranges() -> Vec<KeyRange> {
        let k = |n: u32| n.to_be_bytes().to_vec();
        vec![
            KeyRange {
                lo: Bound::Included(k(100)),
                hi: Bound::Excluded(k(300)),
            },
            KeyRange {
                lo: Bound::Excluded(k(350)),
                hi: Bound::Unbounded,
            },
            KeyRange {
                lo: Bound::Unbounded,
                hi: Bound::Included(k(40)),
            },
            KeyRange {
                lo: Bound::Included(k(200)),
                hi: Bound::Included(k(201)),
            },
            KeyRange {
                lo: Bound::Excluded(k(250)),
                hi: Bound::Excluded(k(250)),
            },
        ]
    }

    /// Each range's statements over the granules a range scan returns: equal to the rows', and the
    /// granules hold every key of the range.
    fn check_ranges<B: Block>(
        copy: &Columns<B>,
        snap: Ts,
        rows: &dyn Rows,
        cache: &Cache,
        all: &[(Vec<u8>, Vec<Cell>)],
        seen: &mut Seen,
    ) {
        for range in ranges() {
            let (placed, src) = copy
                .granules(snap, rows, &Records, cache, &range, &every())
                .unwrap();
            seen.sources.skipped += src.skipped;
            let got_keys: Vec<&[u8]> = placed
                .iter()
                .flat_map(|p| (0..p.granule.rows).map(move |i| p.granule.keys.get(i).unwrap()))
                .filter(|k| range.contains(k))
                .collect();
            let want_keys: Vec<&[u8]> = all
                .iter()
                .map(|(k, _)| k.as_slice())
                .filter(|k| range.contains(k))
                .collect();
            assert_eq!(got_keys, want_keys, "{range:?}");
            for mut q in queries().into_iter().take(6) {
                q.keys = range.clone();
                let want = evaluate_rows(&q, all).unwrap();
                let (got, c) = Plan {
                    granules: placed.clone(),
                    query: &q,
                }
                .run_all()
                .unwrap();
                assert_eq!(got, want, "{range:?} {q:?}");
                seen.counts.merge(&c);
            }
        }
    }

    fn rebuild<B: Block>(db: &Database, copy: &Columns<B>) {
        let t = Instant::now();
        let snap = db.snapshot().unwrap();
        let rows = At { db, snap: &snap }.all().unwrap();
        copy.rebuild(snap.start, &rows, 0).unwrap();
        db.close_snapshot(snap);
        copy.rebuilt(t.elapsed().as_nanos());
    }

    #[derive(Default, Debug)]
    struct Seen {
        counts: Counts,
        sources: Sources,
        held: u64,
    }

    /// Writes between scans (puts and removes, some applied to the copy and some still queued,
    /// rebuilds as the sizer asks), and snapshots held across them: at each, every analytic class
    /// over the copy's granules equals the same statement row by row over the row B-tree.
    fn vectors_equal_rows<B: Block>(seed: u64) -> Seen {
        let db = Database::open(Arc::new(Simulated::new(seed, 1).unwrap()), 4_000, 1, cmp).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let copy = Columns::<B>::new(feed, crate::storage::versioned::memory::machine());
        let cache = Cache::new(crate::storage::versioned::memory::capped(u64::MAX));
        let mut x = seed | 1;
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        for k in 0..400u32 {
            db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &record(k, &mut x))
                .unwrap();
        }
        db.commit(t, &mut d, db.lane(), false).unwrap();
        rebuild(&db, &copy);
        let mut seen = Seen::default();
        let mut held: Vec<Snapshot> = Vec::new();
        for round in 0..40u32 {
            let mut t = db.begin().unwrap();
            for _ in 0..1 + rng(&mut x) % 12 {
                let k = u32::try_from(rng(&mut x) % 480).unwrap();
                if rng(&mut x).is_multiple_of(4) {
                    db.remove(&mut d, &mut t, 0, &k.to_be_bytes()).unwrap();
                } else {
                    let v = record(k, &mut x);
                    db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &v).unwrap();
                }
            }
            db.commit(t, &mut d, db.lane(), false).unwrap();
            if rng(&mut x).is_multiple_of(2) {
                copy.catch_up(0).unwrap();
            }
            if round % 8 == 7 {
                rebuild(&db, &copy);
            }
            let snap = db.snapshot().unwrap();
            let scan = |snap: &Snapshot, seen: &mut Seen, x: &mut u64| {
                let rows = At { db: &db, snap };
                let began = Instant::now();
                let (placed, src) = copy
                    .granules(
                        snap.start,
                        &rows,
                        &Records,
                        &cache,
                        &KeyRange::default(),
                        &every(),
                    )
                    .unwrap();
                let all = rows.all().unwrap();
                copy.measured_scan(began.elapsed().as_nanos(), all.len());
                // Positional summaries: each granule's first row is where it says, keys in order.
                let mut at = 0;
                for p in &placed {
                    assert_eq!(p.at, at);
                    assert_eq!(all[at].0, p.granule.first);
                    at += p.granule.rows;
                    assert_eq!(all[at - 1].0, p.granule.last);
                }
                assert_eq!(at, all.len());
                let cells = decoded(&all);
                check(&placed, &cells, x, &mut seen.counts);
                check_ranges(&copy, snap.start, &rows, &cache, &cells, seen);
                seen.sources.cached += src.cached;
                seen.sources.decoded += src.decoded;
                seen.sources.changed += src.changed;
                seen.sources.fallbacks += src.fallbacks;
            };
            scan(&snap, &mut seen, &mut x);
            if rng(&mut x).is_multiple_of(4) && held.len() < 3 {
                held.push(snap);
            } else {
                db.close_snapshot(snap);
            }
            if !held.is_empty() && rng(&mut x).is_multiple_of(3) {
                let s = held.remove(0);
                scan(&s, &mut seen, &mut x);
                seen.held += 1;
                db.close_snapshot(s);
            }
        }
        for s in held {
            db.close_snapshot(s);
        }
        seen
    }

    /// Do: the differential on prototype A's copy, whole-table and over key ranges. Expect: every
    /// class identical to the rows; the summaries skipped granules, key ranges skipped blocks
    /// undecoded, granules were reused from the cache and decoded for changes (T-CS.4.1, T-CS.4.3,
    /// non-vacuity counters).
    #[test]
    fn cs4_vectors_equal_rows_every_class_plain() {
        let seen = vectors_equal_rows::<Plain>(17);
        assert!(
            seen.counts.skipped > 0
                && seen.sources.skipped > 0
                && seen.sources.cached > 0
                && seen.sources.changed > 0,
            "{seen:?}"
        );
    }

    /// Do: the same on prototype B's compressed blocks. Expect: the same (T-CS.4.1).
    #[test]
    fn cs4_vectors_equal_rows_every_class_packed() {
        let seen = vectors_equal_rows::<Packed>(23);
        assert!(
            seen.counts.skipped > 0
                && seen.sources.skipped > 0
                && seen.sources.cached > 0
                && seen.sources.changed > 0,
            "{seen:?}"
        );
    }

    /// Do: cut 100 rows (a = 0..99) into granules of 10 and filter a > 85. Expect: the summaries
    /// skip the eight granules below 80 unread, and the answer equals the rows' (T-CS.4.2).
    #[test]
    fn cs4_min_max_summaries_skip_granules() {
        let rows: Rowset = (0..100u32)
            .map(|k| {
                let values = [int(i64::from(k)), real(f64::from(k) / 2.0)];
                (
                    k.to_be_bytes().to_vec(),
                    ImmutableRecord::from_values(values.iter(), 2)
                        .unwrap()
                        .get_payload()
                        .to_vec(),
                )
            })
            .collect();
        let placed: Vec<Placed> = rows
            .chunks(10)
            .enumerate()
            .map(|(i, c)| Placed {
                at: i * 10,
                block: Some(i),
                granule: Arc::new(Granule::build(c, &Records, &every()).unwrap()),
            })
            .collect();
        let q = Query {
            filters: vec![Filter::Cmp {
                col: 0,
                op: Op::Gt,
                lit: Cell::Int(85),
            }],
            group: vec![],
            aggs: vec![Agg::Count, Agg::Sum(0), Agg::Sum(1), Agg::Min(0)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        };
        let (got, c) = Plan {
            granules: placed,
            query: &q,
        }
        .run_all()
        .unwrap();
        assert_eq!(got, evaluate_rows(&q, &decoded(&rows)).unwrap());
        assert_eq!(
            got,
            vec![vec![
                Cell::Int(14),
                Cell::Int((86..100).sum()),
                Cell::Real(f64::from((86..100).sum::<u32>()) / 2.0),
                Cell::Int(86)
            ]]
        );
        assert_eq!((c.skipped, c.granules, c.rows, c.selected), (8, 2, 20, 14));
    }

    /// Do: scan a copy of several blocks through a cache whose bound holds none of them, twice.
    /// Expect: nothing kept, every untouched granule decoded again and counted, answers still equal
    /// the rows' (CLAUDE.md §2).
    #[test]
    fn cs4_granule_cache_keeps_to_its_bound() {
        let db = Database::open(Arc::new(Simulated::new(29, 1).unwrap()), 2_000, 1, cmp).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let copy = Columns::<Plain>::new(feed, crate::storage::versioned::memory::machine());
        let mut x = 9u64;
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        for k in 0..200u32 {
            db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &record(k, &mut x))
                .unwrap();
        }
        db.commit(t, &mut d, db.lane(), false).unwrap();
        rebuild(&db, &copy);
        let cache = Cache::new(crate::storage::versioned::memory::capped(0));
        for _ in 0..2 {
            let snap = db.snapshot().unwrap();
            let rows = At {
                db: &db,
                snap: &snap,
            };
            let (placed, src) = copy
                .granules(
                    snap.start,
                    &rows,
                    &Records,
                    &cache,
                    &KeyRange::default(),
                    &every(),
                )
                .unwrap();
            assert_eq!((src.cached, src.uncached), (0, src.decoded));
            assert!(src.decoded > 0);
            let qs = queries();
            let q = &qs[1];
            let (got, _) = Plan {
                granules: placed,
                query: q,
            }
            .run_all()
            .unwrap();
            assert_eq!(
                got,
                evaluate_rows(q, &decoded(&rows.all().unwrap())).unwrap()
            );
            db.close_snapshot(snap);
        }
        assert_eq!(cache.resident(), 0);
    }

    /// W3C-2a (CLAUDE.md §2, AC-CB.1.1): a copy of rows holding an integer, a group and a wide
    /// text, scanned through one cache: a SUM by group, then MIN, MAX and COUNT of the text, then
    /// the SUM again. Expect: the SUM copies no byte of the text out of a row, its granules and the
    /// cache hold none of it, and it answers as the rows do; the text's statement copies each
    /// row's text once and answers as the rows do; the SUM again is read from the cache, copying
    /// nothing.
    #[test]
    fn w3c2a_a_scan_decodes_only_the_columns_its_statement_reads() {
        use std::sync::atomic::{AtomicUsize, Ordering::Relaxed};
        /// Records, counting the text and blob bytes copied out of rows.
        struct Counted(AtomicUsize);
        impl Decode for Counted {
            fn decode(
                &self,
                key: &[u8],
                row: &[u8],
                wanted: &Wanted,
                out: &mut Vec<Cell>,
            ) -> Result<()> {
                Records.decode(key, row, wanted, out)?;
                let copied = out.iter().fold(0usize, |n, c| match c {
                    Cell::Text(b) | Cell::Blob(b) => n + b.len(),
                    _ => n,
                });
                self.0.fetch_add(copied, Relaxed);
                Ok(())
            }
        }
        let wide = |k: u32| format!("{k:06}{}", "t".repeat(250));
        let db = Database::open(Arc::new(Simulated::new(31, 1).unwrap()), 2_000, 1, cmp).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let copy = Columns::<Packed>::new(feed, crate::storage::versioned::memory::machine());
        let n = 300u32;
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        for k in 0..n {
            let values = [
                int(i64::from(k)),
                int(i64::from(k % 7)),
                Value::from_text(wide(k)),
            ];
            let record = ImmutableRecord::from_values(values.iter(), values.len())
                .unwrap()
                .get_payload()
                .to_vec();
            db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &record)
                .unwrap();
        }
        db.commit(t, &mut d, db.lane(), false).unwrap();
        rebuild(&db, &copy);
        let text_bytes: usize = (0..n).map(|k| wide(k).len()).sum();
        let sum = Query {
            filters: vec![],
            group: vec![1],
            aggs: vec![Agg::Sum(0), Agg::Count],
            budget: usize::MAX,
            keys: KeyRange::default(),
        };
        let text = Query {
            filters: vec![],
            group: vec![],
            aggs: vec![Agg::Min(2), Agg::Max(2), Agg::CountOf(2)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        };
        let cache = Cache::new(crate::storage::versioned::memory::machine());
        let dec = Counted(AtomicUsize::new(0));
        let snap = db.snapshot().unwrap();
        let at = At {
            db: &db,
            snap: &snap,
        };
        let truth = decoded(&at.all().unwrap());
        let scan = |q: &Query| {
            let (placed, src) = copy
                .granules(snap.start, &at, &dec, &cache, &q.keys, &q.columns())
                .unwrap();
            let holds_text = placed.iter().any(|p| p.granule.column(2).is_some());
            let (got, _) = Plan {
                granules: placed,
                query: q,
            }
            .run_all()
            .unwrap();
            assert_eq!(got, evaluate_rows(q, &truth).unwrap());
            (src, holds_text)
        };

        let (src, holds_text) = scan(&sum);
        assert!(src.decoded > 0, "{src:?}");
        assert_eq!(dec.0.load(Relaxed), 0);
        assert!(!holds_text);
        assert!(
            cache.resident() < text_bytes,
            "{} >= {text_bytes}",
            cache.resident()
        );

        let (src, holds_text) = scan(&text);
        assert!(src.decoded > 0, "{src:?}");
        assert_eq!(dec.0.load(Relaxed), text_bytes);
        assert!(holds_text);
        assert!(cache.resident() > text_bytes);

        let (src, _) = scan(&sum);
        assert_eq!(src.decoded, 0, "{src:?}");
        assert!(src.cached > 0, "{src:?}");
        assert_eq!(dec.0.load(Relaxed), text_bytes);
        db.close_snapshot(snap);
    }

    /// Do: cut text columns of every shape (no rows, every value null, nulls among values, the
    /// empty string, values over several granules) into granules, each once with its offsets as
    /// built and once with the same offsets widened to `usize`, and run filters, counts and
    /// MIN/MAX over both. Expect: a buffer within `u32::MAX` bytes cut by `u32` offsets, half the
    /// bytes of the wide; every value and every answer the same through both widths and equal to
    /// the rows' (CLAUDE.md §2).
    #[test]
    fn text_offsets_narrow_and_wide_answer_alike() {
        let text =
            |i: usize| Value::build_text(format!("v{:03}{}", (i * 7) % 50, "z".repeat(i % 3)));
        let shapes: [(usize, Option<usize>); 6] = [
            (0, None),
            (40, Some(1)),
            (40, Some(3)),
            (1, None),
            (3, Some(2)),
            (300, Some(5)),
        ];
        for (n, null_every) in shapes {
            let rows: Rowset = (0..n)
                .map(|i| {
                    let s = match null_every {
                        Some(k) if i % k == 0 => Value::Null,
                        _ if i == 1 => Value::build_text(String::new()),
                        _ => text(i),
                    };
                    let values = [int(i64::try_from(i).unwrap()), s];
                    (
                        u32::try_from(i).unwrap().to_be_bytes().to_vec(),
                        ImmutableRecord::from_values(values.iter(), 2)
                            .unwrap()
                            .get_payload()
                            .to_vec(),
                    )
                })
                .collect();
            let placed = |wide: bool| -> Vec<Placed> {
                rows.chunks(7)
                    .enumerate()
                    .map(|(j, c)| {
                        let mut g = Granule::build(c, &Records, &every()).unwrap();
                        for v in g.columns.iter_mut().flatten() {
                            if let Data::Text { offsets, .. } = &mut v.data {
                                let Offsets::Narrow(o) = offsets else {
                                    panic!("a small buffer cut by wide offsets: {offsets:?}");
                                };
                                let widened = Offsets::Wide(
                                    o.iter().map(|&x| usize::try_from(x).unwrap()).collect(),
                                );
                                assert_eq!(widened.resident(), 2 * offsets.resident());
                                if wide {
                                    *offsets = widened;
                                }
                            }
                        }
                        Placed {
                            at: j * 7,
                            block: Some(j),
                            granule: Arc::new(g),
                        }
                    })
                    .collect()
            };
            let (narrow, wide) = (placed(false), placed(true));
            let cells = decoded(&rows);
            for (a, b) in narrow.iter().zip(&wide) {
                for i in 0..a.granule.rows {
                    let want = &cells[a.at + i].1[1];
                    assert_eq!(&a.granule.cell(1, i), want);
                    assert_eq!(&b.granule.cell(1, i), want);
                }
            }
            for op in [Op::Lt, Op::Le, Op::Eq, Op::Ne, Op::Gt, Op::Ge] {
                let q = Query {
                    filters: vec![Filter::Cmp {
                        col: 1,
                        op,
                        lit: Cell::Text(b"v020".to_vec()),
                    }],
                    group: vec![],
                    aggs: vec![Agg::Count, Agg::CountOf(1), Agg::Min(1), Agg::Max(1)],
                    budget: usize::MAX,
                    keys: KeyRange::default(),
                };
                let want = evaluate_rows(&q, &cells).unwrap();
                for granules in [narrow.clone(), wide.clone()] {
                    let (got, _) = Plan {
                        granules,
                        query: &q,
                    }
                    .run_all()
                    .unwrap();
                    assert_eq!(got, want, "{n} rows, nulls {null_every:?}, {op:?}");
                }
            }
        }
    }

    /// Do: scan a copy into its cache, hold a snapshot, write and rebuild (the old generation now
    /// the previous one), scan the new one into the cache, release at the low watermark with the
    /// snapshot held, then close it and release again. Expect: while the snapshot is held, the
    /// previous generation and its granules stay and still answer it; once it is closed, release
    /// drops the previous generation, and [`Cache::keep_live`] gives every byte of its granules
    /// back to the cache's source at once, the current generation's granules kept (CLAUDE.md §2).
    #[test]
    fn release_after_the_last_old_snapshot_closes_purges_the_previous_generations_granules() {
        let db = Database::open(Arc::new(Simulated::new(31, 1).unwrap()), 2_000, 1, cmp).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let copy = Columns::<Packed>::new(feed, crate::storage::versioned::memory::machine());
        let source = Arc::new(crate::storage::versioned::memory::Capped::new(u64::MAX));
        let room: Arc<dyn Source> = source.clone();
        let cache = Cache::new(room);
        let mut x = 5u64;
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        for k in 0..200u32 {
            db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &record(k, &mut x))
                .unwrap();
        }
        db.commit(t, &mut d, db.lane(), false).unwrap();
        rebuild(&db, &copy);
        let scan_into_cache = |snap: &Snapshot| {
            let rows = At { db: &db, snap };
            let (placed, _) = copy
                .granules(
                    snap.start,
                    &rows,
                    &Records,
                    &cache,
                    &KeyRange::default(),
                    &every(),
                )
                .unwrap();
            let all = rows.all().unwrap();
            let q = &queries()[1];
            let (got, _) = Plan {
                granules: placed,
                query: q,
            }
            .run_all()
            .unwrap();
            assert_eq!(got, evaluate_rows(q, &decoded(&all)).unwrap());
        };
        let old = db.snapshot().unwrap();
        scan_into_cache(&old);
        let first = cache.resident();
        assert!(first > 0);
        assert_eq!(source.held(), as_u64(first));
        let mut t = db.begin().unwrap();
        for k in 200..260u32 {
            db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &record(k, &mut x))
                .unwrap();
        }
        db.commit(t, &mut d, db.lane(), false).unwrap();
        rebuild(&db, &copy);
        let new = db.snapshot().unwrap();
        scan_into_cache(&new);
        db.close_snapshot(new);
        let both = cache.resident();
        assert!(both > first);
        copy.release(db.v.clock.low_watermark());
        cache.keep_live(&copy);
        assert_eq!(
            cache.resident(),
            both,
            "the held snapshot still reads the previous"
        );
        assert_eq!(copy.live().len(), 2);
        scan_into_cache(&old);
        db.close_snapshot(old);
        copy.release(db.v.clock.low_watermark());
        cache.keep_live(&copy);
        assert_eq!(copy.live().len(), 1);
        assert_eq!(cache.resident(), both - first);
        assert_eq!(source.held(), as_u64(both - first));
    }

    /// Do: group 50 distinct keys under a budget that holds fewer. Expect: a typed refusal, no
    /// group past the budget (CLAUDE.md §2).
    #[test]
    fn cs4_groups_past_budget_are_refused() {
        let rows: Vec<(Vec<u8>, Vec<Cell>)> = (0..50u8)
            .map(|i| (vec![i], vec![Cell::Int(i64::from(i))]))
            .collect();
        let q = Query {
            filters: vec![],
            group: vec![0],
            aggs: vec![Agg::Count],
            budget: 200,
            keys: KeyRange::default(),
        };
        assert!(matches!(
            evaluate_rows(&q, &rows),
            Err(LimboError::OutOfMemory)
        ));
    }

    /// Do: compare integers and reals at the edges of a double's precision. Expect: exact answers,
    /// where a cast would round (SQLite's integer-real comparison).
    #[test]
    fn cs4_integers_and_reals_compare_exactly() {
        let two53 = 9_007_199_254_740_992.0f64;
        assert_eq!(int_real(9_007_199_254_740_993, two53), Ordering::Greater);
        assert_eq!(int_real(9_007_199_254_740_992, two53), Ordering::Equal);
        assert_eq!(
            int_real(i64::MAX, 9_223_372_036_854_775_808.0),
            Ordering::Less
        );
        assert_eq!(
            int_real(i64::MIN, -9_223_372_036_854_775_808.0),
            Ordering::Equal
        );
        assert_eq!(int_real(3, 3.5), Ordering::Less);
        assert_eq!(int_real(-3, -3.5), Ordering::Greater);
        assert_eq!(int_real(0, -0.0), Ordering::Equal);
        let mut s = ExactSum::default();
        for v in [1e100, 1.0, -1e100, 0.25] {
            s.add(v).unwrap();
        }
        assert_eq!(s.value(), 1.25);
    }

    /// Lane R5 (one `ExactSum`): the copy's SUM is `morsel::ExactSum`. Do: fold R1's bigpairs, a
    /// sum that overflows and comes back, and an infinity beside finite values that overflow the
    /// other way, cut in two at every place and merged. Expect +inf, 1.5 and +inf, never NaN.
    #[test]
    fn r5_the_copys_sum_stays_exact_past_the_range() {
        let cases: [(&[f64], f64); 3] = [
            (&[1e308, 1e308, -1e308, -1e308, 1e308, 1e308], f64::INFINITY),
            (&[1e308, 1e308, -1e308, -1e308, 1.5], 1.5),
            (&[f64::INFINITY, -1e308, -1e308], f64::INFINITY),
        ];
        for (terms, want) in cases {
            for cut in 0..=terms.len() {
                let mut parts = [Acc::new(Agg::Sum(0)), Acc::new(Agg::Sum(0))];
                for (pos, x) in terms.iter().enumerate() {
                    let part = usize::from(pos >= cut);
                    parts[part]
                        .fold(&Cell::Real(*x), u64::try_from(pos).unwrap())
                        .unwrap();
                }
                let [mut a, b] = parts;
                a.merge(&b).unwrap();
                assert_eq!(
                    a.finish().unwrap(),
                    Cell::Real(want),
                    "{terms:?} cut at {cut}"
                );
            }
        }
    }

    /// Do: group rows whose keys mix integers with equal reals, nulls and text, under every
    /// aggregate, over granules of each size from one row to all of them, run whole and merged one
    /// granule at a time from the last. Expect: each answer equals the statement row by row,
    /// including which of a group's equal keys it shows (the earliest row's) (T-CS.4.5).
    #[test]
    fn cs4_grouped_aggregates_fold_whole_vectors() {
        struct Table(Vec<Vec<Cell>>);
        impl Decode for Table {
            fn decode(
                &self,
                _key: &[u8],
                row: &[u8],
                _wanted: &Wanted,
                out: &mut Vec<Cell>,
            ) -> Result<()> {
                let i = row
                    .get(..2)
                    .and_then(|b| <[u8; 2]>::try_from(b).ok())
                    .map(u16::from_be_bytes)
                    .ok_or_else(|| LimboError::InternalError("short row".into()))?;
                out.extend(
                    self.0
                        .get(usize::from(i))
                        .ok_or_else(|| LimboError::InternalError("no such row".into()))?
                        .iter()
                        .cloned(),
                );
                Ok(())
            }
        }
        let mut x = 0x9e37_79b9_7f4a_7c15u64;
        let mut next = move || {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            x
        };
        let mut cells = Vec::new();
        for i in 0..240u16 {
            let r = next();
            let k = i64::try_from(r % 4).unwrap();
            let key = match r % 5 {
                0 => Cell::Int(k),
                1 => Cell::Real(k as f64),
                2 => Cell::Null,
                3 => Cell::Text(vec![b'a', u8::try_from(r % 3).unwrap()]),
                _ => Cell::Int(-k),
            };
            let v = match (r >> 8) % 4 {
                0 => Cell::Int(i64::from(i) - 100),
                1 => Cell::Real(f64::from(i) * 0.5),
                2 => Cell::Null,
                _ => Cell::Int(i64::try_from((r >> 16) % 7).unwrap()),
            };
            let int = Cell::Int(i64::try_from((r >> 24) % 9).unwrap() - 4);
            let text = Cell::Text(vec![b'x', u8::try_from((r >> 32) % 5).unwrap()]);
            cells.push(vec![key, v, int, text]);
        }
        let rows: Vec<(Vec<u8>, Vec<u8>)> = (0..240u16)
            .map(|i| {
                (
                    u32::from(i).to_be_bytes().to_vec(),
                    i.to_be_bytes().to_vec(),
                )
            })
            .collect();
        let decoded: Vec<(Vec<u8>, Vec<Cell>)> = rows
            .iter()
            .zip(&cells)
            .map(|((k, _), c)| (k.clone(), c.clone()))
            .collect();
        let table = Table(cells);
        let aggs = vec![
            Agg::Count,
            Agg::CountOf(1),
            Agg::Sum(1),
            Agg::Min(1),
            Agg::Max(1),
            Agg::Sum(2),
            Agg::Min(2),
            Agg::Max(2),
            Agg::CountOf(3),
            Agg::Min(3),
            Agg::Max(3),
            Agg::Sum(3),
        ];
        for group in [vec![0], vec![0, 3], vec![2]] {
            for filters in [vec![], vec![Filter::NotNull(1)]] {
                let q = Query {
                    filters,
                    group: group.clone(),
                    aggs: aggs.clone(),
                    budget: usize::MAX,
                    keys: KeyRange::default(),
                };
                let want = evaluate_rows(&q, &decoded).unwrap();
                for size in [1, 7, 64, 240] {
                    let mut granules = Vec::new();
                    for (n, chunk) in rows.chunks(size).enumerate() {
                        granules.push(Placed {
                            at: n * size,
                            block: None,
                            granule: Arc::new(Granule::build(chunk, &table, &q.columns()).unwrap()),
                        });
                    }
                    let plan = Plan {
                        granules,
                        query: &q,
                    };
                    assert_eq!(plan.run_all().unwrap().0, want, "{group:?} at {size}");
                    let mut later = plan.empty();
                    for i in (0..plan.rows()).rev() {
                        let mut p = plan.empty();
                        plan.run(i..i + 1, &mut p).unwrap();
                        plan.merge(&mut p, later).unwrap();
                        later = p;
                    }
                    assert_eq!(
                        plan.finish(later).unwrap(),
                        want,
                        "{group:?} at {size}, merged"
                    );
                }
            }
        }
    }

    /// Do: decode every truncation of a record. Expect: a value or a typed error, never a panic
    /// (hostile input).
    #[test]
    fn cs4_damaged_records_do_not_panic() {
        let mut x = 3u64;
        let r = record(7, &mut x);
        for cut in 0..r.len() {
            let _ = Granule::build(&[(vec![1], r[..cut].to_vec())], &Records, &every());
        }
    }

    struct CellTable(Vec<Vec<Cell>>);
    impl Decode for CellTable {
        fn decode(
            &self,
            _key: &[u8],
            row: &[u8],
            _wanted: &Wanted,
            out: &mut Vec<Cell>,
        ) -> Result<()> {
            let i = row
                .get(..2)
                .and_then(|b| <[u8; 2]>::try_from(b).ok())
                .map(u16::from_be_bytes)
                .ok_or_else(|| LimboError::InternalError("short row".into()))?;
            out.extend(
                self.0
                    .get(usize::from(i))
                    .ok_or_else(|| LimboError::InternalError("no such row".into()))?
                    .iter()
                    .cloned(),
            );
            Ok(())
        }
    }

    fn plan_of<'a>(chunks: &[Vec<Vec<Cell>>], q: &'a Query) -> Plan<'a> {
        let mut all_cells = Vec::new();
        let mut granules = Vec::new();
        let mut row_idx = 0u16;
        for chunk in chunks {
            let start = usize::from(row_idx);
            let mut raw = Vec::new();
            for cells in chunk {
                all_cells.push(cells.clone());
                raw.push((
                    u32::from(row_idx).to_be_bytes().to_vec(),
                    row_idx.to_be_bytes().to_vec(),
                ));
                row_idx += 1;
            }
            let table = CellTable(all_cells.clone());
            granules.push(Placed {
                at: start,
                block: None,
                granule: Arc::new(Granule::build(&raw, &table, &q.columns()).unwrap()),
            });
        }
        Plan { granules, query: q }
    }

    /// AC-T1.8 (lane C3): `Acc::Avg::finish()` folds integers into `ExactSum` without narrowing
    /// through `i64::try_from`, while `Plan::run_on_cores` enforces `Acc::past_exact` outside
    /// `RealSums::Exact`.
    #[test]
    fn c3_exact_avg_large_int_and_past_exact_guard() {
        let big = 5_000_000_000_000_000_000i64;
        let q = Query {
            filters: vec![],
            group: vec![],
            aggs: vec![Agg::Avg(0)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        };
        let plan = plan_of(
            &[vec![vec![Cell::Int(big)]], vec![vec![Cell::Int(big)]]],
            &q,
        );
        let want = vec![vec![Cell::Real(5_000_000_000_000_000_000.0)]];
        assert_eq!(plan.run_all().unwrap().0, want);

        let mut costs = MachineCosts::stated(NonZeroUsize::new(2).unwrap(), 1.0, 1.0);
        let (got, _, _) = plan
            .run_on_cores(
                ParallelMode::On,
                crate::RealSums::Exact,
                &mut costs,
                &MemoryBudget::new(usize::MAX),
            )
            .unwrap();
        assert_eq!(got, want);

        for mode in [crate::RealSums::Serial, crate::RealSums::RowOrder] {
            let err = plan
                .run_on_cores(
                    ParallelMode::On,
                    mode,
                    &mut costs,
                    &MemoryBudget::new(usize::MAX),
                )
                .unwrap_err();
            assert!(
                matches!(err, MorselError::Unsupported { .. }),
                "{mode:?}: expected Unsupported for past_exact AVG, got {err:?}"
            );
        }
    }

    /// AC-T1.8 (lane C3): `Acc::Sum` catches midway `i64` overflow in row order, clears overflow
    /// on a `REAL`, never false-positives on safe row order, reports final overflow as
    /// `MorselError::IntegerOverflow`, and declines merged parallel sums whose prefix could have
    /// overflowed midway.
    #[test]
    fn c3_sum_midway_overflow_in_order_and_parallel_merge() {
        let q_case = Query {
            filters: vec![],
            group: vec![],
            aggs: vec![Agg::SumCase(Case {
                when: When::Truthy(1),
                then: Arm::Column(0),
                otherwise: Arm::Integer(0),
            })],
            budget: usize::MAX,
            keys: KeyRange::default(),
        };
        // Midway overflow in row order -> LimboError::IntegerOverflow.
        let p_midway = plan_of(
            &[vec![
                vec![Cell::Int(i64::MAX), Cell::Int(1)],
                vec![Cell::Int(1), Cell::Int(1)],
                vec![Cell::Int(-i64::MAX), Cell::Int(1)],
            ]],
            &q_case,
        );
        assert!(matches!(
            p_midway.run_all(),
            Err(LimboError::IntegerOverflow)
        ));

        // Safe row order (-5 + i64::MAX + 1) -> exact i64::MAX - 4.
        let p_safe = plan_of(
            &[vec![
                vec![Cell::Int(-5), Cell::Int(1)],
                vec![Cell::Int(i64::MAX), Cell::Int(1)],
                vec![Cell::Int(1), Cell::Int(1)],
            ]],
            &q_case,
        );
        assert_eq!(
            p_safe.run_all().unwrap().0,
            vec![vec![Cell::Int(i64::MAX - 4)]]
        );

        // Midway overflow cleared by REAL 0.0 -> Ok(Real(1.0)).
        let p_cleared = plan_of(
            &[vec![
                vec![Cell::Int(i64::MAX), Cell::Int(1)],
                vec![Cell::Int(1), Cell::Int(1)],
                vec![Cell::Int(-i64::MAX), Cell::Int(1)],
                vec![Cell::Real(0.0), Cell::Int(1)],
            ]],
            &q_case,
        );
        assert_eq!(p_cleared.run_all().unwrap().0, vec![vec![Cell::Real(1.0)]]);

        // -0.0 alone normalizes to +0.0 (matching exact_rounded).
        let mut neg_zero = Acc::new(Agg::Sum(0));
        neg_zero.fold(&Cell::Real(-0.0), 0).unwrap();
        match neg_zero.finish().unwrap() {
            Cell::Real(r) => assert_eq!(r.to_bits(), 0.0f64.to_bits()),
            other => panic!("expected Real(+0.0), got {other:?}"),
        }

        // Parallel grouped merge: midway-overflow candidate across 2 granules declines to serial.
        let q_grouped = Query {
            filters: vec![],
            group: vec![1],
            aggs: vec![Agg::Sum(0)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        };
        let mut costs = MachineCosts::stated(NonZeroUsize::new(2).unwrap(), 1.0, 1.0);
        let p_ambiguous = plan_of(
            &[
                vec![vec![Cell::Int(i64::MAX), Cell::Int(1)]],
                vec![
                    vec![Cell::Int(1), Cell::Int(1)],
                    vec![Cell::Int(-i64::MAX), Cell::Int(1)],
                ],
            ],
            &q_grouped,
        );
        assert!(matches!(
            p_ambiguous.run_on_cores(
                ParallelMode::On,
                crate::RealSums::Serial,
                &mut costs,
                &MemoryBudget::new(usize::MAX),
            ),
            Err(MorselError::Unsupported { .. })
        ));

        // Parallel grouped merge: final overflow returns MorselError::IntegerOverflow directly.
        let p_final = plan_of(
            &[
                vec![vec![Cell::Int(i64::MAX), Cell::Int(1)]],
                vec![vec![Cell::Int(1), Cell::Int(1)]],
            ],
            &q_grouped,
        );
        assert!(matches!(
            p_final.run_on_cores(
                ParallelMode::On,
                crate::RealSums::Serial,
                &mut costs,
                &MemoryBudget::new(usize::MAX),
            ),
            Err(MorselError::IntegerOverflow)
        ));

        // Parallel grouped merge: bounded integers succeed on cores without declining.
        let p_normal = plan_of(
            &[
                vec![
                    vec![Cell::Int(10), Cell::Int(1)],
                    vec![Cell::Int(20), Cell::Int(1)],
                ],
                vec![
                    vec![Cell::Int(30), Cell::Int(1)],
                    vec![Cell::Int(40), Cell::Int(1)],
                ],
            ],
            &q_grouped,
        );
        assert_eq!(
            p_normal
                .run_on_cores(
                    ParallelMode::On,
                    crate::RealSums::Serial,
                    &mut costs,
                    &MemoryBudget::new(usize::MAX),
                )
                .unwrap()
                .0,
            vec![vec![Cell::Int(1), Cell::Int(100)]]
        );
    }

    /// AC-T1.8 (W2): mixed `Int` and equal `Real` group keys (`1` vs `1.0`) across separate
    /// granules keep the earliest row's key representation under both `RealSums::Serial`
    /// (`in_row_order`) and `RealSums::Exact` / parallel merge regardless of granule order.
    #[test]
    fn w2_int_groups_mixed_int_real_keeps_earliest_key_across_granules() {
        let aggs_serial = vec![
            Agg::Count,
            Agg::SumInOrder(1),
            Agg::AvgInOrder(1),
            Agg::Max(2),
        ];
        let aggs_exact = vec![Agg::Count, Agg::Sum(1), Agg::Avg(1), Agg::Max(2)];
        for (int_first, expected_key) in [(true, Cell::Int(1)), (false, Cell::Real(1.0))] {
            let g0 = if int_first {
                vec![
                    vec![Cell::Int(1), Cell::Real(1.25), Cell::Int(10)],
                    vec![Cell::Int(2), Cell::Real(2.5), Cell::Int(20)],
                ]
            } else {
                vec![
                    vec![Cell::Real(1.0), Cell::Real(1.25), Cell::Int(10)],
                    vec![Cell::Real(2.0), Cell::Real(2.5), Cell::Int(20)],
                ]
            };
            let g1 = if int_first {
                vec![
                    vec![Cell::Real(1.0), Cell::Real(3.75), Cell::Int(30)],
                    vec![Cell::Int(1), Cell::Real(0.5), Cell::Int(5)],
                ]
            } else {
                vec![
                    vec![Cell::Int(1), Cell::Real(3.75), Cell::Int(30)],
                    vec![Cell::Int(1), Cell::Real(0.5), Cell::Int(5)],
                ]
            };
            let flat: Vec<(Vec<u8>, Vec<Cell>)> = g0
                .iter()
                .chain(&g1)
                .enumerate()
                .map(|(i, r)| (u32::try_from(i).unwrap().to_be_bytes().to_vec(), r.clone()))
                .collect();

            // Serial (in_row_order) path.
            let q_serial = Query {
                filters: vec![],
                group: vec![0],
                aggs: aggs_serial.clone(),
                budget: usize::MAX,
                keys: KeyRange::default(),
            };
            let want_serial = evaluate_rows(&q_serial, &flat).unwrap();
            let got_serial = plan_of(&[g0.clone(), g1.clone()], &q_serial)
                .run_all()
                .unwrap()
                .0;
            assert_eq!(got_serial, want_serial);
            assert_eq!(got_serial[0][0], expected_key);

            // Parallel / Exact path, merged both forward and reverse.
            let q_exact = Query {
                filters: vec![],
                group: vec![0],
                aggs: aggs_exact.clone(),
                budget: usize::MAX,
                keys: KeyRange::default(),
            };
            let want_exact = evaluate_rows(&q_exact, &flat).unwrap();
            let plan = plan_of(&[g0, g1], &q_exact);
            assert_eq!(plan.run_all().unwrap().0, want_exact);
            let mut p1 = plan.empty();
            plan.run(1..2, &mut p1).unwrap();
            let mut p0 = plan.empty();
            plan.run(0..1, &mut p0).unwrap();
            plan.merge(&mut p1, p0).unwrap();
            let merged = plan.finish(p1).unwrap();
            assert_eq!(merged, want_exact);
            assert_eq!(merged[0][0], expected_key);
        }
    }

    /// AC-T1.8 (W2): `NULL` group keys alongside `Int` keys (including an all-`NULL` granule and a
    /// short granule missing the group column) sort `NULL` first and match `evaluate_rows` exactly.
    #[test]
    fn w2_int_groups_null_keys_and_all_null_granule() {
        let g0 = vec![
            vec![Cell::Int(3), Cell::Real(1.5), Cell::Int(7)],
            vec![Cell::Null, Cell::Real(2.5), Cell::Int(9)],
            vec![Cell::Int(1), Cell::Real(3.5), Cell::Int(4)],
        ];
        let g1 = vec![
            vec![Cell::Null, Cell::Real(4.0), Cell::Int(12)],
            vec![Cell::Null, Cell::Real(0.5), Cell::Int(2)],
        ];
        // Short rows lacking column 0 (implicitly NULL group key and NULL agg columns).
        let g2 = vec![vec![]];
        let flat: Vec<(Vec<u8>, Vec<Cell>)> = g0
            .iter()
            .chain(&g1)
            .chain(&g2)
            .enumerate()
            .map(|(i, r)| (u32::try_from(i).unwrap().to_be_bytes().to_vec(), r.clone()))
            .collect();
        for in_order in [true, false] {
            let aggs = if in_order {
                vec![
                    Agg::Count,
                    Agg::CountOf(1),
                    Agg::SumInOrder(1),
                    Agg::AvgInOrder(1),
                    Agg::Max(2),
                ]
            } else {
                vec![
                    Agg::Count,
                    Agg::CountOf(1),
                    Agg::Sum(1),
                    Agg::Avg(1),
                    Agg::Max(2),
                ]
            };
            let q = Query {
                filters: vec![],
                group: vec![0],
                aggs,
                budget: usize::MAX,
                keys: KeyRange::default(),
            };
            let want = evaluate_rows(&q, &flat).unwrap();
            let got = plan_of(&[g0.clone(), g1.clone(), g2.clone()], &q)
                .run_all()
                .unwrap()
                .0;
            assert_eq!(got, want, "in_order={in_order}");
            assert_eq!(got[0][0], Cell::Null);
            assert_eq!(got[1][0], Cell::Int(1));
            assert_eq!(got[2][0], Cell::Int(3));
        }
    }

    /// AC-T1.8 (W2): extreme `i64::MIN`..`i64::MAX` key spans never overflow or allocate a huge
    /// direct table, cleanly falling back to the hash index with exact sorted results.
    #[test]
    fn w2_int_groups_extreme_i64_span_uses_hash_without_overflow() {
        assert_eq!(direct_span(i64::MIN, i64::MAX, 1_000_000, usize::MAX), None);
        assert_eq!(direct_span(0, i64::MAX, 1_000_000, usize::MAX), None);
        assert_eq!(direct_span(10, 5, 100, usize::MAX), None);
        // Span > selected rows -> None (never over-allocates direct table for sparse scan).
        assert_eq!(direct_span(0, 99, 50, usize::MAX), None);
        // Table bytes > remaining budget -> None (respects live statement memory budget).
        assert_eq!(
            direct_span(0, 99, 1_000, 99 * std::mem::size_of::<u32>()),
            None
        );
        assert_eq!(
            direct_span(0, 99, 1_000, 100 * std::mem::size_of::<u32>()),
            Some(100)
        );

        let chunk = vec![
            vec![Cell::Int(i64::MAX), Cell::Real(1.25), Cell::Int(10)],
            vec![Cell::Int(i64::MIN), Cell::Real(2.5), Cell::Int(-10)],
            vec![Cell::Int(0), Cell::Real(3.75), Cell::Int(0)],
            vec![Cell::Int(i64::MIN), Cell::Real(0.5), Cell::Int(5)],
            vec![Cell::Int(i64::MAX), Cell::Real(0.75), Cell::Int(20)],
        ];
        let flat: Vec<(Vec<u8>, Vec<Cell>)> = chunk
            .iter()
            .enumerate()
            .map(|(i, r)| (u32::try_from(i).unwrap().to_be_bytes().to_vec(), r.clone()))
            .collect();
        for aggs in [
            vec![Agg::Count, Agg::SumInOrder(1), Agg::Max(2)],
            vec![Agg::Count, Agg::Sum(1), Agg::Min(2)],
        ] {
            let q = Query {
                filters: vec![],
                group: vec![0],
                aggs,
                budget: usize::MAX,
                keys: KeyRange::default(),
            };
            let want = evaluate_rows(&q, &flat).unwrap();
            let plan = plan_of(std::slice::from_ref(&chunk), &q);
            let got = plan.run_all().unwrap().0;
            assert_eq!(got, want);
            assert_eq!(got[0][0], Cell::Int(i64::MIN));
            assert_eq!(got[1][0], Cell::Int(0));
            assert_eq!(got[2][0], Cell::Int(i64::MAX));
        }
    }

    /// AC-T1.8 (W2): `IntGroups` respects `Query::budget` and `MemoryBudget` across `Direct`,
    /// `Hash`, sparse-within-span `{0, R-1}` keys, and `Direct -> Hash` / `Generic` promotions:
    /// `Direct` offset tables and promoted `FxHashMap` tables are charged before allocation,
    /// tight budgets fall back cleanly from `Direct` to `Hash`, and insufficient budgets return
    /// typed OOM / `MemoryBudget` refusals.
    #[test]
    fn w2_int_groups_memory_budget_refusal() {
        // Dense keys (eligible for Direct when budget permits) and sparse keys (Hash).
        let dense: Vec<Vec<Cell>> = (0..500i64)
            .map(|i| vec![Cell::Int(i), Cell::Real(i as f64)])
            .collect();
        let sparse: Vec<Vec<Cell>> = (0..500i64)
            .map(|i| vec![Cell::Int(i * 100_000), Cell::Real(i as f64)])
            .collect();
        for rows in [&dense, &sparse] {
            for budget in [0usize, int_group_bytes(2) * 5] {
                let q_serial = Query {
                    filters: vec![],
                    group: vec![0],
                    aggs: vec![Agg::Count, Agg::SumInOrder(1)],
                    budget,
                    keys: KeyRange::default(),
                };
                let plan_serial = plan_of(std::slice::from_ref(rows), &q_serial);
                assert!(
                    matches!(plan_serial.run_all(), Err(LimboError::OutOfMemory)),
                    "serial budget={budget} must refuse with OutOfMemory"
                );

                let q_par = Query {
                    filters: vec![],
                    group: vec![0],
                    aggs: vec![Agg::Count, Agg::Sum(1)],
                    budget,
                    keys: KeyRange::default(),
                };
                let plan_par = plan_of(std::slice::from_ref(rows), &q_par);
                let mut costs = MachineCosts::stated(NonZeroUsize::new(2).unwrap(), 1.0, 1.0);
                assert!(
                    matches!(
                        plan_par.run_on_cores(
                            ParallelMode::On,
                            crate::RealSums::Exact,
                            &mut costs,
                            &MemoryBudget::new(budget),
                        ),
                        Err(MorselError::MemoryBudget { .. })
                    ),
                    "parallel budget={budget} must refuse with MemoryBudget"
                );
            }
        }

        // Sparse-within-span `{0, R - 1}` repeated to `R` rows: only 2 distinct groups, yet
        // `span == R == selected_rows`, so `Direct` allocates `R * size_of::<u32>()` bytes.
        let r_rows: usize = 2_000;
        let table_bytes = r_rows * std::mem::size_of::<u32>();
        let two_group_bytes = int_group_bytes(2) * 2;
        assert!(
            table_bytes > two_group_bytes,
            "Direct table must dwarf two groups so uncharged allocation is unmistakable"
        );
        let sparse_endpoints: Vec<Vec<Cell>> = (0..r_rows)
            .map(|i| {
                let k = if i % 2 == 0 {
                    0
                } else {
                    i64::try_from(r_rows - 1).unwrap()
                };
                vec![Cell::Int(k), Cell::Real(1.5)]
            })
            .collect();
        let flat_endpoints: Vec<(Vec<u8>, Vec<Cell>)> = sparse_endpoints
            .iter()
            .enumerate()
            .map(|(i, r)| (u32::try_from(i).unwrap().to_be_bytes().to_vec(), r.clone()))
            .collect();

        // 1. Generous budget: Direct table IS allocated and charged to both `MemoryBudget` and
        // `Partial::bytes`.
        let generous = table_bytes + int_group_bytes(2) * 16;
        let q_gen_par = Query {
            filters: vec![],
            group: vec![0],
            aggs: vec![Agg::Count, Agg::Sum(1)],
            budget: generous,
            keys: KeyRange::default(),
        };
        let want_endpoints = evaluate_rows(&q_gen_par, &flat_endpoints).unwrap();
        let plan_gen_par = plan_of(std::slice::from_ref(&sparse_endpoints), &q_gen_par);
        let mem_gen = MemoryBudget::new(generous);
        let mut costs = MachineCosts::stated(NonZeroUsize::new(2).unwrap(), 1.0, 1.0);
        let (got_gen, counts_gen, _) = plan_gen_par
            .run_on_cores(
                ParallelMode::Off,
                crate::RealSums::Exact,
                &mut costs,
                &mem_gen,
            )
            .unwrap();
        assert_eq!(got_gen, want_endpoints);
        assert_eq!(counts_gen.granules, 1);
        assert_eq!(counts_gen.selected, u64::try_from(r_rows).unwrap());
        assert_eq!(
            mem_gen.used(),
            table_bytes + two_group_bytes,
            "MemoryBudget::used() must include the Direct offset table bytes"
        );

        let q_gen_ser = Query {
            aggs: vec![Agg::Count, Agg::SumInOrder(1)],
            ..q_gen_par.clone()
        };
        let plan_gen_ser = plan_of(std::slice::from_ref(&sparse_endpoints), &q_gen_ser);
        let mut p_ser = plan_gen_ser.empty();
        plan_gen_ser
            .run(0..plan_gen_ser.rows(), &mut p_ser)
            .unwrap();
        assert_eq!(
            p_ser.bytes,
            table_bytes + two_group_bytes,
            "serial Partial::bytes must include the Direct offset table bytes"
        );
        assert_eq!(plan_gen_ser.finish(p_ser).unwrap(), want_endpoints);

        // 2. Tight budget that fits the 2 groups in `Hash` but NOT the `Direct` offset table:
        // must fall back cleanly to `Hash` on both serial and parallel paths (including when
        // `Query::budget == usize::MAX` and only `MemoryBudget` is tight).
        let q_tight_ser = Query {
            budget: two_group_bytes,
            ..q_gen_ser.clone()
        };
        let plan_tight_ser = plan_of(std::slice::from_ref(&sparse_endpoints), &q_tight_ser);
        let mut p_tight = plan_tight_ser.empty();
        plan_tight_ser
            .run(0..plan_tight_ser.rows(), &mut p_tight)
            .unwrap();
        assert_eq!(p_tight.bytes, two_group_bytes);
        assert_eq!(plan_tight_ser.finish(p_tight).unwrap(), want_endpoints);

        for q_budget in [two_group_bytes, usize::MAX] {
            let q_tight_par = Query {
                budget: q_budget,
                ..q_gen_par.clone()
            };
            let plan_tight_par = plan_of(std::slice::from_ref(&sparse_endpoints), &q_tight_par);
            let mem_tight = MemoryBudget::new(two_group_bytes);
            let (got_tight, _, _) = plan_tight_par
                .run_on_cores(
                    ParallelMode::Off,
                    crate::RealSums::Exact,
                    &mut costs,
                    &mem_tight,
                )
                .unwrap();
            assert_eq!(got_tight, want_endpoints);
            assert_eq!(
                mem_tight.used(),
                two_group_bytes,
                "fallback to Hash must stay within MemoryBudget (q_budget={q_budget})"
            );
        }

        // 3. Budget smaller than the 2 groups must still refuse with OOM / MemoryBudget.
        let one_group_bytes = int_group_bytes(2);
        let q_refuse_ser = Query {
            budget: one_group_bytes,
            ..q_gen_ser.clone()
        };
        assert!(matches!(
            plan_of(std::slice::from_ref(&sparse_endpoints), &q_refuse_ser).run_all(),
            Err(LimboError::OutOfMemory)
        ));
        let q_refuse_par = Query {
            budget: one_group_bytes,
            ..q_gen_par.clone()
        };
        assert!(matches!(
            plan_of(std::slice::from_ref(&sparse_endpoints), &q_refuse_par).run_on_cores(
                ParallelMode::Off,
                crate::RealSums::Exact,
                &mut costs,
                &MemoryBudget::new(one_group_bytes),
            ),
            Err(MorselError::MemoryBudget { .. })
        ));

        // 4. Multi-worker parallel scan with 4 sparse-endpoint granules and budget for only one
        // Direct table + groups: workers whose Direct charge is refused fall back cleanly to Hash
        // without exceeding `MemoryBudget`.
        let four_chunks = vec![
            sparse_endpoints.clone(),
            sparse_endpoints.clone(),
            sparse_endpoints.clone(),
            sparse_endpoints.clone(),
        ];
        let mut flat_four = Vec::new();
        for (idx, r) in four_chunks.iter().flatten().enumerate() {
            flat_four.push((
                u32::try_from(idx).unwrap().to_be_bytes().to_vec(),
                r.clone(),
            ));
        }
        let budget_one_direct = table_bytes + int_group_bytes(2) * 16;
        let q_four = Query {
            budget: budget_one_direct,
            ..q_gen_par.clone()
        };
        let want_four = evaluate_rows(&q_four, &flat_four).unwrap();
        let plan_four = plan_of(&four_chunks, &q_four);
        let mem_four = MemoryBudget::new(budget_one_direct);
        let mut costs_four = MachineCosts::stated(NonZeroUsize::new(4).unwrap(), 1.0, 1.0);
        let (got_four, _, _) = plan_four
            .run_on_cores(
                ParallelMode::On,
                crate::RealSums::Exact,
                &mut costs_four,
                &mem_four,
            )
            .unwrap();
        assert_eq!(got_four, want_four);
        assert!(
            mem_four.used() >= table_bytes + two_group_bytes
                && mem_four.used() <= budget_one_direct,
            "multi-worker MemoryBudget used={} must include Direct charge and stay <= {budget_one_direct}",
            mem_four.used()
        );
    }

    /// AC-T1.8 (W2): `promote_index_to_hash` charges the `FxHashMap` entry table to both
    /// `Query::budget` and `MemoryBudget` before reserving, refuses cleanly when the budget cannot
    /// fit the promoted table, releases `Direct`'s freed bytes from `Partial::bytes` on promotion
    /// to `Hash` or `Generic`, and never misreports a post-fallback error as `MemoryBudget`.
    #[test]
    fn w2_int_groups_promote_index_and_generic_budget_accounting() {
        let g1: Vec<Vec<Cell>> = (0..500i64)
            .map(|i| vec![Cell::Int(i), Cell::Real(i as f64)])
            .collect();
        let g2: Vec<Vec<Cell>> = (10_000..10_010i64)
            .map(|i| vec![Cell::Int(i), Cell::Real(i as f64)])
            .collect();
        let chunks = vec![g1.clone(), g2];
        let mut flat = Vec::new();
        for (idx, r) in chunks.iter().flatten().enumerate() {
            flat.push((
                u32::try_from(idx).unwrap().to_be_bytes().to_vec(),
                r.clone(),
            ));
        }
        let table_bytes = 500 * std::mem::size_of::<u32>();
        let hash_bytes = 500 * std::mem::size_of::<(i64, u32)>();
        let group_bytes_510 = 510 * int_group_bytes(2);
        let group_bytes_500 = 500 * int_group_bytes(2);

        // 1. Spacious budget: Direct -> Hash promotion charges `hash_bytes` to `MemoryBudget` and
        // releases `Direct`'s `table_bytes` from `Partial::bytes` once replaced.
        let generous = table_bytes + hash_bytes + group_bytes_510 + 4_096;
        let q_par = Query {
            filters: vec![],
            group: vec![0],
            aggs: vec![Agg::Count, Agg::Sum(1)],
            budget: generous,
            keys: KeyRange::default(),
        };
        let want = evaluate_rows(&q_par, &flat).unwrap();
        let plan_par = plan_of(&chunks, &q_par);
        let mem = MemoryBudget::new(generous);
        let mut costs = MachineCosts::stated(NonZeroUsize::new(2).unwrap(), 1.0, 1.0);
        let (got, _, _) = plan_par
            .run_on_cores(ParallelMode::Off, crate::RealSums::Exact, &mut costs, &mem)
            .unwrap();
        assert_eq!(got, want);
        assert_eq!(
            mem.used(),
            table_bytes + hash_bytes + group_bytes_510,
            "MemoryBudget must charge Direct table + promoted Hash table + all 510 groups"
        );

        let q_ser = Query {
            aggs: vec![Agg::Count, Agg::SumInOrder(1)],
            ..q_par.clone()
        };
        let plan_ser = plan_of(&chunks, &q_ser);
        let mut p_ser = plan_ser.empty();
        plan_ser.run(0..plan_ser.rows(), &mut p_ser).unwrap();
        assert_eq!(
            p_ser.bytes,
            hash_bytes + group_bytes_510,
            "serial Partial::bytes must drop freed Direct bytes and retain promoted Hash + groups"
        );
        assert_eq!(plan_ser.finish(p_ser).unwrap(), want);

        // 2. Budget 1 byte shy of `Direct -> Hash` promotion peak must refuse cleanly BEFORE
        // allocating the Hash map.
        let shy = table_bytes + group_bytes_500 + hash_bytes - 1;
        let q_shy_ser = Query {
            budget: shy,
            ..q_ser.clone()
        };
        assert!(
            matches!(
                plan_of(&chunks, &q_shy_ser).run_all(),
                Err(LimboError::OutOfMemory)
            ),
            "serial promotion 1 byte shy of budget must refuse with OutOfMemory"
        );
        let q_shy_par = Query {
            budget: shy,
            ..q_par.clone()
        };
        assert!(
            matches!(
                plan_of(&chunks, &q_shy_par).run_on_cores(
                    ParallelMode::Off,
                    crate::RealSums::Exact,
                    &mut costs,
                    &MemoryBudget::new(shy),
                ),
                Err(MorselError::MemoryBudget { .. })
            ),
            "parallel promotion 1 byte shy of budget must refuse with MemoryBudget"
        );

        // 3. Parallel `Pipeline::merge` promoting `Direct -> Hash` charges `hash_bytes` to the
        // shared `MemoryBudget` and refuses when 1 byte shy.
        let table_bytes_g2 = 10 * std::mem::size_of::<u32>();
        let merge_full = table_bytes + table_bytes_g2 + group_bytes_510 + hash_bytes;
        let mem_merge_ok = MemoryBudget::new(merge_full);
        let mut p1 = <Plan<'_> as Pipeline>::empty(&plan_par);
        let mut p2 = <Plan<'_> as Pipeline>::empty(&plan_par);
        <Plan<'_> as Pipeline>::run(&plan_par, 0..1, &mut p1, &mem_merge_ok).unwrap();
        <Plan<'_> as Pipeline>::run(&plan_par, 1..2, &mut p2, &mem_merge_ok).unwrap();
        <Plan<'_> as Pipeline>::merge(&plan_par, &mut p1, p2, &mem_merge_ok).unwrap();
        assert_eq!(mem_merge_ok.used(), merge_full);
        assert_eq!(plan_par.finish(p1).unwrap(), want);

        let mem_merge_shy = MemoryBudget::new(merge_full - 1);
        let mut p1_shy = <Plan<'_> as Pipeline>::empty(&plan_par);
        let mut p2_shy = <Plan<'_> as Pipeline>::empty(&plan_par);
        <Plan<'_> as Pipeline>::run(&plan_par, 0..1, &mut p1_shy, &mem_merge_shy).unwrap();
        <Plan<'_> as Pipeline>::run(&plan_par, 1..2, &mut p2_shy, &mem_merge_shy).unwrap();
        assert!(
            matches!(
                <Plan<'_> as Pipeline>::merge(&plan_par, &mut p1_shy, p2_shy, &mem_merge_shy),
                Err(MorselError::MemoryBudget { .. })
            ),
            "Pipeline::merge Direct -> Hash promotion 1 byte shy must refuse with MemoryBudget"
        );

        // 4. Direct -> Generic promotion on a non-Int group key frees Direct's bytes from
        // `Partial::bytes` so `Partial::bytes` matches `Generic`'s exact live group bytes.
        let g_text = vec![vec![Cell::Text(b"z".to_vec()), Cell::Real(1.0)]];
        let mixed_chunks = vec![g1, g_text];
        let q_mixed = Query {
            budget: usize::MAX,
            ..q_ser.clone()
        };
        let plan_mixed = plan_of(&mixed_chunks, &q_mixed);
        let mut p_mixed = plan_mixed.empty();
        plan_mixed.run(0..plan_mixed.rows(), &mut p_mixed).unwrap();
        let text_key_bytes = key_bytes(&Key(vec![Cell::Text(b"z".to_vec())]), 2);
        assert_eq!(
            p_mixed.bytes,
            group_bytes_500 + text_key_bytes,
            "Direct -> Generic promotion must release Direct table bytes from Partial::bytes"
        );

        // 5. Speculative Direct charge refusal falling back to Hash must NOT poison `refused` if a
        // later non-budget error (`IntegerOverflow` / midway overflow) occurs in the same run.
        let mut overflow_rows: Vec<Vec<Cell>> = (0..500usize)
            .map(|i| {
                let k = if i % 2 == 0 { 0 } else { 499 };
                vec![Cell::Int(k), Cell::Int(0)]
            })
            .collect();
        overflow_rows[0][1] = Cell::Int(i64::MAX);
        overflow_rows[2][1] = Cell::Int(1);
        let q_ovf = Query {
            filters: vec![],
            group: vec![0],
            aggs: vec![Agg::Sum(1)],
            budget: usize::MAX,
            keys: KeyRange::default(),
        };
        let plan_ovf = plan_of(std::slice::from_ref(&overflow_rows), &q_ovf);
        let tiny_mem = MemoryBudget::new(int_group_bytes(1) * 4);
        let err = plan_ovf
            .run_on_cores(
                ParallelMode::Off,
                crate::RealSums::Exact,
                &mut costs,
                &tiny_mem,
            )
            .unwrap_err();
        assert!(
            !matches!(err, MorselError::MemoryBudget { .. }),
            "post-fallback overflow must never be misreported as MemoryBudget: got {err:?}"
        );
    }

    /// AC-T1.8 (W2): binary-search granule range pruning and boundary-granule `KeyColumn` binary
    /// search preserve exact `Counts` and answers across included, excluded, single-row, gap, and
    /// inverted ranges, including O(granules) `COUNT(*)`.
    #[test]
    fn w2_boundary_granule_range_pruning_and_count_star() {
        let rows: Rowset = (0..200u32)
            .map(|k| {
                // Keys are even numbers 0, 2, 4, ..., 398 so odd keys test in-granule gaps.
                let key = (k * 2).to_be_bytes().to_vec();
                let values = [
                    int(i64::from(k % 10)),
                    real(f64::from(k) * 0.25),
                    int(i64::from(k)),
                ];
                (
                    key,
                    ImmutableRecord::from_values(values.iter(), 3)
                        .unwrap()
                        .get_payload()
                        .to_vec(),
                )
            })
            .collect();
        let placed: Vec<Placed> = rows
            .chunks(10)
            .enumerate()
            .map(|(i, c)| Placed {
                at: i * 10,
                block: Some(i),
                granule: Arc::new(Granule::build(c, &Records, &every()).unwrap()),
            })
            .collect();
        let all = decoded(&rows);
        let key = |n: u32| n.to_be_bytes().to_vec();
        let test_ranges: [(KeyRange, u64, u64, u64); 6] = [
            // Full table: 0 skipped, 20 granules, 200 selected.
            (KeyRange::default(), 0, 20, 200),
            // Mid-granule Included..Included [30..=150] (rows 15..=75 => 61 rows, granules 1..=7 => 7 granules, 13 skipped).
            (
                KeyRange {
                    lo: Bound::Included(key(30)),
                    hi: Bound::Included(key(150)),
                },
                13,
                7,
                61,
            ),
            // Excluded..Excluded (30..150) => rows 16..=74 => 59 rows.
            (
                KeyRange {
                    lo: Bound::Excluded(key(30)),
                    hi: Bound::Excluded(key(150)),
                },
                13,
                7,
                59,
            ),
            // Exact single row [100..=100] (row 50, granule 5 => 19 skipped, 1 granule, 1 selected).
            (
                KeyRange {
                    lo: Bound::Included(key(100)),
                    hi: Bound::Included(key(100)),
                },
                19,
                1,
                1,
            ),
            // Gap inside one granule: [101..=101] (keys are even => 0 selected, 1 granule visited).
            (
                KeyRange {
                    lo: Bound::Included(key(101)),
                    hi: Bound::Included(key(101)),
                },
                19,
                1,
                0,
            ),
            // Inverted range [200..=100] => all 20 granules skipped, 0 selected.
            (
                KeyRange {
                    lo: Bound::Included(key(200)),
                    hi: Bound::Included(key(100)),
                },
                20,
                0,
                0,
            ),
        ];
        for (kr, want_skipped, want_granules, want_selected) in test_ranges {
            for (group, aggs) in [
                (vec![], vec![Agg::Count]),
                (
                    vec![],
                    vec![
                        Agg::SumInOrder(1),
                        Agg::AvgInOrder(2),
                        Agg::Min(2),
                        Agg::Max(2),
                    ],
                ),
                (vec![0], vec![Agg::Count, Agg::SumInOrder(1), Agg::Max(2)]),
                (vec![0], vec![Agg::Count, Agg::Sum(1), Agg::Avg(1)]),
            ] {
                let q = Query {
                    filters: vec![],
                    group,
                    aggs,
                    budget: usize::MAX,
                    keys: kr.clone(),
                };
                let want = evaluate_rows(&q, &all).unwrap();
                let (got, counts) = Plan {
                    granules: placed.clone(),
                    query: &q,
                }
                .run_all()
                .unwrap();
                assert_eq!(got, want, "{kr:?} {q:?}");
                assert_eq!(
                    (counts.skipped, counts.granules, counts.selected),
                    (want_skipped, want_granules, want_selected),
                    "{kr:?}"
                );
            }
        }
    }

    /// Sixteen rows of four integer columns, as records.
    fn four_column_rows() -> Vec<(Vec<u8>, Vec<u8>)> {
        (0..16i64)
            .map(|k| {
                let values = [int(k), int(k * 10), int(k * 100), int(k * 1000)];
                let record = ImmutableRecord::from_values(values.iter(), values.len())
                    .unwrap()
                    .get_payload()
                    .to_vec();
                (k.to_be_bytes().to_vec(), record)
            })
            .collect()
    }

    /// W3C-2a r8, CLAUDE.md §2: a cache whose source has room for one block's granule with
    /// columns 0 and 1 decoded, kept with column 0 first, then with columns 0 and 1. Expect: the
    /// wider one kept, its bytes all the source holds: widening takes only what it grows by.
    #[test]
    fn w3c2a_widening_a_kept_granule_takes_only_the_bytes_it_grows_by() {
        let rows = four_column_rows();
        let narrow = Granule::build(&rows, &Records, &Wanted::of([0])).unwrap();
        let wide = Granule::build(&rows, &Records, &Wanted::of([0, 1])).unwrap();
        let room = Arc::new(crate::storage::versioned::memory::Capped::new(as_u64(
            wide.resident(),
        )));
        let cache = Cache::new(room.clone());
        assert!(cache.put(1, &[1], 1, 0, Arc::new(narrow)));
        assert!(cache.put(1, &[1], 1, 0, Arc::new(wide)));
        assert!(cache.get(1, 0).unwrap().covers(&Wanted::of([0, 1])));
        assert_eq!(room.held(), as_u64(cache.resident()));
    }

    /// W3C-2a r8, CLAUDE.md §3: two readers widening one kept granule, one with columns 0 and 2,
    /// the other with 1 and 3. Expect: the granule kept has all four, each as the rows hold it,
    /// and the source holds exactly its bytes: neither reader's columns are dropped.
    #[test]
    fn w3c2a_readers_widening_one_granule_each_keep_their_columns() {
        let rows = four_column_rows();
        let all = Granule::build(&rows, &Records, &Wanted::of(0..4)).unwrap();
        let room = Arc::new(crate::storage::versioned::memory::Capped::new(u64::MAX));
        let cache = Cache::new(room.clone());
        for wanted in [[0, 2], [1, 3]] {
            let g = Granule::build(&rows, &Records, &Wanted::of(wanted)).unwrap();
            assert!(cache.put(1, &[1], 1, 0, Arc::new(g)));
        }
        let kept = cache.get(1, 0).unwrap();
        for c in 0..4 {
            assert_eq!(kept.column(c), all.column(c), "column {c}");
            assert_eq!(kept.summary(c), all.summary(c), "column {c}");
        }
        assert_eq!(room.held(), as_u64(cache.resident()));
    }

    /// W3C-2a r8, CLAUDE.md §2: a granule kept for a generation made after a copy's live
    /// generations were read (as a rebuild racing [`Cache::keep_live`] makes one), then
    /// `keep_live`. Expect: that generation's granule still kept, and the source holding exactly
    /// what the cache keeps.
    #[test]
    fn w3c2a_keep_live_keeps_a_generation_newer_than_the_ones_it_read() {
        let db = Database::open(Arc::new(Simulated::new(47, 1).unwrap()), 2_000, 1, cmp).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let copy = Columns::<Packed>::new(feed, crate::storage::versioned::memory::machine());
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        db.put(&mut d, &mut t, 0, &1u32.to_be_bytes(), &[1; 8])
            .unwrap();
        db.commit(t, &mut d, db.lane(), false).unwrap();
        rebuild(&db, &copy);
        let newer = super::super::next_generation();
        let room = Arc::new(crate::storage::versioned::memory::Capped::new(u64::MAX));
        let cache = Cache::new(room.clone());
        let g = Granule::build(&four_column_rows(), &Records, &Wanted::of([0])).unwrap();
        assert!(cache.put(newer, &[newer], 1, 0, Arc::new(g)));
        cache.keep_live(&copy);
        assert!(cache.get(newer, 0).is_some());
        assert_eq!(room.held(), as_u64(cache.resident()));
    }

    /// W3C-2a r9, CLAUDE.md §2: a granule kept for a copy's first generation, made after the
    /// copy's live generations were read while it had none (as its first rebuild racing
    /// [`Cache::keep_live`] makes one), then `keep_live`. Expect: that generation's granule still
    /// kept, and the source holding exactly what the cache keeps.
    #[test]
    fn w3c2a_keep_live_before_a_copys_first_generation_drops_nothing() {
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        let copy = Columns::<Packed>::new(feed, crate::storage::versioned::memory::machine());
        assert!(copy.live().is_empty());
        let first = super::super::next_generation();
        let room = Arc::new(crate::storage::versioned::memory::Capped::new(u64::MAX));
        let cache = Cache::new(room.clone());
        let g = Granule::build(&four_column_rows(), &Records, &Wanted::of([0])).unwrap();
        assert!(cache.put(first, &[first], 1, 0, Arc::new(g)));
        cache.keep_live(&copy);
        assert!(cache.get(first, 0).is_some());
        assert_eq!(room.held(), as_u64(cache.resident()));
    }

    /// W3C-2d: projected scan over a column-major LZ4 `Packed` block decompresses ONLY the
    /// columns in `wanted` (0 decompressions for `COUNT(*)`, only the requested column for
    /// single-column queries, only missing columns on cache widening, and untouched wide columns
    /// even with active deltas/queued rows) while returning bit-for-bit identical values across
    /// all SQLite/PG types (`NULL`, all int widths, `-0.0` / `+0.0` / subnormals / infinities,
    /// UTF-8 text, incompressible random blobs stored raw, mixed types, and trailing NULLs).
    #[test]
    fn w3c2d_projected_scan_decompresses_only_wanted_columns_and_preserves_all_types() {
        let db = Database::open(Arc::new(Simulated::new(71, 1).unwrap()), 4_000, 1, cmp).unwrap();
        let feed = Arc::new(Feed::new(
            0,
            crate::storage::versioned::memory::capped(u64::MAX),
            Box::new(|| 0),
        ));
        db.keep_columns(feed.clone()).unwrap();
        let copy = Columns::<Packed>::new(feed, crate::storage::versioned::memory::machine());

        let int_edges: [Option<i64>; 16] = [
            None,
            Some(0),
            Some(1),
            Some(-1),
            Some(i64::from(i8::MIN)),
            Some(i64::from(i8::MAX)),
            Some(i64::from(i16::MIN)),
            Some(i64::from(i16::MAX)),
            Some(-8_388_608),
            Some(8_388_607),
            Some(i64::from(i32::MIN)),
            Some(i64::from(i32::MAX)),
            Some(-140_737_488_355_328),
            Some(140_737_488_355_327),
            Some(i64::MIN),
            Some(i64::MAX),
        ];
        let real_edges: [Option<f64>; 10] = [
            Some(-0.0),
            Some(0.0),
            Some(f64::from_bits(1)), // least positive subnormal
            Some(-f64::from_bits(1)),
            Some(f64::MAX),
            Some(f64::MIN),
            Some(f64::INFINITY),
            Some(f64::NEG_INFINITY),
            Some(9_007_199_254_740_993.0),
            None,
        ];

        let mut prng = 0x517c_c1b7_2722_0a95u64;
        let mut next_u64 = || {
            prng ^= prng << 13;
            prng ^= prng >> 7;
            prng ^= prng << 17;
            prng
        };

        let n = 400u32;
        let mut d = Descender::new();
        let mut t = db.begin().unwrap();
        for k in 0..n {
            let idx = usize::try_from(k).unwrap();
            let c0 = match int_edges[idx % int_edges.len()] {
                Some(v) => Value::from_i64(v),
                None => Value::Null,
            };
            let c1 = match real_edges[idx % real_edges.len()] {
                Some(v) => Value::from_f64(v),
                None => Value::Null,
            };
            let c2 = match idx % 4 {
                0 => Value::from_text(String::new()),
                1 => Value::from_text(format!(
                    "emoji-🚀-日本語-{:02}-{}",
                    idx % 8,
                    "wide-body-".repeat(60)
                )),
                2 => Value::Null,
                _ => Value::from_text(format!(
                    "ascii-row-{:03}-{}",
                    idx % 16,
                    "payload ".repeat(75)
                )),
            };
            let c3 = Value::from_text(format!(
                r#"{{"k":{},"kind":"{}","meta":"{}"}}"#,
                k,
                if k % 2 == 0 { "even" } else { "odd" },
                "json-block-".repeat(20)
            ));
            // Incompressible random blob of varying length (high entropy) -> stored Raw.
            let words = 32 + usize::try_from(next_u64() % 31).unwrap();
            let mut rnd = Vec::with_capacity(words * 8);
            for _ in 0..words {
                rnd.extend_from_slice(&next_u64().to_le_bytes());
            }
            let c4 = Value::from_blob(rnd);
            let c5 = match idx % 5 {
                0 => Value::Null,
                1 => Value::from_i64(i64::from(k) - 200),
                2 => Value::from_f64(-0.0),
                3 => Value::from_text(format!("mix-{k}")),
                _ => Value::from_blob(vec![u8::try_from(k % 251).unwrap(); 7]),
            };
            // Variable arity: odd rows omit trailing col 6 (trailing NULL).
            let rec = if k % 2 == 0 {
                let vals = [c0, c1, c2, c3, c4, c5, Value::from_i64(i64::from(k) * 3)];
                ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec()
            } else {
                let vals = [c0, c1, c2, c3, c4, c5];
                ImmutableRecord::from_values(vals.iter(), vals.len())
                    .unwrap()
                    .get_payload()
                    .to_vec()
            };
            db.put(&mut d, &mut t, 0, &k.to_be_bytes(), &rec).unwrap();
        }
        db.commit(t, &mut d, db.lane(), false).unwrap();
        rebuild(&db, &copy);

        // Compressible wide text/JSON columns use LZ4; incompressible random blobs stay Raw.
        assert!(copy.current_column_has_lz4(2), "wide body text must be LZ4");
        assert!(copy.current_column_has_lz4(3), "JSON doc text must be LZ4");
        assert!(
            copy.current_column_all_raw(4),
            "incompressible random blob must stay Raw"
        );

        let snap = db.snapshot().unwrap();
        let at = At {
            db: &db,
            snap: &snap,
        };
        let all_rows = at.all().unwrap();
        let cache = Cache::new(crate::storage::versioned::memory::machine());

        // Helper comparing two Granules bit-for-bit (including -0.0 vs +0.0 via f64::to_bits).
        let assert_granule_bit_eq = |got: &Granule, want: &Granule, label: &str| {
            assert_eq!(got.rows, want.rows, "{label}: rows");
            assert_eq!(got.first, want.first, "{label}: first");
            assert_eq!(got.last, want.last, "{label}: last");
            assert_eq!(got.keys, want.keys, "{label}: keys");
            assert_eq!(got.columns.len(), want.columns.len(), "{label}: width");
            for c in 0..want.columns.len() {
                assert_eq!(got.summary(c), want.summary(c), "{label}: summary col {c}");
                match (got.column(c), want.column(c)) {
                    (None, None) => {}
                    (Some(gv), Some(wv)) => {
                        assert_eq!(gv.valid, wv.valid, "{label}: valid col {c}");
                        for i in 0..want.rows {
                            match (gv.cell(i), wv.cell(i)) {
                                (Cell::Real(a), Cell::Real(b)) => {
                                    assert_eq!(
                                        a.to_bits(),
                                        b.to_bits(),
                                        "{label}: real bits col {c} row {i}"
                                    );
                                }
                                (a, b) => assert_eq!(a, b, "{label}: cell col {c} row {i}"),
                            }
                        }
                    }
                    (g, w) => panic!("{label}: col {c} presence mismatch: {g:?} vs {w:?}"),
                }
            }
        };

        // 1. COUNT(*) (empty Wanted): ZERO value columns decompressed.
        let (placed_empty, _) = copy
            .granules(
                snap.start,
                &at,
                &Records,
                &cache,
                &KeyRange::default(),
                &Wanted::default(),
            )
            .unwrap();
        assert_eq!(placed_empty.len(), 1);
        for c in 0..7 {
            assert_eq!(
                copy.total_column_decompressions(c),
                0,
                "COUNT(*) must decompress zero columns (col {c})"
            );
        }

        // 2. Projected scan of ONLY col 0 (ints): ONLY col 0 decompressed; cols 1..7 stay 0.
        let w0 = Wanted::of([0]);
        let (placed0, _) = copy
            .granules(snap.start, &at, &Records, &cache, &KeyRange::default(), &w0)
            .unwrap();
        assert!(copy.total_column_decompressions(0) > 0);
        for c in 1..7 {
            assert_eq!(
                copy.total_column_decompressions(c),
                0,
                "projected [0] must not touch col {c}"
            );
        }
        let ref0 = Granule::build(&all_rows, &Records, &w0).unwrap();
        assert_granule_bit_eq(&placed0[0].granule, &ref0, "projected [0]");

        // 3. Widening cache to [0, 1] (reals incl. -0.0): ONLY col 1 decompressed; col 0 NOT
        // re-decompressed, cols 2..7 stay 0!
        let c0_before = copy.total_column_decompressions(0);
        let w01 = Wanted::of([0, 1]);
        let (placed01, _) = copy
            .granules(
                snap.start,
                &at,
                &Records,
                &cache,
                &KeyRange::default(),
                &w01,
            )
            .unwrap();
        assert_eq!(
            copy.total_column_decompressions(0),
            c0_before,
            "widening must not re-decompress already cached col 0"
        );
        assert!(copy.total_column_decompressions(1) > 0);
        for c in 2..7 {
            assert_eq!(
                copy.total_column_decompressions(c),
                0,
                "widening [0, 1] must not touch col {c}"
            );
        }
        let ref01 = Granule::build(&all_rows, &Records, &w01).unwrap();
        assert_granule_bit_eq(&placed01[0].granule, &ref01, "widened [0, 1]");

        // 3b. Fresh cache: read wide col [2], then narrow col [0]. Cache widens to hold [0, 2]
        // without re-decompressing col 2 or touching unrelated cols 1, 3..7.
        let cache_w = Cache::new(crate::storage::versioned::memory::machine());
        let w2 = Wanted::of([2]);
        let (placed_w2, _) = copy
            .granules(
                snap.start,
                &at,
                &Records,
                &cache_w,
                &KeyRange::default(),
                &w2,
            )
            .unwrap();
        let ref2 = Granule::build(&all_rows, &Records, &w2).unwrap();
        assert_granule_bit_eq(&placed_w2[0].granule, &ref2, "fresh [2]");
        let c2_after_first = copy.total_column_decompressions(2);
        let c3_before = copy.total_column_decompressions(3);
        let (placed_w0, _) = copy
            .granules(
                snap.start,
                &at,
                &Records,
                &cache_w,
                &KeyRange::default(),
                &w0,
            )
            .unwrap();
        assert_granule_bit_eq(&placed_w0[0].granule, &ref0, "narrow [0] after [2]");
        assert_eq!(
            copy.total_column_decompressions(2),
            c2_after_first,
            "narrow [0] must not re-decompress cached col 2"
        );
        assert_eq!(copy.total_column_decompressions(3), c3_before);
        // Subsequent query for [0, 2] is a pure cache hit (zero decompressions).
        let c0_after = copy.total_column_decompressions(0);
        let (_, src_hit) = copy
            .granules(
                snap.start,
                &at,
                &Records,
                &cache_w,
                &KeyRange::default(),
                &Wanted::of([0, 2]),
            )
            .unwrap();
        assert_eq!(src_hit.cached, 1);
        assert_eq!(copy.total_column_decompressions(0), c0_after);
        assert_eq!(copy.total_column_decompressions(2), c2_after_first);

        // 4. Verify every remaining column (text, JSON, raw random blob, mixed, trailing NULLs)
        // bit-for-bit against Granule::build.
        let wall = Wanted::of(0..7);
        let (placed_all, _) = copy
            .granules(
                snap.start,
                &at,
                &Records,
                &cache,
                &KeyRange::default(),
                &wall,
            )
            .unwrap();
        let ref_all = Granule::build(&all_rows, &Records, &wall).unwrap();
        assert_granule_bit_eq(&placed_all[0].granule, &ref_all, "all columns [0..7]");
        db.close_snapshot(snap);

        // 5. Touched block with applied deltas + queued un-applied write: projecting [0] STILL
        // does NOT decompress wide body/doc/blob columns (cols 2, 3, 4)!
        let mut t = db.begin().unwrap();
        let updated = ImmutableRecord::from_values(
            [
                Value::from_i64(777_777),
                Value::from_f64(-0.0),
                Value::from_text("delta-body"),
            ]
            .iter(),
            3,
        )
        .unwrap()
        .get_payload()
        .to_vec();
        db.put(&mut d, &mut t, 0, &5u32.to_be_bytes(), &updated)
            .unwrap();
        db.remove(&mut d, &mut t, 0, &6u32.to_be_bytes()).unwrap();
        db.commit(t, &mut d, db.lane(), false).unwrap();
        copy.catch_up(1).unwrap();

        // Also leave one change queued (not caught up).
        let mut t = db.begin().unwrap();
        let queued_rec = ImmutableRecord::from_values([Value::from_i64(-999)].iter(), 1)
            .unwrap()
            .get_payload()
            .to_vec();
        db.put(&mut d, &mut t, 0, &500u32.to_be_bytes(), &queued_rec)
            .unwrap();
        db.commit(t, &mut d, db.lane(), false).unwrap();

        let snap2 = db.snapshot().unwrap();
        let at2 = At {
            db: &db,
            snap: &snap2,
        };
        let rows2 = at2.all().unwrap();
        let body_before = copy.total_column_decompressions(2);
        let doc_before = copy.total_column_decompressions(3);
        let blob_before = copy.total_column_decompressions(4);
        let (placed_touched, src_touched) = copy
            .granules(
                snap2.start,
                &at2,
                &Records,
                &cache,
                &KeyRange::default(),
                &w0,
            )
            .unwrap();
        assert_eq!(src_touched.changed, 1);
        assert_eq!(
            copy.total_column_decompressions(2),
            body_before,
            "touched projected [0] must not decompress body col 2"
        );
        assert_eq!(
            copy.total_column_decompressions(3),
            doc_before,
            "touched projected [0] must not decompress doc col 3"
        );
        assert_eq!(
            copy.total_column_decompressions(4),
            blob_before,
            "touched projected [0] must not decompress blob col 4"
        );
        let ref_touched = Granule::build(&rows2, &Records, &w0).unwrap();
        assert_granule_bit_eq(&placed_touched[0].granule, &ref_touched, "touched [0]");
        db.close_snapshot(snap2);

        // 6. Invalid UTF-8 in a SQLite TEXT column routes to Opaque (matching Plain/base) and
        // returns Corrupt on granule reads.
        let bad_utf8_rows = vec![(0u32.to_be_bytes().to_vec(), vec![2u8, 17, 0xFF, 0xFE])];
        let bad_blk = Packed::make(&bad_utf8_rows).unwrap();
        assert!(
            bad_blk.column_width().is_none(),
            "non-UTF-8 TEXT record must route to Opaque to match Plain"
        );
        let bad_copy = Columns::<Packed>::new(
            Arc::new(Feed::new(
                9,
                crate::storage::versioned::memory::capped(1024 * 1024),
                Box::new(|| 0),
            )),
            crate::storage::versioned::memory::capped(1024 * 1024),
        );
        bad_copy.rebuild(1, &bad_utf8_rows, 0).unwrap();
        let bad_cache = Cache::new(crate::storage::versioned::memory::capped(1024 * 1024));
        let bad_res = bad_copy.granules(
            1,
            &bad_utf8_rows,
            &Records,
            &bad_cache,
            &KeyRange::default(),
            &Wanted::of([0]),
        );
        assert!(
            matches!(bad_res, Err(LimboError::Corrupt(_))),
            "invalid UTF-8 TEXT column must return Corrupt, got {bad_res:?}"
        );
    }

    /// W3C-2d R3 (`text_projection`, `never-trade-functionality`): a valid native SQLite 3.54.1
    /// 5-byte record `(42, CAST(X'80' AS TEXT))` (`[0x03, 0x01, 0x0f, 0x2a, 0x80]`) must behave
    /// identically on `Plain` and `Packed` across untouched, queued (`feed.offer`), and applied
    /// (`catch_up`) projections (`Err(Corrupt)` for both col 0 and col 1, never flipping from
    /// `Int(42)` to `Corrupt` on an identical rewrite), while `scan()` round-trips the raw bytes
    /// losslessly.
    #[test]
    fn w3c2d_non_utf8_text_record_matches_plain_across_untouched_queued_and_applied() {
        use crate::storage::versioned::memory::Capped;
        use crate::storage::versioned::redo::Op as RedoOp;

        // Exact 5-byte SQLite 3.54.1 record for `INSERT INTO sample VALUES (42, CAST(X'80' AS TEXT))`.
        let native_record = vec![0x03u8, 0x01, 0x0f, 0x2a, 0x80];
        let rows: Rowset = vec![(vec![1], native_record)];

        fn probe<B: Block>(rows: &Rowset) -> [bool; 4] {
            let source = Arc::new(Capped::new(1024 * 1024));
            let feed = Arc::new(Feed::new(1, source.clone(), Box::new(|| 0)));
            let copy = Columns::<B>::new(feed.clone(), source.clone());
            copy.rebuild(1, rows, 0).unwrap();
            assert_eq!(copy.scan(1, rows).unwrap().0, *rows);
            let cache = Cache::new(source);
            let is_corrupt = |ts, col| {
                matches!(
                    copy.granules(
                        ts,
                        rows,
                        &Records,
                        &cache,
                        &KeyRange::default(),
                        &Wanted::of([col]),
                    ),
                    Err(LimboError::Corrupt(_))
                )
            };
            let untouched_c0 = is_corrupt(1, 0);
            let untouched_c1 = is_corrupt(1, 1);
            feed.offer(
                2,
                &[RedoOp::Put {
                    tree: 1,
                    key: rows[0].0.clone(),
                    value: rows[0].1.clone(),
                }],
            );
            let queued_c0 = is_corrupt(2, 0);
            copy.catch_up(2).unwrap();
            let applied_c0 = is_corrupt(2, 0);
            assert_eq!(copy.scan(2, rows).unwrap().0, *rows);
            [untouched_c0, untouched_c1, queued_c0, applied_c0]
        }

        let plain = probe::<Plain>(&rows);
        let packed = probe::<Packed>(&rows);
        assert_eq!(plain, [true, true, true, true]);
        assert_eq!(
            packed, plain,
            "Packed must match Plain across untouched/queued/applied projections"
        );
    }

    /// Direct unit tests for `simd_extreme_f64_slice` (earliest `-0.0` vs `+0.0`, `±Inf`, `NaN`,
    /// 8-wide chunk and remainder boundaries) and filtered `Plan` `MIN`/`MAX` over `Data::Real`
    /// with NULL masks and word boundaries against an independent scalar `reals` oracle.
    #[test]
    fn w3_7e_simd_extreme_f64_slice_and_filtered_real_min_max_match_reals_oracle() {
        fn scalar_extreme(xs: &[f64], want_min: bool) -> Option<f64> {
            let want = if want_min {
                Ordering::Less
            } else {
                Ordering::Greater
            };
            let mut best: Option<f64> = None;
            for &x in xs {
                if best.is_none_or(|cur| reals(x, cur) == want) {
                    best = Some(x);
                }
            }
            best
        }

        // Direct slice tests: empty, 1, 7, 8, 9, 15, 16, 17, 63, 64, 65, 129.
        assert_eq!(simd_extreme_f64_slice(&[], true), None);
        assert_eq!(simd_extreme_f64_slice(&[], false), None);

        let edge_slices: Vec<Vec<f64>> = vec![
            vec![-0.0, 0.0],
            vec![0.0, -0.0],
            vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, -0.0, 0.0],
            vec![1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, 0.0, -0.0],
            vec![-1.0, -2.0, -3.0, -4.0, -5.0, -6.0, -7.0, -8.0, -0.0, 0.0],
            vec![-1.0, -2.0, -3.0, -4.0, -5.0, -6.0, -7.0, -8.0, 0.0, -0.0],
            vec![
                f64::INFINITY,
                -0.0,
                0.0,
                f64::NEG_INFINITY,
                1.5,
                -1.5,
                42.0,
                -42.0,
                0.25,
            ],
            vec![f64::NAN, -1.0, 2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0],
            vec![1.0, f64::NAN, -2.0, 3.0, 4.0, 5.0, 6.0, 7.0, 8.0, -9.0],
        ];
        for xs in &edge_slices {
            for want_min in [true, false] {
                let got = simd_extreme_f64_slice(xs, want_min).unwrap();
                let want = scalar_extreme(xs, want_min).unwrap();
                if want.is_nan() {
                    assert!(got.is_nan(), "want_min={want_min} xs={xs:?}");
                } else {
                    assert_eq!(
                        got.to_bits(),
                        want.to_bits(),
                        "bit mismatch want_min={want_min} xs={xs:?}"
                    );
                }
            }
        }

        for len in [1usize, 7, 8, 9, 15, 16, 17, 63, 64, 65, 129] {
            for neg_first in [true, false] {
                let mut xs: Vec<f64> = (0..len)
                    .map(|i| ((i as f64) - (len as f64 / 2.0)) * 0.25)
                    .collect();
                if len >= 3 {
                    xs[len - 2] = if neg_first { -0.0 } else { 0.0 };
                    xs[len - 1] = if neg_first { 0.0 } else { -0.0 };
                }
                for want_min in [true, false] {
                    let got = simd_extreme_f64_slice(&xs, want_min).unwrap();
                    let want = scalar_extreme(&xs, want_min).unwrap();
                    assert_eq!(
                        got.to_bits(),
                        want.to_bits(),
                        "len={len} neg_first={neg_first} want_min={want_min}"
                    );
                }
            }
        }

        // Filtered Plan execution over Data::Real across word boundaries with NULL masks.
        struct RealTestDec;
        impl Decode for RealTestDec {
            fn decode(
                &self,
                key: &[u8],
                row: &[u8],
                wanted: &Wanted,
                out: &mut Vec<Cell>,
            ) -> Result<()> {
                let idx = i64::from_be_bytes(key.try_into().unwrap());
                let pattern = row[0];
                // col 0: integer key
                out.push(if wanted.contains(0) {
                    Cell::Int(idx)
                } else {
                    Cell::Null
                });
                // col 1: nullable REAL with -0.0, +0.0, +/-Inf
                let r = if pattern == 1 && (idx % 3 == 0 || idx == 63 || idx == 64) {
                    Cell::Null
                } else if idx == 64 {
                    Cell::Real(-0.0)
                } else if idx == 65 {
                    Cell::Real(0.0)
                } else if idx == 2 {
                    Cell::Real(f64::NEG_INFINITY)
                } else if idx == 3 {
                    Cell::Real(f64::INFINITY)
                } else {
                    Cell::Real(((idx % 37) as f64) * 0.5 - 5.0)
                };
                out.push(if wanted.contains(1) { r } else { Cell::Null });
                Ok(())
            }
        }

        for len in [63usize, 64, 65, 129] {
            for pattern in [0u8, 1] {
                let raw: Vec<(Vec<u8>, Vec<u8>)> = (0..len)
                    .map(|i| ((i as i64).to_be_bytes().to_vec(), vec![pattern]))
                    .collect();
                let wanted = Wanted::of([0, 1]);
                let g = Arc::new(Granule::build(&raw, &RealTestDec, &wanted).unwrap());
                let filters = vec![
                    Filter::Cmp {
                        col: 0,
                        op: Op::Ge,
                        lit: Cell::Int(10),
                    },
                    Filter::Cmp {
                        col: 1,
                        op: Op::Ge,
                        lit: Cell::Real(-10.0),
                    },
                ];
                let q = Query {
                    keys: KeyRange::default(),
                    filters: filters.clone(),
                    group: vec![],
                    aggs: vec![Agg::Min(1), Agg::Max(1)],
                    budget: usize::MAX,
                };
                let plan = Plan {
                    granules: vec![Placed {
                        at: 0,
                        block: Some(0),
                        granule: g.clone(),
                    }],
                    query: &q,
                };
                let mut partial = plan.empty();
                plan.run(0..1, &mut partial).unwrap();
                assert!(
                    partial.counts.simd_granules > 0 && partial.counts.simd_rows == len as u64,
                    "filtered REAL MIN/MAX must record SIMD execution: {:?}",
                    partial.counts
                );
                let got = plan.finish(partial).unwrap();
                assert_eq!(got.len(), 1);

                // Independent scalar reals oracle.
                let mut selected_reals = Vec::new();
                for i in 0..len {
                    let row_cells = vec![g.cell(0, i), g.cell(1, i)];
                    if filters.iter().all(|f| f.matches(&row_cells)) {
                        if let Cell::Real(x) = row_cells[1] {
                            selected_reals.push(x);
                        }
                    }
                }
                let want_min = scalar_extreme(&selected_reals, true).map_or(Cell::Null, Cell::Real);
                let want_max =
                    scalar_extreme(&selected_reals, false).map_or(Cell::Null, Cell::Real);
                let bit_eq = |a: &Cell, b: &Cell| match (a, b) {
                    (Cell::Null, Cell::Null) => true,
                    (Cell::Real(x), Cell::Real(y)) => x.to_bits() == y.to_bits(),
                    _ => false,
                };
                assert!(
                    bit_eq(&got[0][0], &want_min) && bit_eq(&got[0][1], &want_max),
                    "len={len} pattern={pattern}: got={:?} want=({want_min:?}, {want_max:?})",
                    got[0]
                );
            }
        }
    }

    /// Direct unit tests for `fold_exact_real_simd`, `fold_kbn_sum_real_simd`, and
    /// `fold_kbn_avg_real_simd` (unfiltered and `BitMask`-filtered, all-valid and nullable `Valid`,
    /// bounded fast paths, nonzero TwoSum `e2` fallback, and extreme-magnitude / `±Inf` fallback)
    /// against independent scalar `ExactSum` / `KbnSum` / `KbnAvg` oracles.
    #[test]
    fn w3_7e_real_simd_folds_exact_and_kbn_match_scalar_oracles() {
        let cell_bit_eq = |a: &Cell, b: &Cell| match (a, b) {
            (Cell::Null, Cell::Null) => true,
            (Cell::Int(x), Cell::Int(y)) => x == y,
            (Cell::Real(x), Cell::Real(y)) => x.to_bits() == y.to_bits(),
            _ => false,
        };

        // Case 1: Bounded finite REALs across word boundaries, unfiltered & BitMask-filtered,
        // with and without NULLs -> all three kernels must take their fast paths (`true`) and
        // match scalar oracles bit-for-bit.
        for len in [1usize, 7, 63, 64, 65, 129] {
            let xs: Vec<f64> = (0..len).map(|i| ((i as f64) * 0.125) - 4.0).collect();
            let summary = Summary {
                min: Some(Cell::Real(xs.iter().copied().fold(f64::INFINITY, f64::min))),
                max: Some(Cell::Real(
                    xs.iter().copied().fold(f64::NEG_INFINITY, f64::max),
                )),
                nulls: 0,
            };
            let cells: Vec<Cell> = (0..len)
                .map(|i| {
                    if i % 5 == 0 {
                        Cell::Null
                    } else {
                        Cell::Real(xs[i])
                    }
                })
                .collect();
            let valid = Valid::of(&cells);
            let mut mask_words = vec![0u64; len.div_ceil(64)];
            for i in 0..len {
                if i % 3 != 0 {
                    mask_words[i / 64] |= 1u64 << (i % 64);
                }
            }

            for use_mask in [false, true] {
                for use_valid in [false, true] {
                    let sel = if use_mask {
                        Selection::BitMask {
                            range: 0..len,
                            words: &mask_words,
                        }
                    } else {
                        Selection::Range(0..len)
                    };
                    let val_opt = use_valid.then_some(&valid);
                    let mut exact_oracle = ExactSum::default();
                    let mut kbn_sum_oracle = KbnSum::new();
                    let mut kbn_avg_oracle = KbnAvg::new();
                    let mut selected_cnt = 0usize;
                    for (i, &x) in xs.iter().enumerate() {
                        let in_sel = !use_mask || ((mask_words[i / 64] >> (i % 64)) & 1) == 1;
                        let in_val = !use_valid || valid.bit(i);
                        if in_sel && in_val {
                            exact_oracle.add(x).unwrap();
                            kbn_sum_oracle.step_real(x).unwrap();
                            kbn_avg_oracle.step_real(x).unwrap();
                            selected_cnt += 1;
                        }
                    }

                    let mut exact_state = SumState::new();
                    let used_exact = fold_exact_real_simd(
                        &mut exact_state,
                        &xs,
                        0,
                        val_opt,
                        &sel,
                        Some(&summary),
                        len,
                    )
                    .unwrap();
                    let mut kbn_sum_state = KbnSum::new();
                    let used_kbn_sum = fold_kbn_sum_real_simd(
                        &mut kbn_sum_state,
                        &xs,
                        0,
                        val_opt,
                        &sel,
                        Some(&summary),
                        len,
                    )
                    .unwrap();
                    let mut kbn_avg_state = KbnAvg::new();
                    let used_kbn_avg = fold_kbn_avg_real_simd(
                        &mut kbn_avg_state,
                        &xs,
                        0,
                        val_opt,
                        &sel,
                        Some(&summary),
                        len,
                    )
                    .unwrap();

                    assert_eq!(used_exact, selected_cnt > 0);
                    assert_eq!(used_kbn_sum, selected_cnt > 0);
                    assert_eq!(used_kbn_avg, selected_cnt > 0);

                    let want_exact = if selected_cnt == 0 {
                        Cell::Null
                    } else {
                        exact_oracle.add(0.0).unwrap();
                        Cell::Real(exact_oracle.value())
                    };
                    assert!(
                        cell_bit_eq(&exact_state.finish_sum().unwrap(), &want_exact),
                        "exact mismatch len={len} mask={use_mask} valid={use_valid}"
                    );
                    assert!(
                        cell_bit_eq(
                            &kbn_sum_state.finish().unwrap(),
                            &kbn_sum_oracle.finish().unwrap()
                        ),
                        "kbn_sum mismatch len={len} mask={use_mask} valid={use_valid}"
                    );
                    assert!(
                        cell_bit_eq(
                            &kbn_avg_state.finish().unwrap(),
                            &kbn_avg_oracle.finish().unwrap()
                        ),
                        "kbn_avg mismatch len={len} mask={use_mask} valid={use_valid}"
                    );
                }
            }
        }

        // Case 2: Multi-scale values hitting the SAME lane (stride 4: 1e16 -> 1.0 -> 1e-16 ->
        // -1e16) force nonzero second-order TwoSum error `e2 != 0` (`1.0 + 1e-16` drops `1e-16`
        // below `ulp(1.0) = 2^-52`) -> `fold_exact_real_simd` must fall back cleanly (`false`)
        // to `ExactSum` and match the scalar oracle bit-for-bit.
        let mut cancel = Vec::with_capacity(64);
        for _ in 0..4 {
            cancel.extend_from_slice(&[1.0e16; 4]);
            cancel.extend_from_slice(&[1.0; 4]);
            cancel.extend_from_slice(&[1.0e-16; 4]);
            cancel.extend_from_slice(&[-1.0e16; 4]);
        }
        let cancel_summary = Summary {
            min: Some(Cell::Real(-1.0e16)),
            max: Some(Cell::Real(1.0e16)),
            nulls: 0,
        };
        let sel = Selection::Range(0..cancel.len());
        let mut exact_cancel = SumState::new();
        let used_two_sum = fold_exact_real_simd(
            &mut exact_cancel,
            &cancel,
            0,
            None,
            &sel,
            Some(&cancel_summary),
            cancel.len(),
        )
        .unwrap();
        assert!(
            !used_two_sum,
            "nonzero second-order TwoSum error must fall back and return false"
        );
        let mut oracle_cancel = ExactSum::default();
        for &x in &cancel {
            oracle_cancel.add(x).unwrap();
        }
        oracle_cancel.add(0.0).unwrap();
        assert!(cell_bit_eq(
            &exact_cancel.finish_sum().unwrap(),
            &Cell::Real(oracle_cancel.value()),
        ));

        // Case 3: Extreme magnitudes / +/-Inf -> all three REAL folds reject fast path (`false`)
        // and produce bit-identical fallback answers (including Inf + -Inf -> sticky NULL).
        let huge = [
            f64::MAX * 0.4,
            f64::MAX * 0.4,
            f64::INFINITY,
            f64::NEG_INFINITY,
        ];
        let huge_summary = Summary {
            min: Some(Cell::Real(f64::NEG_INFINITY)),
            max: Some(Cell::Real(f64::INFINITY)),
            nulls: 0,
        };
        let sel_huge = Selection::Range(0..huge.len());
        let mut s_ex = SumState::new();
        let mut s_ks = KbnSum::new();
        let mut s_ka = KbnAvg::new();
        assert!(!fold_exact_real_simd(
            &mut s_ex,
            &huge,
            0,
            None,
            &sel_huge,
            Some(&huge_summary),
            huge.len()
        )
        .unwrap());
        assert!(!fold_kbn_sum_real_simd(
            &mut s_ks,
            &huge,
            0,
            None,
            &sel_huge,
            Some(&huge_summary),
            huge.len()
        )
        .unwrap());
        assert!(!fold_kbn_avg_real_simd(
            &mut s_ka,
            &huge,
            0,
            None,
            &sel_huge,
            Some(&huge_summary),
            huge.len()
        )
        .unwrap());
        let mut o_ex = ExactSum::default();
        let mut o_ks = KbnSum::new();
        let mut o_ka = KbnAvg::new();
        for &x in &huge {
            o_ex.add(x).unwrap();
            o_ks.step_real(x).unwrap();
            o_ka.step_real(x).unwrap();
        }
        assert_eq!(s_ks.finish().unwrap(), o_ks.finish().unwrap());
        assert_eq!(s_ka.finish().unwrap(), o_ka.finish().unwrap());
        assert!(matches!(s_ex.finish_sum().unwrap(), Cell::Real(x) if x.is_nan()));
        assert!(o_ex.value().is_nan());
    }

    /// Honest `simd_granules` / `simd_rows` accounting:
    /// - `SUM(alt)` over alternating `±2^62` (`safe_int_bounds == false`) falls back per row and
    ///   reports `simd_granules == 0` while bounded `SUM(v)` reports `simd_granules > 0`.
    /// - All-NULL columns and scalar CASE column-arm loops report `simd_granules == 0`, while
    ///   integer-arm `SUM(CASE ...)` runs the 8-wide predicate count and reports `simd_granules > 0`.
    #[test]
    fn w3_7e_honest_simd_granules_accounting_on_fallbacks_nulls_and_case() {
        struct AccountingDec;
        impl Decode for AccountingDec {
            fn decode(
                &self,
                key: &[u8],
                _row: &[u8],
                wanted: &Wanted,
                out: &mut Vec<Cell>,
            ) -> Result<()> {
                let i = i64::from_be_bytes(key.try_into().unwrap());
                // col 0: alternating +/- 2^62 (safe_int_bounds == false)
                let alt = if i % 2 == 0 {
                    1i64 << 62
                } else {
                    -(1i64 << 62)
                };
                out.push(if wanted.contains(0) {
                    Cell::Int(alt)
                } else {
                    Cell::Null
                });
                // col 1: small bounded integer (safe_int_bounds == true)
                out.push(if wanted.contains(1) {
                    Cell::Int((i % 100) - 50)
                } else {
                    Cell::Null
                });
                // col 2: all-NULL integer column
                out.push(Cell::Null);
                // col 3: boolean flag 0/1
                out.push(if wanted.contains(3) {
                    Cell::Int(i % 2)
                } else {
                    Cell::Null
                });
                Ok(())
            }
        }

        let n = 256usize;
        let raw: Vec<(Vec<u8>, Vec<u8>)> = (0..n)
            .map(|i| ((i as i64).to_be_bytes().to_vec(), vec![]))
            .collect();
        let wanted = Wanted::of([0, 1, 2, 3]);
        let g = Arc::new(Granule::build(&raw, &AccountingDec, &wanted).unwrap());
        let run_agg = |agg: Agg| -> (Cell, Counts) {
            let q = Query {
                keys: KeyRange::default(),
                filters: vec![],
                group: vec![],
                aggs: vec![agg],
                budget: usize::MAX,
            };
            let plan = Plan {
                granules: vec![Placed {
                    at: 0,
                    block: Some(0),
                    granule: g.clone(),
                }],
                query: &q,
            };
            let mut p = plan.empty();
            plan.run(0..1, &mut p).unwrap();
            let counts = p.counts;
            let rows = plan.finish(p).unwrap();
            (rows[0][0].clone(), counts)
        };

        // 1. Alternating +/- 2^62: safe_int_bounds false -> per-row fallback -> simd_granules == 0.
        for agg in [Agg::Sum(0), Agg::SumInOrder(0)] {
            let (val, counts) = run_agg(agg);
            assert_eq!(val, Cell::Int(0));
            assert_eq!(
                counts.simd_granules, 0,
                "{agg:?} over +/-2^62 must report simd_granules == 0: {counts:?}"
            );
            assert_eq!(counts.simd_rows, 0);
        }

        // 2. Bounded integer: safe_int_bounds true -> 8-wide fast path -> simd_granules > 0.
        for agg in [Agg::Sum(1), Agg::SumInOrder(1)] {
            let (_val, counts) = run_agg(agg);
            assert_eq!(counts.simd_granules, 1, "{agg:?}: {counts:?}");
            assert_eq!(counts.simd_rows, n as u64);
        }

        // 3. All-NULL column O(1) shortcut -> simd_granules == 0.
        for agg in [Agg::Sum(2), Agg::SumInOrder(2), Agg::Min(2), Agg::Max(2)] {
            let (val, counts) = run_agg(agg);
            assert_eq!(val, Cell::Null);
            assert_eq!(counts.simd_granules, 0, "all-NULL {agg:?}: {counts:?}");
        }

        // 4. CASE column-arm (scalar row-order loop) -> simd_granules == 0;
        //    CASE integer-arm (8-wide predicate count) -> simd_granules == 1.
        let case_col_arm = Case {
            when: When::Truthy(3),
            then: Arm::Column(1),
            otherwise: Arm::Integer(0),
        };
        let (_v1, c_col) = run_agg(Agg::SumCase(case_col_arm));
        assert_eq!(
            c_col.simd_granules, 0,
            "scalar CASE column-arm must report simd_granules == 0: {c_col:?}"
        );
        let case_int_arm = Case {
            when: When::Truthy(3),
            then: Arm::Integer(1),
            otherwise: Arm::Integer(0),
        };
        let (v2, c_int) = run_agg(Agg::SumCase(case_int_arm));
        assert_eq!(v2, Cell::Int((n / 2) as i64));
        assert_eq!(
            c_int.simd_granules, 1,
            "8-wide integer-arm CASE must report simd_granules == 1: {c_int:?}"
        );
    }

    #[test]
    fn w4_b6a_bloom_pushdown_granule_skip_simd_and_composite() {
        use crate::types::Value;
        use crate::vdbe::affinity::Affinity;
        use crate::vdbe::bloom_filter::{BloomFilter, FilterSizing};

        struct RowDec;
        impl Decode for RowDec {
            fn decode(
                &self,
                _key: &[u8],
                payload: &[u8],
                _wanted: &Wanted,
                out: &mut Vec<Cell>,
            ) -> Result<()> {
                let k_int = i64::from_le_bytes(payload[0..8].try_into().unwrap());
                let k_real = f64::from_le_bytes(payload[8..16].try_into().unwrap());
                let len = usize::from(payload[16]);
                let txt = payload[17..17 + len].to_vec();
                out.push(if k_int < 0 {
                    Cell::Null
                } else {
                    Cell::Int(k_int)
                });
                out.push(Cell::Real(k_real));
                out.push(Cell::Text(txt));
                Ok(())
            }
        }

        let mut raw: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for i in 0i64..256 {
            let mut p = Vec::new();
            let k_int = if i % 16 == 0 { -1 } else { 100 + i };
            p.extend_from_slice(&k_int.to_le_bytes());
            p.extend_from_slice(&((100 + i) as f64).to_le_bytes());
            let s = format!("key_{}", i % 32);
            p.push(u8::try_from(s.len()).unwrap());
            p.extend_from_slice(s.as_bytes());
            raw.push((i.to_be_bytes().to_vec(), p));
        }
        let g = Granule::build(&raw, &RowDec, &Wanted::of([0, 1, 2])).unwrap();

        // A. Disjoint integer Bloom skips whole granule without touching rows.
        let mut bf_disjoint = BloomFilter::sized(FilterSizing {
            fp_per_key: 0.01,
            max_bytes: 4096,
        });
        for k in 5000..5050 {
            bf_disjoint.insert_i64(k);
        }
        bf_disjoint.seal();
        let mut mask = Vec::new();
        let mut rows = Vec::new();
        let mut counts = Counts::default();
        let kept = select_granule_rows(
            &g,
            &KeyRange::default(),
            &[],
            &[BloomPushdown {
                cols: &[0],
                affinities: &[Affinity::Integer],
                filter: &bf_disjoint,
            }],
            &mut mask,
            &mut rows,
            &mut counts,
        );
        assert!(!kept && rows.is_empty());
        assert_eq!(counts.bloom_skipped_granules, 1);
        assert_eq!(counts.granules, 0);

        // B. Selective integer Bloom prunes via SIMD range + bitmask and rejects NULLs.
        let mut bf_sel = BloomFilter::sized(FilterSizing {
            fp_per_key: 0.01,
            max_bytes: 4096,
        });
        for k in [105i64, 150, 200, 250] {
            bf_sel.insert_i64(k);
        }
        bf_sel.seal();
        let mut counts_sel = Counts::default();
        let kept_sel = select_granule_rows(
            &g,
            &KeyRange::default(),
            &[],
            &[BloomPushdown {
                cols: &[0],
                affinities: &[Affinity::Integer],
                filter: &bf_sel,
            }],
            &mut mask,
            &mut rows,
            &mut counts_sel,
        );
        assert!(kept_sel && counts_sel.simd_granules > 0);
        assert!(counts_sel.bloom_probes > 0 && counts_sel.bloom_rejects >= 240);
        for expected in [5usize, 50, 100, 150] {
            assert!(rows.contains(&expected));
        }
        assert!(rows.iter().all(|&r| r % 16 != 0));

        // C. Composite (int, text) Bloom pushdown preserves true match and prunes non-matches.
        let mut bf_comp = BloomFilter::sized(FilterSizing {
            fp_per_key: 0.01,
            max_bytes: 4096,
        });
        let k1 = Value::from_i64(107);
        let k2 = Value::build_text("key_7");
        bf_comp.insert_values(&[&k1, &k2]);
        bf_comp.seal();
        let mut counts_comp = Counts::default();
        let kept_comp = select_granule_rows(
            &g,
            &KeyRange::default(),
            &[],
            &[BloomPushdown {
                cols: &[0, 2],
                affinities: &[Affinity::Integer, Affinity::Text],
                filter: &bf_comp,
            }],
            &mut mask,
            &mut rows,
            &mut counts_comp,
        );
        assert!(kept_comp && rows.contains(&7) && counts_comp.bloom_rejects >= 240);
    }
}
