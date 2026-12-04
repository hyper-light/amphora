//! Core DBSP primitives: zero-alloc streaming XXH3-128 [`Hash128`], borrowed record hashing
//! ([`hash_borrowed_record`]), reusable contiguous [`ZSetDeltaSlab`], and streaming reactive
//! circuit execution (`docs/CONCURRENCY_DESIGN_PT2.md` §10.2).

use crate::error::LimboError;
use crate::numeric::{nonnan::NonNan, Numeric};
use crate::types::{Text, ValueRef};
use crate::{Result, Value};
use std::cmp::Ordering;
use std::collections::BTreeMap;
use std::hash::{Hash, Hasher};
use twox_hash::xxhash3_128::{RawHasher as Xxh3RawHasher, SecretBuffer as Xxh3SecretBuffer};

pub use crate::incremental::compiler::DBSP_CIRCUIT_VERSION;
pub use crate::incremental::filter_operator::FilterPredicate;
pub use crate::incremental::join_operator::JoinType;
pub use crate::incremental::streaming::*;

const TAG_NULL: u8 = 0;
const TAG_INTEGER: u8 = 1;
const TAG_FLOAT: u8 = 2;
const TAG_TEXT: u8 = 3;
const TAG_BLOB: u8 = 4;

const RECORD_ARITY_BYTES: usize = std::mem::size_of::<u16>();
const FIXED_SCALAR_BYTES: usize = std::mem::size_of::<u64>();
const VARLEN_PREFIX_BYTES: usize = std::mem::size_of::<u32>();

/// Zero-copy borrowed SQL value for streaming XXH3-128 hashing and contiguous Z-set encoding.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum BorrowedVal<'a> {
    Null,
    Integer(i64),
    /// Canonical IEEE-754 f64 bits (`-0.0` normalized to `+0.0`, NaN canonicalized).
    Float(u64),
    Text(&'a str),
    Blob(&'a [u8]),
}

impl<'a> BorrowedVal<'a> {
    /// Canonicalizes an `f64` into [`BorrowedVal::Float`] so `-0.0` and `+0.0` hash and compare
    /// identically.
    #[inline]
    #[must_use]
    pub fn from_f64(value: f64) -> Self {
        let bits = if value == 0.0 {
            0.0_f64.to_bits()
        } else if value.is_nan() {
            f64::NAN.to_bits()
        } else {
            value.to_bits()
        };
        Self::Float(bits)
    }

    /// Borrows a [`Value`] without heap allocation.
    #[inline]
    #[must_use]
    pub fn from_value(value: &'a Value) -> Self {
        match value {
            Value::Null => Self::Null,
            Value::Numeric(Numeric::Integer(n)) => Self::Integer(*n),
            Value::Numeric(Numeric::Float(f)) => Self::from_f64(f64::from(*f)),
            Value::Text(t) => Self::Text(t.as_str()),
            Value::Blob(b) => Self::Blob(b.as_slice()),
        }
    }

    /// Borrows a [`ValueRef`] without heap allocation.
    #[inline]
    #[must_use]
    pub fn from_value_ref(value: ValueRef<'a>) -> Self {
        match value {
            ValueRef::Null => Self::Null,
            ValueRef::Numeric(Numeric::Integer(n)) => Self::Integer(n),
            ValueRef::Numeric(Numeric::Float(f)) => Self::from_f64(f64::from(f)),
            ValueRef::Text(t) => Self::Text(t.as_str()),
            ValueRef::Blob(b) => Self::Blob(b),
        }
    }

    /// Type discriminant written ahead of payload bytes in both hashing and record encoding.
    #[inline]
    #[must_use]
    pub const fn type_tag(&self) -> u8 {
        match self {
            Self::Null => TAG_NULL,
            Self::Integer(_) => TAG_INTEGER,
            Self::Float(_) => TAG_FLOAT,
            Self::Text(_) => TAG_TEXT,
            Self::Blob(_) => TAG_BLOB,
        }
    }

    /// Materializes an owned [`Value`].
    pub fn to_owned_value(&self) -> Result<Value> {
        match self {
            Self::Null => Ok(Value::Null),
            Self::Integer(n) => Ok(Value::from_i64(*n)),
            Self::Float(bits) => {
                let f = f64::from_bits(*bits);
                match NonNan::new(f) {
                    Some(nn) => Ok(Value::Numeric(Numeric::Float(nn))),
                    None => Ok(Value::Null),
                }
            }
            Self::Text(s) => Ok(Value::Text(Text::new((*s).to_owned()))),
            Self::Blob(b) => Ok(Value::from_slice(b)?),
        }
    }

    /// Total SQL storage-class ordering (`NULL < Numeric < Text < Blob`), using exact
    /// [`Numeric::cmp`] for cross-type integer/float comparisons.
    #[inline]
    #[must_use]
    pub fn cmp_sql(&self, other: &Self) -> Ordering {
        match (self, other) {
            (Self::Null, Self::Null) => Ordering::Equal,
            (Self::Null, _) => Ordering::Less,
            (_, Self::Null) => Ordering::Greater,
            (Self::Integer(a), Self::Integer(b)) => a.cmp(b),
            (Self::Float(a), Self::Float(b)) => f64::from_bits(*a).total_cmp(&f64::from_bits(*b)),
            (Self::Integer(a), Self::Float(b)) => match NonNan::new(f64::from_bits(*b)) {
                Some(fb) => Numeric::Integer(*a).cmp(&Numeric::Float(fb)),
                None => Ordering::Greater,
            },
            (Self::Float(a), Self::Integer(b)) => match NonNan::new(f64::from_bits(*a)) {
                Some(fa) => Numeric::Float(fa).cmp(&Numeric::Integer(*b)),
                None => Ordering::Less,
            },
            (Self::Integer(_) | Self::Float(_), Self::Text(_) | Self::Blob(_)) => Ordering::Less,
            (Self::Text(_) | Self::Blob(_), Self::Integer(_) | Self::Float(_)) => Ordering::Greater,
            (Self::Text(a), Self::Text(b)) => a.as_bytes().cmp(b.as_bytes()),
            (Self::Text(_), Self::Blob(_)) => Ordering::Less,
            (Self::Blob(_), Self::Text(_)) => Ordering::Greater,
            (Self::Blob(a), Self::Blob(b)) => a.cmp(b),
        }
    }

    /// SQL three-valued comparison returning `None` if either operand is `NULL`.
    #[inline]
    #[must_use]
    pub fn sql_cmp_non_null(&self, other: &Self) -> Option<Ordering> {
        if matches!(self, Self::Null) || matches!(other, Self::Null) {
            None
        } else {
            Some(self.cmp_sql(other))
        }
    }

    /// Canonicalizes exact integral IEEE-754 floats (e.g. `0.0`, `-0.0`, `1.0`) to
    /// [`BorrowedVal::Integer`] so SQL numeric-equality keys (`DISTINCT`, `GROUP BY`, `JOIN`)
    /// equate numerically equal integers and floats (`0 == 0.0`, `1 == 1.0`).
    #[inline]
    #[must_use]
    pub fn canonical_sql_key(self) -> Self {
        match self {
            Self::Float(bits) => match exact_i64_from_f64_bits(bits) {
                Some(k) => Self::Integer(k),
                None => self,
            },
            other => other,
        }
    }
}

/// Returns the exact `i64` represented by an IEEE-754 binary64 bit pattern iff
/// `f64::from_bits(bits)` is finite, has zero fractional part, and lies in `[i64::MIN, i64::MAX]`.
///
/// Uses bit-level decoding (no float-to-int `as` casts) and matches `sqlite_int_float_cmp` in
/// `crates/engine/numeric/mod.rs`.
#[inline]
#[must_use]
pub fn exact_i64_from_f64_bits(bits: u64) -> Option<i64> {
    const SIGN_MASK: u64 = 0x8000_0000_0000_0000;
    const EXP_MASK: u64 = 0x7FF;
    const MANTISSA_MASK: u64 = 0x000F_FFFF_FFFF_FFFF;
    const IMPLICIT_BIT: u64 = 0x0010_0000_0000_0000;
    const EXP_BIAS: u64 = 1023;
    const EXP_SPECIAL: u64 = 0x7FF;
    const MANTISSA_BITS: u32 = 52;

    let sign = (bits & SIGN_MASK) != 0;
    let exp_bits = bits.wrapping_shr(MANTISSA_BITS) & EXP_MASK;
    let mantissa = bits & MANTISSA_MASK;

    if exp_bits == 0 {
        return if mantissa == 0 { Some(0) } else { None };
    }
    if exp_bits == EXP_SPECIAL {
        return None;
    }
    let unbiased = exp_bits.checked_sub(EXP_BIAS)?;
    let exp = u32::try_from(unbiased).ok()?;
    if exp > 63 {
        return None;
    }
    if exp == 63 {
        return if sign && mantissa == 0 {
            Some(i64::MIN)
        } else {
            None
        };
    }

    let significand = IMPLICIT_BIT | mantissa;
    let mag = if exp < MANTISSA_BITS {
        let shift = MANTISSA_BITS.checked_sub(exp)?;
        let frac_mask = 1u64.checked_shl(shift)?.checked_sub(1)?;
        if (mantissa & frac_mask) != 0 {
            return None;
        }
        significand.checked_shr(shift)?
    } else {
        let shift = exp.checked_sub(MANTISSA_BITS)?;
        significand.checked_shl(shift)?
    };
    let mag_i64 = i64::try_from(mag).ok()?;
    if sign {
        mag_i64.checked_neg()
    } else {
        Some(mag_i64)
    }
}

#[inline]
fn new_streaming_xxh3(
) -> Xxh3RawHasher<&'static [u8; twox_hash::xxhash3_128::DEFAULT_SECRET_LENGTH]> {
    Xxh3RawHasher::new(Xxh3SecretBuffer::default())
}

#[inline]
fn write_borrowed_val_to_hasher(
    hasher: &mut Xxh3RawHasher<&'static [u8; twox_hash::xxhash3_128::DEFAULT_SECRET_LENGTH]>,
    val: BorrowedVal<'_>,
) {
    hasher.write(&[val.type_tag()]);
    match val {
        BorrowedVal::Null => {}
        BorrowedVal::Integer(n) => hasher.write(&n.to_le_bytes()),
        BorrowedVal::Float(bits) => hasher.write(&bits.to_le_bytes()),
        BorrowedVal::Text(s) => {
            let len = u64::try_from(s.len()).unwrap_or(u64::MAX);
            hasher.write(&len.to_le_bytes());
            hasher.write(s.as_bytes());
        }
        BorrowedVal::Blob(b) => {
            let len = u64::try_from(b.len()).unwrap_or(u64::MAX);
            hasher.write(&len.to_le_bytes());
            hasher.write(b);
        }
    }
}

/// Zero-allocation streaming XXH3-128 hash directly over borrowed column values.
///
/// Writes each column's type tag plus canonical length-framed payload bytes into a stack-resident
/// XXH3-128 hasher (seed `0`, default secret), performing 0 heap allocations.
#[inline]
#[must_use]
pub fn hash_borrowed_record(cols: &[BorrowedVal<'_>]) -> u128 {
    let mut h = new_streaming_xxh3();
    let arity = u64::try_from(cols.len()).unwrap_or(u64::MAX);
    h.write(&arity.to_le_bytes());
    for &col in cols {
        write_borrowed_val_to_hasher(&mut h, col);
    }
    h.finish_128()
}

#[inline]
pub(crate) fn encode_borrowed_val_into(col: BorrowedVal<'_>, dst: &mut Vec<u8>) -> Result<()> {
    dst.push(col.type_tag());
    match col {
        BorrowedVal::Null => {}
        BorrowedVal::Integer(n) => dst.extend_from_slice(&n.to_le_bytes()),
        BorrowedVal::Float(bits) => dst.extend_from_slice(&bits.to_le_bytes()),
        BorrowedVal::Text(s) => {
            let len = u32::try_from(s.len()).map_err(|_| LimboError::TooBig)?;
            dst.extend_from_slice(&len.to_le_bytes());
            dst.extend_from_slice(s.as_bytes());
        }
        BorrowedVal::Blob(b) => {
            let len = u32::try_from(b.len()).map_err(|_| LimboError::TooBig)?;
            dst.extend_from_slice(&len.to_le_bytes());
            dst.extend_from_slice(b);
        }
    }
    Ok(())
}

/// Canonical zero-alloc binary encoding of borrowed column values appended directly into `dst`.
///
/// On error, `dst` is truncated back to its original length so no partial bytes remain.
pub fn encode_borrowed_record_into(cols: &[BorrowedVal<'_>], dst: &mut Vec<u8>) -> Result<()> {
    let start = dst.len();
    let arity = u16::try_from(cols.len()).map_err(|_| LimboError::TooBig)?;
    dst.extend_from_slice(&arity.to_le_bytes());
    for &col in cols {
        if let Err(err) = encode_borrowed_val_into(col, dst) {
            dst.truncate(start);
            return Err(err);
        }
    }
    Ok(())
}

/// Canonical SQL-equality key encoding appended into `dst`, folding exact integral floats to
/// [`BorrowedVal::Integer`] so `0` and `0.0` (and `1` and `1.0`) produce byte-identical keys.
///
/// On error, `dst` is truncated back to its original length so no partial bytes remain.
pub fn encode_canonical_key_into(cols: &[BorrowedVal<'_>], dst: &mut Vec<u8>) -> Result<()> {
    let start = dst.len();
    let arity = u16::try_from(cols.len()).map_err(|_| LimboError::TooBig)?;
    dst.extend_from_slice(&arity.to_le_bytes());
    for &col in cols {
        if let Err(err) = encode_borrowed_val_into(col.canonical_sql_key(), dst) {
            dst.truncate(start);
            return Err(err);
        }
    }
    Ok(())
}

/// Canonical binary encoding of owned [`Value`] slices appended directly into `dst`.
pub fn encode_values_into(cols: &[Value], dst: &mut Vec<u8>) -> Result<()> {
    let start = dst.len();
    let arity = u16::try_from(cols.len()).map_err(|_| LimboError::TooBig)?;
    dst.extend_from_slice(&arity.to_le_bytes());
    for value in cols {
        let col = BorrowedVal::from_value(value);
        if let Err(err) = encode_borrowed_val_into(col, dst) {
            dst.truncate(start);
            return Err(err);
        }
    }
    Ok(())
}

/// Zero-copy decoder reading a canonical encoded record into caller-reusable `out`.
pub fn decode_borrowed_record<'a>(bytes: &'a [u8], out: &mut Vec<BorrowedVal<'a>>) -> Result<()> {
    out.clear();
    let arity_bytes: [u8; RECORD_ARITY_BYTES] = bytes
        .get(..RECORD_ARITY_BYTES)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| LimboError::Corrupt("dbsp record truncated before arity".into()))?;
    let arity = usize::from(u16::from_le_bytes(arity_bytes));
    let mut pos = RECORD_ARITY_BYTES;

    for _ in 0..arity {
        let tag = *bytes
            .get(pos)
            .ok_or_else(|| LimboError::Corrupt("dbsp record truncated before column tag".into()))?;
        pos = pos
            .checked_add(1)
            .ok_or_else(|| LimboError::Corrupt("dbsp record offset overflow".into()))?;
        match tag {
            TAG_NULL => out.push(BorrowedVal::Null),
            TAG_INTEGER => {
                let end = pos
                    .checked_add(FIXED_SCALAR_BYTES)
                    .ok_or_else(|| LimboError::Corrupt("dbsp integer offset overflow".into()))?;
                let raw: [u8; FIXED_SCALAR_BYTES] = bytes
                    .get(pos..end)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| {
                        LimboError::Corrupt("dbsp record truncated in integer".into())
                    })?;
                pos = end;
                out.push(BorrowedVal::Integer(i64::from_le_bytes(raw)));
            }
            TAG_FLOAT => {
                let end = pos
                    .checked_add(FIXED_SCALAR_BYTES)
                    .ok_or_else(|| LimboError::Corrupt("dbsp float offset overflow".into()))?;
                let raw: [u8; FIXED_SCALAR_BYTES] = bytes
                    .get(pos..end)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| LimboError::Corrupt("dbsp record truncated in float".into()))?;
                pos = end;
                out.push(BorrowedVal::Float(u64::from_le_bytes(raw)));
            }
            TAG_TEXT => {
                let len_end = pos
                    .checked_add(VARLEN_PREFIX_BYTES)
                    .ok_or_else(|| LimboError::Corrupt("dbsp text len offset overflow".into()))?;
                let raw_len: [u8; VARLEN_PREFIX_BYTES] = bytes
                    .get(pos..len_end)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| {
                        LimboError::Corrupt("dbsp record truncated in text len".into())
                    })?;
                let byte_len = usize::try_from(u32::from_le_bytes(raw_len))
                    .map_err(|_| LimboError::Corrupt("dbsp text len overflow".into()))?;
                let data_end = len_end
                    .checked_add(byte_len)
                    .ok_or_else(|| LimboError::Corrupt("dbsp text data offset overflow".into()))?;
                let raw_text = bytes
                    .get(len_end..data_end)
                    .ok_or_else(|| LimboError::Corrupt("dbsp record truncated in text".into()))?;
                let text = std::str::from_utf8(raw_text)
                    .map_err(|_| LimboError::Corrupt("dbsp text is not valid UTF-8".into()))?;
                pos = data_end;
                out.push(BorrowedVal::Text(text));
            }
            TAG_BLOB => {
                let len_end = pos
                    .checked_add(VARLEN_PREFIX_BYTES)
                    .ok_or_else(|| LimboError::Corrupt("dbsp blob len offset overflow".into()))?;
                let raw_len: [u8; VARLEN_PREFIX_BYTES] = bytes
                    .get(pos..len_end)
                    .and_then(|s| s.try_into().ok())
                    .ok_or_else(|| {
                        LimboError::Corrupt("dbsp record truncated in blob len".into())
                    })?;
                let byte_len = usize::try_from(u32::from_le_bytes(raw_len))
                    .map_err(|_| LimboError::Corrupt("dbsp blob len overflow".into()))?;
                let data_end = len_end
                    .checked_add(byte_len)
                    .ok_or_else(|| LimboError::Corrupt("dbsp blob data offset overflow".into()))?;
                let raw_blob = bytes
                    .get(len_end..data_end)
                    .ok_or_else(|| LimboError::Corrupt("dbsp record truncated in blob".into()))?;
                pos = data_end;
                out.push(BorrowedVal::Blob(raw_blob));
            }
            _ => {
                return Err(LimboError::Corrupt(format!(
                    "dbsp record contains unknown value tag {tag}"
                )));
            }
        }
    }

    if pos != bytes.len() {
        return Err(LimboError::Corrupt(
            "dbsp record contains trailing bytes after declared arity".into(),
        ));
    }
    Ok(())
}

/// Decodes a canonical encoded record into owned [`Value`]s.
pub fn decode_values(bytes: &[u8]) -> Result<Vec<Value>> {
    let mut borrowed = Vec::new();
    decode_borrowed_record(bytes, &mut borrowed)?;
    let mut owned = Vec::with_capacity(borrowed.len());
    for val in &borrowed {
        owned.push(val.to_owned_value()?);
    }
    Ok(owned)
}

/// 128-bit streaming XXH3-128 hash persisted in DBSP v2 state tables (`DBSP_CIRCUIT_VERSION = 2`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct Hash128 {
    value: u128,
}

impl Hash128 {
    /// Creates a 128-bit hash from big-endian `(high, low)` 64-bit halves.
    #[inline]
    #[must_use]
    pub const fn new(high: u64, low: u64) -> Self {
        Self {
            value: ((high as u128).wrapping_shl(64)) | (low as u128),
        }
    }

    /// Creates a [`Hash128`] directly from a 128-bit digest.
    #[inline]
    #[must_use]
    pub const fn from_u128(value: u128) -> Self {
        Self { value }
    }

    /// Returns the raw 128-bit digest.
    #[inline]
    #[must_use]
    pub const fn as_u128(self) -> u128 {
        self.value
    }

    /// Returns the big-endian 16-byte representation (preserving lexicographic order).
    #[inline]
    #[must_use]
    pub const fn to_be_bytes(self) -> [u8; 16] {
        self.value.to_be_bytes()
    }

    /// Returns the low 64 bits reinterpreted as a signed SQLite rowid (`i64`).
    #[inline]
    #[must_use]
    pub fn as_i64(&self) -> i64 {
        let bytes = self.value.to_be_bytes();
        match bytes.get(8..16).and_then(|s| <[u8; 8]>::try_from(s).ok()) {
            Some(low) => i64::from_be_bytes(low),
            None => 0,
        }
    }

    /// Zero-alloc streaming XXH3-128 hash of borrowed column values.
    #[inline]
    #[must_use]
    pub fn hash_borrowed(cols: &[BorrowedVal<'_>]) -> Self {
        Self::from_u128(hash_borrowed_record(cols))
    }

    /// Zero-alloc streaming XXH3-128 hash of owned [`Value`]s.
    #[inline]
    #[must_use]
    pub fn hash_values(values: &[Value]) -> Self {
        let mut h = new_streaming_xxh3();
        let arity = u64::try_from(values.len()).unwrap_or(u64::MAX);
        h.write(&arity.to_le_bytes());
        for value in values {
            write_borrowed_val_to_hasher(&mut h, BorrowedVal::from_value(value));
        }
        Self::from_u128(h.finish_128())
    }

    /// Zero-alloc streaming XXH3-128 hash of `(rowid, values)` without cloning values into a
    /// temporary `Vec`.
    #[inline]
    #[must_use]
    pub fn hash_rowid_and_values(rowid: i64, values: &[Value]) -> Self {
        let mut h = new_streaming_xxh3();
        let arity = u64::try_from(values.len())
            .unwrap_or(u64::MAX)
            .saturating_add(1);
        h.write(&arity.to_le_bytes());
        write_borrowed_val_to_hasher(&mut h, BorrowedVal::Integer(rowid));
        for value in values {
            write_borrowed_val_to_hasher(&mut h, BorrowedVal::from_value(value));
        }
        Self::from_u128(h.finish_128())
    }

    /// Zero-alloc oneshot XXH3-128 hash of a string slice.
    #[inline]
    #[must_use]
    pub fn hash_str(s: &str) -> Self {
        Self::from_u128(twox_hash::XxHash3_128::oneshot(s.as_bytes()))
    }

    /// Zero-alloc oneshot XXH3-128 hash of raw bytes.
    #[inline]
    #[must_use]
    pub fn hash_bytes(bytes: &[u8]) -> Self {
        Self::from_u128(twox_hash::XxHash3_128::oneshot(bytes))
    }

    /// Converts to a 16-byte big-endian [`ValueBlob`](crate::ValueBlob) for persisted B-tree state.
    #[amphora_engine_macros::allocation_site(crate::alloc::ValueBlobAllocationSite::Hash128)]
    pub fn to_blob(self) -> std::result::Result<crate::ValueBlob, crate::alloc::TryReserveError> {
        crate::types::value_blob_from_slice(&self.value.to_be_bytes())
    }

    /// Parses a 16-byte big-endian slice into a [`Hash128`].
    #[inline]
    #[must_use]
    pub fn from_blob(bytes: &[u8]) -> Option<Self> {
        let arr: [u8; 16] = bytes.try_into().ok()?;
        Some(Self {
            value: u128::from_be_bytes(arr),
        })
    }

    /// Converts to `Value::Blob` for persisted B-tree storage.
    pub fn to_value(self) -> std::result::Result<Value, crate::alloc::TryReserveError> {
        Ok(Value::Blob(self.to_blob()?))
    }

    /// Extracts a [`Hash128`] from a `Value::Blob`.
    #[inline]
    #[must_use]
    pub fn from_value(value: &Value) -> Option<Self> {
        match value {
            Value::Blob(b) => Self::from_blob(b),
            _ => None,
        }
    }
}

impl std::fmt::Display for Hash128 {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:032x}", self.value)
    }
}

/// Entry descriptor inside a contiguous [`ZSetDeltaSlab`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ZEntry {
    pub hash128: u128,
    pub key_off: u32,
    pub key_len: u32,
    pub weight: i64,
}

#[inline]
fn entry_slice<'a>(bytes: &'a [u8], entry: &ZEntry) -> &'a [u8] {
    let Ok(start) = usize::try_from(entry.key_off) else {
        return &[];
    };
    let Ok(len) = usize::try_from(entry.key_len) else {
        return &[];
    };
    let Some(end) = start.checked_add(len) else {
        return &[];
    };
    bytes.get(start..end).unwrap_or(&[])
}

/// Contiguous, reusable Z-set delta slab sorted by `(hash128, key_bytes)`.
///
/// Calling [`ZSetDeltaSlab::clear`] retains both backing buffer capacities so steady-state DBSP
/// circuit steps execute with 0 heap allocations.
#[derive(Clone, Debug, Default)]
pub struct ZSetDeltaSlab {
    bytes: Vec<u8>,
    entries: Vec<ZEntry>,
}

impl ZSetDeltaSlab {
    /// Creates an empty delta slab.
    #[inline]
    #[must_use]
    pub const fn new() -> Self {
        Self {
            bytes: Vec::new(),
            entries: Vec::new(),
        }
    }

    /// Pre-allocates backing storage for `bytes_cap` payload bytes and `entries_cap` entries.
    #[inline]
    #[must_use]
    pub fn with_capacity(bytes_cap: usize, entries_cap: usize) -> Self {
        Self {
            bytes: Vec::with_capacity(bytes_cap),
            entries: Vec::with_capacity(entries_cap),
        }
    }

    /// Clears all entries and bytes while retaining allocated capacity for zero-alloc reuse.
    #[inline]
    pub fn clear(&mut self) {
        self.bytes.clear();
        self.entries.clear();
    }

    /// Returns `true` when the slab holds zero delta entries.
    #[inline]
    #[must_use]
    pub fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    /// Number of delta entries currently stored.
    #[inline]
    #[must_use]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    /// Live payload bytes stored in the slab.
    #[inline]
    #[must_use]
    pub fn bytes_len(&self) -> usize {
        self.bytes.len()
    }

    /// Current capacity of the byte buffer.
    #[inline]
    #[must_use]
    pub fn bytes_capacity(&self) -> usize {
        self.bytes.capacity()
    }

    /// Current capacity of the entry index buffer.
    #[inline]
    #[must_use]
    pub fn entries_capacity(&self) -> usize {
        self.entries.capacity()
    }

    /// Exact live memory footprint (`bytes + entries * size_of::<ZEntry>()`).
    #[inline]
    #[must_use]
    pub fn live_bytes(&self) -> usize {
        let entry_bytes = self
            .entries
            .len()
            .saturating_mul(std::mem::size_of::<ZEntry>());
        self.bytes.len().saturating_add(entry_bytes)
    }

    /// Borrows the entry descriptor slice.
    #[inline]
    #[must_use]
    pub fn entries(&self) -> &[ZEntry] {
        &self.entries
    }

    /// Borrows the canonical key bytes referenced by `entry`.
    #[inline]
    #[must_use]
    pub fn key_bytes(&self, entry: &ZEntry) -> &[u8] {
        entry_slice(&self.bytes, entry)
    }

    /// Appends raw canonical key bytes with a precomputed `hash128` and `weight`.
    /// Entries with `weight == 0` are ignored.
    pub fn push_hashed_raw(&mut self, hash128: u128, key_bytes: &[u8], weight: i64) -> Result<()> {
        if weight == 0 {
            return Ok(());
        }
        let key_off = u32::try_from(self.bytes.len()).map_err(|_| LimboError::TooBig)?;
        let key_len = u32::try_from(key_bytes.len()).map_err(|_| LimboError::TooBig)?;
        let _ = key_off.checked_add(key_len).ok_or(LimboError::TooBig)?;
        self.bytes.extend_from_slice(key_bytes);
        self.entries.push(ZEntry {
            hash128,
            key_off,
            key_len,
            weight,
        });
        Ok(())
    }

    /// Appends raw canonical key bytes hashed via zero-alloc XXH3-128.
    pub fn push_raw(&mut self, key_bytes: &[u8], weight: i64) -> Result<()> {
        if weight == 0 {
            return Ok(());
        }
        let hash128 = twox_hash::XxHash3_128::oneshot(key_bytes);
        self.push_hashed_raw(hash128, key_bytes, weight)
    }

    /// Encodes borrowed columns directly into the slab and appends a [`ZEntry`] with 0
    /// intermediate heap allocations.
    pub fn push_borrowed_record(&mut self, cols: &[BorrowedVal<'_>], weight: i64) -> Result<()> {
        if weight == 0 {
            return Ok(());
        }
        let start = self.bytes.len();
        let key_off = u32::try_from(start).map_err(|_| LimboError::TooBig)?;
        encode_borrowed_record_into(cols, &mut self.bytes)?;
        let encoded_len = self.bytes.len().saturating_sub(start);
        let Ok(key_len) = u32::try_from(encoded_len) else {
            self.bytes.truncate(start);
            return Err(LimboError::TooBig);
        };
        if key_off.checked_add(key_len).is_none() {
            self.bytes.truncate(start);
            return Err(LimboError::TooBig);
        }
        let hash128 = self
            .bytes
            .get(start..)
            .map_or(0, twox_hash::XxHash3_128::oneshot);
        self.entries.push(ZEntry {
            hash128,
            key_off,
            key_len,
            weight,
        });
        Ok(())
    }

    /// Encodes owned [`Value`] columns directly into the slab and appends a [`ZEntry`].
    pub fn push_values(&mut self, cols: &[Value], weight: i64) -> Result<()> {
        if weight == 0 {
            return Ok(());
        }
        let start = self.bytes.len();
        let key_off = u32::try_from(start).map_err(|_| LimboError::TooBig)?;
        encode_values_into(cols, &mut self.bytes)?;
        let encoded_len = self.bytes.len().saturating_sub(start);
        let Ok(key_len) = u32::try_from(encoded_len) else {
            self.bytes.truncate(start);
            return Err(LimboError::TooBig);
        };
        if key_off.checked_add(key_len).is_none() {
            self.bytes.truncate(start);
            return Err(LimboError::TooBig);
        }
        let hash128 = self
            .bytes
            .get(start..)
            .map_or(0, twox_hash::XxHash3_128::oneshot);
        self.entries.push(ZEntry {
            hash128,
            key_off,
            key_len,
            weight,
        });
        Ok(())
    }

    /// Appends every entry from `other` into `self` without re-hashing.
    pub fn extend_from_slab(&mut self, other: &Self) -> Result<()> {
        for (entry, key) in other.iter() {
            self.push_hashed_raw(entry.hash128, key, entry.weight)?;
        }
        Ok(())
    }

    /// Sorts entries in-place by `(hash128, key_bytes)`, coalesces identical keys with checked
    /// weight addition, and drops entries whose weight cancels to `0`.
    ///
    /// Uses `sort_unstable_by` and an in-place write cursor so consolidation performs 0 heap
    /// allocations.
    pub fn consolidate(&mut self) -> Result<()> {
        if self.entries.is_empty() {
            return Ok(());
        }
        let bytes = &self.bytes;
        self.entries.sort_unstable_by(|a, b| {
            a.hash128
                .cmp(&b.hash128)
                .then_with(|| entry_slice(bytes, a).cmp(entry_slice(bytes, b)))
        });

        let len = self.entries.len();
        let mut write_idx = 0usize;
        let mut read_idx = 0usize;

        while read_idx < len {
            let Some(&first) = self.entries.get(read_idx) else {
                break;
            };
            let first_slice = entry_slice(&self.bytes, &first);
            let mut weight = first.weight;
            let mut next_idx = read_idx.saturating_add(1);

            while next_idx < len {
                let Some(&cand) = self.entries.get(next_idx) else {
                    break;
                };
                if cand.hash128 == first.hash128 && entry_slice(&self.bytes, &cand) == first_slice {
                    weight = weight
                        .checked_add(cand.weight)
                        .ok_or(LimboError::IntegerOverflow)?;
                    next_idx = next_idx.saturating_add(1);
                } else {
                    break;
                }
            }

            if weight != 0 {
                if let Some(dst) = self.entries.get_mut(write_idx) {
                    *dst = ZEntry { weight, ..first };
                }
                write_idx = write_idx.saturating_add(1);
            }
            read_idx = next_idx;
        }

        self.entries.truncate(write_idx);
        Ok(())
    }

    /// Iterates `(ZEntry, key_bytes)` pairs in current slab order.
    #[inline]
    pub fn iter(&self) -> impl Iterator<Item = (ZEntry, &[u8])> {
        let bytes = &self.bytes;
        self.entries
            .iter()
            .copied()
            .map(move |entry| (entry, entry_slice(bytes, &entry)))
    }

    /// Zero-copy decode of `entry`'s canonical key bytes into reusable `out`.
    #[inline]
    pub fn decode_entry<'a>(
        &'a self,
        entry: &ZEntry,
        out: &mut Vec<BorrowedVal<'a>>,
    ) -> Result<()> {
        decode_borrowed_record(self.key_bytes(entry), out)
    }

    /// Decodes `entry`'s canonical key bytes into owned [`Value`]s.
    #[inline]
    pub fn decode_values(&self, entry: &ZEntry) -> Result<Vec<Value>> {
        decode_values(self.key_bytes(entry))
    }
}

/// Immutable row key carrying its rowid, column values, and pre-computed XXH3-128 [`Hash128`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HashableRow {
    pub rowid: i64,
    pub values: Vec<Value>,
    cached_hash: Hash128,
}

impl HashableRow {
    pub fn new(rowid: i64, values: Vec<Value>) -> Self {
        let cached_hash = Self::compute_hash(rowid, &values);
        Self {
            rowid,
            values,
            cached_hash,
        }
    }

    #[inline]
    fn compute_hash(rowid: i64, values: &[Value]) -> Hash128 {
        Hash128::hash_rowid_and_values(rowid, values)
    }

    #[inline]
    #[must_use]
    pub fn cached_hash(&self) -> Hash128 {
        self.cached_hash
    }
}

impl Hash for HashableRow {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.cached_hash.to_be_bytes().hash(state);
    }
}

impl PartialOrd for HashableRow {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for HashableRow {
    fn cmp(&self, other: &Self) -> Ordering {
        match self.rowid.cmp(&other.rowid) {
            Ordering::Equal => self.values.cmp(&other.values),
            other => other,
        }
    }
}

type DeltaEntry = (HashableRow, isize);

/// Ordered delta of row changes `(row, weight)` used by persisted B-tree incremental views.
#[derive(Debug, Clone, Default)]
pub struct Delta {
    pub changes: Vec<DeltaEntry>,
}

impl Delta {
    pub fn new() -> Self {
        Self {
            changes: Vec::new(),
        }
    }

    pub fn insert(&mut self, row_key: i64, values: Vec<Value>) {
        let row = HashableRow::new(row_key, values);
        self.changes.push((row, 1));
    }

    pub fn delete(&mut self, row_key: i64, values: Vec<Value>) {
        let row = HashableRow::new(row_key, values);
        self.changes.push((row, -1));
    }

    pub fn is_empty(&self) -> bool {
        self.changes.is_empty()
    }

    pub fn len(&self) -> usize {
        self.changes.len()
    }

    pub fn merge(&mut self, other: &Delta) {
        self.changes.extend(other.changes.iter().cloned());
    }

    /// Consolidates identical rows in-place by sorting on `(cached_hash, row)`, summing weights,
    /// and dropping zero-weight cancellations without allocating a temporary `HashMap`.
    pub fn consolidate(&mut self) {
        if self.changes.is_empty() {
            return;
        }
        self.changes.sort_unstable_by(|(ra, _), (rb, _)| {
            ra.cached_hash.cmp(&rb.cached_hash).then_with(|| ra.cmp(rb))
        });

        let len = self.changes.len();
        let mut write_idx = 0usize;
        let mut read_idx = 0usize;

        while read_idx < len {
            let mut next_idx = read_idx.saturating_add(1);
            let mut weight = self.changes.get(read_idx).map_or(0, |(_, w)| *w);
            while next_idx < len {
                let same = match (self.changes.get(read_idx), self.changes.get(next_idx)) {
                    (Some((ra, _)), Some((rb, _))) => ra == rb,
                    _ => false,
                };
                if same {
                    let add = self.changes.get(next_idx).map_or(0, |(_, w)| *w);
                    weight = weight.saturating_add(add);
                    next_idx = next_idx.saturating_add(1);
                } else {
                    break;
                }
            }
            if weight != 0 {
                if write_idx != read_idx {
                    self.changes.swap(write_idx, read_idx);
                }
                if let Some(slot) = self.changes.get_mut(write_idx) {
                    slot.1 = weight;
                }
                write_idx = write_idx.saturating_add(1);
            }
            read_idx = next_idx;
        }
        self.changes.truncate(write_idx);
    }
}

/// Pair of left/right deltas for binary incremental operators.
#[derive(Debug, Clone, Default)]
pub struct DeltaPair {
    pub left: Delta,
    pub right: Delta,
}

impl DeltaPair {
    pub fn new(left: Delta, right: Delta) -> Self {
        Self { left, right }
    }
}

impl From<Delta> for DeltaPair {
    fn from(delta: Delta) -> Self {
        Self {
            left: delta,
            right: Delta::new(),
        }
    }
}

impl From<&Delta> for DeltaPair {
    fn from(delta: &Delta) -> Self {
        Self {
            left: delta.clone(),
            right: Delta::new(),
        }
    }
}

/// Ordered in-memory Z-set used by [`MaterializedViewCursor`](crate::incremental::cursor::MaterializedViewCursor).
#[derive(Clone, Debug, Default)]
pub struct SimpleZSet<T> {
    data: BTreeMap<T, isize>,
}

#[allow(dead_code)]
impl<T: Hash + Eq + Ord + Clone> SimpleZSet<T> {
    pub fn new() -> Self {
        Self {
            data: BTreeMap::new(),
        }
    }

    pub fn insert(&mut self, item: T, weight: isize) {
        let current = self.data.get(&item).copied().unwrap_or(0);
        let new_weight = current.saturating_add(weight);
        if new_weight == 0 {
            self.data.remove(&item);
        } else {
            self.data.insert(item, new_weight);
        }
    }

    pub fn iter(&self) -> impl Iterator<Item = (&T, isize)> {
        self.data.iter().map(|(k, &v)| (k, v))
    }

    pub fn to_vec(&self) -> Vec<T> {
        self.data
            .iter()
            .filter(|(_, &weight)| weight > 0)
            .map(|(item, _)| item.clone())
            .collect()
    }

    pub fn merge(&mut self, other: &SimpleZSet<T>) {
        for (item, weight) in other.iter() {
            self.insert(item.clone(), weight);
        }
    }

    pub fn get(&self, item: &T) -> isize {
        self.data.get(item).copied().unwrap_or(0)
    }

    pub fn first(&self) -> Option<(&T, isize)> {
        self.data.iter().next().map(|(k, &v)| (k, v))
    }

    pub fn last(&self) -> Option<(&T, isize)> {
        self.data.iter().next_back().map(|(k, &v)| (k, v))
    }

    pub fn range<R>(&self, range: R) -> impl Iterator<Item = (&T, isize)> + '_
    where
        R: std::ops::RangeBounds<T>,
    {
        self.data.range(range).map(|(k, &v)| (k, v))
    }

    pub fn is_empty(&self) -> bool {
        self.data.is_empty()
    }

    pub fn len(&self) -> usize {
        self.data.len()
    }
}

pub type RowKey = HashableRow;
pub type RowKeyZSet = SimpleZSet<RowKey>;

impl RowKeyZSet {
    pub fn from_delta(delta: &Delta) -> Self {
        let mut zset = Self::new();
        for (row, weight) in &delta.changes {
            zset.insert(row.clone(), *weight);
        }
        zset
    }

    pub fn seek(&self, target: i64, op: crate::types::SeekOp) -> Vec<(HashableRow, isize)> {
        use crate::types::SeekOp;

        let best_rowid = match op {
            SeekOp::GT => self
                .data
                .iter()
                .filter(|(row, _)| row.rowid > target)
                .map(|(row, _)| row.rowid)
                .min(),
            SeekOp::GE { eq_only: false } => self
                .data
                .iter()
                .filter(|(row, _)| row.rowid >= target)
                .map(|(row, _)| row.rowid)
                .min(),
            SeekOp::GE { eq_only: true } | SeekOp::LE { eq_only: true } => {
                if self.data.iter().any(|(row, _)| row.rowid == target) {
                    Some(target)
                } else {
                    None
                }
            }
            SeekOp::LT => self
                .data
                .iter()
                .filter(|(row, _)| row.rowid < target)
                .map(|(row, _)| row.rowid)
                .max(),
            SeekOp::LE { eq_only: false } => self
                .data
                .iter()
                .filter(|(row, _)| row.rowid <= target)
                .map(|(row, _)| row.rowid)
                .max(),
        };

        match best_rowid {
            Some(rowid) => self
                .data
                .iter()
                .filter(|(row, _)| row.rowid == rowid)
                .map(|(k, &v)| (k.clone(), v))
                .collect(),
            None => Vec::new(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_zset_merge_with_weights() {
        let mut zset1 = SimpleZSet::new();
        zset1.insert(1, 1);
        zset1.insert(2, 1);

        let mut zset2 = SimpleZSet::new();
        zset2.insert(2, -1);
        zset2.insert(3, 1);

        zset1.merge(&zset2);

        assert_eq!(zset1.iter().count(), 2);
        assert!(zset1.iter().any(|(k, _)| *k == 1));
        assert!(zset1.iter().any(|(k, _)| *k == 3));
        assert!(!zset1.iter().any(|(k, _)| *k == 2));
    }

    #[test]
    fn test_zset_represents_updates_as_delete_plus_insert() {
        let mut zset = SimpleZSet::new();
        zset.insert(1, 1);
        zset.insert(1, -1);
        zset.insert(1, 1);

        let weight = zset.iter().find(|(k, _)| **k == 1).map(|(_, w)| w);
        assert_eq!(weight, Some(1));
    }

    #[test]
    fn test_hashable_row_delta_operations() {
        let mut delta = Delta::new();

        delta.insert(1, vec![Value::from_i64(1), Value::from_i64(100)]);
        assert_eq!(delta.len(), 1);

        delta.delete(1, vec![Value::from_i64(1), Value::from_i64(100)]);
        delta.insert(1, vec![Value::from_i64(1), Value::from_i64(200)]);
        assert_eq!(delta.len(), 3);

        let ops: Vec<_> = delta.changes.iter().collect();
        assert_eq!(ops[0].1, 1);
        assert_eq!(ops[1].1, -1);
        assert_eq!(ops[2].1, 1);

        delta.consolidate();
        assert_eq!(delta.len(), 1);

        let final_row = &delta.changes[0];
        assert_eq!(final_row.0.rowid, 1);
        assert_eq!(
            final_row.0.values,
            vec![Value::from_i64(1), Value::from_i64(200)]
        );
        assert_eq!(final_row.1, 1);
    }

    #[test]
    fn test_duplicate_row_consolidation() {
        let mut delta = Delta::new();
        delta.insert(2, vec![Value::from_i64(2), Value::from_i64(300)]);
        delta.insert(2, vec![Value::from_i64(2), Value::from_i64(300)]);
        assert_eq!(delta.len(), 2);

        delta.consolidate();
        assert_eq!(delta.len(), 1);

        let final_row = &delta.changes[0];
        assert_eq!(final_row.0.rowid, 2);
        assert_eq!(final_row.1, 2);
    }

    #[test]
    fn test_zset_delta_slab_consolidate_and_cancel() {
        let mut slab = ZSetDeltaSlab::new();
        slab.push_borrowed_record(&[BorrowedVal::Integer(1), BorrowedVal::Text("a")], 1)
            .unwrap();
        slab.push_borrowed_record(&[BorrowedVal::Integer(2), BorrowedVal::Text("b")], 2)
            .unwrap();
        slab.push_borrowed_record(&[BorrowedVal::Integer(1), BorrowedVal::Text("a")], -1)
            .unwrap();
        slab.push_borrowed_record(&[BorrowedVal::Integer(2), BorrowedVal::Text("b")], 3)
            .unwrap();
        slab.consolidate().unwrap();

        assert_eq!(slab.len(), 1);
        let (entry, _) = slab.iter().next().unwrap();
        assert_eq!(entry.weight, 5);
        assert_eq!(
            slab.decode_values(&entry).unwrap(),
            vec![Value::from_i64(2), Value::build_text("b")]
        );
    }

    #[test]
    fn test_hash128_roundtrip_and_zero_string_xxh3() {
        let h = Hash128::new(0x0123_4567_89AB_CDEF, 0xFEDC_BA98_7654_3210);
        let blob = h.to_blob().unwrap();
        assert_eq!(Hash128::from_blob(&blob), Some(h));
        assert_eq!(
            h.as_i64(),
            i64::from_ne_bytes(0xFEDC_BA98_7654_3210_u64.to_ne_bytes())
        );
        assert_eq!(
            Hash128::hash_str("hello").as_u128(),
            twox_hash::XxHash3_128::oneshot(b"hello")
        );
    }

    #[test]
    fn test_exact_i64_from_f64_bits_and_canonical_key_encoding() {
        assert_eq!(exact_i64_from_f64_bits(0.0_f64.to_bits()), Some(0));
        assert_eq!(exact_i64_from_f64_bits((-0.0_f64).to_bits()), Some(0));
        assert_eq!(exact_i64_from_f64_bits(1.0_f64.to_bits()), Some(1));
        assert_eq!(exact_i64_from_f64_bits((-1.0_f64).to_bits()), Some(-1));
        assert_eq!(exact_i64_from_f64_bits(42.0_f64.to_bits()), Some(42));
        assert_eq!(
            exact_i64_from_f64_bits(((1i64 << 52) as f64).to_bits()),
            Some(1i64 << 52)
        );
        assert_eq!(
            exact_i64_from_f64_bits((((1i64 << 53) - 1) as f64).to_bits()),
            Some((1i64 << 53) - 1)
        );
        // Largest exact f64 strictly below 2^63: 2^63 - 1024.
        let max_exact = 9_223_372_036_854_774_784_i64;
        assert_eq!(
            exact_i64_from_f64_bits((max_exact as f64).to_bits()),
            Some(max_exact)
        );
        assert_eq!(
            exact_i64_from_f64_bits((-max_exact as f64).to_bits()),
            Some(-max_exact)
        );
        // -2^63 == i64::MIN is exact; +2^63 exceeds i64::MAX and must return None.
        assert_eq!(
            exact_i64_from_f64_bits((-9_223_372_036_854_775_808.0_f64).to_bits()),
            Some(i64::MIN)
        );
        assert_eq!(
            exact_i64_from_f64_bits(9_223_372_036_854_775_808.0_f64.to_bits()),
            None
        );
        // Fractional, subnormal, NaN, and infinite floats must return None.
        assert_eq!(exact_i64_from_f64_bits(0.5_f64.to_bits()), None);
        assert_eq!(exact_i64_from_f64_bits((-1.25_f64).to_bits()), None);
        assert_eq!(
            exact_i64_from_f64_bits((f64::MIN_POSITIVE / 2.0).to_bits()),
            None
        );
        assert_eq!(exact_i64_from_f64_bits(f64::NAN.to_bits()), None);
        assert_eq!(exact_i64_from_f64_bits(f64::INFINITY.to_bits()), None);
        assert_eq!(exact_i64_from_f64_bits(f64::NEG_INFINITY.to_bits()), None);

        let mut k_int = Vec::new();
        let mut k_pos_zero = Vec::new();
        let mut k_neg_zero = Vec::new();
        encode_canonical_key_into(&[BorrowedVal::Integer(0)], &mut k_int).unwrap();
        encode_canonical_key_into(&[BorrowedVal::from_f64(0.0)], &mut k_pos_zero).unwrap();
        encode_canonical_key_into(&[BorrowedVal::from_f64(-0.0)], &mut k_neg_zero).unwrap();
        assert_eq!(k_int, k_pos_zero);
        assert_eq!(k_int, k_neg_zero);

        let mut k_frac = Vec::new();
        encode_canonical_key_into(&[BorrowedVal::from_f64(0.5)], &mut k_frac).unwrap();
        assert_ne!(k_int, k_frac);
    }
}
