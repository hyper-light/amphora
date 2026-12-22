//! Pure sans-IO PostgreSQL key-to-position encoding and statement routing (`R48 §5.2–5.3`,
//! `AC-T1.14.2`, `CLAUDE.md §9`, `CLAUDE.md §11`).
//!
//! Zero I/O, zero locks, zero runtime recursion, zero `unsafe`, zero panics or unchecked
//! arithmetic. Every `Hashed` key component is normalized under PostgreSQL 19 btree equality
//! before hashing so **`a =_pg b => pos(a) == pos(b)`**.

use std::collections::{BTreeMap, BTreeSet};

use amphora_engine::{Numeric as EngineNumeric, Value as EngineValue};
use amphora_engine_parser::ast as engine_ast;
use amphora_pg_analysis::datetime::TimeZone;
use amphora_pg_analysis::stmt::Command;
use amphora_pg_analysis::{ExprId, ExprKind, Query, Relations, Value as PgValue};
use amphora_pg_catalog::data::type_oid;
use amphora_pg_catalog::{FIRST_NORMAL_OBJECT_ID, Proc};
use amphora_pg_parser::tree::{
    BoolOp, Node as ParseNode, NodeId as ParseNodeId, Tree as ParseTree, Val as ParseVal,
};

use crate::postgres::catalog::{
    EscrowIntType, EscrowKey, HashedColumn, KeyMap, KeyType, RangeMap, TableRangeEpoch, TableRanges,
};
use crate::reshard::directory::Directory;
use crate::reshard::{GroupId, Pos, Span, position_of};

/// `INDEX_MAX_KEYS` (`REL_19_0 src/include/pg_config_manual.h:79`): bounds DNF branch expansion
/// and multi-column key combinations without introducing any picked constant (`no-picked-constants`).
const MAX_DNF_BRANCHES: usize = 32;

/// Typed error from deriving a [`KeyMap`] from primary-key schema metadata.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyMapError {
    InvalidColumn { attnum: u16 },
    DuplicateColumn { attnum: u16 },
    UnsupportedType { attnum: u16, type_oid: u32 },
}

impl std::fmt::Display for KeyMapError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidColumn { attnum } => write!(f, "invalid primary key attnum {attnum}"),
            Self::DuplicateColumn { attnum } => {
                write!(f, "duplicate primary key attnum {attnum}")
            }
            Self::UnsupportedType { attnum, type_oid } => {
                write!(
                    f,
                    "unsupported primary key column type OID {type_oid} at attnum {attnum}"
                )
            }
        }
    }
}

impl KeyMap {
    /// Derives the routing [`KeyMap`] from a table's primary-key `(attnum, type_oid)` list in
    /// exact primary-key column order (`AC-T1.14.2`).
    ///
    /// - Keyless tables (`pk_columns.is_empty()`) derive [`KeyMap::Local`].
    /// - Single-column 8-byte ordered types (`Int2`, `Int4`, `Int8`, `Oid`, `Date`, `Timestamp`,
    ///   `Timestamptz`) derive [`KeyMap::Ordered`].
    /// - Composite keys and hashable non-ordered types (`Text`, `Varchar`, `Bpchar`, `Name`,
    ///   `Uuid`, `Numeric`, `Float4`, `Float8`, `Bytea`, `Bool`, `Char`) derive [`KeyMap::Hashed`]
    ///   preserving exact PK column order.
    pub fn derive_for_pk(pk_columns: &[(u16, u32)]) -> Result<Self, KeyMapError> {
        if pk_columns.is_empty() {
            return Ok(Self::Local);
        }
        let mut seen = BTreeSet::new();
        for &(attnum, oid) in pk_columns {
            if attnum == 0 {
                return Err(KeyMapError::InvalidColumn { attnum });
            }
            if !seen.insert(attnum) {
                return Err(KeyMapError::DuplicateColumn { attnum });
            }
            if !is_supported_pk_type(oid) {
                return Err(KeyMapError::UnsupportedType {
                    attnum,
                    type_oid: oid,
                });
            }
        }
        if let &[(column, oid)] = pk_columns
            && let Some(ty) = ordered_key_type(oid)
        {
            return Ok(Self::Ordered { column, ty });
        }
        let columns = pk_columns
            .iter()
            .map(|&(attnum, type_oid)| HashedColumn { attnum, type_oid })
            .collect();
        Ok(Self::Hashed { columns })
    }
}

fn ordered_key_type(oid: u32) -> Option<KeyType> {
    match oid {
        type_oid::INT2 => Some(KeyType::Int2),
        type_oid::INT4 => Some(KeyType::Int4),
        type_oid::INT8 => Some(KeyType::Int8),
        type_oid::OID => Some(KeyType::Oid),
        type_oid::DATE => Some(KeyType::Date),
        type_oid::TIMESTAMP => Some(KeyType::Timestamp),
        type_oid::TIMESTAMPTZ => Some(KeyType::Timestamptz),
        _ => None,
    }
}

fn is_supported_pk_type(oid: u32) -> bool {
    ordered_key_type(oid).is_some()
        || matches!(
            oid,
            type_oid::TEXT
                | type_oid::VARCHAR
                | type_oid::BPCHAR
                | type_oid::NAME
                | type_oid::UUID
                | type_oid::NUMERIC
                | type_oid::FLOAT4
                | type_oid::FLOAT8
                | type_oid::BYTEA
                | type_oid::BOOL
                | type_oid::CHAR
        )
}

/// Typed PostgreSQL key component used by [`encode_key_pos`] (`AC-T1.14.2`).
#[derive(Debug, Clone, PartialEq)]
pub enum KeyValue {
    Bool(bool),
    Char(u8),
    Int2(i16),
    Int4(i32),
    Int8(i64),
    Oid(u32),
    /// Days since 2000-01-01 (`DATE`, `i32`).
    Date(i32),
    /// Microseconds since 2000-01-01 (`TIMESTAMP`, `i64`).
    Timestamp(i64),
    /// Microseconds since 2000-01-01 UTC (`TIMESTAMPTZ`, `i64`).
    Timestamptz(i64),
    Text(String),
    Varchar(String),
    Bpchar(String),
    Name(String),
    Uuid([u8; 16]),
    /// Decimal string representation (`"1.0"`, `"1.00"`, `"-0.0"`, `"NaN"`, `"Infinity"`).
    Numeric(String),
    Float4(f32),
    Float8(f64),
    Bytea(Vec<u8>),
}

impl KeyValue {
    /// Converts a `pg-analysis` [`PgValue`] paired with its PostgreSQL `type_oid` into a typed
    /// [`KeyValue`].
    #[must_use]
    pub fn from_analysis(oid: u32, value: &PgValue) -> Option<Self> {
        match (oid, value) {
            (type_oid::BOOL, PgValue::Bool(b)) => Some(Self::Bool(*b)),
            (type_oid::CHAR, PgValue::Char(c)) => Some(Self::Char(*c)),
            (type_oid::INT2, PgValue::Int4(v)) => i16::try_from(*v).ok().map(Self::Int2),
            (type_oid::INT4, PgValue::Int4(v)) => Some(Self::Int4(*v)),
            (type_oid::INT8, PgValue::Int8(v)) => Some(Self::Int8(*v)),
            (type_oid::INT8, PgValue::Int4(v)) => Some(Self::Int8(i64::from(*v))),
            (type_oid::OID, PgValue::Oid(v)) => Some(Self::Oid(*v)),
            (type_oid::DATE, PgValue::Int4(d)) => Some(Self::Date(*d)),
            (type_oid::TIMESTAMP, PgValue::Timestamp(ts)) => Some(Self::Timestamp(*ts)),
            (type_oid::TIMESTAMPTZ, PgValue::Timestamp(ts)) => Some(Self::Timestamptz(*ts)),
            (type_oid::TEXT, PgValue::Text(s)) => Some(Self::Text(s.clone())),
            (type_oid::VARCHAR, PgValue::Text(s)) => Some(Self::Varchar(s.clone())),
            (type_oid::BPCHAR, PgValue::Text(s)) => Some(Self::Bpchar(s.clone())),
            (type_oid::NAME, PgValue::Text(s)) => Some(Self::Name(s.clone())),
            (type_oid::NUMERIC, PgValue::Numeric(s) | PgValue::Text(s)) => {
                Some(Self::Numeric(s.clone()))
            }
            (type_oid::UUID, PgValue::Text(s)) => parse_uuid_str(s).ok().map(Self::Uuid),
            (type_oid::FLOAT4, PgValue::Numeric(s) | PgValue::Text(s)) => {
                s.trim().parse::<f32>().ok().map(Self::Float4)
            }
            (type_oid::FLOAT8, PgValue::Numeric(s) | PgValue::Text(s)) => {
                s.trim().parse::<f64>().ok().map(Self::Float8)
            }
            (_, PgValue::Int4(v)) => Some(Self::Int4(*v)),
            (_, PgValue::Int8(v)) => Some(Self::Int8(*v)),
            (_, PgValue::Oid(v)) => Some(Self::Oid(*v)),
            (_, PgValue::Bool(b)) => Some(Self::Bool(*b)),
            (_, PgValue::Char(c)) => Some(Self::Char(*c)),
            (_, PgValue::Numeric(s)) => Some(Self::Numeric(s.clone())),
            _ => None,
        }
    }

    /// Converts an engine-stored [`EngineValue`] paired with its PostgreSQL column `type_oid`
    /// into a typed [`KeyValue`] (used when re-routing buffered/materialized `FusedInsert` rows).
    #[must_use]
    pub fn from_engine(oid: u32, value: &EngineValue) -> Option<Self> {
        match (oid, value) {
            (type_oid::BOOL, EngineValue::Numeric(EngineNumeric::Integer(v))) => {
                Some(Self::Bool(*v != 0))
            }
            (type_oid::CHAR, EngineValue::Numeric(EngineNumeric::Integer(v))) => {
                u8::try_from(*v).ok().map(Self::Char)
            }
            (type_oid::INT2, EngineValue::Numeric(EngineNumeric::Integer(v))) => {
                i16::try_from(*v).ok().map(Self::Int2)
            }
            (type_oid::INT4, EngineValue::Numeric(EngineNumeric::Integer(v))) => {
                i32::try_from(*v).ok().map(Self::Int4)
            }
            (type_oid::INT8, EngineValue::Numeric(EngineNumeric::Integer(v))) => {
                Some(Self::Int8(*v))
            }
            (type_oid::OID, EngineValue::Numeric(EngineNumeric::Integer(v))) => {
                u32::try_from(*v).ok().map(Self::Oid)
            }
            (type_oid::DATE, EngineValue::Numeric(EngineNumeric::Integer(v))) => {
                i32::try_from(*v).ok().map(Self::Date)
            }
            (type_oid::TIMESTAMP, EngineValue::Numeric(EngineNumeric::Integer(v))) => {
                Some(Self::Timestamp(*v))
            }
            (type_oid::TIMESTAMPTZ, EngineValue::Numeric(EngineNumeric::Integer(v))) => {
                Some(Self::Timestamptz(*v))
            }
            (type_oid::TEXT, EngineValue::Text(t)) => Some(Self::Text(t.as_str().to_owned())),
            (type_oid::VARCHAR, EngineValue::Text(t)) => Some(Self::Varchar(t.as_str().to_owned())),
            (type_oid::BPCHAR, EngineValue::Text(t)) => Some(Self::Bpchar(t.as_str().to_owned())),
            (type_oid::NAME, EngineValue::Text(t)) => Some(Self::Name(t.as_str().to_owned())),
            (type_oid::NUMERIC, EngineValue::Text(t)) => Some(Self::Numeric(t.as_str().to_owned())),
            (type_oid::NUMERIC, EngineValue::Numeric(EngineNumeric::Integer(v))) => {
                Some(Self::Numeric(v.to_string()))
            }
            (
                type_oid::FLOAT8 | type_oid::FLOAT4,
                EngineValue::Numeric(EngineNumeric::Float(f)),
            ) => Some(Self::Float8(f64::from(*f))),
            (type_oid::BYTEA, EngineValue::Blob(b)) => Some(Self::Bytea(b.clone())),
            (type_oid::UUID, EngineValue::Blob(b)) => {
                let bytes: [u8; 16] = b.as_slice().try_into().ok()?;
                Some(Self::Uuid(bytes))
            }
            (type_oid::UUID, EngineValue::Text(t)) => {
                parse_uuid_str(t.as_str()).ok().map(Self::Uuid)
            }
            _ => None,
        }
    }
}

/// Typed refusal from [`encode_key_pos`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum KeyEncodeError {
    ArityMismatch { expected: usize, got: usize },
    TypeMismatch { expected_oid: u32 },
    OutOfRange { expected_oid: u32 },
    InvalidNumeric,
    InvalidUuid,
    UnsupportedLocal,
    LengthOverflow,
}

/// Order-preserving sign-bit-flipped bijection `i64 -> Pos` (`u64`).
///
/// Maps `i64::MIN -> 0`, `-1 -> 0x7FFF_FFFF_FFFF_FFFF`, `0 -> 0x8000_0000_0000_0000`, and
/// `i64::MAX -> u64::MAX` with zero `as` casts and zero arithmetic overflow.
#[must_use]
pub fn signed_to_pos(v: i64) -> Pos {
    u64::from_be_bytes(v.to_be_bytes()) ^ 0x8000_0000_0000_0000u64
}

/// Order-preserving zero-extended mapping `u32 -> Pos` for PostgreSQL `oid`.
#[must_use]
pub fn oid_to_pos(v: u32) -> Pos {
    u64::from(v)
}

/// Domain `[min, max]` in `Pos` coordinates for an [`KeyMap::Ordered`] key type.
#[must_use]
pub fn ordered_domain_bounds(ty: KeyType) -> (Pos, Pos) {
    match ty {
        KeyType::Int2 => (
            signed_to_pos(i64::from(i16::MIN)),
            signed_to_pos(i64::from(i16::MAX)),
        ),
        KeyType::Int4 => (
            signed_to_pos(i64::from(i32::MIN)),
            signed_to_pos(i64::from(i32::MAX)),
        ),
        KeyType::Int8 | KeyType::Timestamp | KeyType::Timestamptz => (0, u64::MAX),
        KeyType::Oid => (0, u64::from(u32::MAX)),
        KeyType::Date => (
            signed_to_pos(i64::from(i32::MIN)),
            signed_to_pos(i64::from(i32::MAX)),
        ),
    }
}

/// Canonical PostgreSQL btree-equality normalization for `BPCHAR` (`CHAR(n)`): strips trailing
/// ASCII spaces (`0x20`), matching PostgreSQL 19 `bpchartruelen` (`varchar.c`).
#[must_use]
pub fn normalize_bpchar(s: &str) -> &[u8] {
    s.trim_end_matches(' ').as_bytes()
}

/// Canonical PostgreSQL btree-equality bit representation for `float4`: `-0.0 -> +0.0`, all NaNs
/// collapse to one canonical NaN.
#[must_use]
pub fn normalize_float4(v: f32) -> u32 {
    if v.is_nan() {
        f32::NAN.to_bits()
    } else if v == 0.0 {
        0.0f32.to_bits()
    } else {
        v.to_bits()
    }
}

/// Canonical PostgreSQL btree-equality bit representation for `float8`: `-0.0 -> +0.0`, all NaNs
/// collapse to one canonical NaN.
#[must_use]
pub fn normalize_float8(v: f64) -> u64 {
    if v.is_nan() {
        f64::NAN.to_bits()
    } else if v == 0.0 {
        0.0f64.to_bits()
    } else {
        v.to_bits()
    }
}

/// Parses a PostgreSQL UUID string (case-insensitive hex with optional hyphens / braces) into
/// canonical 16 bytes.
pub fn parse_uuid_str(input: &str) -> Result<[u8; 16], KeyEncodeError> {
    let trimmed = input.trim();
    let core = trimmed
        .strip_prefix('{')
        .and_then(|s| s.strip_suffix('}'))
        .unwrap_or(trimmed);
    let mut nibbles = [0u8; 32];
    let mut count = 0usize;
    for byte in core.bytes() {
        if byte == b'-' {
            continue;
        }
        let nibble = match byte {
            b'0'..=b'9' => byte.wrapping_sub(b'0'),
            b'a'..=b'f' => byte.wrapping_sub(b'a').wrapping_add(10),
            b'A'..=b'F' => byte.wrapping_sub(b'A').wrapping_add(10),
            _ => return Err(KeyEncodeError::InvalidUuid),
        };
        let Some(slot) = nibbles.get_mut(count) else {
            return Err(KeyEncodeError::InvalidUuid);
        };
        *slot = nibble;
        count = count.saturating_add(1);
    }
    if count != 32 {
        return Err(KeyEncodeError::InvalidUuid);
    }
    let mut out = [0u8; 16];
    for (idx, dst) in out.iter_mut().enumerate() {
        let hi_idx = idx.saturating_mul(2);
        let lo_idx = hi_idx.saturating_add(1);
        let (Some(&hi), Some(&lo)) = (nibbles.get(hi_idx), nibbles.get(lo_idx)) else {
            return Err(KeyEncodeError::InvalidUuid);
        };
        *dst = hi.wrapping_shl(4) | lo;
    }
    Ok(out)
}

/// Canonical PostgreSQL btree-equality normalization for `NUMERIC` (`numeric.c`):
/// - `"1"`, `"1.0"`, `"1.00"`, `"01.000"`, `"10e-1"` all normalize to identical bytes.
/// - `"0"`, `"-0"`, `"+0.00"`, `"-0.0e5"` all normalize to canonical `b"0"`.
/// - `"NaN"` (any case) -> `b"N"`; `"+Infinity"`/`"Infinity"` -> `b"+I"`; `"-Infinity"` -> `b"-I"`.
pub fn normalize_numeric(input: &str) -> Result<Vec<u8>, KeyEncodeError> {
    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(KeyEncodeError::InvalidNumeric);
    }
    if trimmed.eq_ignore_ascii_case("nan") {
        return Ok(b"N".to_vec());
    }
    if trimmed.eq_ignore_ascii_case("infinity")
        || trimmed.eq_ignore_ascii_case("+infinity")
        || trimmed.eq_ignore_ascii_case("inf")
        || trimmed.eq_ignore_ascii_case("+inf")
    {
        return Ok(b"+I".to_vec());
    }
    if trimmed.eq_ignore_ascii_case("-infinity") || trimmed.eq_ignore_ascii_case("-inf") {
        return Ok(b"-I".to_vec());
    }

    let (neg, rest) = if let Some(r) = trimmed.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = trimmed.strip_prefix('+') {
        (false, r)
    } else {
        (false, trimmed)
    };
    if rest.is_empty() {
        return Err(KeyEncodeError::InvalidNumeric);
    }

    let (mantissa, exp_part) = match rest.find(['e', 'E']) {
        Some(pos) => {
            let m = rest.get(..pos).ok_or(KeyEncodeError::InvalidNumeric)?;
            let e = rest
                .get(pos.saturating_add(1)..)
                .ok_or(KeyEncodeError::InvalidNumeric)?;
            (m, Some(e))
        }
        None => (rest, None),
    };

    let explicit_exp: i64 = match exp_part {
        None => 0,
        Some(exp_str) => parse_signed_decimal_exp(exp_str)?,
    };

    let (int_part, frac_part) = match mantissa.find('.') {
        Some(dot) => {
            let i = mantissa.get(..dot).ok_or(KeyEncodeError::InvalidNumeric)?;
            let f = mantissa
                .get(dot.saturating_add(1)..)
                .ok_or(KeyEncodeError::InvalidNumeric)?;
            if f.contains('.') {
                return Err(KeyEncodeError::InvalidNumeric);
            }
            (i, f)
        }
        None => (mantissa, ""),
    };

    let mut digits = Vec::with_capacity(mantissa.len());
    let mut frac_digits: i64 = 0;
    for byte in int_part.bytes() {
        if byte == b'_' {
            continue;
        }
        if !byte.is_ascii_digit() {
            return Err(KeyEncodeError::InvalidNumeric);
        }
        digits.push(byte);
    }
    for byte in frac_part.bytes() {
        if byte == b'_' {
            continue;
        }
        if !byte.is_ascii_digit() {
            return Err(KeyEncodeError::InvalidNumeric);
        }
        digits.push(byte);
        frac_digits = frac_digits
            .checked_add(1)
            .ok_or(KeyEncodeError::InvalidNumeric)?;
    }
    if digits.is_empty() {
        return Err(KeyEncodeError::InvalidNumeric);
    }

    let first_nonzero = digits.iter().position(|&b| b != b'0');
    let Some(start) = first_nonzero else {
        // Canonical zero: signless, zero scale.
        return Ok(b"0".to_vec());
    };
    let end = digits
        .iter()
        .rposition(|&b| b != b'0')
        .unwrap_or(start)
        .saturating_add(1);
    let sig = digits
        .get(start..end)
        .ok_or(KeyEncodeError::InvalidNumeric)?;
    let trailing_zeros = i64::try_from(digits.len().saturating_sub(end))
        .map_err(|_| KeyEncodeError::InvalidNumeric)?;
    let sig_len_minus_one =
        i64::try_from(sig.len().saturating_sub(1)).map_err(|_| KeyEncodeError::InvalidNumeric)?;
    let scale_exp = explicit_exp
        .checked_sub(frac_digits)
        .and_then(|v| v.checked_add(trailing_zeros))
        .and_then(|v| v.checked_add(sig_len_minus_one))
        .ok_or(KeyEncodeError::InvalidNumeric)?;

    let mut out = Vec::with_capacity(sig.len().saturating_add(9));
    out.push(if neg { b'-' } else { b'+' });
    out.extend_from_slice(&scale_exp.to_be_bytes());
    out.extend_from_slice(sig);
    Ok(out)
}

fn parse_signed_decimal_exp(s: &str) -> Result<i64, KeyEncodeError> {
    if s.is_empty() {
        return Err(KeyEncodeError::InvalidNumeric);
    }
    let (neg, rest) = if let Some(r) = s.strip_prefix('-') {
        (true, r)
    } else if let Some(r) = s.strip_prefix('+') {
        (false, r)
    } else {
        (false, s)
    };
    let mut saw_digit = false;
    let mut acc: i64 = 0;
    for byte in rest.bytes() {
        if byte == b'_' {
            continue;
        }
        if !byte.is_ascii_digit() {
            return Err(KeyEncodeError::InvalidNumeric);
        }
        saw_digit = true;
        let digit = i64::from(byte.wrapping_sub(b'0'));
        acc = acc
            .checked_mul(10)
            .and_then(|v| {
                if neg {
                    v.checked_sub(digit)
                } else {
                    v.checked_add(digit)
                }
            })
            .ok_or(KeyEncodeError::InvalidNumeric)?;
    }
    if !saw_digit {
        return Err(KeyEncodeError::InvalidNumeric);
    }
    Ok(acc)
}

fn key_value_as_i64(value: &KeyValue) -> Option<i64> {
    match value {
        KeyValue::Int2(v) => Some(i64::from(*v)),
        KeyValue::Int4(v) => Some(i64::from(*v)),
        KeyValue::Int8(v) => Some(*v),
        _ => None,
    }
}

fn push_component(buf: &mut Vec<u8>, tag: u8, payload: &[u8]) -> Result<(), KeyEncodeError> {
    let len = u32::try_from(payload.len()).map_err(|_| KeyEncodeError::LengthOverflow)?;
    buf.push(tag);
    buf.extend_from_slice(&len.to_be_bytes());
    buf.extend_from_slice(payload);
    Ok(())
}

/// Returns whether an IEEE-754 binary64 value `d` is exactly representable as binary32 (`f32`)
/// using pure bit-level inspection (IEEE 754-2008 §3.6, zero narrowing `as` casts).
fn f64_exact_in_f32(d: f64) -> bool {
    if d == 0.0 || d.is_nan() || d.is_infinite() {
        return true;
    }
    let bits = d.to_bits();
    let biased_exp = u16::try_from(bits.wrapping_shr(52) & 0x7FF).unwrap_or(0);
    let exp = i32::from(biased_exp).checked_sub(1023).unwrap_or(0);
    let frac = bits & 0x000F_FFFF_FFFF_FFFFu64;
    if (-126..=127).contains(&exp) {
        (frac & 0x1FFF_FFFFu64) == 0
    } else if (-149..=-127).contains(&exp) {
        let extra = u32::try_from(i32::from(-126i16).saturating_sub(exp)).unwrap_or(24);
        let shift = 29u32.saturating_add(extra);
        1u64.checked_shl(shift)
            .is_some_and(|mask| (frac & mask.saturating_sub(1)) == 0)
    } else {
        false
    }
}

fn append_hashed_component(
    buf: &mut Vec<u8>,
    type_oid: u32,
    value: &KeyValue,
) -> Result<(), KeyEncodeError> {
    match type_oid {
        type_oid::BOOL => {
            let KeyValue::Bool(b) = value else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            push_component(buf, b'B', &[u8::from(*b)])
        }
        type_oid::CHAR => {
            let KeyValue::Char(c) = value else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            push_component(buf, b'C', &[*c])
        }
        type_oid::INT2 => {
            let Some(v) = key_value_as_i64(value) else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            if i16::try_from(v).is_err() {
                return Err(KeyEncodeError::OutOfRange {
                    expected_oid: type_oid,
                });
            }
            push_component(buf, b'I', &v.to_be_bytes())
        }
        type_oid::INT4 => {
            let Some(v) = key_value_as_i64(value) else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            if i32::try_from(v).is_err() {
                return Err(KeyEncodeError::OutOfRange {
                    expected_oid: type_oid,
                });
            }
            push_component(buf, b'I', &v.to_be_bytes())
        }
        type_oid::INT8 => {
            let Some(v) = key_value_as_i64(value) else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            push_component(buf, b'I', &v.to_be_bytes())
        }
        type_oid::OID => {
            let KeyValue::Oid(v) = value else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            push_component(buf, b'O', &v.to_be_bytes())
        }
        type_oid::DATE => {
            let KeyValue::Date(d) = value else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            push_component(buf, b'D', &d.to_be_bytes())
        }
        type_oid::TIMESTAMP => {
            let KeyValue::Timestamp(ts) = value else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            push_component(buf, b'T', &ts.to_be_bytes())
        }
        type_oid::TIMESTAMPTZ => {
            let KeyValue::Timestamptz(ts) = value else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            push_component(buf, b'Z', &ts.to_be_bytes())
        }
        type_oid::TEXT | type_oid::VARCHAR | type_oid::NAME => {
            let text = match value {
                KeyValue::Text(s) | KeyValue::Varchar(s) | KeyValue::Name(s) => s.as_bytes(),
                _ => {
                    return Err(KeyEncodeError::TypeMismatch {
                        expected_oid: type_oid,
                    });
                }
            };
            push_component(buf, b'S', text)
        }
        type_oid::BPCHAR => {
            let text = match value {
                KeyValue::Bpchar(s) | KeyValue::Text(s) | KeyValue::Varchar(s) => {
                    normalize_bpchar(s)
                }
                _ => {
                    return Err(KeyEncodeError::TypeMismatch {
                        expected_oid: type_oid,
                    });
                }
            };
            push_component(buf, b'P', text)
        }
        type_oid::UUID => {
            let KeyValue::Uuid(bytes) = value else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            push_component(buf, b'U', bytes)
        }
        type_oid::NUMERIC => {
            let normalized = match value {
                KeyValue::Numeric(s) | KeyValue::Text(s) => normalize_numeric(s)?,
                KeyValue::Int2(v) => normalize_numeric(&v.to_string())?,
                KeyValue::Int4(v) => normalize_numeric(&v.to_string())?,
                KeyValue::Int8(v) => normalize_numeric(&v.to_string())?,
                _ => {
                    return Err(KeyEncodeError::TypeMismatch {
                        expected_oid: type_oid,
                    });
                }
            };
            push_component(buf, b'N', &normalized)
        }
        type_oid::FLOAT4 => {
            let normalized_f64 = match value {
                KeyValue::Float4(f) => normalize_float8(f64::from(*f)),
                KeyValue::Float8(d) => {
                    if !f64_exact_in_f32(*d) {
                        return Err(KeyEncodeError::OutOfRange {
                            expected_oid: type_oid,
                        });
                    }
                    normalize_float8(*d)
                }
                _ => {
                    return Err(KeyEncodeError::TypeMismatch {
                        expected_oid: type_oid,
                    });
                }
            };
            push_component(buf, b'F', &normalized_f64.to_be_bytes())
        }
        type_oid::FLOAT8 => {
            let bits = match value {
                KeyValue::Float8(d) => normalize_float8(*d),
                KeyValue::Float4(f) => normalize_float8(f64::from(*f)),
                _ => {
                    return Err(KeyEncodeError::TypeMismatch {
                        expected_oid: type_oid,
                    });
                }
            };
            push_component(buf, b'F', &bits.to_be_bytes())
        }
        type_oid::BYTEA => {
            let KeyValue::Bytea(b) = value else {
                return Err(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                });
            };
            push_component(buf, b'Y', b)
        }
        _ => Err(KeyEncodeError::TypeMismatch {
            expected_oid: type_oid,
        }),
    }
}

/// Encodes a row primary key into its 64-bit directory [`Pos`] under `key_map` (`AC-T1.14.2`).
///
/// - `Ordered`: exact order-preserving sign-bit-flipped `u64` (zero-extended `u32` for `Oid`),
///   returning [`KeyEncodeError::OutOfRange`] for out-of-domain cross-type values (e.g.,
///   `2147483648::int8` against an `int4` PK).
/// - `Hashed`: length-prefixed PG-equality-normalized bytes hashed with [`position_of`],
///   guaranteeing **`a =_pg b => pos(a) == pos(b)`**.
pub fn encode_key_pos(key_map: &KeyMap, values: &[KeyValue]) -> Result<Pos, KeyEncodeError> {
    match key_map {
        KeyMap::Local => Err(KeyEncodeError::UnsupportedLocal),
        KeyMap::Ordered { ty, .. } => {
            let [val] = values else {
                return Err(KeyEncodeError::ArityMismatch {
                    expected: 1,
                    got: values.len(),
                });
            };
            match ty {
                KeyType::Int2 => {
                    let Some(v) = key_value_as_i64(val) else {
                        return Err(KeyEncodeError::TypeMismatch {
                            expected_oid: type_oid::INT2,
                        });
                    };
                    let narrow = i16::try_from(v).map_err(|_| KeyEncodeError::OutOfRange {
                        expected_oid: type_oid::INT2,
                    })?;
                    Ok(signed_to_pos(i64::from(narrow)))
                }
                KeyType::Int4 => {
                    let Some(v) = key_value_as_i64(val) else {
                        return Err(KeyEncodeError::TypeMismatch {
                            expected_oid: type_oid::INT4,
                        });
                    };
                    let narrow = i32::try_from(v).map_err(|_| KeyEncodeError::OutOfRange {
                        expected_oid: type_oid::INT4,
                    })?;
                    Ok(signed_to_pos(i64::from(narrow)))
                }
                KeyType::Int8 => {
                    let Some(v) = key_value_as_i64(val) else {
                        return Err(KeyEncodeError::TypeMismatch {
                            expected_oid: type_oid::INT8,
                        });
                    };
                    Ok(signed_to_pos(v))
                }
                KeyType::Oid => {
                    let KeyValue::Oid(v) = val else {
                        return Err(KeyEncodeError::TypeMismatch {
                            expected_oid: type_oid::OID,
                        });
                    };
                    Ok(oid_to_pos(*v))
                }
                KeyType::Date => {
                    let KeyValue::Date(d) = val else {
                        return Err(KeyEncodeError::TypeMismatch {
                            expected_oid: type_oid::DATE,
                        });
                    };
                    Ok(signed_to_pos(i64::from(*d)))
                }
                KeyType::Timestamp => {
                    let KeyValue::Timestamp(ts) = val else {
                        return Err(KeyEncodeError::TypeMismatch {
                            expected_oid: type_oid::TIMESTAMP,
                        });
                    };
                    Ok(signed_to_pos(*ts))
                }
                KeyType::Timestamptz => {
                    let KeyValue::Timestamptz(ts) = val else {
                        return Err(KeyEncodeError::TypeMismatch {
                            expected_oid: type_oid::TIMESTAMPTZ,
                        });
                    };
                    Ok(signed_to_pos(*ts))
                }
            }
        }
        KeyMap::Hashed { columns } => {
            if values.len() != columns.len() {
                return Err(KeyEncodeError::ArityMismatch {
                    expected: columns.len(),
                    got: values.len(),
                });
            }
            let mut buf = Vec::with_capacity(columns.len().saturating_mul(16));
            for (col, val) in columns.iter().zip(values.iter()) {
                append_hashed_component(&mut buf, col.type_oid, val)?;
            }
            Ok(position_of(&buf))
        }
    }
}

/// Parses a PostgreSQL wire text representation of a non-NULL column cell into a typed
/// [`KeyValue`] for global `UNIQUE` index normalization and multi-range key routing (`W49-5b`).
pub fn key_value_from_pg_text(type_oid: u32, text: &str) -> Result<KeyValue, KeyEncodeError> {
    match type_oid {
        type_oid::BOOL => match text {
            "t" | "true" | "TRUE" | "1" | "y" | "yes" | "on" => Ok(KeyValue::Bool(true)),
            "f" | "false" | "FALSE" | "0" | "n" | "no" | "off" => Ok(KeyValue::Bool(false)),
            _ => Err(KeyEncodeError::TypeMismatch {
                expected_oid: type_oid,
            }),
        },
        type_oid::CHAR => Ok(KeyValue::Char(
            text.as_bytes().first().copied().unwrap_or(0),
        )),
        type_oid::INT2 => {
            let v = text
                .trim()
                .parse::<i16>()
                .map_err(|_| KeyEncodeError::OutOfRange {
                    expected_oid: type_oid,
                })?;
            Ok(KeyValue::Int2(v))
        }
        type_oid::INT4 => {
            let v = text
                .trim()
                .parse::<i32>()
                .map_err(|_| KeyEncodeError::OutOfRange {
                    expected_oid: type_oid,
                })?;
            Ok(KeyValue::Int4(v))
        }
        type_oid::INT8 => {
            let v = text
                .trim()
                .parse::<i64>()
                .map_err(|_| KeyEncodeError::OutOfRange {
                    expected_oid: type_oid,
                })?;
            Ok(KeyValue::Int8(v))
        }
        type_oid::OID => {
            let v = text
                .trim()
                .parse::<u32>()
                .map_err(|_| KeyEncodeError::OutOfRange {
                    expected_oid: type_oid,
                })?;
            Ok(KeyValue::Oid(v))
        }
        type_oid::FLOAT4 => {
            let v = text
                .trim()
                .parse::<f32>()
                .map_err(|_| KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                })?;
            Ok(KeyValue::Float4(v))
        }
        type_oid::FLOAT8 => {
            let v = text
                .trim()
                .parse::<f64>()
                .map_err(|_| KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                })?;
            Ok(KeyValue::Float8(v))
        }
        type_oid::NUMERIC => {
            let _ = normalize_numeric(text)?;
            Ok(KeyValue::Numeric(text.to_owned()))
        }
        type_oid::UUID => Ok(KeyValue::Uuid(parse_uuid_str(text)?)),
        type_oid::BPCHAR => Ok(KeyValue::Bpchar(text.to_owned())),
        type_oid::VARCHAR => Ok(KeyValue::Varchar(text.to_owned())),
        type_oid::NAME => Ok(KeyValue::Name(text.to_owned())),
        type_oid::BYTEA => {
            if let Some(hex_str) = text
                .strip_prefix("\\x")
                .or_else(|| text.strip_prefix("\\X"))
            {
                let bytes = hex_decode(hex_str).ok_or(KeyEncodeError::TypeMismatch {
                    expected_oid: type_oid,
                })?;
                Ok(KeyValue::Bytea(bytes))
            } else {
                Ok(KeyValue::Bytea(text.as_bytes().to_vec()))
            }
        }
        type_oid::DATE => {
            if let Ok(days) = text.trim().parse::<i32>() {
                Ok(KeyValue::Date(days))
            } else {
                Ok(KeyValue::Text(text.to_owned()))
            }
        }
        type_oid::TIMESTAMP => {
            if let Ok(us) = text.trim().parse::<i64>() {
                Ok(KeyValue::Timestamp(us))
            } else {
                Ok(KeyValue::Text(text.to_owned()))
            }
        }
        type_oid::TIMESTAMPTZ => {
            if let Ok(us) = text.trim().parse::<i64>() {
                Ok(KeyValue::Timestamptz(us))
            } else {
                Ok(KeyValue::Text(text.to_owned()))
            }
        }
        _ => Ok(KeyValue::Text(text.to_owned())),
    }
}

/// Encodes a non-PK `UNIQUE` secondary index key under PostgreSQL 19 btree-equality normalization
/// (`W49-5b`, `AC-T1.14.5`).
///
/// - When `nulls_not_distinct == false` (PostgreSQL default `NULLS DISTINCT`), any `None` (`NULL`)
///   component yields `Ok(None)`, meaning the row never conflicts with any other row.
/// - When `nulls_not_distinct == true`, `NULL` components are tagged with `0x00` and non-`NULL`
///   components with `0x01` followed by their canonical PG19 btree-normalized bytes so duplicate
///   `NULL`s (full or partial composite keys) deterministically produce identical bytes.
pub fn encode_unique_key(
    columns: &[(u32, Option<&KeyValue>)],
    nulls_not_distinct: bool,
) -> Result<Option<Vec<u8>>, KeyEncodeError> {
    if !nulls_not_distinct && columns.iter().any(|(_, val)| val.is_none()) {
        return Ok(None);
    }
    let mut buf = Vec::with_capacity(columns.len().saturating_mul(16));
    for &(oid, val) in columns {
        match val {
            None => buf.push(0x00u8),
            Some(v) => {
                buf.push(0x01u8);
                match (oid, v) {
                    (
                        type_oid::DATE | type_oid::TIMESTAMP | type_oid::TIMESTAMPTZ,
                        KeyValue::Text(s),
                    ) => {
                        push_component(&mut buf, b'S', s.as_bytes())?;
                    }
                    _ => append_hashed_component(&mut buf, oid, v)?,
                }
            }
        }
    }
    Ok(Some(buf))
}

/// Lowercase hexadecimal encoding without external crate dependency (`W49-5b`).
#[must_use]
pub fn hex_encode_lower(bytes: &[u8]) -> String {
    const HEX: &[u8; 16] = b"0123456789abcdef";
    let mut out = String::with_capacity(bytes.len().saturating_mul(2));
    for &b in bytes {
        let hi = usize::from(b >> 4);
        let lo = usize::from(b & 0x0f);
        if let (Some(&h), Some(&l)) = (HEX.get(hi), HEX.get(lo)) {
            out.push(char::from(h));
            out.push(char::from(l));
        }
    }
    out
}

/// Decodes a hexadecimal string into raw bytes, returning `None` on odd length or invalid digits.
#[must_use]
pub fn hex_decode(input: &str) -> Option<Vec<u8>> {
    let raw = input.as_bytes();
    if !raw.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(raw.len().checked_div(2)?);
    let mut i = 0usize;
    while let (Some(&hi), Some(&lo)) = (raw.get(i), raw.get(i.saturating_add(1))) {
        let h = match hi {
            b'0'..=b'9' => hi.wrapping_sub(b'0'),
            b'a'..=b'f' => hi.wrapping_sub(b'a').wrapping_add(10),
            b'A'..=b'F' => hi.wrapping_sub(b'A').wrapping_add(10),
            _ => return None,
        };
        let l = match lo {
            b'0'..=b'9' => lo.wrapping_sub(b'0'),
            b'a'..=b'f' => lo.wrapping_sub(b'a').wrapping_add(10),
            b'A'..=b'F' => lo.wrapping_sub(b'A').wrapping_add(10),
            _ => return None,
        };
        out.push(h.wrapping_shl(4) | l);
        i = i.saturating_add(2);
    }
    Some(out)
}

/// Canonical index registry key `"{table_name}:{index_name}"` stored in `__amphora_pg_unique_keys`.
#[must_use]
pub fn unique_index_key(table_name: &str, index_name: &str) -> String {
    format!("{table_name}:{index_name}")
}

/// Deterministic 64-bit index identifier for hashing `(index_id, normalized_key)` to a range group.
#[must_use]
pub fn unique_index_id(table_name: &str, index_name: &str) -> u64 {
    position_of(unique_index_key(table_name, index_name).as_bytes())
}

/// Deterministic `INTEGER PRIMARY KEY` rowid slot for `(index_key, ukey_hex)` inside
/// `__amphora_pg_unique_keys` so identical unique keys always collide on the exact same B-tree
/// key during concurrent `StageIntent` while distinct keys stay conflict-free.
#[must_use]
pub fn unique_key_slot(index_key: &str, ukey_hex: &str) -> i64 {
    let mut buf = Vec::with_capacity(
        index_key
            .len()
            .saturating_add(ukey_hex.len())
            .saturating_add(1),
    );
    buf.extend_from_slice(index_key.as_bytes());
    buf.push(0);
    buf.extend_from_slice(ukey_hex.as_bytes());
    let pos = position_of(&buf);
    i64::from_le_bytes(pos.to_le_bytes())
}

/// Deterministically maps `(index_id, normalized_key)` into `groups` (which must be sorted and
/// deduplicated, e.g., `table_ranges.active_span_groups()`), spreading keys uniformly across all
/// active range groups of both `Ordered` and `Hashed` split tables.
#[must_use]
pub fn unique_key_owner_group_from_groups(
    groups: &[GroupId],
    index_id: u64,
    normalized_key: &[u8],
) -> Option<GroupId> {
    if groups.is_empty() {
        return None;
    }
    let mut buf = Vec::with_capacity(8usize.saturating_add(normalized_key.len()));
    buf.extend_from_slice(&index_id.to_be_bytes());
    buf.extend_from_slice(normalized_key);
    let pos = position_of(&buf);
    let count = u64::try_from(groups.len()).ok()?;
    let idx = usize::try_from(pos.checked_rem(count)?).ok()?;
    groups.get(idx).copied()
}

/// Deterministically maps `(index_id, normalized_key)` to its owning active range group for
/// `table_ranges`.
#[must_use]
pub fn unique_key_owner_group(
    table_ranges: &TableRanges,
    index_id: u64,
    normalized_key: &[u8],
) -> Option<GroupId> {
    let groups: Vec<GroupId> = table_ranges.active_span_groups().into_iter().collect();
    unique_key_owner_group_from_groups(&groups, index_id, normalized_key)
}

/// Btree comparison operator in the key's operator family.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CmpOp {
    Eq,
    Lt,
    Le,
    Gt,
    Ge,
}

impl CmpOp {
    #[must_use]
    fn flip(self) -> Self {
        match self {
            Self::Eq => Self::Eq,
            Self::Lt => Self::Gt,
            Self::Le => Self::Ge,
            Self::Gt => Self::Lt,
            Self::Ge => Self::Le,
        }
    }
}

/// Evaluable key expression extracted at `Prepare`/analysis time (never caching session-TZ
/// dependent conversions).
#[derive(Debug, Clone, PartialEq)]
pub enum KeyExpr {
    /// Constant literal value (`None` = SQL `NULL`).
    Const(Option<KeyValue>),
    /// 0-based Bind parameter index and expected PostgreSQL `type_oid`.
    Param { index: usize, type_oid: u32 },
}

/// Single-column predicate extracted from a `WHERE` conjunction.
#[derive(Debug, Clone, PartialEq)]
pub enum ColPredicate {
    Cmp {
        attnum: u16,
        op: CmpOp,
        rhs: KeyExpr,
    },
    InList {
        attnum: u16,
        values: Vec<KeyExpr>,
    },
    InParamArray {
        attnum: u16,
        param_index: usize,
        elem_type_oid: u32,
    },
}

/// Pre-extracted routing plan for a single target user table (`AC-T1.14.2`).
#[derive(Debug, Clone, PartialEq)]
pub struct TableTargetPlan {
    pub table_oid: u32,
    pub key_map: KeyMap,
    pub command: Command,
    pub kind: TablePlanKind,
}

/// Statement-shape routing metadata for a single target table.
#[derive(Debug, Clone, PartialEq)]
pub enum TablePlanKind {
    LocalInsert,
    LocalScan,
    /// `INSERT INTO t ... VALUES (...)`: each row's PK expressions in exact `KeyMap` order.
    KeyedInsert {
        rows: Vec<Vec<KeyExpr>>,
    },
    /// `SELECT` / `UPDATE` (non-PK) / `DELETE`: DNF branches of key predicates (`None` means
    /// unconstrained `FullScan`; `Some(vec![])` means provably `Empty`).
    KeyedPredicate {
        branches: Option<Vec<Vec<ColPredicate>>>,
    },
    Unsupported {
        reason: &'static str,
    },
}

/// Statement routing plan attached to a `Prepared` statement / `Portal` (`AC-T1.14.2`).
#[derive(Debug, Clone, PartialEq)]
pub enum RangePlan {
    /// Statement touches no user tables (e.g., `SELECT 1`, `pg_catalog` queries).
    NoUserTables,
    /// Statement targets one user table.
    SingleTable(TableTargetPlan),
    /// Statement references multiple user tables (joins / subqueries).
    MultiTable { tables: Vec<(u32, KeyMap)> },
    /// Statement shape is unsupported on a split table.
    Unsupported { reason: &'static str },
}

impl RangePlan {
    /// Returns the single target table OID when this plan targets one user table.
    #[must_use]
    pub fn table_oid(&self) -> Option<u32> {
        match self {
            Self::SingleTable(plan) => Some(plan.table_oid),
            Self::NoUserTables | Self::MultiTable { .. } | Self::Unsupported { .. } => None,
        }
    }

    /// Whether this statement targets a `KeyMap::Local` table.
    #[must_use]
    pub fn targets_local_table(&self) -> bool {
        match self {
            Self::SingleTable(plan) => matches!(plan.key_map, KeyMap::Local),
            Self::MultiTable { tables } => tables.iter().any(|(_, km)| matches!(km, KeyMap::Local)),
            Self::NoUserTables | Self::Unsupported { .. } => false,
        }
    }
}

/// Pure routing decision returned by [`route_statement`] (`AC-T1.14.2`, `no-implicit-states`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RouteDecision {
    /// Unsplit fast path (`ranges.is_empty() && local_holders.is_empty()`): `0` allocs, `0` locks.
    Home(GroupId),
    /// Statement targets exactly one physical group (single-group fast path, zero 2PC).
    SingleGroup {
        group: GroupId,
        table_oid: Option<u32>,
        epoch: Option<TableRangeEpoch>,
    },
    /// Statement targets a known set of distinct groups (`IN`/`ANY`, multi-row `INSERT`, `Local`
    /// multi-group scan including `local_holders`).
    MultiGroup { groups: Vec<GroupId> },
    /// Statement scans a bounded contiguous key-space span across the ordered groups.
    SpanScan {
        table_oid: u32,
        span: Span,
        groups: Vec<GroupId>,
        epoch: TableRangeEpoch,
    },
    /// Unconstrained scan across all ranges of the split table (or safe fallback for non-btree
    /// operators, incompatible casts, session-TZ conversions, or full-domain predicates like
    /// `int4 < 2147483648::int8`).
    FullScan { groups: Vec<GroupId> },
    /// Predicate is provably unsatisfiable (`int4 = 2147483648::int8`, contradictory bounds,
    /// `col = NULL`, empty `IN ()`).
    Empty,
    /// Statement shape is unsupported on a split table (`0A000`, e.g. defaulted/serial/`nextval`
    /// PK `INSERT` or PK-modifying `UPDATE`).
    UnsupportedSplit { reason: &'static str },
}

impl RouteDecision {
    /// Returns `true` when this decision can execute strictly locally on `home` without remote
    /// execution or cross-group coordination.
    #[must_use]
    pub fn is_local_to(&self, home: GroupId) -> bool {
        match self {
            Self::Home(g) => *g == home,
            Self::SingleGroup { group, .. } => *group == home,
            Self::MultiGroup { groups }
            | Self::SpanScan { groups, .. }
            | Self::FullScan { groups } => groups.iter().all(|&g| g == home),
            Self::Empty => true,
            Self::UnsupportedSplit { .. } => false,
        }
    }
}

/// Pure sans-IO statement key extractor (`CLAUDE.md §9`, `§11`, `AC-T1.14.2`).
pub struct StatementKeyExtractor;

impl StatementKeyExtractor {
    /// Extracts a reusable [`RangePlan`] from an analyzed [`Query`] and [`Relations`] metadata.
    ///
    /// Strictly iterative (zero runtime recursion) and never caches session-TZ conversions.
    #[must_use]
    pub fn extract(query: &Query, relations: &dyn Relations) -> RangePlan {
        let user_tables: Vec<(usize, u32)> = query
            .tables
            .iter()
            .enumerate()
            .filter_map(|(idx, table)| {
                if table.oid >= FIRST_NORMAL_OBJECT_ID {
                    Some((idx, table.oid))
                } else {
                    None
                }
            })
            .collect();

        if user_tables.is_empty() {
            return RangePlan::NoUserTables;
        }

        if query.command == Command::Select && user_tables.len() > 1 {
            let mut tables = Vec::with_capacity(user_tables.len());
            for &(_, oid) in &user_tables {
                let km = match derive_table_key_map(relations, oid) {
                    Ok(km) => km,
                    Err(_) => {
                        return RangePlan::Unsupported {
                            reason: "unsupported primary key type on split table",
                        };
                    }
                };
                tables.push((oid, km));
            }
            return RangePlan::MultiTable { tables };
        }

        let Some(&(target_rt_idx, table_oid)) = user_tables.first() else {
            return RangePlan::NoUserTables;
        };
        let key_map = match derive_table_key_map(relations, table_oid) {
            Ok(km) => km,
            Err(_) => {
                return RangePlan::Unsupported {
                    reason: "unsupported primary key type on split table",
                };
            }
        };

        let kind = match query.command {
            Command::Insert => extract_insert_plan(query, &key_map),
            Command::Update => extract_update_plan(query, target_rt_idx, &key_map),
            Command::Delete | Command::Select => {
                extract_predicate_plan(query, target_rt_idx, &key_map)
            }
        };

        RangePlan::SingleTable(TableTargetPlan {
            table_oid,
            key_map,
            command: query.command,
            kind,
        })
    }

    /// Builds a single-row [`RangePlan`] for a pre-materialized `FusedInsert` (`portal.rs`), where
    /// the row's stored values correspond to `insert_attnums` in order.
    #[must_use]
    pub fn extract_fused_insert(
        table_oid: u32,
        relations: &dyn Relations,
        insert_attnums: &[u16],
    ) -> RangePlan {
        let key_map = match derive_table_key_map(relations, table_oid) {
            Ok(km) => km,
            Err(_) => {
                return RangePlan::Unsupported {
                    reason: "unsupported primary key type on split table",
                };
            }
        };
        let kind = match &key_map {
            KeyMap::Local => TablePlanKind::LocalInsert,
            KeyMap::Ordered { column, ty } => {
                let Some(pos) = insert_attnums.iter().position(|&a| a == *column) else {
                    return RangePlan::SingleTable(TableTargetPlan {
                        table_oid,
                        key_map,
                        command: Command::Insert,
                        kind: TablePlanKind::Unsupported {
                            reason: "INSERT omitting primary key column on split table",
                        },
                    });
                };
                TablePlanKind::KeyedInsert {
                    rows: vec![vec![KeyExpr::Param {
                        index: pos,
                        type_oid: key_type_oid(*ty),
                    }]],
                }
            }
            KeyMap::Hashed { columns } => {
                let mut row_exprs = Vec::with_capacity(columns.len());
                for col in columns {
                    let Some(pos) = insert_attnums.iter().position(|&a| a == col.attnum) else {
                        return RangePlan::SingleTable(TableTargetPlan {
                            table_oid,
                            key_map,
                            command: Command::Insert,
                            kind: TablePlanKind::Unsupported {
                                reason: "INSERT omitting primary key column on split table",
                            },
                        });
                    };
                    row_exprs.push(KeyExpr::Param {
                        index: pos,
                        type_oid: col.type_oid,
                    });
                }
                TablePlanKind::KeyedInsert {
                    rows: vec![row_exprs],
                }
            }
        };
        RangePlan::SingleTable(TableTargetPlan {
            table_oid,
            key_map,
            command: Command::Insert,
            kind,
        })
    }
}

fn key_type_oid(ty: KeyType) -> u32 {
    match ty {
        KeyType::Int2 => type_oid::INT2,
        KeyType::Int4 => type_oid::INT4,
        KeyType::Int8 => type_oid::INT8,
        KeyType::Oid => type_oid::OID,
        KeyType::Date => type_oid::DATE,
        KeyType::Timestamp => type_oid::TIMESTAMP,
        KeyType::Timestamptz => type_oid::TIMESTAMPTZ,
    }
}

fn derive_table_key_map(relations: &dyn Relations, table_oid: u32) -> Result<KeyMap, KeyMapError> {
    let pk_attnums = relations.primary_key(table_oid);
    if pk_attnums.is_empty() {
        return Ok(KeyMap::Local);
    }
    let columns = relations.columns(table_oid);
    let mut pk_cols = Vec::with_capacity(pk_attnums.len());
    for attnum in pk_attnums {
        let Some(idx) = attnum.checked_sub(1) else {
            return Err(KeyMapError::InvalidColumn { attnum: 0 });
        };
        let Some(col) = columns.get(idx) else {
            return Err(KeyMapError::InvalidColumn {
                attnum: u16::try_from(attnum).unwrap_or(0),
            });
        };
        let att_u16 =
            u16::try_from(attnum).map_err(|_| KeyMapError::InvalidColumn { attnum: 0 })?;
        pk_cols.push((att_u16, col.type_oid));
    }
    KeyMap::derive_for_pk(&pk_cols)
}

fn pk_columns_of(key_map: &KeyMap) -> Vec<(u16, u32)> {
    match key_map {
        KeyMap::Local => Vec::new(),
        KeyMap::Ordered { column, ty } => vec![(*column, key_type_oid(*ty))],
        KeyMap::Hashed { columns } => columns.iter().map(|c| (c.attnum, c.type_oid)).collect(),
    }
}

fn extract_insert_plan(query: &Query, key_map: &KeyMap) -> TablePlanKind {
    if matches!(key_map, KeyMap::Local) {
        return if query.from.is_some() {
            TablePlanKind::Unsupported {
                reason: "INSERT ... SELECT on split database",
            }
        } else {
            TablePlanKind::LocalInsert
        };
    }
    if query.from.is_some() {
        return TablePlanKind::Unsupported {
            reason: "INSERT ... SELECT on split table",
        };
    }
    let pk_cols = pk_columns_of(key_map);
    let row_width = query.targets.iter().take_while(|t| !t.junk).count();
    if row_width == 0 || !query.targets.len().is_multiple_of(row_width) {
        return TablePlanKind::Unsupported {
            reason: "INSERT omitting primary key column (default/serial) on split table",
        };
    }
    let row_count = query.targets.len().checked_div(row_width).unwrap_or(0);
    let mut rows = Vec::with_capacity(row_count);
    for row_idx in 0..row_count {
        let start = row_idx.saturating_mul(row_width);
        let end = start.saturating_add(row_width);
        let Some(slice) = query.targets.get(start..end) else {
            return TablePlanKind::Unsupported {
                reason: "malformed multi-row INSERT target list",
            };
        };
        let mut pk_exprs = Vec::with_capacity(pk_cols.len());
        for &(pk_attnum, pk_oid) in &pk_cols {
            let Some(target) = slice.iter().find(|t| t.attnum == usize::from(pk_attnum)) else {
                return TablePlanKind::Unsupported {
                    reason: "INSERT omitting primary key column (default/serial) on split table",
                };
            };
            let Some(key_expr) = extract_key_expr(query, target.expr, pk_oid) else {
                return TablePlanKind::Unsupported {
                    reason: "INSERT with dynamic or sequence-generated primary key on split table",
                };
            };
            pk_exprs.push(key_expr);
        }
        rows.push(pk_exprs);
    }
    TablePlanKind::KeyedInsert { rows }
}

fn extract_update_plan(query: &Query, rt_idx: usize, key_map: &KeyMap) -> TablePlanKind {
    if matches!(key_map, KeyMap::Local) {
        return TablePlanKind::LocalScan;
    }
    let pk_cols = pk_columns_of(key_map);
    for target in &query.targets {
        if pk_cols
            .iter()
            .any(|&(attnum, _)| usize::from(attnum) == target.attnum)
        {
            return TablePlanKind::Unsupported {
                reason: "UPDATE modifying primary key column on split table",
            };
        }
    }
    extract_predicate_plan(query, rt_idx, key_map)
}

fn extract_predicate_plan(query: &Query, rt_idx: usize, key_map: &KeyMap) -> TablePlanKind {
    if matches!(key_map, KeyMap::Local) {
        return TablePlanKind::LocalScan;
    }
    let Some(filter) = query.filter else {
        return TablePlanKind::KeyedPredicate { branches: None };
    };
    let pk_cols = pk_columns_of(key_map);
    let branches = extract_dnf_predicates(query, rt_idx, &pk_cols, filter);
    TablePlanKind::KeyedPredicate { branches }
}

/// Iteratively normalizes `filter` into a bounded list of conjunction branches (`OR` of `AND`s)
/// over primary-key columns (`CLAUDE.md §11`). Returns `None` when the predicate cannot prune
/// ranges (safe `FullScan` fallback).
fn extract_dnf_predicates(
    query: &Query,
    rt_idx: usize,
    pk_cols: &[(u16, u32)],
    root: ExprId,
) -> Option<Vec<Vec<ColPredicate>>> {
    let mut branches: Vec<Vec<ColPredicate>> = vec![Vec::new()];
    let mut stack: Vec<ExprId> = vec![root];
    let mut steps = 0usize;
    let step_limit = query.exprs.iter().count().saturating_mul(2).max(16);

    while let Some(expr_id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > step_limit {
            return None;
        }
        let Ok(expr) = query.exprs.get(expr_id) else {
            return None;
        };
        match &expr.kind {
            ExprKind::Bool {
                op: BoolOp::And,
                args,
            } => {
                for &arg in args.iter().rev() {
                    stack.push(arg);
                }
            }
            ExprKind::Bool {
                op: BoolOp::Or,
                args,
            } => {
                let mut disjunct_branches: Vec<Vec<ColPredicate>> = Vec::new();
                for &arg in args {
                    let sub = extract_conjunction_only(query, rt_idx, pk_cols, arg)?;
                    if sub.is_empty() {
                        // One OR disjunct is unconstrained on PK -> whole OR is unconstrained.
                        return None;
                    }
                    disjunct_branches.push(sub);
                    if disjunct_branches.len() > MAX_DNF_BRANCHES {
                        return None;
                    }
                }
                let mut next = Vec::with_capacity(
                    branches
                        .len()
                        .saturating_mul(disjunct_branches.len())
                        .min(MAX_DNF_BRANCHES),
                );
                for existing in &branches {
                    for add in &disjunct_branches {
                        if next.len() >= MAX_DNF_BRANCHES {
                            return None;
                        }
                        let mut combined = existing.clone();
                        combined.extend(add.iter().cloned());
                        next.push(combined);
                    }
                }
                branches = next;
            }
            _ => {
                if let Some(pred) = extract_atomic_predicate(query, rt_idx, pk_cols, expr_id) {
                    for branch in &mut branches {
                        branch.push(pred.clone());
                    }
                }
            }
        }
    }
    if branches.iter().all(Vec::is_empty) {
        None
    } else {
        Some(branches)
    }
}

/// Iteratively collects PK predicates from an `AND`-only disjunct (returns `None` on nested `OR`
/// or non-prunable constructs so the caller falls back safely to `FullScan`).
fn extract_conjunction_only(
    query: &Query,
    rt_idx: usize,
    pk_cols: &[(u16, u32)],
    root: ExprId,
) -> Option<Vec<ColPredicate>> {
    let mut out = Vec::new();
    let mut stack = vec![root];
    let mut steps = 0usize;
    let step_limit = query.exprs.iter().count().saturating_mul(2).max(16);
    while let Some(expr_id) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > step_limit {
            return None;
        }
        let expr = query.exprs.get(expr_id).ok()?;
        match &expr.kind {
            ExprKind::Bool {
                op: BoolOp::And,
                args,
            } => {
                for &arg in args.iter().rev() {
                    stack.push(arg);
                }
            }
            ExprKind::Bool { op: BoolOp::Or, .. } => return None,
            _ => {
                if let Some(pred) = extract_atomic_predicate(query, rt_idx, pk_cols, expr_id) {
                    out.push(pred);
                }
            }
        }
    }
    Some(out)
}

fn extract_atomic_predicate(
    query: &Query,
    rt_idx: usize,
    pk_cols: &[(u16, u32)],
    expr_id: ExprId,
) -> Option<ColPredicate> {
    let expr = query.exprs.get(expr_id).ok()?;
    match &expr.kind {
        ExprKind::Op { function, args, .. } => {
            let &[left, right] = args.as_slice() else {
                return None;
            };
            if let Some((attnum, col_oid)) = extract_pk_var(query, rt_idx, pk_cols, left) {
                let (op, rhs_oid) = classify_btree_op(col_oid, function, true)?;
                let rhs = extract_key_expr(query, right, rhs_oid)?;
                return Some(ColPredicate::Cmp { attnum, op, rhs });
            }
            if let Some((attnum, col_oid)) = extract_pk_var(query, rt_idx, pk_cols, right) {
                let (op, rhs_oid) = classify_btree_op(col_oid, function, false)?;
                let rhs = extract_key_expr(query, left, rhs_oid)?;
                return Some(ColPredicate::Cmp { attnum, op, rhs });
            }
            None
        }
        ExprKind::ScalarArrayOp {
            function,
            use_or: true,
            left,
            right,
            ..
        } => {
            let (attnum, col_oid) = extract_pk_var(query, rt_idx, pk_cols, *left)?;
            let (op, elem_oid) = classify_btree_op(col_oid, function, true)?;
            if op != CmpOp::Eq {
                return None;
            }
            let mut cur_rhs = *right;
            let mut unwrap_steps = 0usize;
            let unwrap_limit = query.exprs.iter().count().max(8);
            while let Ok(node) = query.exprs.get(cur_rhs) {
                unwrap_steps = unwrap_steps.saturating_add(1);
                if unwrap_steps > unwrap_limit {
                    return None;
                }
                match &node.kind {
                    ExprKind::Relabel { arg, .. } => cur_rhs = *arg,
                    _ => break,
                }
            }
            let rhs = query.exprs.get(cur_rhs).ok()?;
            match &rhs.kind {
                ExprKind::Array { elements } => {
                    let mut values = Vec::with_capacity(elements.len());
                    for &elem in elements {
                        values.push(extract_key_expr(query, elem, elem_oid)?);
                    }
                    Some(ColPredicate::InList { attnum, values })
                }
                ExprKind::Param(n) => {
                    let index = usize::try_from(*n).ok()?.checked_sub(1)?;
                    Some(ColPredicate::InParamArray {
                        attnum,
                        param_index: index,
                        elem_type_oid: elem_oid,
                    })
                }
                ExprKind::Const(None) => Some(ColPredicate::InList {
                    attnum,
                    values: Vec::new(),
                }),
                ExprKind::Const(Some(PgValue::Array(arr))) => {
                    let mut values = Vec::with_capacity(arr.elements.len());
                    for elem in &arr.elements {
                        let kv = match elem {
                            None => None,
                            Some(v) => Some(KeyValue::from_analysis(elem_oid, v)?),
                        };
                        values.push(KeyExpr::Const(kv));
                    }
                    Some(ColPredicate::InList { attnum, values })
                }
                ExprKind::ViaIo { arg, .. } => {
                    let inner = query.exprs.get(*arg).ok()?;
                    if let ExprKind::Const(Some(PgValue::Text(literal))) = &inner.kind {
                        let values = parse_simple_array_literal_keys(literal, elem_oid)?;
                        Some(ColPredicate::InList { attnum, values })
                    } else {
                        None
                    }
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// Parses a simple 1-D PostgreSQL array literal `"{1, 2, 3}"` into [`KeyExpr`]s for `ANY` pruning;
/// returns `None` on quoted/nested/escaped syntax so the router safely falls back to `FullScan`.
fn parse_simple_array_literal_keys(literal: &str, elem_oid: u32) -> Option<Vec<KeyExpr>> {
    let inner = literal.trim().strip_prefix('{')?.strip_suffix('}')?.trim();
    if inner.is_empty() {
        return Some(Vec::new());
    }
    if inner.contains('{') || inner.contains('}') || inner.contains('"') || inner.contains('\\') {
        return None;
    }
    let mut out = Vec::new();
    for item in inner.split(',') {
        let token = item.trim();
        if token.eq_ignore_ascii_case("null") {
            out.push(KeyExpr::Const(None));
            continue;
        }
        let kv = match elem_oid {
            type_oid::INT2 => KeyValue::Int2(token.parse::<i16>().ok()?),
            type_oid::INT4 => KeyValue::Int4(token.parse::<i32>().ok()?),
            type_oid::INT8 => KeyValue::Int8(token.parse::<i64>().ok()?),
            type_oid::OID => KeyValue::Oid(token.parse::<u32>().ok()?),
            type_oid::TEXT => KeyValue::Text(token.to_owned()),
            type_oid::VARCHAR => KeyValue::Varchar(token.to_owned()),
            type_oid::BPCHAR => KeyValue::Bpchar(token.to_owned()),
            type_oid::UUID => KeyValue::Uuid(parse_uuid_str(token).ok()?),
            type_oid::NUMERIC => KeyValue::Numeric(token.to_owned()),
            _ => return None,
        };
        out.push(KeyExpr::Const(Some(kv)));
    }
    Some(out)
}

/// Unwraps ONLY identity/same-opfamily `Relabel` (`VARCHAR <-> TEXT`) or lossless immutable
/// integer widening (`int2 -> int4/int8`, `int4 -> int8`) on a PK `Var`, preserving the column's
/// true `type_oid` so out-of-range cross-type comparisons stay exact.
fn extract_pk_var(
    query: &Query,
    rt_idx: usize,
    pk_cols: &[(u16, u32)],
    start: ExprId,
) -> Option<(u16, u32)> {
    let mut cur = start;
    let mut steps = 0usize;
    let limit = query.exprs.iter().count().max(8);
    loop {
        steps = steps.saturating_add(1);
        if steps > limit {
            return None;
        }
        let expr = query.exprs.get(cur).ok()?;
        match &expr.kind {
            ExprKind::Var { table, attnum } if *table == rt_idx => {
                let att = u16::try_from(*attnum).ok()?;
                return pk_cols.iter().copied().find(|&(a, _)| a == att);
            }
            ExprKind::Relabel { arg, .. } => {
                let inner = query.exprs.get(*arg).ok()?;
                let same_family = inner.type_oid == expr.type_oid
                    || (matches!(inner.type_oid, type_oid::TEXT | type_oid::VARCHAR)
                        && matches!(expr.type_oid, type_oid::TEXT | type_oid::VARCHAR));
                if !same_family {
                    return None;
                }
                cur = *arg;
            }
            ExprKind::Func { function, args, .. } => {
                if function.volatile != b'i' {
                    return None;
                }
                let &[arg] = args.as_slice() else {
                    return None;
                };
                if matches!(function.src, "i2toi4" | "i2toi8" | "i4toi8" | "ftod") {
                    cur = arg;
                } else {
                    return None;
                }
            }
            _ => return None,
        }
    }
}

/// Extracts a pure constant or `Param` key expression (iteratively unwrapping only immutable
/// same-family `Relabel` or lossless integer/bpchar-length/float casts; never folding session-TZ
/// dependent `STABLE` casts or volatile functions like `nextval`).
fn extract_key_expr(query: &Query, start: ExprId, expected_oid: u32) -> Option<KeyExpr> {
    let mut cur = start;
    let mut steps = 0usize;
    let limit = query.exprs.iter().count().max(8);
    loop {
        steps = steps.saturating_add(1);
        if steps > limit {
            return None;
        }
        let expr = query.exprs.get(cur).ok()?;
        match &expr.kind {
            ExprKind::Const(None) => return Some(KeyExpr::Const(None)),
            ExprKind::Const(Some(val)) => {
                let kv = KeyValue::from_analysis(expr.type_oid, val)
                    .or_else(|| KeyValue::from_analysis(expected_oid, val))?;
                return Some(KeyExpr::Const(Some(kv)));
            }
            ExprKind::Param(n) => {
                let index = usize::try_from(*n).ok()?.checked_sub(1)?;
                return Some(KeyExpr::Param {
                    index,
                    type_oid: expr.type_oid,
                });
            }
            ExprKind::Relabel { arg, .. } => {
                let inner = query.exprs.get(*arg).ok()?;
                let same_family = inner.type_oid == expr.type_oid
                    || (matches!(inner.type_oid, type_oid::TEXT | type_oid::VARCHAR)
                        && matches!(expr.type_oid, type_oid::TEXT | type_oid::VARCHAR));
                if !same_family {
                    return None;
                }
                cur = *arg;
            }
            ExprKind::Func { function, args, .. } => {
                if function.volatile != b'i' {
                    return None;
                }
                let &[arg] = args.as_slice() else {
                    return None;
                };
                if matches!(
                    function.src,
                    "i2toi4" | "i2toi8" | "i4toi8" | "ftod" | "int4um" | "int8um"
                ) {
                    if matches!(function.src, "int4um" | "int8um") {
                        let inner = query.exprs.get(arg).ok()?;
                        if let ExprKind::Const(Some(val)) = &inner.kind {
                            return match val {
                                PgValue::Int4(v) => v
                                    .checked_neg()
                                    .map(|n| KeyExpr::Const(Some(KeyValue::Int4(n)))),
                                PgValue::Int8(v) => v
                                    .checked_neg()
                                    .map(|n| KeyExpr::Const(Some(KeyValue::Int8(n)))),
                                _ => None,
                            };
                        }
                        return None;
                    }
                    cur = arg;
                } else {
                    return None;
                }
            }
            _ => return None,
        }
    }
}

/// Validates that `proc` is an immutable PostgreSQL 19 btree equality/ordering operator in the
/// operator family of `col_type_oid`, returning `(effective_op, rhs_type_oid)`.
fn classify_btree_op(col_type_oid: u32, proc: &Proc, col_on_left: bool) -> Option<(CmpOp, u32)> {
    // Reject all STABLE (e.g. session-TZ `timestamptz_eq_timestamp`) and VOLATILE operators.
    if proc.volatile != b'i' || proc.args.len() != 2 {
        return None;
    }
    let (&lhs_oid, &rhs_oid) = (proc.args.first()?, proc.args.get(1)?);
    let other_oid = if col_on_left { rhs_oid } else { lhs_oid };
    let raw_op = match col_type_oid {
        type_oid::INT2 | type_oid::INT4 | type_oid::INT8 => match proc.src {
            "int2eq" | "int4eq" | "int8eq" | "int24eq" | "int42eq" | "int28eq" | "int82eq"
            | "int48eq" | "int84eq" => CmpOp::Eq,
            "int2lt" | "int4lt" | "int8lt" | "int24lt" | "int42lt" | "int28lt" | "int82lt"
            | "int48lt" | "int84lt" => CmpOp::Lt,
            "int2le" | "int4le" | "int8le" | "int24le" | "int42le" | "int28le" | "int82le"
            | "int48le" | "int84le" => CmpOp::Le,
            "int2gt" | "int4gt" | "int8gt" | "int24gt" | "int42gt" | "int28gt" | "int82gt"
            | "int48gt" | "int84gt" => CmpOp::Gt,
            "int2ge" | "int4ge" | "int8ge" | "int24ge" | "int42ge" | "int28ge" | "int82ge"
            | "int48ge" | "int84ge" => CmpOp::Ge,
            _ => return None,
        },
        type_oid::OID => match proc.src {
            "oideq" => CmpOp::Eq,
            "oidlt" => CmpOp::Lt,
            "oidle" => CmpOp::Le,
            "oidgt" => CmpOp::Gt,
            "oidge" => CmpOp::Ge,
            _ => return None,
        },
        type_oid::DATE => match proc.src {
            "date_eq" => CmpOp::Eq,
            "date_lt" => CmpOp::Lt,
            "date_le" => CmpOp::Le,
            "date_gt" => CmpOp::Gt,
            "date_ge" => CmpOp::Ge,
            _ => return None,
        },
        type_oid::TIMESTAMP => {
            if lhs_oid != type_oid::TIMESTAMP || rhs_oid != type_oid::TIMESTAMP {
                return None;
            }
            match proc.src {
                "timestamp_eq" => CmpOp::Eq,
                "timestamp_lt" => CmpOp::Lt,
                "timestamp_le" => CmpOp::Le,
                "timestamp_gt" => CmpOp::Gt,
                "timestamp_ge" => CmpOp::Ge,
                _ => return None,
            }
        }
        type_oid::TIMESTAMPTZ => {
            if lhs_oid != type_oid::TIMESTAMPTZ || rhs_oid != type_oid::TIMESTAMPTZ {
                return None;
            }
            match proc.src {
                "timestamp_eq" => CmpOp::Eq,
                "timestamp_lt" => CmpOp::Lt,
                "timestamp_le" => CmpOp::Le,
                "timestamp_gt" => CmpOp::Gt,
                "timestamp_ge" => CmpOp::Ge,
                _ => return None,
            }
        }
        type_oid::TEXT | type_oid::VARCHAR => match proc.src {
            "texteq" => CmpOp::Eq,
            _ => return None,
        },
        type_oid::BPCHAR => match proc.src {
            "bpchareq" => CmpOp::Eq,
            _ => return None,
        },
        type_oid::NAME => match proc.src {
            "nameeq" => CmpOp::Eq,
            _ => return None,
        },
        type_oid::UUID => match proc.src {
            "uuid_eq" => CmpOp::Eq,
            _ => return None,
        },
        type_oid::NUMERIC => match proc.src {
            "numeric_eq" => CmpOp::Eq,
            _ => return None,
        },
        type_oid::FLOAT4 | type_oid::FLOAT8 => match proc.src {
            "float4eq" | "float8eq" | "float48eq" | "float84eq" => CmpOp::Eq,
            _ => return None,
        },
        type_oid::BYTEA => match proc.src {
            "byteaeq" => CmpOp::Eq,
            _ => return None,
        },
        type_oid::BOOL => match proc.src {
            "booleq" => CmpOp::Eq,
            _ => return None,
        },
        type_oid::CHAR => match proc.src {
            "chareq" => CmpOp::Eq,
            _ => return None,
        },
        _ => return None,
    };
    let effective = if col_on_left { raw_op } else { raw_op.flip() };
    Some((effective, other_oid))
}

fn eval_key_expr(expr: &KeyExpr, params: &[Option<KeyValue>]) -> Option<Option<KeyValue>> {
    match expr {
        KeyExpr::Const(v) => Some(v.clone()),
        KeyExpr::Param { index, .. } => params.get(*index).cloned(),
    }
}

fn ordered_span_groups(directory: &Directory) -> Vec<GroupId> {
    let mut out = Vec::with_capacity(directory.spans().len());
    for &(_, group) in directory.spans() {
        if !out.contains(&group) {
            out.push(group);
        }
    }
    out
}

fn groups_covering_span(directory: &Directory, span: Span) -> Vec<GroupId> {
    let mut out = Vec::new();
    for &(dir_span, group) in directory.spans() {
        if dir_span.hi() < span.lo() {
            continue;
        }
        if dir_span.lo() > span.hi() {
            break;
        }
        if !out.contains(&group) {
            out.push(group);
        }
    }
    out
}

enum BranchEval {
    Empty,
    FullScan,
    Points(BTreeSet<Pos>),
    Span(Span),
}

fn apply_ordered_cmp(
    ty: KeyType,
    op: CmpOp,
    val: &KeyValue,
    lo: &mut Pos,
    hi: &mut Pos,
) -> Result<bool, ()> {
    match ty {
        KeyType::Int2 | KeyType::Int4 | KeyType::Int8 => {
            let Some(rhs) = key_value_as_i64(val) else {
                return Err(());
            };
            let (dom_min, dom_max) = match ty {
                KeyType::Int2 => (i64::from(i16::MIN), i64::from(i16::MAX)),
                KeyType::Int4 => (i64::from(i32::MIN), i64::from(i32::MAX)),
                _ => (i64::MIN, i64::MAX),
            };
            let (b_lo, b_hi) = match op {
                CmpOp::Eq => {
                    if rhs < dom_min || rhs > dom_max {
                        return Ok(false);
                    }
                    let p = signed_to_pos(rhs);
                    (p, p)
                }
                CmpOp::Lt => {
                    if rhs <= dom_min {
                        return Ok(false);
                    }
                    if rhs > dom_max {
                        (signed_to_pos(dom_min), signed_to_pos(dom_max))
                    } else {
                        let Some(upper) = rhs.checked_sub(1) else {
                            return Ok(false);
                        };
                        (signed_to_pos(dom_min), signed_to_pos(upper))
                    }
                }
                CmpOp::Le => {
                    if rhs < dom_min {
                        return Ok(false);
                    }
                    if rhs >= dom_max {
                        (signed_to_pos(dom_min), signed_to_pos(dom_max))
                    } else {
                        (signed_to_pos(dom_min), signed_to_pos(rhs))
                    }
                }
                CmpOp::Gt => {
                    if rhs >= dom_max {
                        return Ok(false);
                    }
                    if rhs < dom_min {
                        (signed_to_pos(dom_min), signed_to_pos(dom_max))
                    } else {
                        let Some(lower) = rhs.checked_add(1) else {
                            return Ok(false);
                        };
                        (signed_to_pos(lower), signed_to_pos(dom_max))
                    }
                }
                CmpOp::Ge => {
                    if rhs > dom_max {
                        return Ok(false);
                    }
                    if rhs <= dom_min {
                        (signed_to_pos(dom_min), signed_to_pos(dom_max))
                    } else {
                        (signed_to_pos(rhs), signed_to_pos(dom_max))
                    }
                }
            };
            *lo = (*lo).max(b_lo);
            *hi = (*hi).min(b_hi);
            Ok(*lo <= *hi)
        }
        KeyType::Oid | KeyType::Date | KeyType::Timestamp | KeyType::Timestamptz => {
            let (dom_lo, dom_hi) = ordered_domain_bounds(ty);
            let p = encode_key_pos(
                &KeyMap::Ordered { column: 1, ty },
                std::slice::from_ref(val),
            )
            .map_err(|_| ())?;
            let (b_lo, b_hi) = match op {
                CmpOp::Eq => (p, p),
                CmpOp::Lt => {
                    let Some(upper) = p.checked_sub(1) else {
                        return Ok(false);
                    };
                    if upper < dom_lo {
                        return Ok(false);
                    }
                    (dom_lo, upper)
                }
                CmpOp::Le => (dom_lo, p),
                CmpOp::Gt => {
                    let Some(lower) = p.checked_add(1) else {
                        return Ok(false);
                    };
                    if lower > dom_hi {
                        return Ok(false);
                    }
                    (lower, dom_hi)
                }
                CmpOp::Ge => (p, dom_hi),
            };
            *lo = (*lo).max(b_lo);
            *hi = (*hi).min(b_hi);
            Ok(*lo <= *hi)
        }
    }
}

fn eval_ordered_branch(
    column: u16,
    ty: KeyType,
    preds: &[ColPredicate],
    params: &[Option<KeyValue>],
    array_params: &[Option<&[Option<KeyValue>]>],
) -> BranchEval {
    let (dom_lo, dom_hi) = ordered_domain_bounds(ty);
    let mut lo = dom_lo;
    let mut hi = dom_hi;
    let mut candidate_set: Option<BTreeSet<Pos>> = None;
    let mut saw_eq = false;

    for pred in preds {
        match pred {
            ColPredicate::Cmp { attnum, op, rhs } if *attnum == column => {
                let Some(maybe_val) = eval_key_expr(rhs, params) else {
                    continue;
                };
                let Some(val) = maybe_val else {
                    // Strict btree comparison against NULL is always unknown/false.
                    return BranchEval::Empty;
                };
                if *op == CmpOp::Eq {
                    saw_eq = true;
                }
                match apply_ordered_cmp(ty, *op, &val, &mut lo, &mut hi) {
                    Ok(true) => {}
                    Ok(false) => return BranchEval::Empty,
                    Err(()) => return BranchEval::FullScan,
                }
            }
            ColPredicate::InList { attnum, values } if *attnum == column => {
                let mut set = BTreeSet::new();
                for expr in values {
                    let Some(maybe_val) = eval_key_expr(expr, params) else {
                        return BranchEval::FullScan;
                    };
                    let Some(val) = maybe_val else {
                        continue;
                    };
                    match encode_key_pos(&KeyMap::Ordered { column, ty }, &[val]) {
                        Ok(pos) => {
                            set.insert(pos);
                        }
                        Err(KeyEncodeError::OutOfRange { .. }) => {}
                        Err(_) => return BranchEval::FullScan,
                    }
                }
                candidate_set = Some(match candidate_set {
                    None => set,
                    Some(prev) => prev.intersection(&set).copied().collect(),
                });
            }
            ColPredicate::InParamArray {
                attnum,
                param_index,
                ..
            } if *attnum == column => {
                let Some(Some(elems)) = array_params.get(*param_index) else {
                    return BranchEval::FullScan;
                };
                let mut set = BTreeSet::new();
                for elem in *elems {
                    let Some(val) = elem else {
                        continue;
                    };
                    match encode_key_pos(&KeyMap::Ordered { column, ty }, std::slice::from_ref(val))
                    {
                        Ok(pos) => {
                            set.insert(pos);
                        }
                        Err(KeyEncodeError::OutOfRange { .. }) => {}
                        Err(_) => return BranchEval::FullScan,
                    }
                }
                candidate_set = Some(match candidate_set {
                    None => set,
                    Some(prev) => prev.intersection(&set).copied().collect(),
                });
            }
            _ => {}
        }
    }

    if let Some(set) = candidate_set {
        let filtered: BTreeSet<Pos> = set.into_iter().filter(|&p| p >= lo && p <= hi).collect();
        return if filtered.is_empty() {
            BranchEval::Empty
        } else {
            BranchEval::Points(filtered)
        };
    }
    if lo > hi {
        return BranchEval::Empty;
    }
    if lo == hi && saw_eq {
        return BranchEval::Points(BTreeSet::from([lo]));
    }
    if lo == dom_lo && hi == dom_hi {
        return BranchEval::FullScan;
    }
    match Span::new(lo, hi) {
        Some(span) => BranchEval::Span(span),
        None => BranchEval::Empty,
    }
}

fn eval_hashed_branch(
    columns: &[HashedColumn],
    preds: &[ColPredicate],
    params: &[Option<KeyValue>],
    array_params: &[Option<&[Option<KeyValue>]>],
) -> BranchEval {
    // For each PK column, collect the intersected candidate KeyValues from `=` / `IN` / `ANY`.
    let mut per_col: Vec<Option<Vec<KeyValue>>> = vec![None; columns.len()];

    for pred in preds {
        match pred {
            ColPredicate::Cmp {
                attnum,
                op: CmpOp::Eq,
                rhs,
            } => {
                let Some(col_idx) = columns.iter().position(|c| c.attnum == *attnum) else {
                    continue;
                };
                let Some(maybe_val) = eval_key_expr(rhs, params) else {
                    continue;
                };
                let Some(val) = maybe_val else {
                    return BranchEval::Empty;
                };
                let Some(col) = columns.get(col_idx) else {
                    return BranchEval::FullScan;
                };
                let mut probe = Vec::new();
                match append_hashed_component(&mut probe, col.type_oid, &val) {
                    Ok(()) => {}
                    Err(KeyEncodeError::OutOfRange { .. }) => return BranchEval::Empty,
                    Err(_) => return BranchEval::FullScan,
                }
                let Some(slot) = per_col.get_mut(col_idx) else {
                    return BranchEval::FullScan;
                };
                match slot {
                    None => *slot = Some(vec![val]),
                    Some(existing) => {
                        existing.retain(|cand| {
                            let mut a = Vec::new();
                            let mut b = Vec::new();
                            append_hashed_component(&mut a, col.type_oid, cand).is_ok()
                                && append_hashed_component(&mut b, col.type_oid, &val).is_ok()
                                && a == b
                        });
                        if existing.is_empty() {
                            return BranchEval::Empty;
                        }
                    }
                }
            }
            ColPredicate::InList { attnum, values } => {
                let Some(col_idx) = columns.iter().position(|c| c.attnum == *attnum) else {
                    continue;
                };
                let Some(col) = columns.get(col_idx) else {
                    return BranchEval::FullScan;
                };
                let mut list = Vec::new();
                for expr in values {
                    let Some(maybe_val) = eval_key_expr(expr, params) else {
                        return BranchEval::FullScan;
                    };
                    let Some(val) = maybe_val else {
                        continue;
                    };
                    let mut probe = Vec::new();
                    match append_hashed_component(&mut probe, col.type_oid, &val) {
                        Ok(()) => list.push(val),
                        Err(KeyEncodeError::OutOfRange { .. }) => {}
                        Err(_) => return BranchEval::FullScan,
                    }
                }
                if list.is_empty() {
                    return BranchEval::Empty;
                }
                let Some(slot) = per_col.get_mut(col_idx) else {
                    return BranchEval::FullScan;
                };
                *slot = Some(intersect_key_lists(col.type_oid, slot.take(), list));
                if slot.as_ref().is_some_and(Vec::is_empty) {
                    return BranchEval::Empty;
                }
            }
            ColPredicate::InParamArray {
                attnum,
                param_index,
                ..
            } => {
                let Some(col_idx) = columns.iter().position(|c| c.attnum == *attnum) else {
                    continue;
                };
                let Some(col) = columns.get(col_idx) else {
                    return BranchEval::FullScan;
                };
                let Some(Some(elems)) = array_params.get(*param_index) else {
                    return BranchEval::FullScan;
                };
                let mut list = Vec::new();
                for elem in *elems {
                    let Some(val) = elem else {
                        continue;
                    };
                    let mut probe = Vec::new();
                    match append_hashed_component(&mut probe, col.type_oid, val) {
                        Ok(()) => list.push(val.clone()),
                        Err(KeyEncodeError::OutOfRange { .. }) => {}
                        Err(_) => return BranchEval::FullScan,
                    }
                }
                if list.is_empty() {
                    return BranchEval::Empty;
                }
                let Some(slot) = per_col.get_mut(col_idx) else {
                    return BranchEval::FullScan;
                };
                *slot = Some(intersect_key_lists(col.type_oid, slot.take(), list));
                if slot.as_ref().is_some_and(Vec::is_empty) {
                    return BranchEval::Empty;
                }
            }
            _ => {}
        }
    }

    // All composite PK columns must be constrained by equality to hash the key.
    let mut lists = Vec::with_capacity(columns.len());
    for slot in per_col {
        let Some(vals) = slot else {
            return BranchEval::FullScan;
        };
        if vals.is_empty() {
            return BranchEval::Empty;
        }
        lists.push(vals);
    }

    // Iterative cartesian product over PK columns (bounded by MAX_DNF_BRANCHES).
    let mut combos: Vec<Vec<KeyValue>> = vec![Vec::with_capacity(columns.len())];
    for list in &lists {
        let mut next = Vec::new();
        for prefix in &combos {
            for val in list {
                if next.len() >= MAX_DNF_BRANCHES {
                    return BranchEval::FullScan;
                }
                let mut row = prefix.clone();
                row.push(val.clone());
                next.push(row);
            }
        }
        combos = next;
    }

    let key_map = KeyMap::Hashed {
        columns: columns.to_vec(),
    };
    let mut points = BTreeSet::new();
    for combo in &combos {
        match encode_key_pos(&key_map, combo) {
            Ok(pos) => {
                points.insert(pos);
            }
            Err(KeyEncodeError::OutOfRange { .. }) => {}
            Err(_) => return BranchEval::FullScan,
        }
    }
    if points.is_empty() {
        BranchEval::Empty
    } else {
        BranchEval::Points(points)
    }
}

fn intersect_key_lists(
    type_oid: u32,
    prev: Option<Vec<KeyValue>>,
    incoming: Vec<KeyValue>,
) -> Vec<KeyValue> {
    let Some(existing) = prev else {
        return incoming;
    };
    existing
        .into_iter()
        .filter(|a| {
            let mut ba = Vec::new();
            if append_hashed_component(&mut ba, type_oid, a).is_err() {
                return false;
            }
            incoming.iter().any(|b| {
                let mut bb = Vec::new();
                append_hashed_component(&mut bb, type_oid, b).is_ok() && ba == bb
            })
        })
        .collect()
}

/// Per-execution routing inputs carrying bound parameters, decoded `ANY($n)` arrays, active
/// transaction affinity group, and live session time zone.
pub struct RouteInputs<'a> {
    pub txn_group: Option<GroupId>,
    pub params: &'a [Option<KeyValue>],
    pub array_params: &'a [Option<&'a [Option<KeyValue>]>],
    pub tz: &'a TimeZone,
}

/// Pure statement router (`AC-T1.14.2`, `CLAUDE.md §9`).
///
/// **Zero-allocation invariant:** when `ranges.is_empty() && local_holders.is_empty()`, returns
/// [`RouteDecision::Home`] immediately in `O(1)` with exact `0` heap allocations and `0` locks.
/// NEVER skips `local_holders` when `ranges.is_empty()`.
#[must_use]
pub fn route_statement(
    ranges: &RangeMap,
    local_holders: &BTreeSet<GroupId>,
    home: GroupId,
    txn_group: Option<GroupId>,
    plan: &RangePlan,
    params: &[Option<KeyValue>],
    tz: &TimeZone,
) -> RouteDecision {
    route_statement_with_inputs(
        ranges,
        local_holders,
        home,
        plan,
        &RouteInputs {
            txn_group,
            params,
            array_params: &[],
            tz,
        },
    )
}

/// Variant of [`route_statement`] taking [`RouteInputs`] including decoded `ANY($n)` array slices.
#[must_use]
pub fn route_statement_with_inputs(
    ranges: &RangeMap,
    local_holders: &BTreeSet<GroupId>,
    home: GroupId,
    plan: &RangePlan,
    inputs: &RouteInputs<'_>,
) -> RouteDecision {
    let txn_group = inputs.txn_group;
    let params = inputs.params;
    let array_params = inputs.array_params;
    let _tz = inputs.tz;
    // CRITICAL O(1) zero-allocation shortcut: valid ONLY when BOTH `ranges` AND `local_holders`
    // are empty (`AC-T1.14.2`).
    if ranges.is_empty() && local_holders.is_empty() {
        return RouteDecision::Home(home);
    }

    match plan {
        RangePlan::NoUserTables => RouteDecision::Home(home),
        RangePlan::Unsupported { reason } => RouteDecision::UnsupportedSplit { reason },
        RangePlan::MultiTable { tables } => {
            let mut groups = BTreeSet::new();
            groups.insert(home);
            for &(oid, ref km) in tables {
                if matches!(km, KeyMap::Local) {
                    groups.extend(ranges.active_span_groups());
                    groups.extend(local_holders.iter().copied());
                } else if let Some(tr) = ranges.tables.get(&oid) {
                    groups.extend(tr.active_span_groups());
                }
            }
            if groups.len() == 1 {
                RouteDecision::SingleGroup {
                    group: home,
                    table_oid: None,
                    epoch: None,
                }
            } else {
                RouteDecision::MultiGroup {
                    groups: groups.into_iter().collect(),
                }
            }
        }
        RangePlan::SingleTable(table) => {
            let table_ranges = ranges.tables.get(&table.table_oid);
            let is_local = matches!(table.key_map, KeyMap::Local)
                || table_ranges.is_some_and(|tr| matches!(tr.key, KeyMap::Local));
            if is_local {
                return match table.command {
                    Command::Insert => {
                        let preferred = txn_group.unwrap_or(home);
                        let target = if ranges.draining_local_holders.contains(&preferred) {
                            home
                        } else {
                            preferred
                        };
                        RouteDecision::SingleGroup {
                            group: target,
                            table_oid: Some(table.table_oid),
                            epoch: table_ranges.map(|tr| tr.epoch),
                        }
                    }
                    Command::Select | Command::Update | Command::Delete => {
                        let mut groups = BTreeSet::new();
                        groups.insert(home);
                        groups.extend(ranges.active_span_groups());
                        groups.extend(local_holders.iter().copied());
                        if groups.len() == 1 {
                            RouteDecision::SingleGroup {
                                group: home,
                                table_oid: Some(table.table_oid),
                                epoch: table_ranges.map(|tr| tr.epoch),
                            }
                        } else {
                            RouteDecision::MultiGroup {
                                groups: groups.into_iter().collect(),
                            }
                        }
                    }
                };
            }

            let Some(tr) = table_ranges else {
                // Keyed table is NOT split out of `home`.
                return RouteDecision::SingleGroup {
                    group: home,
                    table_oid: Some(table.table_oid),
                    epoch: None,
                };
            };

            match &table.kind {
                TablePlanKind::Unsupported { reason } => RouteDecision::UnsupportedSplit { reason },
                TablePlanKind::LocalInsert => {
                    let preferred = txn_group.unwrap_or(home);
                    let target = if ranges.draining_local_holders.contains(&preferred) {
                        home
                    } else {
                        preferred
                    };
                    RouteDecision::SingleGroup {
                        group: target,
                        table_oid: Some(table.table_oid),
                        epoch: Some(tr.epoch),
                    }
                }
                TablePlanKind::LocalScan => RouteDecision::FullScan {
                    groups: ordered_span_groups(&tr.directory),
                },
                TablePlanKind::KeyedInsert { rows } => {
                    if rows.is_empty() {
                        return RouteDecision::Empty;
                    }
                    let mut groups = BTreeSet::new();
                    for row in rows {
                        let mut vals = Vec::with_capacity(row.len());
                        for expr in row {
                            let Some(maybe_val) = eval_key_expr(expr, params) else {
                                return RouteDecision::UnsupportedSplit {
                                    reason: "INSERT parameter missing during range routing",
                                };
                            };
                            let Some(val) = maybe_val else {
                                return RouteDecision::UnsupportedSplit {
                                    reason: "INSERT with NULL primary key on split table",
                                };
                            };
                            vals.push(val);
                        }
                        let Ok(pos) = encode_key_pos(&tr.key, &vals) else {
                            return RouteDecision::UnsupportedSplit {
                                reason: "INSERT primary key value could not be encoded for split table",
                            };
                        };
                        let Some(owner) = tr.directory.owner(pos) else {
                            return RouteDecision::UnsupportedSplit {
                                reason: "table range directory missing owner for key position",
                            };
                        };
                        groups.insert(owner);
                    }
                    let mut iter = groups.into_iter();
                    match (iter.next(), iter.next()) {
                        (None, _) => RouteDecision::Empty,
                        (Some(only), None) => RouteDecision::SingleGroup {
                            group: only,
                            table_oid: Some(table.table_oid),
                            epoch: Some(tr.epoch),
                        },
                        (Some(first), Some(second)) => {
                            let mut out = vec![first, second];
                            out.extend(iter);
                            RouteDecision::MultiGroup { groups: out }
                        }
                    }
                }
                TablePlanKind::KeyedPredicate { branches: None } => RouteDecision::FullScan {
                    groups: ordered_span_groups(&tr.directory),
                },
                TablePlanKind::KeyedPredicate {
                    branches: Some(branches),
                } => {
                    if branches.is_empty() {
                        return RouteDecision::Empty;
                    }
                    let mut single_span: Option<Span> = None;
                    let mut span_count = 0usize;
                    let mut matched_groups = BTreeSet::new();
                    let mut saw_non_empty = false;

                    for branch in branches {
                        let eval = match &tr.key {
                            KeyMap::Ordered { column, ty } => {
                                eval_ordered_branch(*column, *ty, branch, params, array_params)
                            }
                            KeyMap::Hashed { columns } => {
                                eval_hashed_branch(columns, branch, params, array_params)
                            }
                            KeyMap::Local => BranchEval::FullScan,
                        };
                        match eval {
                            BranchEval::FullScan => {
                                return RouteDecision::FullScan {
                                    groups: ordered_span_groups(&tr.directory),
                                };
                            }
                            BranchEval::Empty => {}
                            BranchEval::Points(points) => {
                                saw_non_empty = true;
                                for pos in points {
                                    let Some(owner) = tr.directory.owner(pos) else {
                                        return RouteDecision::FullScan {
                                            groups: ordered_span_groups(&tr.directory),
                                        };
                                    };
                                    matched_groups.insert(owner);
                                }
                            }
                            BranchEval::Span(span) => {
                                saw_non_empty = true;
                                span_count = span_count.saturating_add(1);
                                single_span = Some(span);
                                for group in groups_covering_span(&tr.directory, span) {
                                    matched_groups.insert(group);
                                }
                            }
                        }
                    }

                    if !saw_non_empty {
                        return RouteDecision::Empty;
                    }
                    if span_count == 1
                        && branches.len() == 1
                        && let Some(span) = single_span
                    {
                        return RouteDecision::SpanScan {
                            table_oid: table.table_oid,
                            span,
                            groups: groups_covering_span(&tr.directory, span),
                            epoch: tr.epoch,
                        };
                    }
                    let mut iter = matched_groups.into_iter();
                    match (iter.next(), iter.next()) {
                        (None, _) => RouteDecision::Empty,
                        (Some(only), None) => RouteDecision::SingleGroup {
                            group: only,
                            table_oid: Some(table.table_oid),
                            epoch: Some(tr.epoch),
                        },
                        (Some(first), Some(second)) => {
                            let mut out = vec![first, second];
                            out.extend(iter);
                            RouteDecision::MultiGroup { groups: out }
                        }
                    }
                }
            }
        }
    }
}

/// Canonical primary key for one row in `__amphora_pg_escrow_parts` (`AC-T1.14.7`).
///
/// Length-prefixes `pk_key` so arbitrary primary-key text (including colons) is unambiguous.
#[must_use]
pub fn canonical_escrow_storage_key(table_oid: u32, pk_key: &str, col_name: &str) -> String {
    format!(
        "{table_oid}:{}:{pk_key}:{}",
        pk_key.len(),
        col_name.to_ascii_lowercase()
    )
}

/// Canonical idempotency key for one row in `__amphora_pg_escrow_folded` (`safe-to-rerun`).
#[must_use]
pub fn canonical_escrow_fold_key(
    table_oid: u32,
    pk_key: &str,
    col_name: &str,
    epoch: u64,
) -> String {
    format!(
        "{}:{epoch}",
        canonical_escrow_storage_key(table_oid, pk_key, col_name)
    )
}

/// Per-group standing positive and negative headroom allowance (`AC-T1.14.7`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EscrowAllowance {
    pub pos_remaining: i128,
    pub neg_remaining: i128,
}

/// Outcome of applying `delta: i128` against one holder group's local allowance (`AC-T1.14.7`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LocalApplyOutcome {
    Applied {
        new_delta_sum: i128,
        new_pos_remaining: i128,
        new_neg_remaining: i128,
    },
    AllowanceExhausted,
}

/// Outcome of evaluating `base_val + delta` globally after revoking & folding all holders
/// (`AC-T1.14.7`, `never-trade-functionality`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PostFoldEvaluation {
    /// Legal under both SQL integer type bounds and all table `CHECK` constraints.
    Valid(i128),
    /// Crosses `[type_min, type_max]` -> exact PostgreSQL 19 SQLSTATE `22003`.
    TypeOverflow,
    /// Fits in SQL type bounds but violates `[eff_min, eff_max]` -> exact SQLSTATE `23514`.
    CheckViolation,
}

/// Result of parsing all `CHECK` constraints on a table for one candidate escrowed column
/// (`check-your-boundaries`, `never-trade-functionality`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EscrowCheckEligibility {
    /// Every `CHECK` referencing `col_name` is a supported bound (`>=`, `>`, `<=`, `<`, `BETWEEN`,
    /// `IS NOT NULL`, conjunctive `AND`).
    Eligible {
        min: Option<i128>,
        max: Option<i128>,
    },
    /// At least one `CHECK` references `col_name` in an unsupported shape (e.g. `OR`, multi-column
    /// arithmetic, function call) -> fail closed, NEVER grant escrow on this column.
    Ineligible,
}

/// Pure additive single-row `UPDATE` recognized for Doppel local escrow (`AC-T1.14.7`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExtractedEscrowUpdate {
    pub key: EscrowKey,
    pub table_name: String,
    pub pk_column: String,
    pub pk_type_oid: u32,
    pub int_type: EscrowIntType,
    pub delta: i128,
}

/// Splits total positive headroom `eff_max - base_value` and negative headroom
/// `base_value - eff_min` across `participants = holders ∪ {owner_group}` while preserving exact
/// conservation:
/// - `sum_g(pos_g) == eff_max - base_value`
/// - `sum_g(neg_g) == base_value - eff_min`
///
/// When `preferred_requester` is `Some((req_group, needed_delta))`, reserves `|needed_delta|` for
/// `req_group` first (when globally feasible) and splits the remaining headroom evenly across all
/// `K` participants (remainder to `owner_group`) so replenishment never false-rejects when global
/// headroom exists (`AC-T1.14.7`).
#[must_use]
pub fn split_escrow_allowance(
    base_value: i128,
    eff_min: i128,
    eff_max: i128,
    owner_group: GroupId,
    holders: &BTreeSet<GroupId>,
    preferred_requester: Option<(GroupId, i128)>,
) -> Option<BTreeMap<GroupId, EscrowAllowance>> {
    if holders.is_empty()
        || holders.contains(&owner_group)
        || eff_min > eff_max
        || base_value < eff_min
        || base_value > eff_max
    {
        return None;
    }
    let h_pos = eff_max.checked_sub(base_value)?;
    let h_neg = base_value.checked_sub(eff_min)?;
    if h_pos < 0 || h_neg < 0 {
        return None;
    }
    let mut participants = holders.clone();
    participants.insert(owner_group);
    let k = i128::try_from(participants.len()).ok()?;
    if k < 2 {
        return None;
    }

    let (reserve_group, reserve_pos, reserve_neg) = match preferred_requester {
        Some((g, delta)) if participants.contains(&g) => {
            if delta >= 0 {
                if delta > h_pos {
                    return None;
                }
                (Some(g), delta, 0i128)
            } else {
                let abs_d = delta.checked_neg()?;
                if abs_d > h_neg {
                    return None;
                }
                (Some(g), 0i128, abs_d)
            }
        }
        _ => (None, 0i128, 0i128),
    };

    let rem_pos_total = h_pos.checked_sub(reserve_pos)?;
    let rem_neg_total = h_neg.checked_sub(reserve_neg)?;
    let per_pos = rem_pos_total.checked_div(k)?;
    let extra_pos = rem_pos_total.checked_rem(k)?;
    let per_neg = rem_neg_total.checked_div(k)?;
    let extra_neg = rem_neg_total.checked_rem(k)?;

    let mut out = BTreeMap::new();
    for g in participants {
        let mut pos = per_pos;
        let mut neg = per_neg;
        if g == owner_group {
            pos = pos.checked_add(extra_pos)?;
            neg = neg.checked_add(extra_neg)?;
        }
        if reserve_group == Some(g) {
            pos = pos.checked_add(reserve_pos)?;
            neg = neg.checked_add(reserve_neg)?;
        }
        out.insert(
            g,
            EscrowAllowance {
                pos_remaining: pos,
                neg_remaining: neg,
            },
        );
    }
    Some(out)
}

/// Applies `delta: i128` against one holder group's local `(delta_sum, pos_remaining,
/// neg_remaining)` while preserving:
/// - `delta_sum + pos_remaining = const`
/// - `delta_sum - neg_remaining = const`
#[must_use]
pub fn apply_local_escrow_delta(
    delta_sum: i128,
    pos_remaining: i128,
    neg_remaining: i128,
    delta: i128,
) -> Option<LocalApplyOutcome> {
    if pos_remaining < 0 || neg_remaining < 0 {
        return None;
    }
    if delta >= 0 {
        if delta > pos_remaining {
            return Some(LocalApplyOutcome::AllowanceExhausted);
        }
        let new_delta_sum = delta_sum.checked_add(delta)?;
        let new_pos_remaining = pos_remaining.checked_sub(delta)?;
        let new_neg_remaining = neg_remaining.checked_add(delta)?;
        Some(LocalApplyOutcome::Applied {
            new_delta_sum,
            new_pos_remaining,
            new_neg_remaining,
        })
    } else {
        let abs_delta = delta.checked_neg()?;
        if abs_delta > neg_remaining {
            return Some(LocalApplyOutcome::AllowanceExhausted);
        }
        let new_delta_sum = delta_sum.checked_add(delta)?;
        let new_neg_remaining = neg_remaining.checked_sub(abs_delta)?;
        let new_pos_remaining = pos_remaining.checked_add(abs_delta)?;
        Some(LocalApplyOutcome::Applied {
            new_delta_sum,
            new_pos_remaining,
            new_neg_remaining,
        })
    }
}

/// Evaluates `base_val + delta` after folding all holders back into `owner_group`, distinguishing
/// exact PostgreSQL `22003` (SQL integer type overflow) from `23514` (`CHECK` violation).
#[must_use]
pub fn evaluate_post_fold_delta(
    base_val: i128,
    delta: i128,
    type_min: i128,
    type_max: i128,
    eff_min: i128,
    eff_max: i128,
) -> PostFoldEvaluation {
    let Some(next) = base_val.checked_add(delta) else {
        return PostFoldEvaluation::TypeOverflow;
    };
    if next < type_min || next > type_max {
        return PostFoldEvaluation::TypeOverflow;
    }
    if next < eff_min || next > eff_max {
        return PostFoldEvaluation::CheckViolation;
    }
    PostFoldEvaluation::Valid(next)
}

fn peel_engine_expr_parens(mut expr: &engine_ast::Expr) -> &engine_ast::Expr {
    while let engine_ast::Expr::Parenthesized(inner) = expr {
        let [only] = inner.as_slice() else {
            break;
        };
        expr = only.as_ref();
    }
    expr
}

fn engine_expr_col_match(expr: &engine_ast::Expr, col_name: &str) -> bool {
    match peel_engine_expr_parens(expr) {
        engine_ast::Expr::Id(n) | engine_ast::Expr::Name(n) => {
            n.as_str().eq_ignore_ascii_case(col_name)
        }
        engine_ast::Expr::Qualified(_, col) => col.as_str().eq_ignore_ascii_case(col_name),
        _ => false,
    }
}

fn engine_expr_int_literal(expr: &engine_ast::Expr) -> Option<i128> {
    let mut cur = peel_engine_expr_parens(expr);
    let mut neg = false;
    let mut steps = 0usize;
    while steps < 64 {
        steps = steps.saturating_add(1);
        match cur {
            engine_ast::Expr::Parenthesized(inner) => {
                let [only] = inner.as_slice() else {
                    return None;
                };
                cur = only.as_ref();
            }
            engine_ast::Expr::Unary(engine_ast::UnaryOperator::Positive, inner) => {
                cur = inner.as_ref();
            }
            engine_ast::Expr::Unary(engine_ast::UnaryOperator::Negative, inner) => {
                neg = !neg;
                cur = inner.as_ref();
            }
            engine_ast::Expr::Literal(engine_ast::Literal::Numeric(s)) => {
                let raw = s.trim();
                let val = if neg {
                    format!("-{raw}").parse::<i128>().ok()?
                } else {
                    raw.parse::<i128>().ok()?
                };
                return Some(val);
            }
            _ => return None,
        }
    }
    None
}

/// Iteratively checks whether `expr` mentions `col_name` anywhere (`CLAUDE.md §11`, zero recursion).
fn engine_expr_mentions_column(expr: &engine_ast::Expr, col_name: &str) -> bool {
    let max_steps = expr.to_string().len().max(1);
    let mut stack: Vec<&engine_ast::Expr> = vec![expr];
    let mut steps = 0usize;
    while let Some(cur) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > max_steps {
            return true; // fail closed on unusually deep expression
        }
        match cur {
            engine_ast::Expr::Id(n) | engine_ast::Expr::Name(n) => {
                if n.as_str().eq_ignore_ascii_case(col_name) {
                    return true;
                }
            }
            engine_ast::Expr::Qualified(_, c) | engine_ast::Expr::DoublyQualified(_, _, c) => {
                if c.as_str().eq_ignore_ascii_case(col_name) {
                    return true;
                }
            }
            engine_ast::Expr::Parenthesized(inner) => {
                for item in inner {
                    stack.push(item.as_ref());
                }
            }
            engine_ast::Expr::Unary(_, inner)
            | engine_ast::Expr::NotNull(inner)
            | engine_ast::Expr::IsNull(inner)
            | engine_ast::Expr::Cast { expr: inner, .. }
            | engine_ast::Expr::Collate(inner, _) => stack.push(inner.as_ref()),
            engine_ast::Expr::Binary(l, _, r) => {
                stack.push(l);
                stack.push(r);
            }
            engine_ast::Expr::Between {
                lhs, start, end, ..
            } => {
                stack.push(lhs);
                stack.push(start);
                stack.push(end);
            }
            engine_ast::Expr::FunctionCall { args, .. } => {
                for a in args {
                    stack.push(a);
                }
            }
            engine_ast::Expr::Case {
                base,
                when_then_pairs,
                else_expr,
            } => {
                if let Some(b) = base {
                    stack.push(b);
                }
                for (w, t) in when_then_pairs {
                    stack.push(w);
                    stack.push(t);
                }
                if let Some(e) = else_expr {
                    stack.push(e);
                }
            }
            engine_ast::Expr::InList { lhs, rhs, .. } => {
                stack.push(lhs);
                for r in rhs {
                    stack.push(r);
                }
            }
            engine_ast::Expr::Like {
                lhs, rhs, escape, ..
            } => {
                stack.push(lhs);
                stack.push(rhs);
                if let Some(e) = escape {
                    stack.push(e);
                }
            }
            engine_ast::Expr::Literal(_)
            | engine_ast::Expr::Variable(_)
            | engine_ast::Expr::Register(_)
            | engine_ast::Expr::TriggerRegister(_, _) => {}
            _ => return true, // conservative fail-closed on subqueries/raises/other forms
        }
    }
    false
}

/// Parses all table `CHECK` constraint expressions targeting `col_name` into exact inclusive
/// `(min, max)` bounds in `i128` (`AC-T1.14.7`, `CLAUDE.md §11` zero recursion).
///
/// Fails closed (`EscrowCheckEligibility::Ineligible`) if ANY `CHECK` references `col_name` in an
/// unsupported shape (such as `OR`, multi-column `col + other >= 0`, function call, `!=`, `IN`).
#[must_use]
pub fn parse_check_bounds_for_column(
    checks: &[&engine_ast::Expr],
    col_name: &str,
) -> EscrowCheckEligibility {
    let mut min_bound: Option<i128> = None;
    let mut max_bound: Option<i128> = None;
    let max_steps: usize = checks
        .iter()
        .map(|chk| chk.to_string().len().max(1))
        .fold(1usize, usize::saturating_add);
    let mut stack: Vec<&engine_ast::Expr> = Vec::with_capacity(checks.len());
    for &chk in checks {
        stack.push(chk);
    }
    let mut steps = 0usize;
    while let Some(raw) = stack.pop() {
        steps = steps.saturating_add(1);
        if steps > max_steps {
            return EscrowCheckEligibility::Ineligible;
        }
        let cur = peel_engine_expr_parens(raw);
        if !engine_expr_mentions_column(cur, col_name) {
            continue;
        }
        match cur {
            engine_ast::Expr::Binary(lhs, engine_ast::Operator::And, rhs) => {
                stack.push(lhs);
                stack.push(rhs);
            }
            engine_ast::Expr::NotNull(inner) if engine_expr_col_match(inner, col_name) => {}
            engine_ast::Expr::Binary(lhs, engine_ast::Operator::IsNot, rhs)
                if engine_expr_col_match(lhs, col_name)
                    && matches!(
                        peel_engine_expr_parens(rhs),
                        engine_ast::Expr::Literal(engine_ast::Literal::Null)
                    ) => {}
            engine_ast::Expr::Between {
                lhs,
                not: false,
                start,
                end,
            } if engine_expr_col_match(lhs, col_name) => {
                let (Some(lo), Some(hi)) =
                    (engine_expr_int_literal(start), engine_expr_int_literal(end))
                else {
                    return EscrowCheckEligibility::Ineligible;
                };
                min_bound = Some(min_bound.map_or(lo, |prev| prev.max(lo)));
                max_bound = Some(max_bound.map_or(hi, |prev| prev.min(hi)));
            }
            engine_ast::Expr::Binary(lhs, op, rhs) => {
                let col_on_left = engine_expr_col_match(lhs, col_name);
                let col_on_right = engine_expr_col_match(rhs, col_name);
                if col_on_left && !col_on_right {
                    let Some(c) = engine_expr_int_literal(rhs) else {
                        return EscrowCheckEligibility::Ineligible;
                    };
                    match op {
                        engine_ast::Operator::GreaterEquals => {
                            min_bound = Some(min_bound.map_or(c, |prev| prev.max(c)));
                        }
                        engine_ast::Operator::Greater => {
                            let Some(lo) = c.checked_add(1) else {
                                return EscrowCheckEligibility::Ineligible;
                            };
                            min_bound = Some(min_bound.map_or(lo, |prev| prev.max(lo)));
                        }
                        engine_ast::Operator::LessEquals => {
                            max_bound = Some(max_bound.map_or(c, |prev| prev.min(c)));
                        }
                        engine_ast::Operator::Less => {
                            let Some(hi) = c.checked_sub(1) else {
                                return EscrowCheckEligibility::Ineligible;
                            };
                            max_bound = Some(max_bound.map_or(hi, |prev| prev.min(hi)));
                        }
                        _ => return EscrowCheckEligibility::Ineligible,
                    }
                } else if col_on_right && !col_on_left {
                    let Some(c) = engine_expr_int_literal(lhs) else {
                        return EscrowCheckEligibility::Ineligible;
                    };
                    match op {
                        engine_ast::Operator::LessEquals => {
                            min_bound = Some(min_bound.map_or(c, |prev| prev.max(c)));
                        }
                        engine_ast::Operator::Less => {
                            let Some(lo) = c.checked_add(1) else {
                                return EscrowCheckEligibility::Ineligible;
                            };
                            min_bound = Some(min_bound.map_or(lo, |prev| prev.max(lo)));
                        }
                        engine_ast::Operator::GreaterEquals => {
                            max_bound = Some(max_bound.map_or(c, |prev| prev.min(c)));
                        }
                        engine_ast::Operator::Greater => {
                            let Some(hi) = c.checked_sub(1) else {
                                return EscrowCheckEligibility::Ineligible;
                            };
                            max_bound = Some(max_bound.map_or(hi, |prev| prev.min(hi)));
                        }
                        _ => return EscrowCheckEligibility::Ineligible,
                    }
                } else {
                    return EscrowCheckEligibility::Ineligible;
                }
            }
            _ => return EscrowCheckEligibility::Ineligible,
        }
    }
    EscrowCheckEligibility::Eligible {
        min: min_bound,
        max: max_bound,
    }
}

fn pg_ast_unpeel_casts(tree: &ParseTree, mut id: ParseNodeId) -> ParseNodeId {
    let max_steps = tree.bytes().max(1);
    let mut steps = 0usize;
    while steps < max_steps {
        steps = steps.saturating_add(1);
        match tree.get(id) {
            Ok(ParseNode::TypeCast { arg: Some(a), .. }) => id = *a,
            _ => break,
        }
    }
    id
}

fn pg_ast_col_ref_name<'a>(
    tree: &'a ParseTree,
    id: ParseNodeId,
    table_name: &str,
    alias: Option<&str>,
) -> Option<&'a str> {
    let id = pg_ast_unpeel_casts(tree, id);
    let Ok(ParseNode::ColumnRef { fields, .. }) = tree.get(id) else {
        return None;
    };
    match fields.as_slice() {
        [only] => match tree.get(*only) {
            Ok(ParseNode::String(s)) => Some(s.as_str()),
            _ => None,
        },
        [tbl, col] => {
            let Ok(ParseNode::String(t)) = tree.get(*tbl) else {
                return None;
            };
            let Ok(ParseNode::String(c)) = tree.get(*col) else {
                return None;
            };
            if t.eq_ignore_ascii_case(table_name)
                || alias.is_some_and(|a| t.eq_ignore_ascii_case(a))
            {
                Some(c.as_str())
            } else {
                None
            }
        }
        _ => None,
    }
}

fn pg_ast_int_operand(
    tree: &ParseTree,
    mut id: ParseNodeId,
    params: &[Option<PgValue>],
) -> Option<i128> {
    let max_steps = tree.bytes().max(1);
    let mut neg = false;
    let mut steps = 0usize;
    while steps < max_steps {
        steps = steps.saturating_add(1);
        match tree.get(id).ok()? {
            ParseNode::TypeCast { arg: Some(a), .. } => id = *a,
            ParseNode::AExprOp {
                name,
                lexpr: None,
                rexpr: Some(r),
                ..
            } => {
                let op = name.first().and_then(|n| match tree.get(*n) {
                    Ok(ParseNode::String(s)) => Some(s.as_str()),
                    _ => None,
                })?;
                if op == "-" {
                    neg = !neg;
                    id = *r;
                } else if op == "+" {
                    id = *r;
                } else {
                    return None;
                }
            }
            ParseNode::AConst { val, .. } => {
                let v: i128 = match val {
                    ParseVal::Integer(i) => i128::from(*i),
                    ParseVal::Float(s) | ParseVal::String(s) => s.trim().parse::<i128>().ok()?,
                    _ => return None,
                };
                return if neg { v.checked_neg() } else { Some(v) };
            }
            ParseNode::ParamRef { number, .. } => {
                let idx = usize::try_from(*number).ok()?.checked_sub(1)?;
                let val = params.get(idx)?.as_ref()?;
                let v: i128 = match val {
                    PgValue::Int4(i) => i128::from(*i),
                    PgValue::Int8(i) => i128::from(*i),
                    PgValue::Numeric(s) | PgValue::Text(s) => s.trim().parse::<i128>().ok()?,
                    _ => return None,
                };
                return if neg { v.checked_neg() } else { Some(v) };
            }
            _ => return None,
        }
    }
    None
}

fn pg_ast_pk_operand_string(
    tree: &ParseTree,
    id: ParseNodeId,
    pk_type_oid: u32,
    params: &[Option<PgValue>],
) -> Option<String> {
    if matches!(
        pk_type_oid,
        type_oid::INT2 | type_oid::INT4 | type_oid::INT8 | type_oid::OID
    ) {
        return pg_ast_int_operand(tree, id, params).map(|v| v.to_string());
    }
    let id = pg_ast_unpeel_casts(tree, id);
    match tree.get(id).ok()? {
        ParseNode::AConst {
            val: ParseVal::String(s),
            ..
        } => Some(s.clone()),
        ParseNode::ParamRef { number, .. } => {
            let idx = usize::try_from(*number).ok()?.checked_sub(1)?;
            match params.get(idx)?.as_ref()? {
                PgValue::Text(s) | PgValue::Numeric(s) => Some(s.clone()),
                PgValue::Int4(v) => Some(v.to_string()),
                PgValue::Int8(v) => Some(v.to_string()),
                PgValue::Oid(v) => Some(v.to_string()),
                _ => None,
            }
        }
        _ => None,
    }
}

/// Recognizes single-row PK-targeted pure additive updates:
/// `UPDATE tbl SET col = col + <val> WHERE pk = <val>`,
/// `UPDATE tbl SET col = col - <val> WHERE pk = <val>`,
/// `UPDATE tbl SET col = <val> + col WHERE pk = <val>`
/// in BOTH Simple (`params = &[]`) and Extended (`params = &spec.params`) protocols (`AC-T1.14.7`).
#[must_use]
pub fn extract_additive_update(
    tree: &ParseTree,
    stmt_node: ParseNodeId,
    relations: &dyn Relations,
    params: &[Option<PgValue>],
) -> Option<ExtractedEscrowUpdate> {
    let Ok(ParseNode::UpdateStmt {
        relation: Some(rel_id),
        target_list,
        where_clause: Some(where_id),
        from_clause,
        returning_clause: None,
        with_clause: None,
    }) = tree.get(stmt_node)
    else {
        return None;
    };
    if !from_clause.is_empty() || target_list.len() != 1 {
        return None;
    }
    let Ok(ParseNode::RangeVar {
        schemaname,
        relname,
        alias,
        ..
    }) = tree.get(*rel_id)
    else {
        return None;
    };
    if let Some(s) = schemaname
        && !s.eq_ignore_ascii_case("public")
    {
        return None;
    }
    let table_name = relname.as_str();
    let alias_name = alias.as_ref().and_then(|aid| match tree.get(*aid) {
        Ok(ParseNode::Alias { aliasname, .. }) => Some(aliasname.as_str()),
        _ => None,
    });
    let ns = relations.namespace("public")?;
    let table_oid = relations.relation(ns, table_name)?;
    let pk_attnums = relations.primary_key(table_oid);
    let &[pk_attnum] = pk_attnums.as_slice() else {
        return None;
    };
    let cols = relations.columns(table_oid);
    let pk_col = cols.get(pk_attnum.checked_sub(1)?)?;

    // Extract single `SET col = <expr>`.
    let &target_id = target_list.first()?;
    let Ok(ParseNode::ResTarget {
        name: Some(target_col_raw),
        indirection,
        val: Some(rhs_id),
        ..
    }) = tree.get(target_id)
    else {
        return None;
    };
    if !indirection.is_empty() {
        return None;
    }
    let target_col = cols
        .iter()
        .find(|c| c.name.eq_ignore_ascii_case(target_col_raw))?;
    if target_col.name.eq_ignore_ascii_case(&pk_col.name) {
        return None;
    }
    let int_type = EscrowIntType::from_type_oid(target_col.type_oid)?;

    // Parse `col + val`, `col - val`, or `val + col`.
    let rhs_unpeeled = pg_ast_unpeel_casts(tree, *rhs_id);
    let Ok(ParseNode::AExprOp {
        name,
        lexpr: Some(lexpr),
        rexpr: Some(rexpr),
        ..
    }) = tree.get(rhs_unpeeled)
    else {
        return None;
    };
    let op = name.first().and_then(|n| match tree.get(*n) {
        Ok(ParseNode::String(s)) => Some(s.as_str()),
        _ => None,
    })?;
    let left_is_col = pg_ast_col_ref_name(tree, *lexpr, table_name, alias_name)
        .is_some_and(|c| c.eq_ignore_ascii_case(&target_col.name));
    let right_is_col = pg_ast_col_ref_name(tree, *rexpr, table_name, alias_name)
        .is_some_and(|c| c.eq_ignore_ascii_case(&target_col.name));
    let delta: i128 = match (op, left_is_col, right_is_col) {
        ("+", true, false) => pg_ast_int_operand(tree, *rexpr, params)?,
        ("+", false, true) => pg_ast_int_operand(tree, *lexpr, params)?,
        ("-", true, false) => pg_ast_int_operand(tree, *rexpr, params)?.checked_neg()?,
        _ => return None,
    };

    // Parse single PK equality `WHERE pk = <val>` or `<val> = pk`.
    let where_unpeeled = pg_ast_unpeel_casts(tree, *where_id);
    let Ok(ParseNode::AExprOp {
        name: wname,
        lexpr: Some(wl),
        rexpr: Some(wr),
        ..
    }) = tree.get(where_unpeeled)
    else {
        return None;
    };
    let wop = wname.first().and_then(|n| match tree.get(*n) {
        Ok(ParseNode::String(s)) => Some(s.as_str()),
        _ => None,
    })?;
    if wop != "=" {
        return None;
    }
    let pk_left = pg_ast_col_ref_name(tree, *wl, table_name, alias_name)
        .is_some_and(|c| c.eq_ignore_ascii_case(&pk_col.name));
    let pk_right = pg_ast_col_ref_name(tree, *wr, table_name, alias_name)
        .is_some_and(|c| c.eq_ignore_ascii_case(&pk_col.name));
    let pk_key = match (pk_left, pk_right) {
        (true, false) => pg_ast_pk_operand_string(tree, *wr, pk_col.type_oid, params)?,
        (false, true) => pg_ast_pk_operand_string(tree, *wl, pk_col.type_oid, params)?,
        _ => return None,
    };

    Some(ExtractedEscrowUpdate {
        key: EscrowKey {
            table_oid,
            pk_key,
            col_name: target_col.name.to_ascii_lowercase(),
        },
        table_name: table_name.to_ascii_lowercase(),
        pk_column: pk_col.name.clone(),
        pk_type_oid: pk_col.type_oid,
        int_type,
        delta,
    })
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::sync::Arc;
    use std::time::Duration;

    use amphora_pg_analysis::{Column, Relations, Session as AnalysisSession, analyze};
    use amphora_pg_catalog::{PG_CATALOG_NAMESPACE, SearchPath};
    use amphora_pg_parser::gram;

    use super::*;
    use crate::postgres::catalog::{
        CONFIGURATION_LIMIT_EXCEEDED, CatalogError, DatabaseState, PgCatalog, TableRanges,
    };
    use crate::postgres::databases::{PgDatabase, PgDatabases};
    use crate::postgres::execute::{Executor, SessionRole};
    use crate::postgres::extended::{Message, Paired, Values};
    use crate::postgres::runtime::PgRuntime;
    use crate::postgres::session::{Flow, Statements};
    use crate::reshard::NodeId;
    use crate::reshard::directory::{Allocation, Change, Directory, Proposal};

    struct TestSchema {
        tables: BTreeMap<String, (u32, Vec<Column>, Vec<usize>)>,
    }

    impl TestSchema {
        fn new() -> Self {
            Self {
                tables: BTreeMap::new(),
            }
        }

        fn add(&mut self, name: &str, oid: u32, cols: &[(&str, u32, bool)], pk: &[usize]) {
            let columns = cols
                .iter()
                .map(|(n, ty, nn)| Column {
                    name: (*n).to_owned(),
                    type_oid: *ty,
                    typmod: -1,
                    not_null: *nn,
                })
                .collect();
            self.tables
                .insert(name.to_owned(), (oid, columns, pk.to_vec()));
        }
    }

    impl Relations for TestSchema {
        fn namespace(&self, name: &str) -> Option<u32> {
            match name {
                "pg_catalog" => Some(PG_CATALOG_NAMESPACE),
                "public" => Some(2200),
                _ => None,
            }
        }

        fn relation(&self, namespace: u32, name: &str) -> Option<u32> {
            (namespace == 2200)
                .then(|| self.tables.get(name).map(|(oid, _, _)| *oid))
                .flatten()
        }

        fn name(&self, oid: u32) -> Option<(u32, String)> {
            self.tables
                .iter()
                .find(|(_, (o, _, _))| *o == oid)
                .map(|(name, _)| (2200, name.clone()))
        }

        fn namespace_name(&self, oid: u32) -> Option<String> {
            match oid {
                PG_CATALOG_NAMESPACE => Some("pg_catalog".to_owned()),
                2200 => Some("public".to_owned()),
                _ => None,
            }
        }

        fn columns(&self, oid: u32) -> Vec<Column> {
            self.tables
                .values()
                .find(|(o, _, _)| *o == oid)
                .map_or_else(Vec::new, |(_, cols, _)| cols.clone())
        }

        fn primary_key(&self, relation: u32) -> Vec<usize> {
            self.tables
                .values()
                .find(|(o, _, _)| *o == relation)
                .map_or_else(Vec::new, |(_, _, pk)| pk.clone())
        }
    }

    fn extract_plan(schema: &TestSchema, sql: &str, param_types: &[u32]) -> RangePlan {
        let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let path = SearchPath::new(&["public"], "postgres", None, |n| schema.namespace(n));
        let session = AnalysisSession {
            path: &path,
            relations: schema,
            time_zone: &tz,
            now: None,
        };
        let (tree, stmts) = gram::parse(sql.as_bytes()).expect(sql);
        let query = analyze(&tree, stmts[0], &session, param_types).expect(sql);
        StatementKeyExtractor::extract(&query, schema)
    }

    fn extract_sqlstates(wire_bytes: &[u8]) -> Vec<String> {
        let mut out = Vec::new();
        let mut at = 0usize;
        while at + 5 <= wire_bytes.len() {
            let tag = wire_bytes[at];
            let len = u32::from_be_bytes(wire_bytes[at + 1..at + 5].try_into().unwrap()) as usize;
            let end = at + 1 + len;
            if end > wire_bytes.len() {
                break;
            }
            if tag == b'E' {
                let body = &wire_bytes[at + 5..end];
                let mut pos = 0;
                while pos < body.len() && body[pos] != 0 {
                    let field = body[pos];
                    pos += 1;
                    let nul = body[pos..]
                        .iter()
                        .position(|&b| b == 0)
                        .unwrap_or(body.len() - pos);
                    let text = std::str::from_utf8(&body[pos..pos + nul]).unwrap_or("");
                    if field == b'C' {
                        out.push(text.to_owned());
                    }
                    pos += nul + 1;
                }
            }
            at = end;
        }
        out
    }

    fn parse_text_rows(wire_bytes: &[u8]) -> Vec<Vec<Option<String>>> {
        let mut rows = Vec::new();
        let mut at = 0usize;
        while at + 5 <= wire_bytes.len() {
            let tag = wire_bytes[at];
            let len = u32::from_be_bytes(wire_bytes[at + 1..at + 5].try_into().unwrap()) as usize;
            let end = at + 1 + len;
            if end > wire_bytes.len() {
                break;
            }
            if tag == b'D' {
                let body = &wire_bytes[at + 5..end];
                let count =
                    usize::try_from(i16::from_be_bytes(body[0..2].try_into().unwrap())).unwrap();
                let mut pos = 2;
                let mut row = Vec::with_capacity(count);
                for _ in 0..count {
                    let flen = i32::from_be_bytes(body[pos..pos + 4].try_into().unwrap());
                    pos += 4;
                    if flen < 0 {
                        row.push(None);
                    } else {
                        let flen = usize::try_from(flen).unwrap();
                        row.push(Some(
                            String::from_utf8(body[pos..pos + flen].to_vec()).unwrap(),
                        ));
                        pos += flen;
                    }
                }
                rows.push(row);
            }
            at = end;
        }
        rows
    }

    fn encode_parse_msg(stmt: &str, sql: &str, types: &[u32]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(stmt.as_bytes());
        body.push(0);
        body.extend_from_slice(sql.as_bytes());
        body.push(0);
        body.extend_from_slice(&i16::try_from(types.len()).unwrap().to_be_bytes());
        for &oid in types {
            body.extend_from_slice(&oid.to_be_bytes());
        }
        body
    }

    fn encode_bind_values(params: &[Option<&str>]) -> Vec<u8> {
        let mut raw = Vec::new();
        raw.extend_from_slice(&0i16.to_be_bytes()); // 0 param formats (all text)
        raw.extend_from_slice(&i16::try_from(params.len()).unwrap().to_be_bytes());
        for p in params {
            match p {
                None => raw.extend_from_slice(&(-1i32).to_be_bytes()),
                Some(s) => {
                    raw.extend_from_slice(&i32::try_from(s.len()).unwrap().to_be_bytes());
                    raw.extend_from_slice(s.as_bytes());
                }
            }
        }
        raw.extend_from_slice(&0i16.to_be_bytes()); // 0 result formats (all text)
        raw
    }

    fn encode_bind_msg(portal: &str, stmt: &str, params: &[Option<&str>]) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(stmt.as_bytes());
        body.push(0);
        body.extend_from_slice(&encode_bind_values(params));
        body
    }

    fn encode_exec_msg(portal: &str) -> Vec<u8> {
        let mut body = Vec::new();
        body.extend_from_slice(portal.as_bytes());
        body.push(0);
        body.extend_from_slice(&0i32.to_be_bytes());
        body
    }

    fn split_accounts_table_ranges(
        home: GroupId,
        next_group: u64,
        split_group: GroupId,
        split_aid: i32,
        lead_home: NodeId,
        lead_split: NodeId,
    ) -> TableRanges {
        let dir = Directory::with_external_root(home, next_group, lead_home).unwrap();
        let mut tr = TableRanges::new(
            KeyMap::Ordered {
                column: 1,
                ty: KeyType::Int4,
            },
            dir,
        )
        .unwrap();
        let begin = tr
            .directory
            .propose_with_group(
                &Proposal::Split {
                    group: home,
                    at: signed_to_pos(i64::from(split_aid)),
                },
                Some(split_group),
            )
            .unwrap();
        let Change::Begin { ref op, .. } = begin else {
            panic!("expected Begin");
        };
        let op_id = op.id;
        tr.apply_change(&begin).unwrap();
        tr.apply_change(&Change::Cutover(op_id)).unwrap();
        tr.apply_change(&Change::Flip(op_id)).unwrap();
        tr.apply_change(&Change::End(op_id)).unwrap();
        tr.set_lead(split_group, lead_split).unwrap();
        tr
    }

    /// AC-T1.14.2 / T-T1.14.2: Interleaved cluster-wide group allocations (`A -> 4`, `B -> 5`,
    /// `A -> 6`) apply and cold-replay cleanly with zero `next_group` mismatch, standalone
    /// `Directory::new` keeps exact sequential validation, and `RangeMap`/`PgCatalog` refuse
    /// `CONTROL_GROUP_ID`, cross-table collisions, and cross-DB collisions.
    #[test]
    fn w49_1_interleaved_cluster_group_allocations_cold_replay_and_collision_refusal() {
        // Standalone sequential Directory still strictly rejects skipped group IDs.
        let mut seq_dir = Directory::new(NodeId(1));
        assert_eq!(seq_dir.allocation(), Allocation::Sequential);
        assert!(
            seq_dir
                .propose_with_group(
                    &Proposal::Split {
                        group: GroupId(0),
                        at: 100
                    },
                    Some(GroupId(2))
                )
                .is_err()
        );
        let seq_begin = seq_dir
            .propose(&Proposal::Split {
                group: GroupId(0),
                at: 100,
            })
            .unwrap();
        seq_dir.apply(&seq_begin).unwrap();

        // Cluster-wide PgCatalog with `app` (home = GroupId(2)) and `other` (home = GroupId(3)).
        let c0 = PgCatalog::initial(NodeId(1));
        let (c1, app_row) = c0
            .begin_create("app", "alice", NodeId(1), Some(41))
            .unwrap();
        assert_eq!(app_row.home, GroupId(2));
        let c2 = c1.finish_create("app", 1).unwrap();
        let (c3, other_row) = c2
            .begin_create("other", "alice", NodeId(2), Some(41))
            .unwrap();
        assert_eq!(other_row.home, GroupId(3));
        let c4 = c3.finish_create("other", 2).unwrap();
        assert_eq!(c4.next_group_id, 4);

        // Interleaved allocations across tables A (oid 16384) and B (oid 16385):
        // A -> GroupId(4), B -> GroupId(5), A -> GroupId(6).
        let (c5, g_a1) = c4
            .allocate_range_group("app", 16384, NodeId(2), Some(41))
            .unwrap();
        assert_eq!(g_a1, GroupId(4));
        let (c6, g_b1) = c5
            .allocate_range_group("app", 16385, NodeId(3), Some(41))
            .unwrap();
        assert_eq!(g_b1, GroupId(5));
        let (c7, g_a2) = c6
            .allocate_range_group("app", 16384, NodeId(3), Some(41))
            .unwrap();
        assert_eq!(g_a2, GroupId(6));
        assert_eq!(c7.next_group_id, 7);

        let dir_a = Directory::with_external_root(GroupId(2), 4, NodeId(1)).unwrap();
        let dir_b = Directory::with_external_root(GroupId(2), 4, NodeId(1)).unwrap();
        assert_eq!(dir_a.allocation(), Allocation::External);
        // External mode rejects missing explicit group ID on Split.
        assert!(
            dir_a
                .propose(&Proposal::Split {
                    group: GroupId(2),
                    at: signed_to_pos(100),
                })
                .is_err()
        );

        let mut log_a = Vec::new();
        let mut tr_a = TableRanges::new(
            KeyMap::Ordered {
                column: 1,
                ty: KeyType::Int4,
            },
            dir_a.clone(),
        )
        .unwrap();
        // Split A -> GroupId(4).
        let a_begin1 = tr_a
            .directory
            .propose_with_group(
                &Proposal::Split {
                    group: GroupId(2),
                    at: signed_to_pos(100),
                },
                Some(g_a1),
            )
            .unwrap();
        let Change::Begin { ref op, .. } = a_begin1 else {
            panic!()
        };
        let a_op1 = op.id;
        for ch in [
            a_begin1,
            Change::Cutover(a_op1),
            Change::Flip(a_op1),
            Change::End(a_op1),
        ] {
            tr_a.apply_change(&ch).unwrap();
            log_a.push(ch);
        }
        assert_eq!(tr_a.epoch.version, 1);

        // Split B -> GroupId(5) (interleaved!).
        let b_begin1 = dir_b
            .propose_with_group(
                &Proposal::Split {
                    group: GroupId(2),
                    at: signed_to_pos(500),
                },
                Some(g_b1),
            )
            .unwrap();
        let Change::Begin { ref op, .. } = b_begin1 else {
            panic!()
        };
        let b_op1 = op.id;
        let mut tr_b = TableRanges::new(
            KeyMap::Ordered {
                column: 1,
                ty: KeyType::Int4,
            },
            dir_b,
        )
        .unwrap();
        for ch in [
            b_begin1,
            Change::Cutover(b_op1),
            Change::Flip(b_op1),
            Change::End(b_op1),
        ] {
            tr_b.apply_change(&ch).unwrap();
        }

        // Second split on A -> GroupId(6) skips over GroupId(5) cleanly!
        let a_begin2 = tr_a
            .directory
            .propose_with_group(
                &Proposal::Split {
                    group: g_a1,
                    at: signed_to_pos(200),
                },
                Some(g_a2),
            )
            .unwrap();
        let Change::Begin { ref op, .. } = a_begin2 else {
            panic!()
        };
        let a_op2 = op.id;
        for ch in [
            a_begin2,
            Change::Cutover(a_op2),
            Change::Flip(a_op2),
            Change::End(a_op2),
        ] {
            tr_a.apply_change(&ch).unwrap();
            log_a.push(ch);
        }
        assert_eq!(tr_a.epoch.version, 2);
        assert_eq!(tr_a.directory.next_group(), 7);
        tr_a.set_lead(g_a2, NodeId(3)).unwrap();
        assert_eq!(tr_a.epoch.conf_version, 1);
        assert_eq!(tr_a.leader_of(g_a2), Some(NodeId(3)));

        // Cold replay from initial external root + recorded Change log reproduces exact state.
        let mut replayed = Directory::with_external_root(GroupId(2), 4, NodeId(1)).unwrap();
        for ch in &log_a {
            replayed.apply(ch).unwrap();
        }
        replayed.check().unwrap();
        assert_eq!(replayed, tr_a.directory);
        // Backwards external ID rejected.
        assert!(
            replayed
                .propose_with_group(
                    &Proposal::Split {
                        group: g_a2,
                        at: signed_to_pos(300),
                    },
                    Some(GroupId(5)),
                )
                .is_err()
        );

        // Install both tables into PgCatalog and round-trip encode/decode cleanly.
        let c8 = c7.set_table_ranges("app", 16384, tr_a.clone()).unwrap();
        let c9 = c8.set_table_ranges("app", 16385, tr_b.clone()).unwrap();
        assert!(c9.reserved_groups.is_empty());
        assert_eq!(
            c9.distinct_physical_groups(),
            BTreeSet::from([
                GroupId(1),
                GroupId(2),
                GroupId(3),
                GroupId(4),
                GroupId(5),
                GroupId(6)
            ])
        );
        let bytes = c9.encode().unwrap();
        assert_eq!(PgCatalog::decode(&bytes).unwrap(), c9);

        // Boundary refusals:
        // 1. Non-home CONTROL_GROUP_ID (GroupId(1)) refused by RangeMap::set_table AND decode!
        let mut bad_ctrl_dir = Directory::new(NodeId(1));
        let ctrl_split = bad_ctrl_dir
            .propose(&Proposal::Split {
                group: GroupId(0),
                at: 50,
            })
            .unwrap();
        bad_ctrl_dir.apply(&ctrl_split).unwrap(); // makes GroupId(1)!
        let bad_ctrl_tr = TableRanges::new(
            KeyMap::Ordered {
                column: 1,
                ty: KeyType::Int4,
            },
            bad_ctrl_dir,
        )
        .unwrap();
        let mut rm = RangeMap::default();
        assert!(matches!(
            rm.set_table(GroupId(2), 16384, bad_ctrl_tr.clone()),
            Err(CatalogError::InvalidRange { .. })
        ));
        let mut corrupt_cat = c9.clone();
        let mut bad_row = (*corrupt_cat.databases["app"]).clone();
        bad_row.ranges.tables.insert(16399, bad_ctrl_tr);
        corrupt_cat
            .databases
            .insert("app".to_owned(), Arc::new(bad_row));
        assert!(corrupt_cat.validate_ranges().is_err());
        let corrupt_bytes = corrupt_cat.encode().unwrap();
        assert!(PgCatalog::decode(&corrupt_bytes).is_err());

        // 2. Duplicate non-home range group collision between tables A and B refused!
        assert!(matches!(
            c9.set_table_ranges("app", 16390, tr_b.clone()),
            Err(CatalogError::InvalidRange { .. })
        ));

        // 3. Cross-DB collision refused!
        assert!(matches!(
            c9.set_table_ranges("other", 16391, tr_b),
            Err(CatalogError::InvalidRange { .. })
        ));
    }

    /// AC-T1.14.2 / T-T1.14.2: Physical WAL admission enforces `max_groups` across `CONTROL_GROUP_ID`,
    /// database homes, `TableRanges` groups, `local_holders`, and reserved targets in BOTH
    /// allocation orders at the exact last slot (`53400` before committing any catalog mutation).
    #[test]
    fn w49_1_physical_wal_admission_enforces_cap_across_homes_ranges_and_local_holders() {
        const CAP: usize = 41;

        // Build 40 homes (1 control + 39 user DBs = 40 distinct physical groups).
        let mut cat40 = PgCatalog::initial(NodeId(1));
        for idx in 1..=39u32 {
            let name = format!("db_{idx}");
            let (next, row) = cat40
                .begin_create(&name, "alice", NodeId(1), Some(CAP))
                .unwrap();
            let DatabaseState::Creating { op } = row.state else {
                panic!()
            };
            cat40 = next.finish_create(&name, op).unwrap();
        }
        assert_eq!(cat40.distinct_physical_groups().len(), 40);

        // Order 1: 40 homes + 1 range allocation (slot 41) -> CREATE DATABASE fails 53400!
        let (cat40_plus_range, range_g) = cat40
            .allocate_range_group("db_1", 16384, NodeId(1), Some(CAP))
            .unwrap();
        assert_eq!(range_g, GroupId(41));
        assert_eq!(cat40_plus_range.distinct_physical_groups().len(), CAP);
        let err_create = cat40_plus_range
            .begin_create("db_40", "alice", NodeId(1), Some(CAP))
            .unwrap_err();
        assert_eq!(err_create.to_pg_error().code, CONFIGURATION_LIMIT_EXCEEDED);
        assert!(!cat40_plus_range.databases.contains_key("db_40"));

        // Installing that allocated group into TableRanges + local_holders deduplicates cleanly at 41.
        let tr = split_accounts_table_ranges(
            cat40_plus_range.databases["db_1"].home,
            41,
            range_g,
            50_000,
            NodeId(1),
            NodeId(2),
        );
        let cat_with_tr = cat40_plus_range
            .set_table_ranges("db_1", 16384, tr)
            .unwrap();
        assert_eq!(cat_with_tr.distinct_physical_groups().len(), CAP);
        let cat_with_holder = cat_with_tr
            .add_local_holder("db_1", range_g, Some(CAP))
            .unwrap();
        assert_eq!(cat_with_holder.distinct_physical_groups().len(), CAP);
        assert_eq!(
            cat_with_holder
                .begin_create("db_40", "alice", NodeId(1), Some(CAP))
                .unwrap_err()
                .to_pg_error()
                .code,
            CONFIGURATION_LIMIT_EXCEEDED
        );

        // Even after ranges are emptied while `local_holders` still holds `range_g`, slot 41 stays counted!
        let mut cat_holder_only = cat_with_holder.clone();
        let mut db1_row = (*cat_holder_only.databases["db_1"]).clone();
        db1_row.ranges.remove_table(16384);
        cat_holder_only
            .databases
            .insert("db_1".to_owned(), Arc::new(db1_row));
        assert!(cat_holder_only.databases["db_1"].ranges.is_empty());
        assert_eq!(cat_holder_only.distinct_physical_groups().len(), CAP);
        assert_eq!(
            cat_holder_only
                .begin_create("db_40", "alice", NodeId(1), Some(CAP))
                .unwrap_err()
                .to_pg_error()
                .code,
            CONFIGURATION_LIMIT_EXCEEDED
        );
        assert_eq!(
            cat_holder_only
                .allocate_range_group("db_1", 16384, NodeId(1), Some(CAP))
                .unwrap_err()
                .to_pg_error()
                .code,
            CONFIGURATION_LIMIT_EXCEEDED
        );

        // Order 2: 41 homes -> allocate_range_group fails 53400 before advancing next_group_id!
        let (cat41_creating, row40) = cat40
            .begin_create("db_40", "alice", NodeId(1), Some(CAP))
            .unwrap();
        let DatabaseState::Creating { op } = row40.state else {
            panic!()
        };
        let cat41 = cat41_creating.finish_create("db_40", op).unwrap();
        assert_eq!(cat41.distinct_physical_groups().len(), CAP);
        let next_before = cat41.next_group_id;
        let err_alloc = cat41
            .allocate_range_group("db_1", 16384, NodeId(1), Some(CAP))
            .unwrap_err();
        assert_eq!(err_alloc.to_pg_error().code, CONFIGURATION_LIMIT_EXCEEDED);
        assert_eq!(cat41.next_group_id, next_before);
    }

    /// AC-T1.14.2 / T-T1.14.2: Real composite PK DDL (`CREATE TABLE ... PRIMARY KEY (b, a)` AND
    /// `ALTER TABLE ... ADD PRIMARY KEY (b, a)`) executes end-to-end preserving exact `(b, a)` PK
    /// order and enforcing uniqueness (`23505`), and PG-equality-normalized hashed & cross-type
    /// ordered routing satisfy `a =_pg b => pos(a) == pos(b)`.
    #[test]
    fn w49_1_composite_pk_ddl_and_pg_equality_hashed_routing_work_end_to_end() {
        let dir = tempfile::tempdir().unwrap();
        let budget = crate::memory::process();
        let rt = PgRuntime::open(&dir.path().join("comp.db"), &budget, 4, false).unwrap();
        let role = SessionRole {
            name: "postgres",
            superuser: true,
        };
        let mut exec = rt.db.session(role, "UTC", 1).unwrap();

        let run = |exec: &mut Executor, sql: &str| -> Vec<u8> {
            let mut out = Vec::new();
            let flow = exec.simple_query(sql, &mut out).unwrap();
            assert_eq!(flow, Flow::Done, "{sql}");
            out
        };

        // 1. CREATE TABLE with composite PRIMARY KEY (b, a) != table column order (a, b).
        let out = run(
            &mut exec,
            "CREATE TABLE comp (a int NOT NULL, b text NOT NULL, v int, PRIMARY KEY (b, a))",
        );
        assert!(extract_sqlstates(&out).is_empty(), "{out:?}");
        assert_eq!(
            exec.catalog_primary_key_columns("comp"),
            vec![(2, type_oid::TEXT), (1, type_oid::INT4)],
            "PK metadata must preserve exact PK order (b, a), not table column order (a, b)"
        );

        // Insert distinct composite keys + reject duplicate (b, a) with 23505.
        assert!(
            extract_sqlstates(&run(&mut exec, "INSERT INTO comp VALUES (1, 'x', 10)")).is_empty()
        );
        assert!(
            extract_sqlstates(&run(&mut exec, "INSERT INTO comp VALUES (1, 'y', 20)")).is_empty()
        );
        assert!(
            extract_sqlstates(&run(&mut exec, "INSERT INTO comp VALUES (2, 'x', 30)")).is_empty()
        );
        assert_eq!(
            extract_sqlstates(&run(&mut exec, "INSERT INTO comp VALUES (1, 'x', 99)")),
            vec!["23505"]
        );
        assert_eq!(
            parse_text_rows(&run(
                &mut exec,
                "SELECT v FROM comp WHERE b = 'x' AND a = 1"
            )),
            vec![vec![Some("10".to_owned())]]
        );
        assert!(
            extract_sqlstates(&run(
                &mut exec,
                "UPDATE comp SET v = 42 WHERE a = 1 AND b = 'x'"
            ))
            .is_empty()
        );
        assert_eq!(
            extract_sqlstates(&run(
                &mut exec,
                "UPDATE comp SET a = 2 WHERE b = 'x' AND a = 1"
            )),
            vec!["23505"]
        );

        // 2. ALTER TABLE ... ADD PRIMARY KEY (b, a) on bpchar + int4 columns.
        assert!(
            extract_sqlstates(&run(
                &mut exec,
                "CREATE TABLE alt (a int NOT NULL, b char(4) NOT NULL, v int)"
            ))
            .is_empty()
        );
        assert!(
            extract_sqlstates(&run(&mut exec, "ALTER TABLE alt ADD PRIMARY KEY (b, a)")).is_empty()
        );
        assert_eq!(
            exec.catalog_primary_key_columns("alt"),
            vec![(2, type_oid::BPCHAR), (1, type_oid::INT4)]
        );
        assert!(
            extract_sqlstates(&run(&mut exec, "INSERT INTO alt VALUES (1, 'ab', 5)")).is_empty()
        );
        assert_eq!(
            extract_sqlstates(&run(&mut exec, "INSERT INTO alt VALUES (1, 'ab  ', 6)")),
            vec!["23505"]
        );

        // 3. PG-equality normalization: `a =_pg b => pos(a) == pos(b)`.
        let num_km = KeyMap::derive_for_pk(&[(1, type_oid::NUMERIC)]).unwrap();
        let p_1 = encode_key_pos(&num_km, &[KeyValue::Numeric("1".to_owned())]).unwrap();
        let p_1_0 = encode_key_pos(&num_km, &[KeyValue::Numeric("1.0".to_owned())]).unwrap();
        let p_1_00 = encode_key_pos(&num_km, &[KeyValue::Numeric("1.00".to_owned())]).unwrap();
        let p_1e0 = encode_key_pos(&num_km, &[KeyValue::Numeric("0.1e1".to_owned())]).unwrap();
        assert_eq!(p_1, p_1_0);
        assert_eq!(p_1, p_1_00);
        assert_eq!(p_1, p_1e0);
        let p_z = encode_key_pos(&num_km, &[KeyValue::Numeric("0".to_owned())]).unwrap();
        let p_neg_z = encode_key_pos(&num_km, &[KeyValue::Numeric("-0.00".to_owned())]).unwrap();
        assert_eq!(p_z, p_neg_z);

        let bp_km = KeyMap::derive_for_pk(&[(1, type_oid::BPCHAR)]).unwrap();
        assert_eq!(
            encode_key_pos(&bp_km, &[KeyValue::Bpchar("ab".to_owned())]).unwrap(),
            encode_key_pos(&bp_km, &[KeyValue::Bpchar("ab  ".to_owned())]).unwrap()
        );

        let f8_km = KeyMap::derive_for_pk(&[(1, type_oid::FLOAT8)]).unwrap();
        assert_eq!(
            encode_key_pos(&f8_km, &[KeyValue::Float8(-0.0)]).unwrap(),
            encode_key_pos(&f8_km, &[KeyValue::Float8(0.0)]).unwrap()
        );
        assert_eq!(
            encode_key_pos(&f8_km, &[KeyValue::Float8(f64::NAN)]).unwrap(),
            encode_key_pos(&f8_km, &[KeyValue::Float8(-f64::NAN)]).unwrap()
        );

        // Composite PK order sensitivity: `(b, a)` != `(a, b)`.
        let km_ba = KeyMap::derive_for_pk(&[(2, type_oid::TEXT), (1, type_oid::INT4)]).unwrap();
        let km_ab = KeyMap::derive_for_pk(&[(1, type_oid::INT4), (2, type_oid::TEXT)]).unwrap();
        assert_ne!(
            encode_key_pos(&km_ba, &[KeyValue::Text("x".to_owned()), KeyValue::Int4(1)]).unwrap(),
            encode_key_pos(&km_ab, &[KeyValue::Int4(1), KeyValue::Text("x".to_owned())]).unwrap(),
        );

        // 4. Cross-type ordered routing (`int4 = 2147483648::int8` -> Empty, `<` -> FullScan)
        //    and composite PK statement routing regardless of WHERE predicate order.
        let mut schema = TestSchema::new();
        schema.add(
            "items",
            16384,
            &[("id", type_oid::INT4, true), ("v", type_oid::INT4, false)],
            &[1],
        );
        schema.add(
            "comp",
            16385,
            &[
                ("a", type_oid::INT4, true),
                ("b", type_oid::BPCHAR, true),
                ("v", type_oid::INT4, false),
            ],
            &[2, 1],
        );
        let mut ranges = RangeMap::default();
        ranges
            .set_table(
                GroupId(2),
                16384,
                split_accounts_table_ranges(GroupId(2), 4, GroupId(4), 1_000, NodeId(1), NodeId(2)),
            )
            .unwrap();
        let comp_km = KeyMap::derive_for_pk(&[(2, type_oid::BPCHAR), (1, type_oid::INT4)]).unwrap();
        let comp_pos = encode_key_pos(
            &comp_km,
            &[KeyValue::Bpchar("ab".to_owned()), KeyValue::Int4(7)],
        )
        .unwrap();
        let comp_dir = Directory::with_external_root(GroupId(2), 5, NodeId(1)).unwrap();
        let cut = comp_pos.max(1);
        let ch = comp_dir
            .propose_with_group(
                &Proposal::Split {
                    group: GroupId(2),
                    at: cut,
                },
                Some(GroupId(5)),
            )
            .unwrap();
        let Change::Begin { ref op, .. } = ch else {
            panic!()
        };
        let op_id = op.id;
        let mut comp_tr = TableRanges::new(comp_km, comp_dir).unwrap();
        for c in [
            ch,
            Change::Cutover(op_id),
            Change::Flip(op_id),
            Change::End(op_id),
        ] {
            comp_tr.apply_change(&c).unwrap();
        }
        ranges.set_table(GroupId(2), 16385, comp_tr).unwrap();

        let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let empty_holders = BTreeSet::new();

        // `int4 = 2147483648::int8` -> Empty; `int4 < 2147483648::int8` -> FullScan!
        let eq_oob = extract_plan(
            &schema,
            "SELECT v FROM items WHERE id = 2147483648::int8",
            &[],
        );
        assert_eq!(
            route_statement(&ranges, &empty_holders, GroupId(2), None, &eq_oob, &[], &tz),
            RouteDecision::Empty
        );
        let lt_oob = extract_plan(
            &schema,
            "SELECT v FROM items WHERE id < 2147483648::int8",
            &[],
        );
        assert_eq!(
            route_statement(&ranges, &empty_holders, GroupId(2), None, &lt_oob, &[], &tz),
            RouteDecision::FullScan {
                groups: vec![GroupId(2), GroupId(4)]
            }
        );

        // Composite PK routes identically whether WHERE writes `(a, b)` or `(b, a)` or `'ab  '`!
        let q1 = extract_plan(&schema, "SELECT v FROM comp WHERE a = 7 AND b = 'ab'", &[]);
        let q2 = extract_plan(
            &schema,
            "SELECT v FROM comp WHERE b = 'ab  ' AND a = 7",
            &[],
        );
        let d1 = route_statement(&ranges, &empty_holders, GroupId(2), None, &q1, &[], &tz);
        let d2 = route_statement(&ranges, &empty_holders, GroupId(2), None, &q2, &[], &tz);
        assert_eq!(d1, d2);
        assert!(matches!(
            d1,
            RouteDecision::SingleGroup {
                group: GroupId(5),
                table_oid: Some(16385),
                ..
            }
        ));
    }

    /// AC-T1.14.2 / T-T1.14.2: Stock `pgbench` `simple-update` & `tpcb-like` statements and
    /// keyless `KeyMap::Local` `pgbench_history` route accurately, including empty `RangeMap` +
    /// non-empty `local_holders = {3}` visibility and live `range_epoch` bump on holder-only updates.
    #[test]
    fn w49_1_pgbench_statements_and_local_history_route_correctly() {
        let mut schema = TestSchema::new();
        schema.add(
            "pgbench_accounts",
            16384,
            &[
                ("aid", type_oid::INT4, true),
                ("bid", type_oid::INT4, false),
                ("abalance", type_oid::INT4, false),
                ("filler", type_oid::BPCHAR, false),
            ],
            &[1],
        );
        schema.add(
            "pgbench_tellers",
            16385,
            &[
                ("tid", type_oid::INT4, true),
                ("bid", type_oid::INT4, false),
                ("tbalance", type_oid::INT4, false),
            ],
            &[1],
        );
        schema.add(
            "pgbench_branches",
            16386,
            &[
                ("bid", type_oid::INT4, true),
                ("bbalance", type_oid::INT4, false),
            ],
            &[1],
        );
        schema.add(
            "pgbench_history",
            16387,
            &[
                ("tid", type_oid::INT4, false),
                ("bid", type_oid::INT4, false),
                ("aid", type_oid::INT4, false),
                ("delta", type_oid::INT4, false),
                ("mtime", type_oid::TIMESTAMP, false),
            ],
            &[],
        );

        let mut ranges = RangeMap::default();
        ranges
            .set_table(
                GroupId(2),
                16384,
                split_accounts_table_ranges(
                    GroupId(2),
                    4,
                    GroupId(4),
                    50_001,
                    NodeId(1),
                    NodeId(2),
                ),
            )
            .unwrap();
        let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();
        let empty_holders = BTreeSet::new();

        // Stock simple-update / tpcb-like statements.
        let upd_acct = extract_plan(
            &schema,
            "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
            &[type_oid::INT4, type_oid::INT4],
        );
        assert!(matches!(
            route_statement(
                &ranges,
                &empty_holders,
                GroupId(2),
                None,
                &upd_acct,
                &[Some(KeyValue::Int4(10)), Some(KeyValue::Int4(100))],
                &tz
            ),
            RouteDecision::SingleGroup {
                group: GroupId(2),
                table_oid: Some(16384),
                ..
            }
        ));
        assert!(matches!(
            route_statement(
                &ranges,
                &empty_holders,
                GroupId(2),
                None,
                &upd_acct,
                &[Some(KeyValue::Int4(10)), Some(KeyValue::Int4(75_000))],
                &tz
            ),
            RouteDecision::SingleGroup {
                group: GroupId(4),
                table_oid: Some(16384),
                ..
            }
        ));

        let sel_acct = extract_plan(
            &schema,
            "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
            &[type_oid::INT4],
        );
        assert!(matches!(
            route_statement(
                &ranges,
                &empty_holders,
                GroupId(2),
                None,
                &sel_acct,
                &[Some(KeyValue::Int4(75_000))],
                &tz
            ),
            RouteDecision::SingleGroup {
                group: GroupId(4),
                table_oid: Some(16384),
                ..
            }
        ));

        let upd_tel = extract_plan(
            &schema,
            "UPDATE pgbench_tellers SET tbalance = tbalance + $1 WHERE tid = $2",
            &[type_oid::INT4, type_oid::INT4],
        );
        assert!(matches!(
            route_statement(
                &ranges,
                &empty_holders,
                GroupId(2),
                None,
                &upd_tel,
                &[Some(KeyValue::Int4(10)), Some(KeyValue::Int4(1))],
                &tz
            ),
            RouteDecision::SingleGroup {
                group: GroupId(2),
                table_oid: Some(16385),
                epoch: None,
            }
        ));

        // KeyMap::Local INSERT routes to txn_group (or home when none).
        let ins_hist = extract_plan(
            &schema,
            "INSERT INTO pgbench_history (tid, bid, aid, delta, mtime) VALUES ($1, $2, $3, $4, CURRENT_TIMESTAMP)",
            &[
                type_oid::INT4,
                type_oid::INT4,
                type_oid::INT4,
                type_oid::INT4,
            ],
        );
        assert!(matches!(
            route_statement(
                &ranges,
                &empty_holders,
                GroupId(2),
                Some(GroupId(4)),
                &ins_hist,
                &[],
                &tz
            ),
            RouteDecision::SingleGroup {
                group: GroupId(4),
                table_oid: Some(16387),
                ..
            }
        ));
        assert!(matches!(
            route_statement(
                &ranges,
                &empty_holders,
                GroupId(2),
                None,
                &ins_hist,
                &[],
                &tz
            ),
            RouteDecision::SingleGroup {
                group: GroupId(2),
                table_oid: Some(16387),
                ..
            }
        ));

        // KeyMap::Local SELECT scans {home} U active_range_groups U local_holders — EVEN WHEN
        // `ranges.is_empty()` and only `local_holders = {3}` is non-empty (Rev-3 #6)!
        let sel_hist = extract_plan(&schema, "SELECT SUM(delta) FROM pgbench_history", &[]);
        assert_eq!(
            route_statement(
                &ranges,
                &empty_holders,
                GroupId(2),
                None,
                &sel_hist,
                &[],
                &tz
            ),
            RouteDecision::MultiGroup {
                groups: vec![GroupId(2), GroupId(4)]
            }
        );
        let empty_ranges = RangeMap::default();
        let holders_only = BTreeSet::from([GroupId(3)]);
        assert_eq!(
            route_statement(
                &empty_ranges,
                &holders_only,
                GroupId(2),
                None,
                &sel_hist,
                &[],
                &tz
            ),
            RouteDecision::MultiGroup {
                groups: vec![GroupId(2), GroupId(3)]
            }
        );

        // Unsupported split DML shapes fail closed cleanly.
        let upd_pk = extract_plan(
            &schema,
            "UPDATE pgbench_accounts SET aid = 99 WHERE aid = 1",
            &[],
        );
        assert!(matches!(
            route_statement(&ranges, &empty_holders, GroupId(2), None, &upd_pk, &[], &tz),
            RouteDecision::UnsupportedSplit { .. }
        ));
        let ins_no_pk = extract_plan(
            &schema,
            "INSERT INTO pgbench_accounts (abalance) VALUES (10)",
            &[],
        );
        assert!(matches!(
            route_statement(
                &ranges,
                &empty_holders,
                GroupId(2),
                None,
                &ins_no_pk,
                &[],
                &tz
            ),
            RouteDecision::UnsupportedSplit { .. }
        ));

        // Live PgDatabase::range_epoch advances on holder-only changes even when `ranges` is empty!
        let dir = tempfile::tempdir().unwrap();
        let budget = crate::memory::process();
        let ctrl_rt = PgRuntime::open(&dir.path().join("ctrl.db"), &budget, 4, false).unwrap();
        let dbs = PgDatabases::standalone(ctrl_rt, Duration::from_secs(10));
        let (c1, app_row) = dbs
            .catalog()
            .begin_create("app", "alice", NodeId(1), Some(41))
            .unwrap();
        let c2 = c1.finish_create("app", 1).unwrap();
        dbs.set_catalog(Arc::new(c2.clone()));
        let app_rt = PgRuntime::open(&dir.path().join("app.db"), &budget, 4, false).unwrap();
        let app_db = PgDatabase::new(Arc::clone(&app_row), app_rt);
        dbs.register_open(Arc::clone(&app_db));
        assert_eq!(app_db.range_epoch(), 0);

        let c3 = c2.add_local_holder("app", GroupId(3), Some(41)).unwrap();
        dbs.set_catalog(Arc::new(c3.clone()));
        assert_eq!(app_db.range_epoch(), 1);
        assert_eq!(
            app_db.live_ranges().local_holders,
            BTreeSet::from([GroupId(3)])
        );
        assert!(app_db.live_ranges().ranges.is_empty());

        let c4 = c3.remove_local_holder("app", GroupId(3)).unwrap();
        dbs.set_catalog(Arc::new(c4));
        assert_eq!(app_db.range_epoch(), 2);
        assert!(app_db.live_ranges().local_holders.is_empty());
    }

    /// AC-T1.14.2 / T-T1.14.2: A split racing `PgDatabases::register_open`, arriving after
    /// `Prepare`, arriving between `Bind` and `Execute` (including bound `SELECT` / `UPDATE`
    /// portals and materialized `FusedInsert`), OR arriving while rows are buffered in
    /// `FusedBatch` before `flush_fused` immediately re-derives and re-routes on the next run.
    #[test]
    fn w49_1_split_racing_register_and_between_bind_and_execute_reroutes_immediately() {
        let dir = tempfile::tempdir().unwrap();
        let budget = crate::memory::process();
        let role = SessionRole {
            name: "postgres",
            superuser: true,
        };

        // --- Scenario A: Split races `PgDatabases::register_open` against a stale pre-open row ---
        let ctrl_rt = PgRuntime::open(&dir.path().join("ctrl_a.db"), &budget, 4, false).unwrap();
        let dbs_a = PgDatabases::standalone(ctrl_rt, Duration::from_secs(10));
        let (c1, stale_spec_row) = dbs_a
            .catalog()
            .begin_create("app", "alice", NodeId(1), Some(41))
            .unwrap();
        let c2 = c1.finish_create("app", 1).unwrap();
        // Open `app` runtime using pre-split `stale_spec_row`, THEN split catalog BEFORE register_open!
        let app_rt = PgRuntime::open(&dir.path().join("app_a.db"), &budget, 4, false).unwrap();
        {
            let mut setup = app_rt.db.session(role, "UTC", 10).unwrap();
            let mut out = Vec::new();
            assert_eq!(
                setup
                    .simple_query(
                        "CREATE TABLE pgbench_accounts (aid int NOT NULL, abalance int NOT NULL, PRIMARY KEY (aid))",
                        &mut out
                    )
                    .unwrap(),
                Flow::Done
            );
            assert!(extract_sqlstates(&out).is_empty());
            out.clear();
            assert_eq!(
                setup
                    .simple_query(
                        "INSERT INTO pgbench_accounts VALUES (100, 10), (75000, 20)",
                        &mut out
                    )
                    .unwrap(),
                Flow::Done
            );
            assert!(extract_sqlstates(&out).is_empty());
        }
        let table_oid = {
            let setup = app_rt.db.session(role, "UTC", 11).unwrap();
            let public = setup.catalog.namespace("public").unwrap();
            setup.catalog.relation(public, "pgbench_accounts").unwrap()
        };
        let (c3, split_g) = c2
            .allocate_range_group("app", table_oid, NodeId(2), Some(41))
            .unwrap();
        let split_tr = split_accounts_table_ranges(
            stale_spec_row.home,
            c2.next_group_id,
            split_g,
            50_001,
            NodeId(1),
            NodeId(2),
        );
        let c4 = c3.set_table_ranges("app", table_oid, split_tr).unwrap();
        dbs_a.set_catalog(Arc::new(c4));

        // Now register with the STALE pre-split `stale_spec_row`!
        let app_db = PgDatabase::new(Arc::clone(&stale_spec_row), app_rt);
        assert_eq!(app_db.range_epoch(), 0);
        dbs_a.register_open(Arc::clone(&app_db));
        assert!(
            app_db.range_epoch() > 0,
            "register_open must sync live range_epoch from authoritative catalog, never stale spec.row"
        );
        assert!(!app_db.live_ranges().ranges.is_empty());

        let target = dbs_a.bind_login("app", "postgres").unwrap();
        let mut exec = target
            .home()
            .db
            .session(role, "UTC", 12)
            .unwrap()
            .with_database(target, Arc::clone(&dbs_a));
        // Querying aid = 75000 immediately routes to split_g (refused 0A000, never silently served).
        let mut out = Vec::new();
        let _ = exec.simple_query(
            "SELECT abalance FROM pgbench_accounts WHERE aid = 75000",
            &mut out,
        );
        assert_eq!(extract_sqlstates(&out), vec!["0A000"]);
        let (_, decision) = exec.last_route().unwrap();
        assert!(matches!(
            decision,
            RouteDecision::SingleGroup { group, .. } if group == split_g
        ));
        // Querying aid = 100 routes locally to home (GroupId(2)) and succeeds!
        out.clear();
        assert_eq!(
            exec.simple_query(
                "SELECT abalance FROM pgbench_accounts WHERE aid = 100",
                &mut out
            )
            .unwrap(),
            Flow::Done
        );
        assert!(extract_sqlstates(&out).is_empty());
        assert_eq!(parse_text_rows(&out), vec![vec![Some("10".to_owned())]]);
        drop(exec);

        // --- Scenarios B, C, D: Split after Prepare, between Bind & Execute, materialized insert,
        //     and buffered FusedBatch flush ---
        let ctrl_b = PgRuntime::open(&dir.path().join("ctrl_b.db"), &budget, 4, false).unwrap();
        let dbs_b = PgDatabases::standalone(ctrl_b, Duration::from_secs(10));
        let (cb1, row_b) = dbs_b
            .catalog()
            .begin_create("shop", "alice", NodeId(1), Some(41))
            .unwrap();
        let cb2 = cb1.finish_create("shop", 1).unwrap();
        dbs_b.set_catalog(Arc::new(cb2.clone()));
        let shop_rt = PgRuntime::open(&dir.path().join("shop_b.db"), &budget, 4, false).unwrap();
        let shop_db = PgDatabase::new(Arc::clone(&row_b), shop_rt);
        dbs_b.register_open(Arc::clone(&shop_db));
        assert_eq!(shop_db.range_epoch(), 0);

        let target_b = dbs_b.bind_login("shop", "postgres").unwrap();
        let mut exec_b = target_b
            .home()
            .db
            .session(role, "UTC", 20)
            .unwrap()
            .with_database(target_b, Arc::clone(&dbs_b));

        let mut out = Vec::new();
        assert_eq!(
            exec_b
                .simple_query(
                    "CREATE TABLE pgbench_accounts (aid int NOT NULL, abalance int NOT NULL, PRIMARY KEY (aid))",
                    &mut out
                )
                .unwrap(),
            Flow::Done
        );
        out.clear();
        assert_eq!(
            exec_b
                .simple_query(
                    "INSERT INTO pgbench_accounts VALUES (100, 10), (75000, 20)",
                    &mut out
                )
                .unwrap(),
            Flow::Done
        );
        let public_b = exec_b.catalog.namespace("public").unwrap();
        let oid_b = exec_b
            .catalog
            .relation(public_b, "pgbench_accounts")
            .unwrap();

        // Open 3 independent sessions while unsplit (`range_epoch == 0`):
        // - `exec_b` binds `p_sel` (`Run::Rows`)
        // - `exec_b_upd` binds `p_upd` (`Run::ChangeTemplate`)
        // - `exec_b_mat` binds & flushes `p_mat` (materialized `Run::FusedInsert`)
        let target_b_upd = dbs_b.bind_login("shop", "postgres").unwrap();
        let mut exec_b_upd = target_b_upd
            .home()
            .db
            .session(role, "UTC", 21)
            .unwrap()
            .with_database(target_b_upd, Arc::clone(&dbs_b));
        let target_b_mat = dbs_b.bind_login("shop", "postgres").unwrap();
        let mut exec_b_mat = target_b_mat
            .home()
            .db
            .session(role, "UTC", 22)
            .unwrap()
            .with_database(target_b_mat, Arc::clone(&dbs_b));

        // Prepare SELECT on exec_b, UPDATE on exec_b_upd, and INSERT on exec_b_mat while unsplit (`range_epoch == 0`).
        for (exec, name, sql, oids) in [
            (
                &mut exec_b,
                "s_sel",
                "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
                &[type_oid::INT4][..],
            ),
            (
                &mut exec_b_upd,
                "s_upd",
                "UPDATE pgbench_accounts SET abalance = abalance + $1 WHERE aid = $2",
                &[type_oid::INT4, type_oid::INT4][..],
            ),
            (
                &mut exec_b_mat,
                "s_ins",
                "INSERT INTO pgbench_accounts (aid, abalance) VALUES ($1, $2)",
                &[type_oid::INT4, type_oid::INT4][..],
            ),
        ] {
            out.clear();
            let body = encode_parse_msg(name, sql, oids);
            assert_eq!(
                exec.extended(Message::read(b'P', &body).unwrap(), &mut out)
                    .unwrap(),
                Flow::Done
            );
            assert!(extract_sqlstates(&out).is_empty());
        }

        // Start explicit BEGIN on all 3 sessions so portals stay open across Bind -> split -> Execute!
        for exec in [&mut exec_b, &mut exec_b_upd, &mut exec_b_mat] {
            out.clear();
            assert_eq!(exec.simple_query("BEGIN", &mut out).unwrap(), Flow::Done);
        }

        // Bind `p_sel` (Run::Rows), `p_upd` (Run::ChangeTemplate), AND materialized `p_mat` (Run::FusedInsert)
        // ALL while unsplit (`range_epoch == 0`)!
        out.clear();
        let b_sel = encode_bind_msg("p_sel", "s_sel", &[Some("75000")]);
        assert_eq!(
            exec_b
                .extended(Message::read(b'B', &b_sel).unwrap(), &mut out)
                .unwrap(),
            Flow::Done
        );
        out.clear();
        let b_upd = encode_bind_msg("p_upd", "s_upd", &[Some("5"), Some("75000")]);
        assert_eq!(
            exec_b_upd
                .extended(Message::read(b'B', &b_upd).unwrap(), &mut out)
                .unwrap(),
            Flow::Done
        );
        out.clear();
        let b_mat = encode_bind_msg("p_mat", "s_ins", &[Some("75001"), Some("1")]);
        assert_eq!(
            exec_b_mat
                .extended(Message::read(b'B', &b_mat).unwrap(), &mut out)
                .unwrap(),
            Flow::Done
        );
        // Flush materializes `p_mat` into `Portal(Run::FusedInsert)` at `range_epoch == 0`!
        out.clear();
        assert_eq!(exec_b_mat.flush(&mut out).unwrap(), Flow::Done);

        // NOW split `pgbench_accounts` at `50001 -> GroupId(3)` BETWEEN Bind and Execute!
        let (cb3, split_g_b) = cb2
            .allocate_range_group("shop", oid_b, NodeId(2), Some(41))
            .unwrap();
        let split_tr_b = split_accounts_table_ranges(
            row_b.home,
            cb2.next_group_id,
            split_g_b,
            50_001,
            NodeId(1),
            NodeId(2),
        );
        let cb4 = cb3.set_table_ranges("shop", oid_b, split_tr_b).unwrap();
        dbs_b.set_catalog(Arc::new(cb4.clone()));
        assert_eq!(shop_db.range_epoch(), 1);

        // 1. Execute pre-split bound `p_sel` (Run::Rows): immediately detects epoch change & re-routes to split_g_b!
        out.clear();
        let e_sel = encode_exec_msg("p_sel");
        let _ = exec_b.extended(Message::read(b'E', &e_sel).unwrap(), &mut out);
        assert_eq!(extract_sqlstates(&out), vec!["0A000"]);
        assert!(matches!(
            exec_b.last_route(),
            Some((1, RouteDecision::SingleGroup { group, .. })) if group == split_g_b
        ));
        assert!(exec_b.route_reroutes() >= 1);

        // 2. Execute pre-split bound `p_upd` (Run::ChangeTemplate): immediately re-routes to split_g_b!
        out.clear();
        let e_upd = encode_exec_msg("p_upd");
        let _ = exec_b_upd.extended(Message::read(b'E', &e_upd).unwrap(), &mut out);
        assert_eq!(extract_sqlstates(&out), vec!["0A000"]);
        assert!(matches!(
            exec_b_upd.last_route(),
            Some((1, RouteDecision::SingleGroup { group, .. })) if group == split_g_b
        ));
        assert!(exec_b_upd.route_reroutes() >= 1);

        // 3. Execute pre-split materialized `p_mat` (Run::FusedInsert): immediately re-routes to split_g_b!
        out.clear();
        let e_mat = encode_exec_msg("p_mat");
        let _ = exec_b_mat.extended(Message::read(b'E', &e_mat).unwrap(), &mut out);
        assert_eq!(extract_sqlstates(&out), vec!["0A000"]);
        assert!(matches!(
            exec_b_mat.last_route(),
            Some((1, RouteDecision::SingleGroup { group, .. })) if group == split_g_b
        ));
        assert!(exec_b_mat.route_reroutes() >= 1);

        // Rollback failed blocks cleanly.
        for exec in [&mut exec_b, &mut exec_b_upd, &mut exec_b_mat] {
            out.clear();
            assert_eq!(exec.simple_query("ROLLBACK", &mut out).unwrap(), Flow::Done);
        }

        // Test `bind_execute` after Prepare-then-Split returns `Ok(None)` so live routing runs!
        let raw_vals = encode_bind_values(&[Some("75000")]);
        let paired = Paired {
            statement: "s_sel",
            values: Values::from_bytes(&raw_vals),
            describe: false,
            portal_ends: true,
            sync_len: 5,
            then: 0,
            pipeline: None,
        };
        out.clear();
        assert!(
            exec_b.bind_execute(paired, &mut out).unwrap().is_none(),
            "bind_execute must yield immediately once range_epoch != 0 so live routing executes"
        );

        // Test materialized `Run::FusedInsert` AND buffered `FusedBatch` across a fresh split!
        let ctrl_c = PgRuntime::open(&dir.path().join("ctrl_c.db"), &budget, 4, false).unwrap();
        let dbs_c = PgDatabases::standalone(ctrl_c, Duration::from_secs(10));
        let (cc1, row_c) = dbs_c
            .catalog()
            .begin_create("bufdb", "alice", NodeId(1), Some(41))
            .unwrap();
        let cc2 = cc1.finish_create("bufdb", 1).unwrap();
        dbs_c.set_catalog(Arc::new(cc2.clone()));
        let buf_rt = PgRuntime::open(&dir.path().join("buf_c.db"), &budget, 4, false).unwrap();
        let buf_db = PgDatabase::new(Arc::clone(&row_c), buf_rt);
        dbs_c.register_open(Arc::clone(&buf_db));

        let target_c = dbs_c.bind_login("bufdb", "postgres").unwrap();
        let mut exec_c = target_c
            .home()
            .db
            .session(role, "UTC", 30)
            .unwrap()
            .with_database(target_c, Arc::clone(&dbs_c));
        out.clear();
        assert_eq!(
            exec_c
                .simple_query(
                    "CREATE TABLE pgbench_accounts (aid int NOT NULL, abalance int NOT NULL, PRIMARY KEY (aid))",
                    &mut out
                )
                .unwrap(),
            Flow::Done
        );
        let public_c = exec_c.catalog.namespace("public").unwrap();
        let oid_c = exec_c
            .catalog
            .relation(public_c, "pgbench_accounts")
            .unwrap();
        out.clear();
        let p_ins = encode_parse_msg(
            "s_ins",
            "INSERT INTO pgbench_accounts (aid, abalance) VALUES ($1, $2)",
            &[type_oid::INT4, type_oid::INT4],
        );
        assert_eq!(
            exec_c
                .extended(Message::read(b'P', &p_ins).unwrap(), &mut out)
                .unwrap(),
            Flow::Done
        );

        // Buffer row `(75002, 9)` in `FusedBatch` (`Bind + Execute` WITHOUT `Sync`) while unsplit!
        out.clear();
        let b1 = encode_bind_msg("", "s_ins", &[Some("75002"), Some("9")]);
        assert_eq!(
            exec_c
                .extended(Message::read(b'B', &b1).unwrap(), &mut out)
                .unwrap(),
            Flow::Done
        );
        let e1 = encode_exec_msg("");
        assert_eq!(
            exec_c
                .extended(Message::read(b'E', &e1).unwrap(), &mut out)
                .unwrap(),
            Flow::Done
        );

        // NOW split `pgbench_accounts` BEFORE `Sync` triggers `flush_fused`!
        let (cc3, split_g_c) = cc2
            .allocate_range_group("bufdb", oid_c, NodeId(2), Some(41))
            .unwrap();
        let split_tr_c = split_accounts_table_ranges(
            row_c.home,
            cc2.next_group_id,
            split_g_c,
            50_001,
            NodeId(1),
            NodeId(2),
        );
        let cc4 = cc3.set_table_ranges("bufdb", oid_c, split_tr_c).unwrap();
        dbs_c.set_catalog(Arc::new(cc4));
        assert_eq!(buf_db.range_epoch(), 1);

        // `Sync` calls `flush_fused`, which MUST catch the epoch bump and refuse writing 75002 to home!
        out.clear();
        assert_eq!(exec_c.sync(&mut out).unwrap(), Flow::Done);
        assert_eq!(extract_sqlstates(&out), vec!["0A000"]);
        assert!(matches!(
            exec_c.last_route(),
            Some((1, RouteDecision::SingleGroup { group, .. })) if group == split_g_c
        ));
        // Prove 0 rows with aid = 75002 leaked onto home (inspect home directly without routing)!
        let mut raw_home_check = buf_db.home().db.session(role, "UTC", 31).unwrap();
        out.clear();
        assert_eq!(
            raw_home_check
                .simple_query(
                    "SELECT COUNT(*) FROM pgbench_accounts WHERE aid = 75002",
                    &mut out
                )
                .unwrap(),
            Flow::Done
        );
        assert_eq!(parse_text_rows(&out), vec![vec![Some("0".to_owned())]]);
        assert_eq!(parse_text_rows(&out), vec![vec![Some("0".to_owned())]]);
    }

    /// AC-T1.14.2 / T-T1.14.2: Unsplit database routing (`range_epoch == 0`, empty `RangeMap`
    /// and empty `local_holders`) allocates exact `0` heap bytes (`db::allocs::count_exact`).
    #[test]
    fn w49_1_unsplit_database_routing_allocates_exact_zero_heap_bytes() {
        let mut schema = TestSchema::new();
        schema.add(
            "pgbench_accounts",
            16384,
            &[
                ("aid", type_oid::INT4, true),
                ("abalance", type_oid::INT4, false),
            ],
            &[1],
        );
        let plan = extract_plan(
            &schema,
            "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
            &[type_oid::INT4],
        );
        let empty_ranges = RangeMap::default();
        let empty_holders = BTreeSet::new();
        let params = [Some(KeyValue::Int4(42))];
        let tz = amphora_pg_analysis::tz::time_zone("UTC").unwrap();

        // 1. Pure `route_statement` shortcut allocates exact 0 heap allocations.
        let (decision, pure_allocs) = crate::db::allocs::count_exact(|| {
            route_statement(
                &empty_ranges,
                &empty_holders,
                GroupId(2),
                None,
                &plan,
                &params,
                &tz,
            )
        });
        assert_eq!(decision, RouteDecision::Home(GroupId(2)));
        assert_eq!(
            pure_allocs, 0,
            "unsplit route_statement must allocate exact 0 heap bytes, got {pure_allocs}"
        );

        // 2. Live `PgDatabase::range_epoch()` and `Executor::current_range_epoch()` allocate exact 0.
        let dir = tempfile::tempdir().unwrap();
        let budget = crate::memory::process();
        let ctrl_rt = PgRuntime::open(&dir.path().join("ctrl_z.db"), &budget, 4, false).unwrap();
        let dbs = PgDatabases::standalone(ctrl_rt, Duration::from_secs(10));
        let target = dbs.bind_login("postgres", "postgres").unwrap();
        let role = SessionRole {
            name: "postgres",
            superuser: true,
        };
        let mut exec = target
            .home()
            .db
            .session(role, "UTC", 40)
            .unwrap()
            .with_database(target, Arc::clone(&dbs));

        let (epoch, epoch_allocs) = crate::db::allocs::count_exact(|| exec.current_range_epoch());
        assert_eq!(epoch, 0);
        assert_eq!(
            epoch_allocs, 0,
            "lock-free current_range_epoch() must allocate exact 0 heap bytes, got {epoch_allocs}"
        );

        // 3. Warm `bind_execute` single-int point SELECT on an unsplit bound PgDatabase allocates exact 0!
        let mut out = Vec::with_capacity(4096);
        assert_eq!(
            exec.simple_query(
                "CREATE TABLE pgbench_accounts (aid int NOT NULL, abalance int NOT NULL, PRIMARY KEY (aid))",
                &mut out
            )
            .unwrap(),
            Flow::Done
        );
        out.clear();
        assert_eq!(
            exec.simple_query("INSERT INTO pgbench_accounts VALUES (42, 777)", &mut out)
                .unwrap(),
            Flow::Done
        );
        out.clear();
        let p_sel = encode_parse_msg(
            "s1",
            "SELECT abalance FROM pgbench_accounts WHERE aid = $1",
            &[type_oid::INT4],
        );
        assert_eq!(
            exec.extended(Message::read(b'P', &p_sel).unwrap(), &mut out)
                .unwrap(),
            Flow::Done
        );
        let raw_vals = encode_bind_values(&[Some("42")]);
        // Warm compile once.
        out.clear();
        let warm_paired = Paired {
            statement: "s1",
            values: Values::from_bytes(&raw_vals),
            describe: false,
            portal_ends: true,
            sync_len: 5,
            then: 0,
            pipeline: None,
        };
        assert_eq!(
            exec.bind_execute(warm_paired, &mut out).unwrap(),
            Some(Flow::Done)
        );
        assert_eq!(parse_text_rows(&out), vec![vec![Some("777".to_owned())]]);

        // Measure steady-state warm `bind_execute` with exact zero-allocation counter!
        out.clear();
        let (flow, exec_allocs) = crate::db::allocs::count_exact(|| {
            let paired = Paired {
                statement: "s1",
                values: Values::from_bytes(&raw_vals),
                describe: false,
                portal_ends: true,
                sync_len: 5,
                then: 0,
                pipeline: None,
            };
            exec.bind_execute(paired, &mut out)
        });
        assert_eq!(flow.unwrap(), Some(Flow::Done));
        assert_eq!(parse_text_rows(&out), vec![vec![Some("777".to_owned())]]);
        assert_eq!(
            exec_allocs, 0,
            "warm unsplit bind_execute must allocate exact 0 heap bytes, got {exec_allocs}"
        );
    }

    #[test]
    fn unique_key_pg19_normalization_and_owner_distribution() {
        // NUMERIC: 1.0 == 1.00 == +01.000, -0.0 == 0.0, distinct from 1.01
        let n1 = encode_unique_key(
            &[(
                type_oid::NUMERIC,
                Some(&key_value_from_pg_text(type_oid::NUMERIC, "1.0").unwrap()),
            )],
            false,
        )
        .unwrap()
        .unwrap();
        let n2 = encode_unique_key(
            &[(
                type_oid::NUMERIC,
                Some(&key_value_from_pg_text(type_oid::NUMERIC, "1.00").unwrap()),
            )],
            false,
        )
        .unwrap()
        .unwrap();
        let n3 = encode_unique_key(
            &[(
                type_oid::NUMERIC,
                Some(&key_value_from_pg_text(type_oid::NUMERIC, "+01.000").unwrap()),
            )],
            false,
        )
        .unwrap()
        .unwrap();
        let n4 = encode_unique_key(
            &[(
                type_oid::NUMERIC,
                Some(&key_value_from_pg_text(type_oid::NUMERIC, "1.01").unwrap()),
            )],
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(n1, n2);
        assert_eq!(n1, n3);
        assert_ne!(n1, n4);

        let nz1 = encode_unique_key(
            &[(
                type_oid::NUMERIC,
                Some(&key_value_from_pg_text(type_oid::NUMERIC, "-0.00").unwrap()),
            )],
            false,
        )
        .unwrap()
        .unwrap();
        let nz2 = encode_unique_key(
            &[(
                type_oid::NUMERIC,
                Some(&key_value_from_pg_text(type_oid::NUMERIC, "0").unwrap()),
            )],
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(nz1, nz2);

        // FLOAT8: -0.0 == 0.0
        let f1 = encode_unique_key(
            &[(
                type_oid::FLOAT8,
                Some(&key_value_from_pg_text(type_oid::FLOAT8, "-0.0").unwrap()),
            )],
            false,
        )
        .unwrap()
        .unwrap();
        let f2 = encode_unique_key(
            &[(
                type_oid::FLOAT8,
                Some(&key_value_from_pg_text(type_oid::FLOAT8, "0.0").unwrap()),
            )],
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(f1, f2);

        // BPCHAR: trailing ASCII spaces ignored ('ab' == 'ab  ')
        let b1 = encode_unique_key(
            &[(type_oid::BPCHAR, Some(&KeyValue::Text("ab".to_owned())))],
            false,
        )
        .unwrap()
        .unwrap();
        let b2 = encode_unique_key(
            &[(type_oid::BPCHAR, Some(&KeyValue::Text("ab  ".to_owned())))],
            false,
        )
        .unwrap()
        .unwrap();
        assert_eq!(b1, b2);

        // NULLS DISTINCT returns None when any column is NULL; NULLS NOT DISTINCT returns Some!
        assert_eq!(
            encode_unique_key(&[(type_oid::TEXT, None)], false).unwrap(),
            None
        );
        let nd1 = encode_unique_key(&[(type_oid::TEXT, None)], true)
            .unwrap()
            .unwrap();
        let nd2 = encode_unique_key(&[(type_oid::TEXT, None)], true)
            .unwrap()
            .unwrap();
        assert_eq!(nd1, nd2);

        // Composite keys: (1, 'a') != (1, 'b'), and NULL in composite respects nulls_not_distinct.
        let c1 = encode_unique_key(
            &[
                (type_oid::INT4, Some(&KeyValue::Int4(1))),
                (type_oid::TEXT, Some(&KeyValue::Text("a".to_owned()))),
            ],
            false,
        )
        .unwrap()
        .unwrap();
        let c2 = encode_unique_key(
            &[
                (type_oid::INT4, Some(&KeyValue::Int4(1))),
                (type_oid::TEXT, Some(&KeyValue::Text("b".to_owned()))),
            ],
            false,
        )
        .unwrap()
        .unwrap();
        assert_ne!(c1, c2);
        assert_eq!(
            encode_unique_key(
                &[
                    (type_oid::INT4, Some(&KeyValue::Int4(1))),
                    (type_oid::TEXT, None)
                ],
                false,
            )
            .unwrap(),
            None
        );
        assert!(
            encode_unique_key(
                &[
                    (type_oid::INT4, Some(&KeyValue::Int4(1))),
                    (type_oid::TEXT, None)
                ],
                true,
            )
            .unwrap()
            .is_some()
        );

        // Deterministic distribution across 3 owning range groups.
        let groups = [GroupId(2), GroupId(3), GroupId(4)];
        let idx_id = unique_index_id("users", "users_email_key");
        let mut counts = [0usize; 3];
        for i in 0..90 {
            let norm = encode_unique_key(
                &[(
                    type_oid::TEXT,
                    Some(&KeyValue::Text(format!("u{i}@ex.com"))),
                )],
                false,
            )
            .unwrap()
            .unwrap();
            let owner = unique_key_owner_group_from_groups(&groups, idx_id, &norm).unwrap();
            let pos = groups.iter().position(|&g| g == owner).unwrap();
            counts[pos] += 1;
            // Determinism: second call returns identical owner.
            assert_eq!(
                unique_key_owner_group_from_groups(&groups, idx_id, &norm).unwrap(),
                owner
            );
        }
        assert!(
            counts.iter().all(|&c| c > 0),
            "keys must spread across all 3 ranges: {counts:?}"
        );
    }

    #[test]
    fn w49_7_escrow_allowance_conservation_and_replenish() {
        let owner = GroupId(2);
        let holders: BTreeSet<GroupId> = [GroupId(3), GroupId(4)].into_iter().collect();

        // Exact conservation across i64::MIN..=i64::MAX without overflow.
        let (min8, max8) = EscrowIntType::Int8.type_bounds();
        let parts =
            split_escrow_allowance(0, min8, max8, owner, &holders, None).expect("i64 bounds split");
        assert_eq!(parts.len(), 3);
        let sum_pos: i128 = parts.values().map(|a| a.pos_remaining).sum();
        let sum_neg: i128 = parts.values().map(|a| a.neg_remaining).sum();
        assert_eq!(sum_pos, max8);
        assert_eq!(sum_neg, -min8);

        // Preferred requester gets guaranteed headroom for replenish without false rejection.
        let parts_pref =
            split_escrow_allowance(400, 0, 500, owner, &holders, Some((GroupId(3), 90)))
                .expect("preferred replenish split");
        assert!(parts_pref[&GroupId(3)].pos_remaining >= 90);
        let sum_pos_pref: i128 = parts_pref.values().map(|a| a.pos_remaining).sum();
        let sum_neg_pref: i128 = parts_pref.values().map(|a| a.neg_remaining).sum();
        assert_eq!(sum_pos_pref, 100);
        assert_eq!(sum_neg_pref, 400);

        // Local delta application preserves `delta_sum + pos_remaining = const` and
        // `delta_sum - neg_remaining = const`.
        let p3 = parts_pref[&GroupId(3)];
        let LocalApplyOutcome::Applied {
            new_delta_sum,
            new_pos_remaining,
            new_neg_remaining,
        } = apply_local_escrow_delta(0, p3.pos_remaining, p3.neg_remaining, 90).unwrap()
        else {
            panic!("expected Applied");
        };
        assert_eq!(new_delta_sum, 90);
        assert_eq!(new_delta_sum + new_pos_remaining, p3.pos_remaining);
        assert_eq!(new_delta_sum - new_neg_remaining, -p3.neg_remaining);
        assert_eq!(
            apply_local_escrow_delta(new_delta_sum, new_pos_remaining, new_neg_remaining, 200),
            Some(LocalApplyOutcome::AllowanceExhausted)
        );

        // Post-fold evaluation distinguishes 22003 vs 23514 vs Valid. SMALLINT is covered here
        // rather than over the wire: `crates/pg-analysis` has no int2 functions (`D-W49-7-1`).
        let (min2, max2) = EscrowIntType::Int2.type_bounds();
        assert_eq!((min2, max2), (-32_768, 32_767));
        assert_eq!(
            EscrowIntType::from_type_oid(type_oid::INT2),
            Some(EscrowIntType::Int2)
        );
        assert_eq!(
            EscrowIntType::Int2.overflow_message(),
            "smallint out of range"
        );
        assert_eq!(
            evaluate_post_fold_delta(32_760, 10, min2, max2, min2, max2),
            PostFoldEvaluation::TypeOverflow
        );
        assert_eq!(
            evaluate_post_fold_delta(32_760, 7, min2, max2, min2, max2),
            PostFoldEvaluation::Valid(32_767)
        );
        assert_eq!(
            evaluate_post_fold_delta(-32_760, -10, min2, max2, min2, max2),
            PostFoldEvaluation::TypeOverflow
        );
        assert_eq!(
            evaluate_post_fold_delta(-32_760, -8, min2, max2, min2, max2),
            PostFoldEvaluation::Valid(-32_768)
        );
        assert_eq!(
            evaluate_post_fold_delta(32_760, 10, min2, max2, 0, 32_767),
            PostFoldEvaluation::TypeOverflow
        );
        assert_eq!(
            evaluate_post_fold_delta(490, 20, min2, max2, 0, 500),
            PostFoldEvaluation::CheckViolation
        );
        assert_eq!(
            evaluate_post_fold_delta(490, 10, min2, max2, 0, 500),
            PostFoldEvaluation::Valid(500)
        );
    }

    #[test]
    fn w49_7_check_constraint_bound_parsing_and_fail_closed() {
        let parse_expr = |s: &str| -> engine_ast::Expr {
            let sql = format!("SELECT {s}");
            let mut p = amphora_engine_parser::parser::Parser::new(sql.as_bytes());
            let cmd = p.next_cmd().unwrap().unwrap();
            let amphora_engine_parser::ast::Cmd::Stmt(amphora_engine_parser::ast::Stmt::Select(
                sel,
            )) = cmd
            else {
                panic!("expected select");
            };
            let amphora_engine_parser::ast::OneSelect::Select { columns, .. } = sel.body.select
            else {
                panic!("expected core select");
            };
            let amphora_engine_parser::ast::ResultColumn::Expr(expr, _) =
                columns.into_iter().next().unwrap()
            else {
                panic!("expected expr");
            };
            *expr
        };

        let e_range = parse_expr("balance >= 0 AND balance <= 500");
        assert_eq!(
            parse_check_bounds_for_column(&[&e_range], "balance"),
            EscrowCheckEligibility::Eligible {
                min: Some(0),
                max: Some(500),
            }
        );

        let e_strict = parse_expr("balance > -10 AND balance < 100");
        assert_eq!(
            parse_check_bounds_for_column(&[&e_strict], "balance"),
            EscrowCheckEligibility::Eligible {
                min: Some(-9),
                max: Some(99),
            }
        );

        let e_between = parse_expr("balance BETWEEN 5 AND 25 AND balance IS NOT NULL");
        assert_eq!(
            parse_check_bounds_for_column(&[&e_between], "balance"),
            EscrowCheckEligibility::Eligible {
                min: Some(5),
                max: Some(25),
            }
        );

        // Unrelated column CHECK does not disqualify `balance`.
        let e_other = parse_expr("other_col != 0");
        assert_eq!(
            parse_check_bounds_for_column(&[&e_other], "balance"),
            EscrowCheckEligibility::Eligible {
                min: None,
                max: None,
            }
        );

        // Unsupported expressions touching `balance` MUST fail closed (`Ineligible`).
        for bad in [
            "balance >= 0 OR balance <= -10",
            "balance + other_col >= 0",
            "abs(balance) <= 100",
            "balance != 13",
        ] {
            let e = parse_expr(bad);
            assert_eq!(
                parse_check_bounds_for_column(&[&e], "balance"),
                EscrowCheckEligibility::Ineligible,
                "expected Ineligible for `{bad}`"
            );
        }
    }
}
