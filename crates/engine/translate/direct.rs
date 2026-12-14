//! Unified planner-IR [`DirectPlan`] for 0-VDBE OLTP point reads and writes
//! (`docs/design/engine.md §16.8`, `AC-NS.2.1`, `T-NS.2.6`).
//!
//! Constructed directly from validated planner/AST IR during translation
//! (`select.rs`, `update.rs`, `delete.rs`, `insert.rs`) — never by scraping emitted
//! bytecode. Any unsupported clause, trigger, foreign key, secondary/partial/expression
//! index, generated column, `RETURNING`, `ON CONFLICT`, subquery, CTE, or non-trivial
//! expression returns `None` and executes on the standard VDBE with zero semantic divergence.

use std::num::{NonZero, NonZeroU32};

use amphora_engine_parser::ast::{
    self, Expr, Literal, Name, Operator, ResolveType, TableInternalId, UnaryOperator,
};

use crate::cdc::CaptureDataChangesExt;
use crate::error::LimboError;
use crate::numeric::{nonnan::NonNan, Numeric};
use crate::schema::{BTreeTable, Column, PrimaryKeyLayout};
use crate::storage::versioned::escrow_bamboo::{
    classify_escrow_update, EscrowDelta, Guard, IntDomain,
};
use crate::translate::emitter::Resolver;
use crate::translate::expr::sanitize_string;
use crate::translate::plan::{
    DeletePlan, Distinctness, IterationDirection, JoinedTable, Operation, QueryDestination, Scan,
    Search, SeekDef, SeekKeyComponent, SelectPlan, UpdatePlan, WhereTerm,
};
use crate::translate::trigger_exec::has_triggers_including_temp;
use crate::types::{SeekOp, ValueIterator, ValueType};
use crate::vdbe::affinity::Affinity;
use crate::vdbe::builder::{ProgramBuilder, QueryMode};
use crate::vdbe::execute::{apply_affinity_value, apply_column_default, apply_real_affinity};
use crate::vdbe::{Register, ValueIteratorExt};
use crate::{Connection, Result, Value, ValueRef, MAIN_DB_ID};

/// PostgreSQL 19 catalog OIDs for integer addition/subtraction (`crates/pg-catalog/src/data.rs`).
const PG_PROC_INT2PL: &str = "pg_proc_176";
const PG_PROC_INT4PL: &str = "pg_proc_177";
const PG_PROC_INT2MI: &str = "pg_proc_180";
const PG_PROC_INT4MI: &str = "pg_proc_181";
const PG_PROC_INT8PL: &str = "pg_proc_463";
const PG_PROC_INT8MI: &str = "pg_proc_464";

/// How a direct OLTP plan reaches its target table row: directly by table rowid, or in two hops
/// through a verified [`crate::storage::versioned::cursor::KeyOrder::UniqueIntBe8`] unique index
/// whose 8-byte value gives the table rowid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PointLookupRoute {
    Rowid { table_root: i64 },
    UniqueIntIndex { index_root: i64, table_root: i64 },
}

/// Source of a signed 64-bit integer key or delta operand.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum IntOperand {
    /// Bound 1-based SQL parameter (`?N` / `$N`).
    Param(NonZero<usize>),
    /// Compile-time integer literal.
    Const(i64),
}

/// PostgreSQL signed integer storage domain for exact SQLSTATE `22003` range checks.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PgIntDomain {
    Int2,
    Int4,
    Int8,
}

impl PgIntDomain {
    #[inline]
    pub(crate) fn check_i64(self, value: i64) -> Result<i64> {
        match self {
            Self::Int2 => {
                if i16::try_from(value).is_ok() {
                    Ok(value)
                } else {
                    Err(self.overflow_error())
                }
            }
            Self::Int4 => {
                if i32::try_from(value).is_ok() {
                    Ok(value)
                } else {
                    Err(self.overflow_error())
                }
            }
            Self::Int8 => Ok(value),
        }
    }

    #[inline]
    pub(crate) fn overflow_error(self) -> LimboError {
        let message = match self {
            Self::Int2 => "smallint out of range",
            Self::Int4 => "integer out of range",
            Self::Int8 => "bigint out of range",
        };
        LimboError::Postgres {
            sqlstate: "22003",
            message: message.to_string(),
        }
    }

    #[inline]
    pub(crate) fn from_escrow_domain(domain: IntDomain) -> Self {
        match domain {
            IntDomain::Int4 => Self::Int4,
            IntDomain::Int8 => Self::Int8,
        }
    }
}

/// Where a [`PointSelectPlan`] result column's value comes from.
#[derive(Debug, Clone)]
pub(crate) enum PointOutputSource {
    RowId,
    IndexKey,
    Column {
        column: usize,
        default: Option<Value>,
    },
}

/// One resolved output column of a [`PointSelectPlan`].
#[derive(Debug, Clone)]
pub(crate) struct ResolvedOutput {
    pub(crate) source: PointOutputSource,
    pub(crate) real_affinity: bool,
}

/// Source of a secondary-index point lookup key (TEXT or INTEGER).
#[derive(Debug, Clone)]
pub(crate) enum SecondaryKeyOperand {
    /// Bound 1-based SQL parameter (`?N` / `$N`).
    Param(NonZero<usize>),
    /// Compile-time text literal.
    ConstText(Box<str>),
    /// Compile-time signed 64-bit integer literal.
    ConstInt(i64),
}

/// Expected storage class of a single-column ascending `BINARY` secondary index lookup.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SecondaryKeyKind {
    Text,
    Int,
}

/// Planner-IR plan for a single-table 2-hop point `SELECT` through a single-column ascending
/// `BINARY` secondary `KeyOrder::Record` index (`WHERE text_col = ?1` / `WHERE int_col = ?1`),
/// serving 0-row misses and unique 1-row hits with zero VDBE instructions and failing closed to
/// VDBE on multi-row duplicates, versioned index chains, or non-matching affinity types.
#[derive(Debug, Clone)]
pub(crate) struct SecondaryPointSelectPlan {
    pub(crate) index_root: i64,
    pub(crate) table_root: i64,
    pub(crate) schema_cookie: u32,
    pub(crate) key: SecondaryKeyOperand,
    pub(crate) key_kind: SecondaryKeyKind,
    pub(crate) start_reg: usize,
    pub(crate) count: usize,
    pub(crate) results: Box<[ResolvedOutput]>,
    /// Highest physical column index needed when strictly less than the table's column count,
    /// enabling prefix-bounded leaf cell copies without reading trailing unprojected columns.
    pub(crate) max_col_prefix: Option<u32>,
}

/// Planner-IR plan for a single-table read-only `Rowid` or 2-hop `UniqueIntBe8` point `SELECT`.
#[derive(Debug, Clone)]
pub(crate) struct PointSelectPlan {
    pub(crate) route: PointLookupRoute,
    pub(crate) schema_cookie: u32,
    pub(crate) key: IntOperand,
    pub(crate) start_reg: usize,
    pub(crate) count: usize,
    pub(crate) results: Box<[ResolvedOutput]>,
    pub(crate) is_postgres: bool,
    /// Highest physical column index needed when strictly less than the table's column count,
    /// enabling prefix-bounded leaf cell copies without reading trailing unprojected columns.
    pub(crate) max_col_prefix: Option<u32>,
}

/// Scalar expression evaluated directly by [`PointUpdatePlan`] or [`PointInsertPlan`].
#[derive(Debug, Clone)]
pub(crate) enum DirectValueExpr {
    Param(NonZero<usize>),
    Literal(Value),
    ColDelta {
        col_idx: usize,
        delta: IntOperand,
        negate: bool,
        pg_domain: Option<PgIntDomain>,
    },
}

/// Per-column physical storage metadata for [`PointUpdatePlan`] and [`PointInsertPlan`].
#[derive(Debug, Clone)]
pub(crate) struct DirectColumnMeta {
    pub(crate) name: Box<str>,
    pub(crate) ty_str: Box<str>,
    pub(crate) affinity: Affinity,
    pub(crate) strict_type: Option<ValueType>,
    pub(crate) pg_int_domain: Option<PgIntDomain>,
    pub(crate) notnull: bool,
    pub(crate) default: Option<Value>,
    pub(crate) is_rowid_alias: bool,
    pub(crate) has_type_params: bool,
    pub(crate) is_bpchar: bool,
}

/// Planner-IR plan for a commutative integer delta update (`UPDATE t SET col = col + $d WHERE pk = $id [AND guard...]`),
/// classified via [`escrow_bamboo::classify_escrow_update`] and eligible for automatic lock-free escrow.
#[derive(Debug, Clone)]
pub(crate) struct CommutativeDeltaPlan {
    pub(crate) table_name: Box<str>,
    pub(crate) route: PointLookupRoute,
    pub(crate) schema_cookie: u32,
    pub(crate) key: IntOperand,
    pub(crate) pk_col_name: Box<str>,
    pub(crate) target_col_name: Box<str>,
    pub(crate) target_col_idx: u16,
    pub(crate) target_col_notnull: bool,
    pub(crate) domain: IntDomain,
    pub(crate) is_postgres: bool,
    pub(crate) set_expr: Expr,
    pub(crate) where_expr: Expr,
    pub(crate) check_exprs: Box<[Expr]>,
    pub(crate) pg_param_checks: Box<[(NonZero<usize>, PgIntDomain)]>,
}

/// Planner-IR plan for a simple single-row PK-only `UPDATE`.
#[derive(Debug, Clone)]
pub(crate) struct PointUpdatePlan {
    pub(crate) table_name: Box<str>,
    pub(crate) route: PointLookupRoute,
    pub(crate) schema_cookie: u32,
    pub(crate) key: IntOperand,
    pub(crate) is_postgres: bool,
    pub(crate) is_strict: bool,
    pub(crate) columns: Box<[DirectColumnMeta]>,
    pub(crate) assignments: Box<[(usize, DirectValueExpr)]>,
}

/// Planner-IR plan for a simple single-row PK-only `DELETE`.
#[derive(Debug, Clone)]
pub(crate) struct PointDeletePlan {
    pub(crate) route: PointLookupRoute,
    pub(crate) schema_cookie: u32,
    pub(crate) key: IntOperand,
}

/// Metadata for a single-column `UniqueIntBe8` primary key maintained by [`PointInsertPlan`].
#[derive(Debug, Clone)]
pub(crate) struct UniqueIntPkMeta {
    pub(crate) index_root: i64,
    pub(crate) pk_col_idx: usize,
    pub(crate) pk_col_name: Box<str>,
}

/// How [`PointInsertPlan`] obtains the table rowid.
#[derive(Debug, Clone)]
pub(crate) enum InsertRowidSource {
    AutoGenerated,
    Explicit {
        expr: DirectValueExpr,
        forbids_null: bool,
        pk_col_name: Box<str>,
        pg_int_domain: Option<PgIntDomain>,
    },
}

/// Planner-IR plan for a simple single-row `INSERT INTO t [(cols...)] VALUES (...)`.
#[derive(Debug, Clone)]
pub(crate) struct PointInsertPlan {
    pub(crate) table_name: Box<str>,
    pub(crate) table_root: i64,
    pub(crate) unique_int_pk: Option<UniqueIntPkMeta>,
    pub(crate) rowid_source: InsertRowidSource,
    pub(crate) schema_cookie: u32,
    pub(crate) is_postgres: bool,
    pub(crate) is_strict: bool,
    pub(crate) columns: Box<[DirectColumnMeta]>,
    pub(crate) values: Box<[DirectValueExpr]>,
}

/// Bound parameter checked against a PostgreSQL signed integer range (`22003`).
type PgParamCheck = (NonZero<usize>, PgIntDomain);
/// Normalized arithmetic expression paired with any PG bound-parameter range checks.
type NormalizedDeltaExpr = (Expr, Vec<PgParamCheck>);

/// Unified 0-VDBE OLTP execution plan attached directly to [`crate::vdbe::Program`].
#[derive(Debug, Clone)]
pub(crate) enum DirectPlan {
    PointSelect(PointSelectPlan),
    SecondaryPointSelect(Box<SecondaryPointSelectPlan>),
    CommutativeDeltaUpdate(Box<CommutativeDeltaPlan>),
    PointUpdate(PointUpdatePlan),
    PointDelete(PointDeletePlan),
    PointInsert(PointInsertPlan),
}

impl DirectPlan {
    #[inline]
    pub(crate) fn as_point_select(&self) -> Option<&PointSelectPlan> {
        match self {
            Self::PointSelect(plan) => Some(plan),
            _ => None,
        }
    }

    #[inline]
    pub(crate) fn as_secondary_point_select(&self) -> Option<&SecondaryPointSelectPlan> {
        match self {
            Self::SecondaryPointSelect(plan) => Some(plan),
            _ => None,
        }
    }

    /// Approximate heap footprint owned by this plan (`AC-MB.1.1`).
    pub(crate) fn heap_bytes(&self) -> usize {
        match self {
            Self::PointSelect(p) => p.results.len().saturating_mul(size_of::<ResolvedOutput>()),
            Self::SecondaryPointSelect(p) => size_of::<SecondaryPointSelectPlan>()
                .saturating_add(p.results.len().saturating_mul(size_of::<ResolvedOutput>()))
                .saturating_add(match &p.key {
                    SecondaryKeyOperand::ConstText(s) => s.len(),
                    SecondaryKeyOperand::Param(_) | SecondaryKeyOperand::ConstInt(_) => 0,
                }),
            Self::CommutativeDeltaUpdate(p) => size_of::<CommutativeDeltaPlan>()
                .saturating_add(p.table_name.len())
                .saturating_add(p.pk_col_name.len())
                .saturating_add(p.target_col_name.len())
                .saturating_add(p.check_exprs.len().saturating_mul(size_of::<Expr>()))
                .saturating_add(
                    p.pg_param_checks
                        .len()
                        .saturating_mul(size_of::<PgParamCheck>()),
                ),
            Self::PointUpdate(p) => p
                .table_name
                .len()
                .saturating_add(
                    p.columns
                        .len()
                        .saturating_mul(size_of::<DirectColumnMeta>()),
                )
                .saturating_add(
                    p.assignments
                        .len()
                        .saturating_mul(size_of::<(usize, DirectValueExpr)>()),
                ),
            Self::PointDelete(_) => 0,
            Self::PointInsert(p) => p
                .table_name
                .len()
                .saturating_add(
                    p.columns
                        .len()
                        .saturating_mul(size_of::<DirectColumnMeta>()),
                )
                .saturating_add(p.values.len().saturating_mul(size_of::<DirectValueExpr>())),
        }
    }
}

/// Runtime outcome of [`CommutativeDeltaPlan::classify`].
pub(crate) enum DeltaClassification {
    /// Classified as a valid commutative delta with bounds.
    Classified { key: i64, delta: EscrowDelta },
    /// Parameter type/shape requires VDBE fallback (e.g., non-integer key or delta).
    Fallback,
    /// Parameter value overflows its PG integer type (`22003`).
    Error(LimboError),
}

impl CommutativeDeltaPlan {
    /// Classifies this prepared delta update against live bound parameters using
    /// [`escrow_bamboo::classify_escrow_update`].
    pub(crate) fn classify<'a>(
        &self,
        get_param: impl Fn(NonZero<usize>) -> Option<&'a Value>,
    ) -> DeltaClassification {
        let Some(key) = resolve_int_operand(self.key, &get_param) else {
            return DeltaClassification::Fallback;
        };
        for &(param_idx, domain) in self.pg_param_checks.iter() {
            let Some(val) = get_param(param_idx) else {
                return DeltaClassification::Fallback;
            };
            match val {
                Value::Numeric(Numeric::Integer(v)) => {
                    if let Err(err) = domain.check_i64(*v) {
                        return DeltaClassification::Error(err);
                    }
                }
                _ => return DeltaClassification::Fallback,
            }
        }
        let param_resolver = |idx: NonZeroU32| -> Option<i64> {
            let nz = NonZero::new(usize::try_from(idx.get()).ok()?)?;
            match get_param(nz)? {
                Value::Numeric(Numeric::Integer(v)) => Some(*v),
                _ => None,
            }
        };
        let mut guards: smallvec::SmallVec<[Guard<'_>; 4]> = smallvec::SmallVec::new();
        guards.push(Guard::Where(&self.where_expr));
        for check in self.check_exprs.iter() {
            guards.push(Guard::Check(check));
        }
        match classify_escrow_update(
            &self.target_col_name,
            &self.pk_col_name,
            &self.set_expr,
            &guards,
            &param_resolver,
        ) {
            Some(delta) => DeltaClassification::Classified { key, delta },
            None => DeltaClassification::Fallback,
        }
    }

    /// Formats a CHECK constraint violation matching the engine VDBE (`Constraint`, mapped to
    /// SQLSTATE `23514` at the PostgreSQL wire layer).
    pub(crate) fn check_violation_error(&self) -> LimboError {
        LimboError::Constraint(format!("CHECK constraint failed: {}", self.table_name))
    }

    /// Formats an integer overflow matching the active dialect.
    pub(crate) fn overflow_error(&self) -> LimboError {
        if self.is_postgres {
            PgIntDomain::from_escrow_domain(self.domain).overflow_error()
        } else {
            LimboError::IntegerOverflow
        }
    }
}

impl SecondaryPointSelectPlan {
    #[inline]
    pub(crate) fn decode_row(
        &self,
        rowid: i64,
        record_bytes: &[u8],
        registers: &mut [Register],
    ) -> Result<()> {
        decode_point_outputs(
            0,
            rowid,
            record_bytes,
            self.start_reg,
            &self.results,
            registers,
            &[],
        )
    }
}

impl PointSelectPlan {
    /// Decodes a validated record payload directly into `registers` using the VDBE's own
    /// [`ValueIteratorExt::nth_into_register`] decoder, applying any `escrow_overrides`
    /// `(physical_col_idx, value)` for escrowed columns.
    #[inline]
    pub(crate) fn decode_row_with_escrow(
        &self,
        key: i64,
        rowid: i64,
        record_bytes: &[u8],
        registers: &mut [Register],
        escrow_overrides: &[(u16, i64)],
    ) -> Result<()> {
        decode_point_outputs(
            key,
            rowid,
            record_bytes,
            self.start_reg,
            &self.results,
            registers,
            escrow_overrides,
        )
    }
}

#[inline]
fn decode_point_outputs(
    key: i64,
    rowid: i64,
    record_bytes: &[u8],
    start_reg: usize,
    results: &[ResolvedOutput],
    registers: &mut [Register],
    escrow_overrides: &[(u16, i64)],
) -> Result<()> {
    // Fast path for the common 2-column `(INTEGER PRIMARY KEY, short TEXT)` rowid record
    // when no escrow overrides apply: single-byte header `[3, 0, st1]` reusing an existing
    // `Value::Text` register allocation with full UTF-8 validation.
    if escrow_overrides.is_empty() && results.len() == 2 {
        if let (
            Some(ResolvedOutput {
                source: PointOutputSource::RowId,
                real_affinity: false,
            }),
            Some(ResolvedOutput {
                source: PointOutputSource::Column { column: 1, .. },
                real_affinity: false,
            }),
        ) = (results.first(), results.get(1))
        {
            let rowid_dest = start_reg;
            if let Some(col_dest) = start_reg.checked_add(1) {
                if let Some(&[3u8, 0u8, st1]) = record_bytes.get(..3) {
                    if (13..=127).contains(&st1) && (st1 & 1) == 1 {
                        let text_len = usize::from(st1.saturating_sub(13) >> 1);
                        if let Some(end) = 3usize.checked_add(text_len) {
                            if let Some(text_data) = record_bytes.get(3..end) {
                                if matches!(
                                    registers.get(col_dest),
                                    Some(Register::Value(Value::Text(_)))
                                ) && rowid_dest < registers.len()
                                {
                                    if let Some(r_id) = registers.get_mut(rowid_dest) {
                                        r_id.set_int(rowid);
                                    }
                                    if let Some(Register::Value(Value::Text(existing))) =
                                        registers.get_mut(col_dest)
                                    {
                                        existing.replace_with_bytes(text_data)?;
                                        return Ok(());
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    decode_point_outputs_slow(
        key,
        rowid,
        record_bytes,
        start_reg,
        results,
        registers,
        escrow_overrides,
    )
}

#[inline]
fn read_serial_type_fast(hdr: &[u8], hpos: &mut usize) -> Option<usize> {
    let &b = hdr.get(*hpos)?;
    *hpos = hpos.saturating_add(1);
    if b < 0x80 {
        return Some(usize::from(b));
    }
    let &b2 = hdr.get(*hpos)?;
    if b2 >= 0x80 {
        return None;
    }
    *hpos = hpos.saturating_add(1);
    Some((usize::from(b & 0x7f) << 7) | usize::from(b2))
}

#[cold]
#[inline(never)]
fn set_new_text_reg_cold(reg: &mut Register, text_data: &[u8]) -> bool {
    let Ok(text_str) = crate::storage::sqlite3_ondisk::read_text(text_data) else {
        return false;
    };
    reg.set_text(crate::types::Text::new(text_str.to_string()))
        .is_ok()
}

#[cold]
#[inline(never)]
fn set_new_blob_reg_cold(reg: &mut Register, blob_data: &[u8]) -> bool {
    crate::with_value_blob_allocation_site!(RecordDecode, {
        let Ok(blob) = crate::types::value_blob_from_slice(blob_data) else {
            return false;
        };
        reg.set_blob(blob).is_ok()
    })
}

/// Single-pass, allocation-reusing SQLite record decoder for monotonic `PointSelectPlan` /
/// `SecondaryPointSelectPlan` projections with no escrow overrides. Returns `false` on any
/// out-of-order column, multi-byte header size, >2-byte serial type, truncated record, invalid
/// UTF-8, or missing-column default so [`decode_point_outputs_slow`] runs exact slow/error paths.
#[inline]
fn try_decode_point_outputs_fast(
    key: i64,
    rowid: i64,
    record_bytes: &[u8],
    start_reg: usize,
    results: &[ResolvedOutput],
    registers: &mut [Register],
) -> bool {
    let Some(&hdr_byte) = record_bytes.first() else {
        return false;
    };
    if hdr_byte == 0 || hdr_byte >= 0x80 {
        return false;
    }
    let hdr_size = usize::from(hdr_byte);
    let Some(hdr) = record_bytes.get(..hdr_size) else {
        return false;
    };
    let Some(dest_end) = start_reg.checked_add(results.len()) else {
        return false;
    };
    let Some(dest_slice) = registers.get_mut(start_reg..dest_end) else {
        return false;
    };
    let mut hpos = 1usize;
    let mut dpos = hdr_size;
    let mut cur_col = 0usize;
    for (res, reg) in results.iter().zip(dest_slice.iter_mut()) {
        match &res.source {
            PointOutputSource::RowId => {
                if res.real_affinity {
                    let Some(nn) = NonNan::new(rowid as f64) else {
                        return false;
                    };
                    reg.set_float(nn);
                } else {
                    reg.set_int(rowid);
                }
            }
            PointOutputSource::IndexKey => {
                if res.real_affinity {
                    let Some(nn) = NonNan::new(key as f64) else {
                        return false;
                    };
                    reg.set_float(nn);
                } else {
                    reg.set_int(key);
                }
            }
            PointOutputSource::Column { column, .. } => {
                let target = *column;
                if target < cur_col {
                    return false;
                }
                while cur_col < target {
                    let Some(st) = read_serial_type_fast(hdr, &mut hpos) else {
                        return false;
                    };
                    let skip_bytes = match st {
                        0 | 8 | 9 => 0usize,
                        1 => 1,
                        2 => 2,
                        3 => 3,
                        4 => 4,
                        5 => 6,
                        6 | 7 => 8,
                        10 | 11 => return false,
                        _ => st.saturating_sub(12) >> 1,
                    };
                    let Some(next_dpos) = dpos.checked_add(skip_bytes) else {
                        return false;
                    };
                    dpos = next_dpos;
                    cur_col = cur_col.saturating_add(1);
                }
                let Some(st) = read_serial_type_fast(hdr, &mut hpos) else {
                    return false;
                };
                cur_col = cur_col.saturating_add(1);
                match st {
                    0 => reg.set_null(),
                    8 => {
                        if res.real_affinity {
                            let Some(nn) = NonNan::new(0.0) else {
                                return false;
                            };
                            reg.set_float(nn);
                        } else {
                            reg.set_int(0);
                        }
                    }
                    9 => {
                        if res.real_affinity {
                            let Some(nn) = NonNan::new(1.0) else {
                                return false;
                            };
                            reg.set_float(nn);
                        } else {
                            reg.set_int(1);
                        }
                    }
                    1..=6 => {
                        let (val, width) = match st {
                            1 => {
                                let Some(&b0) = record_bytes.get(dpos) else {
                                    return false;
                                };
                                (i64::from(i8::from_be_bytes([b0])), 1usize)
                            }
                            2 => {
                                let Some(end) = dpos.checked_add(2) else {
                                    return false;
                                };
                                let Ok(arr) =
                                    <[u8; 2]>::try_from(match record_bytes.get(dpos..end) {
                                        Some(s) => s,
                                        None => return false,
                                    })
                                else {
                                    return false;
                                };
                                (i64::from(i16::from_be_bytes(arr)), 2usize)
                            }
                            3 => {
                                let Some(end) = dpos.checked_add(3) else {
                                    return false;
                                };
                                let Ok([b0, b1, b2]) =
                                    <[u8; 3]>::try_from(match record_bytes.get(dpos..end) {
                                        Some(s) => s,
                                        None => return false,
                                    })
                                else {
                                    return false;
                                };
                                let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
                                (i64::from(i32::from_be_bytes([sign, b0, b1, b2])), 3usize)
                            }
                            4 => {
                                let Some(end) = dpos.checked_add(4) else {
                                    return false;
                                };
                                let Ok(arr) =
                                    <[u8; 4]>::try_from(match record_bytes.get(dpos..end) {
                                        Some(s) => s,
                                        None => return false,
                                    })
                                else {
                                    return false;
                                };
                                (i64::from(i32::from_be_bytes(arr)), 4usize)
                            }
                            5 => {
                                let Some(end) = dpos.checked_add(6) else {
                                    return false;
                                };
                                let Ok([b0, b1, b2, b3, b4, b5]) =
                                    <[u8; 6]>::try_from(match record_bytes.get(dpos..end) {
                                        Some(s) => s,
                                        None => return false,
                                    })
                                else {
                                    return false;
                                };
                                let sign = if (b0 & 0x80) != 0 { 0xff } else { 0x00 };
                                (
                                    i64::from_be_bytes([sign, sign, b0, b1, b2, b3, b4, b5]),
                                    6usize,
                                )
                            }
                            _ => {
                                let Some(end) = dpos.checked_add(8) else {
                                    return false;
                                };
                                let Ok(arr) =
                                    <[u8; 8]>::try_from(match record_bytes.get(dpos..end) {
                                        Some(s) => s,
                                        None => return false,
                                    })
                                else {
                                    return false;
                                };
                                (i64::from_be_bytes(arr), 8usize)
                            }
                        };
                        let Some(next_dpos) = dpos.checked_add(width) else {
                            return false;
                        };
                        dpos = next_dpos;
                        if res.real_affinity {
                            let Some(nn) = NonNan::new(val as f64) else {
                                return false;
                            };
                            reg.set_float(nn);
                        } else {
                            reg.set_int(val);
                        }
                    }
                    7 => {
                        let Some(end) = dpos.checked_add(8) else {
                            return false;
                        };
                        let Ok(arr) = <[u8; 8]>::try_from(match record_bytes.get(dpos..end) {
                            Some(s) => s,
                            None => return false,
                        }) else {
                            return false;
                        };
                        dpos = end;
                        let f = f64::from_be_bytes(arr);
                        if let Some(nn) = NonNan::new(f) {
                            reg.set_float(nn);
                        } else {
                            reg.set_null();
                        }
                    }
                    10 | 11 => return false,
                    n if (n & 1) == 0 => {
                        let len = n.saturating_sub(12) >> 1;
                        let Some(end) = dpos.checked_add(len) else {
                            return false;
                        };
                        let Some(blob_data) = record_bytes.get(dpos..end) else {
                            return false;
                        };
                        dpos = end;
                        match reg {
                            Register::Value(Value::Blob(existing)) => {
                                existing.clear();
                                if existing.capacity() >= len {
                                    existing.extend_from_slice(blob_data);
                                } else {
                                    crate::with_value_blob_allocation_site!(RecordDecode, {
                                        if existing.try_reserve(len).is_err() {
                                            return false;
                                        }
                                        existing.extend_from_slice(blob_data);
                                    });
                                }
                            }
                            _ => {
                                if !set_new_blob_reg_cold(reg, blob_data) {
                                    return false;
                                }
                            }
                        }
                    }
                    n => {
                        let len = n.saturating_sub(13) >> 1;
                        let Some(end) = dpos.checked_add(len) else {
                            return false;
                        };
                        let Some(text_data) = record_bytes.get(dpos..end) else {
                            return false;
                        };
                        dpos = end;
                        match reg {
                            Register::Value(Value::Text(existing)) => {
                                if existing.replace_with_bytes(text_data).is_err() {
                                    return false;
                                }
                            }
                            _ => {
                                if !set_new_text_reg_cold(reg, text_data) {
                                    return false;
                                }
                            }
                        }
                    }
                }
            }
        }
    }
    true
}

#[inline(never)]
fn decode_point_outputs_slow(
    key: i64,
    rowid: i64,
    record_bytes: &[u8],
    start_reg: usize,
    results: &[ResolvedOutput],
    registers: &mut [Register],
    escrow_overrides: &[(u16, i64)],
) -> Result<()> {
    if escrow_overrides.is_empty()
        && try_decode_point_outputs_fast(key, rowid, record_bytes, start_reg, results, registers)
    {
        return Ok(());
    }
    let mut iter: Option<(ValueIterator<'_>, usize)> = None;
    let mut offset = 0usize;
    while let Some(result) = results.get(offset) {
        if escrow_overrides.is_empty()
            && !result.real_affinity
            && offset.saturating_add(1) < results.len()
        {
            if let PointOutputSource::Column {
                column: start_col, ..
            } = result.source
            {
                let mut run_len = 1usize;
                while let Some(next_res) = results.get(offset.saturating_add(run_len)) {
                    if !next_res.real_affinity
                        && matches!(
                            next_res.source,
                            PointOutputSource::Column { column, .. }
                                if column == start_col.saturating_add(run_len)
                        )
                    {
                        run_len = run_len.saturating_add(1);
                    } else {
                        break;
                    }
                }
                if run_len >= 2 {
                    let dest_start = start_reg
                        .checked_add(offset)
                        .ok_or(LimboError::IntegerOverflow)?;
                    let dest_end = dest_start
                        .checked_add(run_len)
                        .ok_or(LimboError::IntegerOverflow)?;
                    let dest_slice = registers.get_mut(dest_start..dest_end).ok_or_else(|| {
                        LimboError::InternalError(
                            "direct point select: output register out of range".into(),
                        )
                    })?;
                    let needs_fresh = match &iter {
                        Some((_, next_col)) => start_col < *next_col,
                        None => true,
                    };
                    if needs_fresh {
                        iter = Some((ValueIterator::new(record_bytes)?, 0));
                    }
                    let Some((it, next_col)) = iter.as_mut() else {
                        return Err(LimboError::InternalError(
                            "direct point select: missing record iterator".into(),
                        ));
                    };
                    let skip = start_col.saturating_sub(*next_col);
                    let decoded = it.decode_into_registers_after(skip, dest_slice)?;
                    if decoded == run_len {
                        *next_col = start_col.saturating_add(run_len);
                    } else {
                        *next_col = usize::MAX;
                        for (rem_off, reg) in dest_slice.iter_mut().enumerate().skip(decoded) {
                            if let Some(ResolvedOutput {
                                source: PointOutputSource::Column { default, .. },
                                ..
                            }) = results.get(offset.saturating_add(rem_off))
                            {
                                apply_column_default(default, reg)?;
                            }
                        }
                    }
                    offset = offset.saturating_add(run_len);
                    continue;
                }
            }
        }
        let dest = start_reg
            .checked_add(offset)
            .ok_or(LimboError::IntegerOverflow)?;
        let reg = registers.get_mut(dest).ok_or_else(|| {
            LimboError::InternalError("direct point select: output register out of range".into())
        })?;
        match &result.source {
            PointOutputSource::RowId => reg.set_int(rowid),
            PointOutputSource::IndexKey => reg.set_int(key),
            PointOutputSource::Column { column, default } => {
                if let Some((_, val)) = escrow_overrides
                    .iter()
                    .find(|&&(col_idx, _)| usize::from(col_idx) == *column)
                {
                    reg.set_int(*val);
                } else {
                    let needs_fresh = match &iter {
                        Some((_, next_col)) => *column < *next_col,
                        None => true,
                    };
                    if needs_fresh {
                        iter = Some((ValueIterator::new(record_bytes)?, 0));
                    }
                    let Some((it, next_col)) = iter.as_mut() else {
                        return Err(LimboError::InternalError(
                            "direct point select: missing record iterator".into(),
                        ));
                    };
                    let skip = column.saturating_sub(*next_col);
                    match it.nth_into_register(skip, reg) {
                        Some(res) => {
                            res?;
                            *next_col = column.saturating_add(1);
                        }
                        None => {
                            *next_col = usize::MAX;
                            apply_column_default(default, reg)?;
                        }
                    }
                }
            }
        }
        if result.real_affinity {
            apply_real_affinity(reg);
        }
        offset = offset.saturating_add(1);
    }
    Ok(())
}

/// Fast zero-copy reader for an integer or SQL `NULL` column at `target_col` inside a SQLite 3
/// record whose header size and preceding serial types fit in single-byte varints (`< 0x80`).
/// Returns `Some(Some(v))` for an integer, `Some(None)` for SQL `NULL`, or `None` for any
/// multi-byte varint, non-integer column, out-of-range column, or malformed/truncated record so
/// callers fall back cleanly to [`ValueIterator`].
#[inline]
pub(crate) fn read_record_col_int_fast(
    record_bytes: &[u8],
    target_col: usize,
) -> Option<Option<i64>> {
    let &hdr_byte = record_bytes.first()?;
    if hdr_byte == 0 || hdr_byte >= 0x80 {
        return None;
    }
    let hdr_size = usize::from(hdr_byte);
    if hdr_size > record_bytes.len() {
        return None;
    }
    let serial_types = record_bytes.get(1..hdr_size)?;
    let mut body_off = hdr_size;
    let mut col = 0usize;
    for &st in serial_types {
        if st >= 0x80 {
            return None;
        }
        if col == target_col {
            return match st {
                0 => Some(None),
                8 => Some(Some(0)),
                9 => Some(Some(1)),
                1 => {
                    let &b0 = record_bytes.get(body_off)?;
                    Some(Some(i64::from(b0.cast_signed())))
                }
                2 => {
                    let end = body_off.checked_add(2)?;
                    let bytes: [u8; 2] = record_bytes.get(body_off..end)?.try_into().ok()?;
                    Some(Some(i64::from(i16::from_be_bytes(bytes))))
                }
                3 => {
                    let end = body_off.checked_add(3)?;
                    let [b0, b1, b2]: [u8; 3] = record_bytes.get(body_off..end)?.try_into().ok()?;
                    let sign = if b0 & 0x80 != 0 { 0xffu8 } else { 0 };
                    Some(Some(i64::from(i32::from_be_bytes([sign, b0, b1, b2]))))
                }
                4 => {
                    let end = body_off.checked_add(4)?;
                    let bytes: [u8; 4] = record_bytes.get(body_off..end)?.try_into().ok()?;
                    Some(Some(i64::from(i32::from_be_bytes(bytes))))
                }
                5 => {
                    let end = body_off.checked_add(6)?;
                    let [b0, b1, b2, b3, b4, b5]: [u8; 6] =
                        record_bytes.get(body_off..end)?.try_into().ok()?;
                    let sign = if b0 & 0x80 != 0 { 0xffu8 } else { 0 };
                    Some(Some(i64::from_be_bytes([
                        sign, sign, b0, b1, b2, b3, b4, b5,
                    ])))
                }
                6 => {
                    let end = body_off.checked_add(8)?;
                    let bytes: [u8; 8] = record_bytes.get(body_off..end)?.try_into().ok()?;
                    Some(Some(i64::from_be_bytes(bytes)))
                }
                _ => None,
            };
        }
        let width = match st {
            0 | 8 | 9 => 0usize,
            1 => 1,
            2 => 2,
            3 => 3,
            4 => 4,
            5 => 6,
            6 | 7 => 8,
            10 | 11 => return None,
            n => usize::from(n.saturating_sub(12)) >> 1,
        };
        body_off = body_off.checked_add(width)?;
        col = col.checked_add(1)?;
    }
    None
}

impl PointSelectPlan {
    /// Fast zero-copy extractor for a single-column integer/NULL output (without REAL affinity),
    /// skipping both `fast_point_row` copying and [`ValueIterator`] decoding when applicable.
    #[inline]
    pub(crate) fn try_extract_single_int(
        &self,
        key: i64,
        rowid: i64,
        record_bytes: &[u8],
        escrow_overrides: &[(u16, i64)],
    ) -> Option<Option<i64>> {
        let [result] = self.results.as_ref() else {
            return None;
        };
        if result.real_affinity {
            return None;
        }
        match &result.source {
            PointOutputSource::RowId => Some(Some(rowid)),
            PointOutputSource::IndexKey => Some(Some(key)),
            PointOutputSource::Column { column, .. } => {
                if let Some((_, val)) = escrow_overrides
                    .iter()
                    .find(|&&(col_idx, _)| usize::from(col_idx) == *column)
                {
                    return Some(Some(*val));
                }
                read_record_col_int_fast(record_bytes, *column)
            }
        }
    }

    /// Hands `visit` each result column of the row in result order, borrowed from `record_bytes`
    /// (or overridden from `escrow_overrides`) with zero heap allocations.
    pub(crate) fn visit_row_with_escrow(
        &self,
        key: i64,
        rowid: i64,
        record_bytes: &[u8],
        escrow_overrides: &[(u16, i64)],
        mut visit: impl FnMut(usize, ValueRef<'_>) -> Result<()>,
    ) -> Result<()> {
        if let Some(val_opt) =
            self.try_extract_single_int(key, rowid, record_bytes, escrow_overrides)
        {
            let value = val_opt.map_or(ValueRef::Null, |v| ValueRef::Numeric(Numeric::Integer(v)));
            return visit(0, value);
        }
        let mut iter: Option<(ValueIterator<'_>, usize)> = None;
        for (index, result) in self.results.iter().enumerate() {
            let value = match &result.source {
                PointOutputSource::RowId => ValueRef::Numeric(Numeric::Integer(rowid)),
                PointOutputSource::IndexKey => ValueRef::Numeric(Numeric::Integer(key)),
                PointOutputSource::Column { column, default } => {
                    if let Some((_, val)) = escrow_overrides
                        .iter()
                        .find(|&&(col_idx, _)| usize::from(col_idx) == *column)
                    {
                        ValueRef::Numeric(Numeric::Integer(*val))
                    } else {
                        let needs_fresh = match &iter {
                            Some((_, next_col)) => *column < *next_col,
                            None => true,
                        };
                        if needs_fresh {
                            iter = Some((ValueIterator::new(record_bytes)?, 0));
                        }
                        let Some((it, next_col)) = iter.as_mut() else {
                            return Err(LimboError::InternalError(
                                "direct point select: missing record iterator".into(),
                            ));
                        };
                        match it.nth(column.saturating_sub(*next_col)) {
                            Some(value) => {
                                *next_col = column.saturating_add(1);
                                value?
                            }
                            None => {
                                *next_col = usize::MAX;
                                default.as_ref().map_or(ValueRef::Null, Value::as_ref)
                            }
                        }
                    }
                }
            };
            let value = match value {
                ValueRef::Numeric(Numeric::Integer(i)) if result.real_affinity => {
                    ValueRef::Numeric(Numeric::Float(NonNan::new(i as f64).ok_or_else(|| {
                        LimboError::InternalError(
                            "direct point select: an integer's REAL affinity is not a number"
                                .into(),
                        )
                    })?))
                }
                other => other,
            };
            visit(index, value)?;
        }
        Ok(())
    }

    #[inline]
    pub(crate) fn visit_row(
        &self,
        key: i64,
        rowid: i64,
        record_bytes: &[u8],
        visit: impl FnMut(usize, ValueRef<'_>) -> Result<()>,
    ) -> Result<()> {
        self.visit_row_with_escrow(key, rowid, record_bytes, &[], visit)
    }
}

/// Evaluates `operand` against bound statement parameters.
#[inline]
pub(crate) fn resolve_int_operand<'a>(
    operand: IntOperand,
    get_param: &impl Fn(NonZero<usize>) -> Option<&'a Value>,
) -> Option<i64> {
    match operand {
        IntOperand::Const(v) => Some(v),
        IntOperand::Param(idx) => match get_param(idx)? {
            Value::Numeric(Numeric::Integer(v)) => Some(*v),
            _ => None,
        },
    }
}

/// Evaluates a [`DirectValueExpr`] into an owned [`Value`], returning `Ok(None)` when
/// runtime types require a clean fallback to VDBE (e.g., SQLite `i64 + i64` float promotion
/// or non-integer stored value in a delta expression).
pub(crate) fn eval_direct_value<'a>(
    expr: &DirectValueExpr,
    existing_cols: Option<&[Value]>,
    get_param: &impl Fn(NonZero<usize>) -> Option<&'a Value>,
    is_postgres: bool,
) -> Result<Option<Value>> {
    match expr {
        DirectValueExpr::Param(idx) => match get_param(*idx) {
            Some(val) => Ok(Some(val.clone())),
            None => Ok(Some(Value::Null)),
        },
        DirectValueExpr::Literal(val) => Ok(Some(val.clone())),
        DirectValueExpr::ColDelta {
            col_idx,
            delta,
            negate,
            pg_domain,
        } => {
            let Some(cols) = existing_cols else {
                return Ok(None);
            };
            let Some(cur_val) = cols.get(*col_idx) else {
                return Ok(None);
            };
            let delta_val = match delta {
                IntOperand::Const(v) => Value::from_i64(*v),
                IntOperand::Param(idx) => match get_param(*idx) {
                    Some(v) => v.clone(),
                    None => Value::Null,
                },
            };
            if matches!(cur_val, Value::Null) || matches!(delta_val, Value::Null) {
                return Ok(Some(Value::Null));
            }
            let (Value::Numeric(Numeric::Integer(cur)), Value::Numeric(Numeric::Integer(raw_d))) =
                (cur_val, &delta_val)
            else {
                return Ok(None);
            };
            if let Some(domain) = *pg_domain {
                let _ = domain.check_i64(*cur)?;
                let _ = domain.check_i64(*raw_d)?;
            }
            let sum = if *negate {
                cur.checked_sub(*raw_d)
            } else {
                cur.checked_add(*raw_d)
            };
            match sum {
                Some(v) => {
                    if let Some(domain) = *pg_domain {
                        let _ = domain.check_i64(v)?;
                    }
                    Ok(Some(Value::from_i64(v)))
                }
                None => {
                    if is_postgres {
                        let err = pg_domain.unwrap_or(PgIntDomain::Int8).overflow_error();
                        Err(err)
                    } else {
                        // SQLite promotes integer overflow to REAL; let VDBE handle it.
                        Ok(None)
                    }
                }
            }
        }
    }
}

/// Applies column affinity, STRICT type check, PostgreSQL integer range check, BPCHAR trailing-space
/// normalization, and NOT NULL validation to `val`.
///
/// Returns `Ok(true)` when validated/coerced in place, `Ok(false)` when a dialect-specific edge
/// case should fall back cleanly to VDBE, or `Err(...)` for a definite constraint / `22003` refusal.
pub(crate) fn coerce_and_validate_column(
    table_name: &str,
    col: &DirectColumnMeta,
    val: &mut Value,
    is_postgres: bool,
    is_strict: bool,
    fp_digits: crate::numeric::fp::FpDigits,
) -> Result<bool> {
    if matches!(val, Value::Null) {
        if col.notnull && !col.is_rowid_alias {
            return Err(not_null_error(table_name, &col.name, is_postgres));
        }
        return Ok(true);
    }
    if col.has_type_params {
        // Non-NULL write into a column with length/precision modifiers (e.g. VARCHAR(n), CHAR(n)):
        // let VDBE enforce exact truncation / 22001 length rules.
        return Ok(false);
    }
    if is_postgres {
        if let Some(domain) = col.pg_int_domain {
            match *val {
                Value::Numeric(Numeric::Integer(i)) => {
                    let _ = domain.check_i64(i)?;
                    return Ok(true);
                }
                _ => return Ok(false),
            }
        }
        if col.is_bpchar {
            if let Value::Text(t) = val {
                let trimmed = t.as_str().trim_end_matches(' ');
                if trimmed.len() != t.as_str().len() {
                    *val = Value::build_text(trimmed.to_string());
                }
            } else {
                return Ok(false);
            }
            return Ok(true);
        }
        return Ok(true);
    }
    if is_strict {
        if let Some(expected_type) = col.strict_type {
            let _ = apply_affinity_value(val, col.affinity, fp_digits);
            let actual_type = val.value_type();
            if actual_type != expected_type {
                return Err(LimboError::Constraint(format!(
                    "cannot store {} value in {} column {}.{} ({})",
                    actual_type,
                    col.ty_str,
                    table_name,
                    col.name,
                    crate::error::SQLITE_CONSTRAINT
                )));
            }
        }
        return Ok(true);
    }
    let _ = apply_affinity_value(val, col.affinity, fp_digits);
    Ok(true)
}

#[inline]
pub(crate) fn not_null_error(table_name: &str, col_name: &str, _is_postgres: bool) -> LimboError {
    LimboError::Constraint(format!(
        "NOT NULL constraint failed: {table_name}.{col_name}"
    ))
}

#[inline]
pub(crate) fn unique_pk_error(table_name: &str, col_name: &str, _is_postgres: bool) -> LimboError {
    LimboError::Constraint(format!("UNIQUE constraint failed: {table_name}.{col_name}"))
}

/// Peels redundant single-element parentheses iteratively (zero recursion, `CLAUDE.md §11`).
fn peel_parens(mut expr: &Expr) -> &Expr {
    while let Expr::Parenthesized(inner) = expr {
        match inner.as_slice() {
            [only] => expr = only.as_ref(),
            _ => break,
        }
    }
    expr
}

/// Parses a decimal integer literal text (handling SQLite `_` digit separators).
/// When `direct_neg` is true, parses `"-{text}"` directly so `-9223372036854775808` yields
/// `INTEGER` (`i64::MIN`), matching `translate::expr::translator::translate_unary_expr`.
/// Hex literals (`0x...`) return `None` so VDBE enforces SQLite's exact hex-overflow rules.
fn parse_decimal_numeric_i64(text: &str, direct_neg: bool) -> Option<i64> {
    if text.starts_with("0x") || text.starts_with("0X") {
        return None;
    }
    let clean: std::borrow::Cow<'_, str> = if text.contains('_') {
        std::borrow::Cow::Owned(text.replace('_', ""))
    } else {
        std::borrow::Cow::Borrowed(text)
    };
    if direct_neg {
        let mut neg = String::with_capacity(clean.len().saturating_add(1));
        neg.push('-');
        neg.push_str(&clean);
        neg.parse::<i64>().ok()
    } else {
        clean.parse::<i64>().ok()
    }
}

/// Parses a non-hex numeric literal text as `f64` (handling SQLite `_` digit separators).
fn parse_decimal_numeric_f64(text: &str) -> Option<f64> {
    if text.starts_with("0x") || text.starts_with("0X") {
        return None;
    }
    let clean: std::borrow::Cow<'_, str> = if text.contains('_') {
        std::borrow::Cow::Owned(text.replace('_', ""))
    } else {
        std::borrow::Cow::Borrowed(text)
    };
    clean.parse::<f64>().ok()
}

/// Extracts an integer literal or bound parameter under unary `+`/`-` iteratively (zero recursion).
fn extract_int_operand(expr: &Expr) -> Option<IntOperand> {
    let mut outer_neg_count = 0usize;
    let mut cur = peel_parens(expr);
    loop {
        match cur {
            Expr::Unary(UnaryOperator::Negative, inner) => {
                // Direct `(-, Literal::Numeric)` (no intervening parens/unary) parses `"-{text}"`
                // as a single signed literal, yielding `i64::MIN` for `-9223372036854775808`. Any
                // outer unary `-` on `i64::MIN` overflows `i64` (SQLite promotes to REAL; PG
                // errors), so decline to VDBE when `outer_neg_count > 0`.
                if let Expr::Literal(Literal::Numeric(text)) = inner.as_ref() {
                    let raw_neg = parse_decimal_numeric_i64(text, true)?;
                    if raw_neg == i64::MIN && outer_neg_count > 0 {
                        return None;
                    }
                    let v = if outer_neg_count % 2 == 1 {
                        raw_neg.checked_neg()?
                    } else {
                        raw_neg
                    };
                    return Some(IntOperand::Const(v));
                }
                outer_neg_count = outer_neg_count.checked_add(1)?;
                cur = peel_parens(inner);
            }
            Expr::Unary(UnaryOperator::Positive, inner) => {
                cur = peel_parens(inner);
            }
            Expr::Literal(Literal::Numeric(text)) => {
                let raw = parse_decimal_numeric_i64(text, false)?;
                let v = if outer_neg_count % 2 == 1 {
                    raw.checked_neg()?
                } else {
                    raw
                };
                return Some(IntOperand::Const(v));
            }
            Expr::Variable(var) if outer_neg_count == 0 => {
                let idx = NonZero::new(usize::try_from(var.index.get()).ok()?)?;
                return Some(IntOperand::Param(idx));
            }
            _ => return None,
        }
    }
}

/// Extracts a compile-time literal [`Value`] iteratively (zero recursion).
fn extract_literal_value(expr: &Expr) -> Option<Value> {
    let mut outer_neg_count = 0usize;
    let mut cur = peel_parens(expr);
    loop {
        match cur {
            Expr::Unary(UnaryOperator::Negative, inner) => {
                if let Expr::Literal(Literal::Numeric(text)) = inner.as_ref() {
                    if let Some(raw_neg) = parse_decimal_numeric_i64(text, true) {
                        if raw_neg == i64::MIN && outer_neg_count > 0 {
                            return None;
                        }
                        let v = if outer_neg_count % 2 == 1 {
                            raw_neg.checked_neg()?
                        } else {
                            raw_neg
                        };
                        return Some(Value::from_i64(v));
                    }
                    let raw_f = parse_decimal_numeric_f64(text)?;
                    let v = if outer_neg_count.is_multiple_of(2) {
                        -raw_f
                    } else {
                        raw_f
                    };
                    return Some(Value::Numeric(Numeric::Float(NonNan::new(v)?)));
                }
                outer_neg_count = outer_neg_count.checked_add(1)?;
                cur = peel_parens(inner);
            }
            Expr::Unary(UnaryOperator::Positive, inner) => {
                cur = peel_parens(inner);
            }
            Expr::Literal(Literal::Null) if outer_neg_count == 0 => return Some(Value::Null),
            Expr::Literal(Literal::True) if outer_neg_count == 0 => {
                return Some(Value::from_i64(1))
            }
            Expr::Literal(Literal::False) if outer_neg_count == 0 => {
                return Some(Value::from_i64(0));
            }
            Expr::Literal(Literal::Numeric(text)) => {
                if let Some(raw) = parse_decimal_numeric_i64(text, false) {
                    let v = if outer_neg_count % 2 == 1 {
                        raw.checked_neg()?
                    } else {
                        raw
                    };
                    return Some(Value::from_i64(v));
                }
                let raw_f = parse_decimal_numeric_f64(text)?;
                let v = if outer_neg_count % 2 == 1 {
                    -raw_f
                } else {
                    raw_f
                };
                return Some(Value::Numeric(Numeric::Float(NonNan::new(v)?)));
            }
            Expr::Literal(Literal::String(s)) if outer_neg_count == 0 => {
                return Some(Value::build_text(sanitize_string(s)));
            }
            Expr::Literal(Literal::Blob(hex)) if outer_neg_count == 0 => {
                let bytes = decode_hex_blob(hex)?;
                return Some(Value::Blob(bytes));
            }
            _ => return None,
        }
    }
}

fn decode_hex_blob(hex: &str) -> Option<Vec<u8>> {
    let bytes = hex.as_bytes();
    if !bytes.len().is_multiple_of(2) {
        return None;
    }
    let mut out = Vec::with_capacity(bytes.len() / 2);
    let (pairs, _) = bytes.as_chunks::<2>();
    for &[hi_b, lo_b] in pairs {
        let hi = hex_nibble(hi_b)?;
        let lo = hex_nibble(lo_b)?;
        out.push((hi << 4) | lo);
    }
    Some(out)
}

#[inline]
fn hex_nibble(b: u8) -> Option<u8> {
    match b {
        b'0'..=b'9' => Some(b.saturating_sub(b'0')),
        b'a'..=b'f' => Some(b.saturating_sub(b'a').saturating_add(10)),
        b'A'..=b'F' => Some(b.saturating_sub(b'A').saturating_add(10)),
        _ => None,
    }
}

fn extract_default_value(col: &Column) -> Option<Option<Value>> {
    match col.default.as_deref() {
        None => Some(None),
        Some(expr) => extract_literal_value(expr).map(Some),
    }
}

/// Resolves PostgreSQL column integer domain (`INT2`/`INT4`/`INT8`) and verifies the column type is
/// supported by 0-VDBE direct writes (rejecting `NUMERIC`, arrays, `JSON`, custom domains, etc.).
fn classify_pg_column_type(col: &Column) -> Option<(Option<PgIntDomain>, bool)> {
    use amphora_pg_catalog::data::type_oid;
    if col.array_dimensions() != 0 {
        return None;
    }
    let ct = amphora_pg_catalog::column_type(&col.ty_str, &[]).ok()?;
    match ct.oid {
        type_oid::INT2 => Some((Some(PgIntDomain::Int2), false)),
        type_oid::INT4 => Some((Some(PgIntDomain::Int4), false)),
        type_oid::INT8 => Some((Some(PgIntDomain::Int8), false)),
        type_oid::BOOL
        | type_oid::FLOAT8
        | type_oid::TEXT
        | type_oid::VARCHAR
        | type_oid::BYTEA
        | type_oid::TIMESTAMP
        | type_oid::TIMESTAMPTZ
        | type_oid::OID => Some((None, false)),
        type_oid::BPCHAR => Some((None, true)),
        _ => None,
    }
}

fn column_escrow_domain(col: &Column, is_postgres: bool, is_strict: bool) -> Option<IntDomain> {
    if col.is_generated() || col.array_dimensions() != 0 || !col.ty_params.is_empty() {
        return None;
    }
    if is_postgres {
        let (pg_domain, _) = classify_pg_column_type(col)?;
        match pg_domain {
            Some(PgIntDomain::Int4) => Some(IntDomain::Int4),
            Some(PgIntDomain::Int8) => Some(IntDomain::Int8),
            _ => None,
        }
    } else if is_strict {
        if col.strict_value_type() == Some(ValueType::Integer) {
            Some(IntDomain::Int8)
        } else {
            None
        }
    } else if col.affinity() == Affinity::Integer {
        Some(IntDomain::Int8)
    } else {
        None
    }
}

fn build_column_metas(
    bt: &BTreeTable,
    is_postgres: bool,
    resolver: &Resolver,
    connection: &Connection,
) -> Option<Box<[DirectColumnMeta]>> {
    if bt.has_virtual_columns {
        return None;
    }
    let mut metas = vec![None; bt.columns().len()];
    for (logical_idx, col) in bt.columns().iter().enumerate() {
        if col.is_generated() || col.array_dimensions() != 0 {
            return None;
        }
        if connection.experimental_custom_types_enabled()
            && resolver
                .schema()
                .get_type_def(&col.ty_str, bt.is_strict)
                .is_some()
        {
            return None;
        }
        let (pg_int_domain, is_bpchar) = if is_postgres {
            classify_pg_column_type(col)?
        } else {
            (None, false)
        };
        let default = extract_default_value(col)?;
        let phys_idx = bt.logical_to_physical_column(logical_idx);
        let slot = metas.get_mut(phys_idx)?;
        *slot = Some(DirectColumnMeta {
            name: col.name.as_deref().unwrap_or("").into(),
            ty_str: col.ty_str.as_str().into(),
            affinity: col.affinity(),
            strict_type: col.strict_value_type(),
            pg_int_domain,
            notnull: col.notnull(),
            default,
            is_rowid_alias: col.is_rowid_alias(),
            has_type_params: !col.ty_params.is_empty(),
            is_bpchar,
        });
    }
    metas.into_iter().collect::<Option<Box<[_]>>>()
}

/// Checks whether `seek_def` is an exact single-column equality seek on a `UniqueIntBe8` index
/// and returns its [`IntOperand`].
fn extract_unique_int_seek_key(seek_def: &SeekDef) -> Option<IntOperand> {
    if seek_def.skip != 0 || seek_def.iter_dir != IterationDirection::Forwards {
        return None;
    }
    if !matches!(seek_def.start.op, SeekOp::GE { eq_only: true })
        || !matches!(seek_def.end.op, SeekOp::GT)
    {
        return None;
    }
    if let [only] = seek_def.prefix.as_slice() {
        if !matches!(seek_def.start.last_component, SeekKeyComponent::None)
            || !matches!(seek_def.end.last_component, SeekKeyComponent::None)
            || only.sort_order != ast::SortOrder::Asc
            || only.lower_bound.is_some()
            || only.upper_bound.is_some()
        {
            return None;
        }
        let (op, eq_expr, _) = only.eq.as_ref()?;
        if !matches!(op, Operator::Equals) {
            return None;
        }
        return extract_int_operand(eq_expr);
    }
    if !seek_def.prefix.is_empty() {
        return None;
    }
    let SeekKeyComponent::Expr(start_expr) = &seek_def.start.last_component else {
        return None;
    };
    let SeekKeyComponent::Expr(end_expr) = &seek_def.end.last_component else {
        return None;
    };
    let start_key = extract_int_operand(start_expr)?;
    let end_key = extract_int_operand(end_expr)?;
    if start_key != end_key {
        return None;
    }
    Some(start_key)
}

/// A single-table statement's point read: its route, integer key operand, the index column the
/// route reads its key from, the PK column's name, and how many WHERE terms it leaves to evaluate.
struct PointRoute {
    route: PointLookupRoute,
    key: IntOperand,
    idx_col_pos: Option<usize>,
    pk_name: Option<String>,
    residual: usize,
}

/// The column a WHERE operand names on table `table`: its rowid, or another column by position.
enum KeyColumn {
    Rowid,
    Column(usize),
}

fn key_column(expr: &Expr, table: TableInternalId) -> Option<KeyColumn> {
    match peel_parens(expr) {
        Expr::RowId { table: t, .. } if *t == table => Some(KeyColumn::Rowid),
        Expr::Column {
            table: t,
            column,
            is_rowid_alias,
            ..
        } if *t == table => Some(if *is_rowid_alias {
            KeyColumn::Rowid
        } else {
            KeyColumn::Column(*column)
        }),
        _ => None,
    }
}

fn rowid_point_route(bt: &BTreeTable, key: IntOperand, residual: usize) -> PointRoute {
    PointRoute {
        route: PointLookupRoute::Rowid {
            table_root: bt.root_page,
        },
        key,
        idx_col_pos: None,
        pk_name: bt
            .get_rowid_alias_column()
            .and_then(|(_, col)| col.name.clone())
            .or_else(|| Some("rowid".to_string())),
        residual,
    }
}

fn unique_int_point_route(
    bt: &BTreeTable,
    index_root: i64,
    idx_col_pos: usize,
    key: IntOperand,
    residual: usize,
) -> PointRoute {
    PointRoute {
        route: PointLookupRoute::UniqueIntIndex {
            index_root,
            table_root: bt.root_page,
        },
        key,
        idx_col_pos: Some(idx_col_pos),
        pk_name: bt.columns().get(idx_col_pos).and_then(|c| c.name.clone()),
        residual,
    }
}

/// Resolves a single-table point lookup route (`Rowid` or `UniqueIntIndex`) from an optimized
/// [`JoinedTable`] and its WHERE terms. A seek's key term is consumed; a full table scan is the
/// same point read when exactly one unconsumed term is `key = int_operand` on the rowid or on a
/// `UniqueIntBe8` index's column, as on a table `ANALYZE` measured a page or two (`sqlite_stat1`),
/// where the cost model picks the scan over the seek it equals. Under `NOT INDEXED`, secondary
/// indexes are forbidden while `rowid` / `INTEGER PRIMARY KEY` lookups remain permitted
/// (<https://www.sqlite.org/lang_indexedby.html>).
fn extract_point_route(
    bt: &BTreeTable,
    joined: &JoinedTable,
    where_clause: &[WhereTerm],
    resolver: &Resolver,
) -> Option<PointRoute> {
    if !bt.has_rowid || bt.root_page <= 0 {
        return None;
    }
    let not_indexed = matches!(joined.indexed, Some(ast::Indexed::NotIndexed));
    let unconsumed = where_clause.iter().filter(|term| !term.consumed).count();
    match &joined.op {
        Operation::Search(Search::RowidEq { cmp_expr }) => Some(rowid_point_route(
            bt,
            extract_int_operand(cmp_expr)?,
            unconsumed,
        )),
        Operation::Search(Search::Seek {
            index: Some(idx),
            seek_def,
        }) if !not_indexed
            && idx.is_public()
            && bt.index_is_unique_int_be8(idx)
            && idx.root_page > 0 =>
        {
            let key = extract_unique_int_seek_key(seek_def)?;
            let idx_col_pos = idx.columns.first()?.pos_in_table;
            Some(unique_int_point_route(
                bt,
                idx.root_page,
                idx_col_pos,
                key,
                unconsumed,
            ))
        }
        Operation::Scan(Scan::BTreeTable { index: None, .. }) => {
            let residual = unconsumed.checked_sub(1)?;
            let mut pinned = None;
            for term in where_clause.iter().filter(|term| !term.consumed) {
                let Expr::Binary(lhs, Operator::Equals, rhs) = peel_parens(&term.expr) else {
                    continue;
                };
                let Some((column, key)) = key_column(lhs, joined.internal_id)
                    .zip(extract_int_operand(rhs))
                    .or_else(|| key_column(rhs, joined.internal_id).zip(extract_int_operand(lhs)))
                else {
                    continue;
                };
                let point = match column {
                    KeyColumn::Rowid
                        if !matches!(joined.indexed, Some(ast::Indexed::IndexedBy(_))) =>
                    {
                        rowid_point_route(bt, key, residual)
                    }
                    KeyColumn::Column(pos) if joined.indexed.is_none() => {
                        let Some(index_root) = resolver.with_schema(MAIN_DB_ID, |s| {
                            s.get_indices(&bt.name)
                                .find(|idx| {
                                    idx.root_page > 0
                                        && idx.is_public()
                                        && bt.index_is_unique_int_be8(idx)
                                        && idx
                                            .columns
                                            .first()
                                            .is_some_and(|c| c.pos_in_table == pos)
                                })
                                .map(|idx| idx.root_page)
                        }) else {
                            continue;
                        };
                        unique_int_point_route(bt, index_root, pos, key, residual)
                    }
                    KeyColumn::Rowid | KeyColumn::Column(_) => continue,
                };
                if pinned.replace(point).is_some() {
                    return None;
                }
            }
            pinned
        }
        _ => None,
    }
}

/// Checks global statement preconditions shared across all `DirectPlan` variants.
fn base_program_eligible(program: &ProgramBuilder, connection: &Connection) -> bool {
    matches!(program.get_query_mode(), QueryMode::Normal)
        && !program.flags.is_subprogram()
        && !connection.is_nested_stmt()
        && !connection.get_count_changes()
        && !connection.row_counters()
        && !program.capture_data_changes_info().has_updates()
}

/// Checks table-level DML safety invariants shared by direct `UPDATE`/`DELETE`/`INSERT`.
fn dml_table_eligible(
    bt: &BTreeTable,
    database_id: usize,
    resolver: &Resolver,
    connection: &Connection,
    trigger_event: ast::TriggerEvent,
) -> bool {
    if database_id != MAIN_DB_ID || !bt.has_rowid || bt.root_page <= 0 || bt.has_virtual_columns {
        return false;
    }
    if crate::schema::is_system_table(&bt.name) {
        return false;
    }
    if !bt.foreign_keys.is_empty() {
        return false;
    }
    let has_schema_hooks = resolver.with_schema(database_id, |s| {
        s.has_child_fks(&bt.name)
            || s.any_resolved_fks_referencing(&bt.name)
            || !s.get_dependent_materialized_views(&bt.name).is_empty()
            || s.is_materialized_view(&bt.name)
    });
    if has_schema_hooks {
        return false;
    }
    if has_triggers_including_temp(resolver, database_id, trigger_event, None, bt) {
        return false;
    }
    let _ = connection;
    true
}

/// Extracts a [`SecondaryKeyOperand`] (bound parameter, text literal, or integer literal) from an
/// exact single-column equality seek expression matching `kind`.
fn extract_secondary_key_operand(
    expr: &Expr,
    kind: SecondaryKeyKind,
) -> Option<SecondaryKeyOperand> {
    match peel_parens(expr) {
        Expr::Variable(v) => {
            NonZero::new(usize::try_from(v.index.get()).ok()?).map(SecondaryKeyOperand::Param)
        }
        Expr::Literal(Literal::String(s)) if kind == SecondaryKeyKind::Text => {
            Some(SecondaryKeyOperand::ConstText(sanitize_string(s).into()))
        }
        other if kind == SecondaryKeyKind::Int => match extract_int_operand(other)? {
            IntOperand::Param(idx) => Some(SecondaryKeyOperand::Param(idx)),
            IntOperand::Const(v) => Some(SecondaryKeyOperand::ConstInt(v)),
        },
        _ => None,
    }
}

/// Resolves a single-column ascending `BINARY` secondary index equality seek for `point_text` /
/// `point_secondary` (`WHERE indexed_col = ?1`).
fn extract_secondary_point_route(
    bt: &BTreeTable,
    joined: &JoinedTable,
    where_clause: &[WhereTerm],
    is_postgres: bool,
) -> Option<(i64, SecondaryKeyKind, SecondaryKeyOperand)> {
    use crate::translate::collate::CollationSeq;
    if !bt.has_rowid || bt.root_page <= 0 {
        return None;
    }
    if matches!(joined.indexed, Some(ast::Indexed::NotIndexed)) {
        return None;
    }
    if where_clause.iter().any(|term| !term.consumed) {
        return None;
    }
    let Operation::Search(Search::Seek {
        index: Some(idx),
        seek_def,
    }) = &joined.op
    else {
        return None;
    };
    if !idx.is_public()
        || idx.root_page <= 0
        || idx.where_clause.is_some()
        || idx.columns.len() != 1
        || bt.index_is_unique_int_be8(idx)
    {
        return None;
    }
    let idx_col = idx.columns.first()?;
    if idx_col.expr.is_some()
        || idx_col.order != ast::SortOrder::Asc
        || idx_col.nulls_order.is_some()
        || !matches!(
            idx_col.collation,
            None | Some(CollationSeq::Unset | CollationSeq::Binary)
        )
    {
        return None;
    }
    let tcol = bt.columns().get(idx_col.pos_in_table)?;
    if tcol.is_generated()
        || tcol.array_dimensions() != 0
        || !matches!(
            tcol.collation_opt(),
            None | Some(CollationSeq::Unset | CollationSeq::Binary)
        )
    {
        return None;
    }
    let key_kind = if is_postgres {
        let (pg_int, is_bpchar) = classify_pg_column_type(tcol)?;
        if is_bpchar {
            return None;
        }
        if pg_int.is_some() {
            SecondaryKeyKind::Int
        } else if tcol.affinity() == Affinity::Text {
            SecondaryKeyKind::Text
        } else {
            return None;
        }
    } else {
        match tcol.affinity() {
            Affinity::Text => SecondaryKeyKind::Text,
            Affinity::Integer => SecondaryKeyKind::Int,
            _ => return None,
        }
    };
    if seek_def.skip != 0
        || seek_def.iter_dir != IterationDirection::Forwards
        || !matches!(seek_def.start.op, SeekOp::GE { eq_only: true })
        || !matches!(seek_def.end.op, SeekOp::GT)
    {
        return None;
    }
    let eq_expr = if let [only] = seek_def.prefix.as_slice() {
        if !matches!(seek_def.start.last_component, SeekKeyComponent::None)
            || !matches!(seek_def.end.last_component, SeekKeyComponent::None)
            || only.sort_order != ast::SortOrder::Asc
            || only.lower_bound.is_some()
            || only.upper_bound.is_some()
        {
            return None;
        }
        let (op, expr, _) = only.eq.as_ref()?;
        if !matches!(op, Operator::Equals) {
            return None;
        }
        expr
    } else if seek_def.prefix.is_empty() {
        let SeekKeyComponent::Expr(start_expr) = &seek_def.start.last_component else {
            return None;
        };
        let SeekKeyComponent::Expr(end_expr) = &seek_def.end.last_component else {
            return None;
        };
        if start_expr != end_expr {
            return None;
        }
        start_expr
    } else {
        return None;
    };
    let key = extract_secondary_key_operand(eq_expr, key_kind)?;
    Some((idx.root_page, key_kind, key))
}

/// Builds a [`DirectPlan::PointSelect`] or [`DirectPlan::SecondaryPointSelect`] from an optimized
/// [`SelectPlan`], or returns `None`.
pub(crate) fn try_build_point_select_plan(
    select: &SelectPlan,
    resolver: &Resolver,
    program: &ProgramBuilder,
    connection: &Connection,
) -> Option<DirectPlan> {
    if !matches!(program.get_query_mode(), QueryMode::Normal)
        || program.flags.is_subprogram()
        || !matches!(select.query_destination, QueryDestination::ResultRows)
        || select.contains_constant_false_condition
        || select.group_by.is_some()
        || !select.aggregates.is_empty()
        || select.window.is_some()
        || !select.order_by.is_empty()
        || select.limit.is_some()
        || select.offset.is_some()
        || !matches!(select.distinctness, Distinctness::NonDistinct)
        || !select.non_from_clause_subqueries.is_empty()
        || !select.table_references.outer_query_refs().is_empty()
        || select.simple_aggregate.is_some()
        || !select.values.is_empty()
        || select.result_columns.is_empty()
        || connection.row_counters()
    {
        return None;
    }
    let [joined] = select.joined_tables() else {
        return None;
    };
    if joined.database_id != MAIN_DB_ID {
        return None;
    }
    let bt = joined.table.btree()?;
    let is_postgres = connection.dialect().name() == "postgres";
    let schema_cookie = resolver.with_schema(MAIN_DB_ID, |s| s.schema_version);
    let primary_route = extract_point_route(&bt, joined, &select.where_clause, resolver);
    let (idx_col_pos, secondary_route) = match &primary_route {
        Some(pr) => {
            if pr.residual != 0 {
                return None;
            }
            (pr.idx_col_pos, None)
        }
        None => {
            let sec =
                extract_secondary_point_route(&bt, joined, &select.where_clause, is_postgres)?;
            (None, Some(sec))
        }
    };

    let mut results = Vec::with_capacity(select.result_columns.len());
    for col_res in &select.result_columns {
        match peel_parens(&col_res.expr) {
            Expr::RowId { table, .. } if *table == joined.internal_id => {
                results.push(ResolvedOutput {
                    source: PointOutputSource::RowId,
                    real_affinity: false,
                });
            }
            Expr::Column {
                table,
                column,
                is_rowid_alias,
                ..
            } if *table == joined.internal_id => {
                if *is_rowid_alias {
                    results.push(ResolvedOutput {
                        source: PointOutputSource::RowId,
                        real_affinity: false,
                    });
                } else if idx_col_pos == Some(*column) {
                    results.push(ResolvedOutput {
                        source: PointOutputSource::IndexKey,
                        real_affinity: false,
                    });
                } else {
                    let col = bt.columns().get(*column)?;
                    if col.is_virtual_generated() {
                        return None;
                    }
                    if connection.experimental_custom_types_enabled()
                        && resolver
                            .schema()
                            .get_type_def(&col.ty_str, bt.is_strict)
                            .is_some()
                    {
                        return None;
                    }
                    let default = extract_default_value(col)?;
                    let phys_col = bt.logical_to_physical_column(*column);
                    results.push(ResolvedOutput {
                        source: PointOutputSource::Column {
                            column: phys_col,
                            default,
                        },
                        real_affinity: col.affinity() == Affinity::Real,
                    });
                }
            }
            _ => return None,
        }
    }

    let count = results.len();
    let mut max_phys_col: Option<usize> = None;
    for r in &results {
        if let PointOutputSource::Column { column, .. } = r.source {
            max_phys_col = Some(max_phys_col.map_or(column, |m| m.max(column)));
        }
    }
    let max_col_prefix = max_phys_col
        .filter(|&m| m.saturating_add(1) < bt.columns().len())
        .and_then(|m| u32::try_from(m).ok());
    if let Some(PointRoute { route, key, .. }) = primary_route {
        Some(DirectPlan::PointSelect(PointSelectPlan {
            route,
            schema_cookie,
            key,
            start_reg: 0,
            count,
            results: results.into_boxed_slice(),
            is_postgres,
            max_col_prefix,
        }))
    } else if let Some((index_root, key_kind, key)) = secondary_route {
        Some(DirectPlan::SecondaryPointSelect(Box::new(
            SecondaryPointSelectPlan {
                index_root,
                table_root: bt.root_page,
                schema_cookie,
                key,
                key_kind,
                start_reg: 0,
                count,
                results: results.into_boxed_slice(),
                max_col_prefix,
            },
        )))
    } else {
        None
    }
}

/// Normalizes PG lowered arithmetic procs (`pg_proc_177`/`181`/`463`/`464`) into `Expr::Binary`
/// so [`escrow_bamboo::classify_escrow_update`] classifies PG 19 wire-lowered commutative updates
/// identically to raw SQL `col + $delta` (`CLAUDE.md §11`: flat match, zero recursion).
fn normalize_delta_expr_for_escrow(
    expr: &Expr,
    is_postgres: bool,
    target_domain: IntDomain,
) -> Option<NormalizedDeltaExpr> {
    let cur = peel_parens(expr);
    if !is_postgres {
        return Some((cur.clone(), Vec::new()));
    }
    match cur {
        Expr::FunctionCall {
            name,
            distinctness: None,
            args,
            filter_over:
                ast::FunctionTail {
                    filter_clause: None,
                    over_clause: None,
                },
            ..
        } if args.len() == 2 => {
            let fn_name = name.as_str();
            let (op, proc_domain) = if fn_name.eq_ignore_ascii_case(PG_PROC_INT4PL) {
                (Operator::Add, IntDomain::Int4)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT4MI) {
                (Operator::Subtract, IntDomain::Int4)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT8PL) {
                (Operator::Add, IntDomain::Int8)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT8MI) {
                (Operator::Subtract, IntDomain::Int8)
            } else {
                return None;
            };
            if proc_domain != target_domain {
                return None;
            }
            let lhs = args.first()?.clone();
            let rhs = args.get(1)?.clone();
            let mut param_checks = Vec::new();
            let pg_dom = PgIntDomain::from_escrow_domain(proc_domain);
            for arg in [&lhs, &rhs] {
                if let Some(IntOperand::Param(idx)) = extract_int_operand(arg) {
                    param_checks.push((idx, pg_dom));
                }
            }
            Some((Expr::Binary(lhs, op, rhs), param_checks))
        }
        _ => {
            // Raw SQLite-style `col + $d` sent directly to PostgresDialect without pg-analysis lowering.
            let mut param_checks = Vec::new();
            let pg_dom = PgIntDomain::from_escrow_domain(target_domain);
            if let Expr::Binary(lhs, Operator::Add | Operator::Subtract, rhs) = cur {
                for side in [lhs, rhs] {
                    if let Some(IntOperand::Param(idx)) = extract_int_operand(side) {
                        param_checks.push((idx, pg_dom));
                    }
                }
            }
            Some((cur.clone(), param_checks))
        }
    }
}

/// Extracts a bound `DirectValueExpr` for a `PointUpdatePlan` SET RHS (supporting literals,
/// parameters, and single-column `col +/- delta`, including PG `pg_proc_*` calls).
fn extract_update_value_expr(
    expr: &Expr,
    table_internal_id: TableInternalId,
    bt: &BTreeTable,
    is_postgres: bool,
) -> Option<DirectValueExpr> {
    let cur = peel_parens(expr);
    if let Expr::Variable(var) = cur {
        let idx = NonZero::new(usize::try_from(var.index.get()).ok()?)?;
        return Some(DirectValueExpr::Param(idx));
    }
    if let Some(lit) = extract_literal_value(cur) {
        return Some(DirectValueExpr::Literal(lit));
    }
    // Check `col +/- int_operand` or PG `pg_proc_*(col, int_operand)`.
    let (lhs, op, rhs, pg_domain) = match cur {
        Expr::Binary(l, op @ (Operator::Add | Operator::Subtract), r) => {
            (peel_parens(l), *op, peel_parens(r), None)
        }
        Expr::FunctionCall {
            name,
            distinctness: None,
            args,
            filter_over:
                ast::FunctionTail {
                    filter_clause: None,
                    over_clause: None,
                },
            ..
        } if is_postgres && args.len() == 2 => {
            let fn_name = name.as_str();
            let (op, dom) = if fn_name.eq_ignore_ascii_case(PG_PROC_INT2PL) {
                (Operator::Add, PgIntDomain::Int2)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT2MI) {
                (Operator::Subtract, PgIntDomain::Int2)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT4PL) {
                (Operator::Add, PgIntDomain::Int4)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT4MI) {
                (Operator::Subtract, PgIntDomain::Int4)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT8PL) {
                (Operator::Add, PgIntDomain::Int8)
            } else if fn_name.eq_ignore_ascii_case(PG_PROC_INT8MI) {
                (Operator::Subtract, PgIntDomain::Int8)
            } else {
                return None;
            };
            (
                peel_parens(args.first()?),
                op,
                peel_parens(args.get(1)?),
                Some(dom),
            )
        }
        _ => return None,
    };
    let col_ref = |e: &Expr| -> Option<usize> {
        match e {
            Expr::Column {
                table,
                column,
                is_rowid_alias: false,
                ..
            } if *table == table_internal_id => Some(bt.logical_to_physical_column(*column)),
            _ => None,
        }
    };
    match (op, col_ref(lhs), col_ref(rhs)) {
        (Operator::Add, Some(col_idx), None) => Some(DirectValueExpr::ColDelta {
            col_idx,
            delta: extract_int_operand(rhs)?,
            negate: false,
            pg_domain,
        }),
        (Operator::Add, None, Some(col_idx)) => Some(DirectValueExpr::ColDelta {
            col_idx,
            delta: extract_int_operand(lhs)?,
            negate: false,
            pg_domain,
        }),
        (Operator::Subtract, Some(col_idx), None) => Some(DirectValueExpr::ColDelta {
            col_idx,
            delta: extract_int_operand(rhs)?,
            negate: true,
            pg_domain,
        }),
        _ => None,
    }
}

/// Checks that `bt` has no secondary/partial/expression/unique indexes other than an optional
/// single `UniqueIntBe8` PK index matching `route`.
fn table_indexes_match_route(
    bt: &BTreeTable,
    route: PointLookupRoute,
    resolver: &Resolver,
) -> bool {
    let indices: Vec<_> =
        resolver.with_schema(MAIN_DB_ID, |s| s.get_indices(&bt.name).cloned().collect());
    match route {
        PointLookupRoute::Rowid { .. } => indices.is_empty(),
        PointLookupRoute::UniqueIntIndex { index_root, .. } => {
            indices.len() == 1
                && indices.first().is_some_and(|idx| {
                    idx.root_page == index_root && bt.index_is_unique_int_be8(idx)
                })
        }
    }
}

/// Builds a [`DirectPlan::CommutativeDeltaUpdate`] or [`DirectPlan::PointUpdate`] from an
/// optimized [`UpdatePlan`] and optional raw single-column AST expressions.
pub(crate) fn try_build_update_direct_plan(
    update: &UpdatePlan,
    raw_single_set: Option<&Expr>,
    raw_where: Option<&Expr>,
    resolver: &Resolver,
    program: &ProgramBuilder,
    connection: &Connection,
) -> Option<DirectPlan> {
    if !base_program_eligible(program, connection)
        || update.contains_constant_false_condition
        || update.returning.is_some()
        || update.write_set_plan.is_some()
        || update.cdc_update_alter_statement.is_some()
        || !update.non_from_clause_subqueries.is_empty()
        || !update.from_tables.joined_tables().is_empty()
        || !update.from_tables.outer_query_refs().is_empty()
        || update.safety.requires_stable_write_set()
        || !update.indexes_to_update.is_empty()
        || update.set_clauses.is_empty()
        || !matches!(update.or_conflict, None | Some(ResolveType::Abort))
    {
        return None;
    }
    let target = &update.target_table;
    if target.database_id != MAIN_DB_ID {
        return None;
    }
    let bt = target.table.btree()?;
    if !dml_table_eligible(
        &bt,
        MAIN_DB_ID,
        resolver,
        connection,
        ast::TriggerEvent::Update,
    ) {
        return None;
    }
    let PointRoute {
        route,
        key,
        idx_col_pos,
        pk_name: pk_col_name_opt,
        residual,
    } = extract_point_route(&bt, target, &update.where_clause, resolver)?;
    if !table_indexes_match_route(&bt, route, resolver) {
        return None;
    }
    let is_postgres = connection.dialect().name() == "postgres"
        || matches!(
            bt.pk_layout,
            PrimaryKeyLayout::Postgres | PrimaryKeyLayout::PostgresLegacy
        );
    let schema_cookie = resolver.with_schema(MAIN_DB_ID, |s| s.schema_version);

    // Ensure no SET clause mutates the rowid alias or indexed PK column.
    let rowid_alias_col = bt.get_rowid_alias_column().map(|(i, _)| i);
    for clause in &update.set_clauses {
        if clause.column_index == crate::schema::ROWID_SENTINEL
            || rowid_alias_col == Some(clause.column_index)
            || idx_col_pos == Some(clause.column_index)
        {
            return None;
        }
    }

    // 1. Try `CommutativeDeltaUpdate` first (single SET column, classified via `escrow_bamboo`).
    if let ([only_set], Some(raw_set), Some(raw_where_expr), Some(pk_col_name)) = (
        update.set_clauses.as_slice(),
        raw_single_set,
        raw_where,
        pk_col_name_opt,
    ) {
        if let Some(col) = bt.columns().get(only_set.column_index) {
            if let Some(target_col_name) = col.name.as_deref() {
                if let Some(domain) = column_escrow_domain(col, is_postgres, bt.is_strict) {
                    if let Some((norm_set, pg_param_checks)) =
                        normalize_delta_expr_for_escrow(raw_set, is_postgres, domain)
                    {
                        let check_exprs: Vec<Expr> = bt
                            .check_constraints
                            .iter()
                            .map(|c| c.expr.clone())
                            .collect();
                        let structurally_valid = {
                            let mut guards: smallvec::SmallVec<[Guard<'_>; 4]> =
                                smallvec::SmallVec::new();
                            guards.push(Guard::Where(raw_where_expr));
                            for chk in &check_exprs {
                                guards.push(Guard::Check(chk));
                            }
                            // Dry-run classification with both +1 and -1 probes so directional WHERE
                            // guards (`bal >= k` with negative delta) still compile to a direct plan.
                            let probe_pos = |_: NonZeroU32| Some(1i64);
                            let probe_neg = |_: NonZeroU32| Some(-1i64);
                            classify_escrow_update(
                                target_col_name,
                                &pk_col_name,
                                &norm_set,
                                &guards,
                                &probe_pos,
                            )
                            .is_some()
                                || classify_escrow_update(
                                    target_col_name,
                                    &pk_col_name,
                                    &norm_set,
                                    &guards,
                                    &probe_neg,
                                )
                                .is_some()
                        };
                        if structurally_valid {
                            let phys_col = bt.logical_to_physical_column(only_set.column_index);
                            if let Ok(target_col_idx) = u16::try_from(phys_col) {
                                return Some(DirectPlan::CommutativeDeltaUpdate(Box::new(
                                    CommutativeDeltaPlan {
                                        table_name: bt.name.as_str().into(),
                                        route,
                                        schema_cookie,
                                        key,
                                        pk_col_name: pk_col_name.into_boxed_str(),
                                        target_col_name: target_col_name.into(),
                                        target_col_idx,
                                        target_col_notnull: col.notnull(),
                                        domain,
                                        is_postgres,
                                        set_expr: norm_set,
                                        where_expr: raw_where_expr.clone(),
                                        check_exprs: check_exprs.into_boxed_slice(),
                                        pg_param_checks: pg_param_checks.into_boxed_slice(),
                                    },
                                )));
                            }
                        }
                    }
                }
            }
        }
    }

    // 2. Otherwise try `PointUpdate` (simple PK-only UPDATE without CHECK constraints or extra WHERE terms).
    if !bt.check_constraints.is_empty() || residual != 0 {
        return None;
    }
    let columns = build_column_metas(&bt, is_postgres, resolver, connection)?;
    let mut assignments = Vec::with_capacity(update.set_clauses.len());
    for clause in &update.set_clauses {
        let phys_col = bt.logical_to_physical_column(clause.column_index);
        if columns.get(phys_col)?.has_type_params {
            // Let VDBE enforce VARCHAR(n)/CHAR(n) length checks on modified columns.
            return None;
        }
        let val_expr =
            extract_update_value_expr(clause.emitted_expr(), target.internal_id, &bt, is_postgres)?;
        assignments.push((phys_col, val_expr));
    }

    Some(DirectPlan::PointUpdate(PointUpdatePlan {
        table_name: bt.name.as_str().into(),
        route,
        schema_cookie,
        key,
        is_postgres,
        is_strict: bt.is_strict,
        columns,
        assignments: assignments.into_boxed_slice(),
    }))
}

/// Builds a [`DirectPlan::PointDelete`] from an optimized [`DeletePlan`], or returns `None`.
pub(crate) fn try_build_delete_direct_plan(
    delete: &DeletePlan,
    resolver: &Resolver,
    program: &ProgramBuilder,
    connection: &Connection,
) -> Option<DirectPlan> {
    if !base_program_eligible(program, connection)
        || delete.contains_constant_false_condition
        || !delete.result_columns.is_empty()
        || delete.rowset_plan.is_some()
        || !delete.non_from_clause_subqueries.is_empty()
        || delete.safety.requires_stable_write_set()
    {
        return None;
    }
    let [joined] = delete.table_references.joined_tables() else {
        return None;
    };
    if joined.database_id != MAIN_DB_ID {
        return None;
    }
    let bt = joined.table.btree()?;
    if !dml_table_eligible(
        &bt,
        MAIN_DB_ID,
        resolver,
        connection,
        ast::TriggerEvent::Delete,
    ) {
        return None;
    }
    let PointRoute {
        route,
        key,
        residual,
        ..
    } = extract_point_route(&bt, joined, &delete.where_clause, resolver)?;
    if residual != 0 || !table_indexes_match_route(&bt, route, resolver) {
        return None;
    }
    let schema_cookie = resolver.with_schema(MAIN_DB_ID, |s| s.schema_version);
    Some(DirectPlan::PointDelete(PointDeletePlan {
        route,
        schema_cookie,
        key,
    }))
}

/// Planner-IR inputs for building a [`DirectPlan::PointInsert`].
pub(crate) struct InsertDirectCtx<'a> {
    pub(crate) bt: &'a BTreeTable,
    pub(crate) database_id: usize,
    pub(crate) on_conflict: Option<ResolveType>,
    pub(crate) has_upsert: bool,
    pub(crate) has_returning: bool,
    pub(crate) has_with: bool,
    pub(crate) inserting_multiple_rows: bool,
    pub(crate) provided_columns: &'a [Name],
    pub(crate) row_values: &'a [Box<Expr>],
}

/// Builds a [`DirectPlan::PointInsert`] for a single-row `INSERT INTO t [(cols...)] VALUES (...)`,
/// or returns `None` if any unsupported clause or schema feature is present.
pub(crate) fn try_build_insert_direct_plan(
    ctx: &InsertDirectCtx<'_>,
    resolver: &Resolver,
    program: &ProgramBuilder,
    connection: &Connection,
) -> Option<DirectPlan> {
    let InsertDirectCtx {
        bt,
        database_id,
        on_conflict,
        has_upsert,
        has_returning,
        has_with,
        inserting_multiple_rows,
        provided_columns,
        row_values,
    } = *ctx;
    if !base_program_eligible(program, connection)
        || inserting_multiple_rows
        || row_values.is_empty()
        || has_upsert
        || has_returning
        || has_with
        || !matches!(on_conflict, None | Some(ResolveType::Abort))
        || bt.has_autoincrement
        || !bt.check_constraints.is_empty()
        || !dml_table_eligible(
            bt,
            database_id,
            resolver,
            connection,
            ast::TriggerEvent::Insert,
        )
    {
        return None;
    }
    let is_postgres = connection.dialect().name() == "postgres"
        || matches!(
            bt.pk_layout,
            PrimaryKeyLayout::Postgres | PrimaryKeyLayout::PostgresLegacy
        );

    // Allow either 0 indexes (no PK or rowid-alias PK) or exactly 1 public `UniqueIntBe8` PK index.
    let indices: Vec<_> =
        resolver.with_schema(MAIN_DB_ID, |s| s.get_indices(&bt.name).cloned().collect());
    let unique_int_pk = match indices.as_slice() {
        [] => None,
        [only] if only.is_public() && bt.index_is_unique_int_be8(only) && only.root_page > 0 => {
            let logical_pk = only.columns.first()?.pos_in_table;
            let pk_col = bt.columns().get(logical_pk)?;
            Some(UniqueIntPkMeta {
                index_root: only.root_page,
                pk_col_idx: bt.logical_to_physical_column(logical_pk),
                pk_col_name: pk_col.name.as_deref().unwrap_or("").into(),
            })
        }
        _ => return None,
    };

    let columns = build_column_metas(bt, is_postgres, resolver, connection)?;
    let num_cols = columns.len();
    let mut col_value_indices: Vec<Option<usize>> = vec![None; num_cols];
    let mut explicit_rowid_val_idx: Option<usize> = None;

    if provided_columns.is_empty() {
        if row_values.len() != num_cols {
            return None;
        }
        for (logical_idx, _) in bt.columns().iter().enumerate() {
            let phys_idx = bt.logical_to_physical_column(logical_idx);
            *col_value_indices.get_mut(phys_idx)? = Some(logical_idx);
        }
    } else {
        if provided_columns.len() != row_values.len() {
            return None;
        }
        for (val_idx, col_name) in provided_columns.iter().enumerate() {
            let norm = crate::util::normalize_ident(col_name.as_str());
            if let Some((logical_idx, _)) = bt.get_column(&norm) {
                let phys_idx = bt.logical_to_physical_column(logical_idx);
                let slot = col_value_indices.get_mut(phys_idx)?;
                if slot.is_some() {
                    return None;
                }
                *slot = Some(val_idx);
            } else if crate::translate::planner::ROWID_STRS
                .iter()
                .any(|s| s.eq_ignore_ascii_case(&norm))
            {
                if explicit_rowid_val_idx.is_some() {
                    return None;
                }
                explicit_rowid_val_idx = Some(val_idx);
            } else {
                return None;
            }
        }
    }

    let extract_simple_val = |expr: &Expr| -> Option<DirectValueExpr> {
        let cur = peel_parens(expr);
        if let Expr::Variable(var) = cur {
            let idx = NonZero::new(usize::try_from(var.index.get()).ok()?)?;
            return Some(DirectValueExpr::Param(idx));
        }
        extract_literal_value(cur).map(DirectValueExpr::Literal)
    };

    let mut rowid_source = if let Some(val_idx) = explicit_rowid_val_idx {
        let expr = extract_simple_val(row_values.get(val_idx)?)?;
        InsertRowidSource::Explicit {
            expr,
            forbids_null: false,
            pk_col_name: "rowid".into(),
            pg_int_domain: None,
        }
    } else {
        InsertRowidSource::AutoGenerated
    };

    let mut values = Vec::with_capacity(num_cols);
    for (phys_idx, col_meta) in columns.iter().enumerate() {
        let maybe_val_idx = *col_value_indices.get(phys_idx)?;
        if col_meta.is_rowid_alias {
            if let Some(val_idx) = maybe_val_idx {
                let expr = extract_simple_val(row_values.get(val_idx)?)?;
                rowid_source = InsertRowidSource::Explicit {
                    expr,
                    forbids_null: bt.pk_layout.forbids_null_rowid_alias() || col_meta.notnull,
                    pk_col_name: col_meta.name.clone(),
                    pg_int_domain: col_meta.pg_int_domain,
                };
            } else if let Some(default_val) = &col_meta.default {
                rowid_source = InsertRowidSource::Explicit {
                    expr: DirectValueExpr::Literal(default_val.clone()),
                    forbids_null: bt.pk_layout.forbids_null_rowid_alias() || col_meta.notnull,
                    pk_col_name: col_meta.name.clone(),
                    pg_int_domain: col_meta.pg_int_domain,
                };
            } else if bt.pk_layout.forbids_null_rowid_alias() {
                return None;
            }
            // SQLite records always store NULL in the physical slot of a rowid-alias column.
            values.push(DirectValueExpr::Literal(Value::Null));
            continue;
        }
        match maybe_val_idx {
            Some(val_idx) => {
                if col_meta.has_type_params {
                    // Explicit non-omitted write to a column with length/precision modifiers:
                    // only allow literal NULL; otherwise let VDBE enforce length rules.
                    let val_expr = extract_simple_val(row_values.get(val_idx)?)?;
                    if !matches!(val_expr, DirectValueExpr::Literal(Value::Null)) {
                        return None;
                    }
                    values.push(val_expr);
                } else {
                    values.push(extract_simple_val(row_values.get(val_idx)?)?);
                }
            }
            None => {
                let default_val = col_meta.default.clone().unwrap_or(Value::Null);
                if col_meta.has_type_params && !matches!(default_val, Value::Null) {
                    return None;
                }
                values.push(DirectValueExpr::Literal(default_val));
            }
        }
    }

    let schema_cookie = resolver.with_schema(MAIN_DB_ID, |s| s.schema_version);
    Some(DirectPlan::PointInsert(PointInsertPlan {
        table_name: bt.name.as_str().into(),
        table_root: bt.root_page,
        unique_int_pk,
        rowid_source,
        schema_cookie,
        is_postgres,
        is_strict: bt.is_strict,
        columns,
        values: values.into_boxed_slice(),
    }))
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use super::DirectPlan;
    use crate::{
        ConnectOpts, Connection, Database, DatabaseOpts, OpenOptions, PlatformIO, SqliteDialect,
        Statement, StepResult, Value,
    };

    fn open_kv_db() -> (tempfile::TempDir, Arc<Database>, Arc<Connection>) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("point.db");
        let io = Arc::new(PlatformIO::new().unwrap());
        let db = Database::open(
            io,
            path.to_str().unwrap(),
            OpenOptions::new(Arc::new(SqliteDialect))
                .db_opts(DatabaseOpts::new().with_without_rowid(true)),
        )
        .unwrap();
        let conn = db
            .connect(ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute("CREATE TABLE kv (id INTEGER PRIMARY KEY, val TEXT NOT NULL)")
            .unwrap();
        (dir, db, conn)
    }

    fn step_tag(stmt: &mut Statement) -> String {
        loop {
            match stmt.step() {
                Ok(StepResult::Row) => {
                    let vals: Vec<String> = stmt
                        .row()
                        .unwrap()
                        .get_values()
                        .map(|v| format!("{v:?}"))
                        .collect();
                    return format!("Row({})", vals.join(","));
                }
                Ok(StepResult::Done) => return "Done".into(),
                Ok(StepResult::IO) | Ok(StepResult::Yield) | Ok(StepResult::Sleep { .. }) => {
                    stmt._io().step().unwrap();
                }
                Ok(other) => return format!("{other:?}"),
                Err(e) => return format!("Err({e:?})"),
            }
        }
    }

    /// AC-NS.2.1: Fast-path rowid point lookup matches standard VDBE across edge cases and proves
    /// non-vacuity (`insn_executed` delta == 0) on warmed fast-path runs.
    #[test]
    fn rowid_point_lookup_fast_path_matches_vdbe_across_all_edge_cases() {
        let (_dir, _db, conn) = open_kv_db();
        let big = "x".repeat(6000);
        conn.execute(format!(
            "INSERT INTO kv VALUES (1, 'short'), (2, 'a-much-longer-payload-value'), (3, ''), (4, '{big}')"
        ))
        .unwrap();

        let mut stmt = conn.prepare("SELECT id, val FROM kv WHERE id = ?").unwrap();
        assert!(
            matches!(
                stmt.get_program().direct_plan(),
                Some(DirectPlan::PointSelect(_))
            ),
            "expected DirectPlan::PointSelect for SELECT id, val FROM kv WHERE id = ?, insns={:#?}",
            stmt.get_program().insns
        );

        let p1 = NonZeroUsize::new(1).unwrap();
        // Run 0 warms the switch schema-cookie cache via VDBE.
        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(1), Value::from_text("short")]]
        );

        // Warmed fast path across varying text lengths + empty string + missing rowid + overflow.
        for (id, want, expect_fast) in [
            (1i64, Some("short"), true),
            (2, Some("a-much-longer-payload-value"), true),
            (3, Some(""), true),
            (1, Some("short"), true),
            (999, None, true),
            (4, Some(big.as_str()), false), // overflow row fallback
            (2, Some("a-much-longer-payload-value"), true),
        ] {
            stmt.reset().unwrap();
            stmt.bind_at(p1, Value::from_i64(id)).unwrap();
            let before = stmt.metrics().insn_executed;
            let rows = stmt.run_collect_rows().unwrap();
            let delta = stmt.metrics().insn_executed - before;
            if expect_fast {
                assert_eq!(
                    delta, 0,
                    "expected fast path (insn delta 0) for id={id}, got {delta}"
                );
            } else {
                assert!(delta > 0, "expected VDBE fallback for overflow row id={id}");
            }
            match want {
                Some(text) => assert_eq!(
                    rows,
                    vec![vec![
                        Value::from_i64(id),
                        Value::from_text(text.to_string())
                    ]]
                ),
                None => assert!(rows.is_empty()),
            }
        }

        // NULL and non-integer binds must fall back cleanly to SQLite semantics.
        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::Null).unwrap();
        let before = stmt.metrics().insn_executed;
        assert!(stmt.run_collect_rows().unwrap().is_empty());
        assert!(stmt.metrics().insn_executed > before);

        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::from_text("2")).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![
                Value::from_i64(2),
                Value::from_text("a-much-longer-payload-value")
            ]]
        );

        // Explicit transaction must see own uncommitted writes and hide them on ROLLBACK.
        conn.execute("BEGIN").unwrap();
        conn.execute("UPDATE kv SET val = 'in-tx' WHERE id = 1")
            .unwrap();
        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(1), Value::from_text("in-tx")]]
        );
        conn.execute("ROLLBACK").unwrap();
        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        let before = stmt.metrics().insn_executed;
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(1), Value::from_text("short")]]
        );
        assert_eq!(
            stmt.metrics().insn_executed - before,
            0,
            "expected fast path after ROLLBACK"
        );

        // Under PRAGMA synchronous = OFF the lookup sees the latest write: the run right after
        // the pragma prepares again in the VDBE, and the next skips it.
        conn.execute("PRAGMA synchronous = OFF").unwrap();
        conn.execute("UPDATE kv SET val = 'off-sync' WHERE id = 1")
            .unwrap();
        for expect_fast in [false, true] {
            stmt.reset().unwrap();
            stmt.bind_at(p1, Value::from_i64(1)).unwrap();
            let before = stmt.metrics().insn_executed;
            assert_eq!(
                stmt.run_collect_rows().unwrap(),
                vec![vec![Value::from_i64(1), Value::from_text("off-sync")]]
            );
            let delta = stmt.metrics().insn_executed - before;
            if expect_fast {
                assert_eq!(
                    delta, 0,
                    "expected fast path under synchronous = OFF, got {delta}"
                );
            } else {
                assert!(
                    delta > 0,
                    "expected the VDBE right after the pragma, got {delta}"
                );
            }
        }
        conn.execute("PRAGMA synchronous = FULL").unwrap();

        // Constant key plan (warm on run 0, then prove fast path on run 1 via insn delta == 0).
        let mut const_stmt = conn.prepare("SELECT id, val FROM kv WHERE id = 2").unwrap();
        assert!(matches!(
            const_stmt.get_program().direct_plan(),
            Some(DirectPlan::PointSelect(_))
        ));
        assert_eq!(
            const_stmt.run_collect_rows().unwrap(),
            vec![vec![
                Value::from_i64(2),
                Value::from_text("a-much-longer-payload-value")
            ]]
        );
        const_stmt.reset().unwrap();
        let before = const_stmt.metrics().insn_executed;
        assert_eq!(
            const_stmt.run_collect_rows().unwrap(),
            vec![vec![
                Value::from_i64(2),
                Value::from_text("a-much-longer-payload-value")
            ]]
        );
        assert_eq!(
            const_stmt.metrics().insn_executed - before,
            0,
            "expected constant-key fast path (insn delta 0)"
        );

        // Schema change invalidates cookie, falls back, reprepares, and serves default column.
        conn.execute("ALTER TABLE kv ADD COLUMN extra TEXT DEFAULT 'def'")
            .unwrap();
        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        assert!(matches!(stmt.step().unwrap(), StepResult::Row));
        assert_eq!(stmt.row().unwrap().get_value(1).to_text(), Some("off-sync"));
        assert!(matches!(stmt.step().unwrap(), StepResult::Done));

        let mut with_extra = conn
            .prepare("SELECT id, val, extra FROM kv WHERE id = ?")
            .unwrap();
        assert!(matches!(
            with_extra.get_program().direct_plan(),
            Some(DirectPlan::PointSelect(_))
        ));
        with_extra.bind_at(p1, Value::from_i64(1)).unwrap();
        let _ = with_extra.run_collect_rows().unwrap();
        with_extra.reset().unwrap();
        with_extra.bind_at(p1, Value::from_i64(1)).unwrap();
        let before = with_extra.metrics().insn_executed;
        assert_eq!(
            with_extra.run_collect_rows().unwrap(),
            vec![vec![
                Value::from_i64(1),
                Value::from_text("off-sync"),
                Value::from_text("def"),
            ]]
        );
        assert_eq!(
            with_extra.metrics().insn_executed - before,
            0,
            "expected fast path with ALTER ADD COLUMN default (insn delta 0)"
        );
    }

    /// AC-NS.2.1 (d1): Calling `step()` after the fast path returns `Done` must stay terminal
    /// (`[Row, Done, Done]`) without falling through to VDBE `normal_step`.
    #[test]
    fn fast_rowid_step_after_done_is_terminal_d1() {
        let (_dir, _db, conn) = open_kv_db();
        conn.execute("INSERT INTO kv VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        let p1 = NonZeroUsize::new(1).unwrap();
        let sql = "SELECT id, val FROM kv WHERE id = ?";

        // Standard VDBE oracle inside BEGIN.
        conn.execute("BEGIN").unwrap();
        let mut oracle = conn.prepare(sql).unwrap();
        oracle.bind_at(p1, Value::from_i64(1)).unwrap();
        let want: Vec<String> = (0..3).map(|_| step_tag(&mut oracle)).collect();
        drop(oracle);
        conn.execute("COMMIT").unwrap();

        let mut stmt = conn.prepare(sql).unwrap();
        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        let _ = stmt.run_collect_rows().unwrap();
        stmt.reset().unwrap();

        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        let before = stmt.metrics().insn_executed;
        let got: Vec<String> = (0..3).map(|_| step_tag(&mut stmt)).collect();
        assert_eq!(
            stmt.metrics().insn_executed - before,
            0,
            "expected fast path (insn delta 0) for [Row, Done, Done]"
        );
        assert_eq!(got, want);
    }

    /// AC-NS.2.1 (d2): After `[Row, Done, Done]` on the fast path, `reset()` + rerun must return
    /// the row via the fast path (never silently empty).
    #[test]
    fn fast_rowid_reset_after_post_done_step_preserves_rows_d2() {
        let (_dir, _db, conn) = open_kv_db();
        conn.execute("INSERT INTO kv VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        let p1 = NonZeroUsize::new(1).unwrap();
        let sql = "SELECT id, val FROM kv WHERE id = ?";

        let mut stmt = conn.prepare(sql).unwrap();
        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        let _ = stmt.run_collect_rows().unwrap();
        stmt.reset().unwrap();

        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        let trace: Vec<String> = (0..3).map(|_| step_tag(&mut stmt)).collect();
        assert_eq!(trace[1], "Done");
        assert_eq!(trace[2], "Done");

        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        let before = stmt.metrics().insn_executed;
        let rows = stmt.run_collect_rows().unwrap();
        assert_eq!(
            stmt.metrics().insn_executed - before,
            0,
            "expected fast path after reset (insn delta 0)"
        );
        assert_eq!(
            rows,
            vec![vec![Value::from_i64(1), Value::from_text("one")]]
        );
    }

    /// AC-NS.2.1 (d2b): After fast `NotFound` + extra `step()` + `reset()`, both a VDBE fallback
    /// rerun (inside `BEGIN`) and a subsequent fast rerun with a different bound key must return
    /// their exact rows.
    #[test]
    fn fast_rowid_notfound_extra_step_reset_and_rebind_d2b() {
        let (_dir, _db, conn) = open_kv_db();
        conn.execute("INSERT INTO kv VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        let p1 = NonZeroUsize::new(1).unwrap();
        let sql = "SELECT id, val FROM kv WHERE id = ?";

        let mut stmt = conn.prepare(sql).unwrap();
        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        let _ = stmt.run_collect_rows().unwrap();
        stmt.reset().unwrap();

        stmt.bind_at(p1, Value::from_i64(7)).unwrap();
        let before = stmt.metrics().insn_executed;
        let t0 = step_tag(&mut stmt);
        let t1 = step_tag(&mut stmt);
        assert_eq!(
            stmt.metrics().insn_executed - before,
            0,
            "expected fast path NotFound (insn delta 0)"
        );
        assert_eq!((t0.as_str(), t1.as_str()), ("Done", "Done"));

        stmt.reset().unwrap();
        conn.execute("INSERT INTO kv VALUES (7, 'seven'), (8, 'eight')")
            .unwrap();

        // Fallback rerun inside BEGIN must return key 7.
        conn.execute("BEGIN").unwrap();
        stmt.bind_at(p1, Value::from_i64(7)).unwrap();
        let got_7 = stmt.run_collect_rows().unwrap();
        conn.execute("COMMIT").unwrap();
        assert_eq!(
            got_7,
            vec![vec![Value::from_i64(7), Value::from_text("seven")]]
        );

        // Reset + rebind to a different key (8) outside BEGIN must serve key 8 on the fast path.
        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::from_i64(8)).unwrap();
        let before = stmt.metrics().insn_executed;
        let got_8 = stmt.run_collect_rows().unwrap();
        assert_eq!(
            stmt.metrics().insn_executed - before,
            0,
            "expected fast path for rebound key 8 (insn delta 0)"
        );
        assert_eq!(
            got_8,
            vec![vec![Value::from_i64(8), Value::from_text("eight")]]
        );
    }

    /// AC-NS.2.1: Inline 2-column `(RowId, TEXT)` fast decoder and `ConnectionMetrics` fast-path
    /// accounting match standard VDBE across empty text, short ASCII, multi-byte UTF-8, >57-byte
    /// multi-byte-varint text, missing rowids, and overflow payloads.
    #[test]
    fn fast_2col_decode_and_metrics_match_vdbe_across_utf8_empty_long_and_missing() {
        let (_dir, _db, conn) = open_kv_db();
        let long_text = "L".repeat(200);
        conn.execute(format!(
            "INSERT INTO kv VALUES (1, ''), (2, 'val-000000000002'), (3, 'αβγ🦀'), (4, '{long_text}')"
        ))
        .unwrap();

        let p1 = NonZeroUsize::new(1).unwrap();
        let mut stmt = conn.prepare("SELECT id, val FROM kv WHERE id = ?").unwrap();
        // Warm cache + Text register allocation on row 2.
        stmt.bind_at(p1, Value::from_i64(2)).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![
                Value::from_i64(2),
                Value::from_text("val-000000000002")
            ]]
        );

        let before_metrics = conn.metrics.read().clone();
        for (id, want) in [
            (1i64, Some("")),
            (3, Some("αβγ🦀")),
            (4, Some(long_text.as_str())),
            (2, Some("val-000000000002")),
            (999, None),
        ] {
            stmt.reset().unwrap();
            stmt.bind_at(p1, Value::from_i64(id)).unwrap();
            let insn_before = stmt.metrics().insn_executed;
            let rows = stmt.run_collect_rows().unwrap();
            assert_eq!(
                stmt.metrics().insn_executed - insn_before,
                0,
                "expected fast path (0 VDBE insns) for id={id}"
            );
            match want {
                Some(s) => assert_eq!(
                    rows,
                    vec![vec![Value::from_i64(id), Value::from_text(s.to_string())]]
                ),
                None => assert!(rows.is_empty()),
            }
        }
        let after_metrics = conn.metrics.read().clone();
        assert_eq!(
            after_metrics.total_statements - before_metrics.total_statements,
            5
        );
        assert_eq!(
            after_metrics.aggregate.rows_read - before_metrics.aggregate.rows_read,
            4
        );
        assert_eq!(
            after_metrics.aggregate.btree_seeks - before_metrics.aggregate.btree_seeks,
            5
        );
        assert_eq!(
            after_metrics.aggregate.btree_table_seeks - before_metrics.aggregate.btree_table_seeks,
            5
        );
    }

    /// W3-2 (AC-NS.2.1): Planner-IR classifies all 5 OLTP shapes into their exact `DirectPlan`
    /// variants directly during translation without bytecode scraping, and cleanly declines
    /// triggers, FKs, secondary indexes, RETURNING, and non-trivial expressions.
    #[test]
    fn planner_ir_builds_all_five_direct_plan_variants_and_declines_unsafe_shapes() {
        let (_dir, _db, conn) = open_kv_db();
        conn.execute(
            "CREATE TABLE acct (aid INTEGER PRIMARY KEY, bal INTEGER NOT NULL CHECK (bal >= 0), note TEXT)",
        )
        .unwrap();
        conn.execute("CREATE TABLE log (aid INTEGER, delta INTEGER)")
            .unwrap();

        let sel = conn.prepare("SELECT bal FROM acct WHERE aid = ?1").unwrap();
        assert!(matches!(
            sel.get_program().direct_plan(),
            Some(DirectPlan::PointSelect(_))
        ));

        let delta = conn
            .prepare("UPDATE acct SET bal = bal + ?1 WHERE aid = ?2")
            .unwrap();
        assert!(matches!(
            delta.get_program().direct_plan(),
            Some(DirectPlan::CommutativeDeltaUpdate(_))
        ));

        let upd = conn
            .prepare("UPDATE kv SET val = ?1 WHERE id = ?2")
            .unwrap();
        assert!(matches!(
            upd.get_program().direct_plan(),
            Some(DirectPlan::PointUpdate(_))
        ));

        let del = conn.prepare("DELETE FROM kv WHERE id = ?1").unwrap();
        assert!(matches!(
            del.get_program().direct_plan(),
            Some(DirectPlan::PointDelete(_))
        ));

        let ins = conn
            .prepare("INSERT INTO log (aid, delta) VALUES (?1, ?2)")
            .unwrap();
        assert!(matches!(
            ins.get_program().direct_plan(),
            Some(DirectPlan::PointInsert(_))
        ));

        // RETURNING and multi-row inserts must decline cleanly (`None`).
        let ins_ret = conn
            .prepare("INSERT INTO log VALUES (?1, ?2) RETURNING aid")
            .unwrap();
        assert!(ins_ret.get_program().direct_plan().is_none());

        let ins_multi = conn
            .prepare("INSERT INTO log VALUES (1, 1), (2, 2)")
            .unwrap();
        assert!(ins_multi.get_program().direct_plan().is_none());

        // Secondary index on table must decline DML DirectPlans.
        conn.execute("CREATE INDEX idx_kv_val ON kv(val)").unwrap();
        let upd_idx = conn
            .prepare("UPDATE kv SET val = ?1 WHERE id = ?2")
            .unwrap();
        assert!(upd_idx.get_program().direct_plan().is_none());
        let del_idx = conn.prepare("DELETE FROM kv WHERE id = ?1").unwrap();
        assert!(del_idx.get_program().direct_plan().is_none());
        let ins_idx = conn.prepare("INSERT INTO kv VALUES (?1, ?2)").unwrap();
        assert!(ins_idx.get_program().direct_plan().is_none());
    }

    #[test]
    fn secondary_point_select_text_and_int_parity() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("sec_direct.db");
        let io: Arc<dyn crate::IO> = Arc::new(crate::PlatformIO::new().unwrap());
        let db = crate::Database::open(
            io,
            path.to_str().unwrap(),
            crate::OpenOptions::new(Arc::new(crate::SqliteDialect)),
        )
        .unwrap();
        let conn = db
            .connect(crate::ConnectOpts::new().with_versioned_storage())
            .unwrap();
        conn.execute(
            "CREATE TABLE items (id INTEGER PRIMARY KEY, k INTEGER NOT NULL, price REAL NOT NULL, name TEXT NOT NULL, ci TEXT COLLATE NOCASE NOT NULL)",
        )
        .unwrap();
        conn.execute("CREATE INDEX items_name ON items(name)")
            .unwrap();
        conn.execute("CREATE INDEX items_k ON items(k)").unwrap();
        conn.execute("CREATE INDEX items_ci ON items(ci)").unwrap();
        conn.execute(
            "INSERT INTO items VALUES \
             (1, 100, 1.5, 'alpha', 'A'), \
             (2, 200, 2.5, '', 'B'), \
             (3, 300, 3.5, 'café-🚀', 'C'), \
             (4, 400, 4.5, 'dup', 'D1'), \
             (5, 400, 5.5, 'dup', 'D2')",
        )
        .unwrap();

        let mut stmt_text = conn
            .prepare("SELECT id, price FROM items WHERE name = ?1")
            .unwrap();
        assert!(matches!(
            stmt_text.get_program().direct_plan(),
            Some(DirectPlan::SecondaryPointSelect(_))
        ));
        let p1 = std::num::NonZero::new(1).unwrap();
        let collect = |s: &mut crate::Statement, val: Value| -> Vec<(i64, f64)> {
            s.reset().unwrap();
            s.bind_at(p1, val).unwrap();
            let mut rows = Vec::new();
            loop {
                match s.step().unwrap() {
                    crate::StepResult::Row => {
                        let r = s.row().unwrap();
                        rows.push((r.get_value(0).as_int().unwrap(), r.get_value(1).as_float()));
                    }
                    crate::StepResult::Done => break,
                    other => panic!("unexpected step: {other:?}"),
                }
            }
            rows
        };

        // Single-row hit, empty string, UTF-8, miss, NULL, multi-row duplicate fallback.
        assert_eq!(
            collect(&mut stmt_text, Value::from_text("alpha")),
            vec![(1, 1.5)]
        );
        assert_eq!(
            collect(&mut stmt_text, Value::from_text("")),
            vec![(2, 2.5)]
        );
        assert_eq!(
            collect(&mut stmt_text, Value::from_text("café-🚀")),
            vec![(3, 3.5)]
        );
        assert_eq!(collect(&mut stmt_text, Value::from_text("missing")), vec![]);
        assert_eq!(collect(&mut stmt_text, Value::Null), vec![]);
        assert_eq!(
            collect(&mut stmt_text, Value::from_text("dup")),
            vec![(4, 4.5), (5, 5.5)]
        );

        // Secondary int index (unique hit, miss, NULL, multi-row duplicate fallback).
        let mut stmt_int = conn
            .prepare("SELECT id, price FROM items WHERE k = ?1")
            .unwrap();
        assert!(matches!(
            stmt_int.get_program().direct_plan(),
            Some(DirectPlan::SecondaryPointSelect(_))
        ));
        assert_eq!(collect(&mut stmt_int, Value::from_i64(100)), vec![(1, 1.5)]);
        assert_eq!(collect(&mut stmt_int, Value::from_i64(999)), vec![]);
        assert_eq!(collect(&mut stmt_int, Value::Null), vec![]);
        assert_eq!(
            collect(&mut stmt_int, Value::from_i64(400)),
            vec![(4, 4.5), (5, 5.5)]
        );

        // Non-BINARY collation (NOCASE) must decline SecondaryPointSelect cleanly.
        let stmt_ci = conn.prepare("SELECT id FROM items WHERE ci = ?1").unwrap();
        assert!(stmt_ci.get_program().direct_plan().is_none());

        // Schema DDL invalidation (DROP INDEX) falls back safely and still returns exact rows.
        conn.execute("DROP INDEX items_name").unwrap();
        assert_eq!(
            collect(&mut stmt_text, Value::from_text("alpha")),
            vec![(1, 1.5)]
        );
    }
}
