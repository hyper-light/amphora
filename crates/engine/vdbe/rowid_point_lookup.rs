//! Direct compiled plan for clean single-table `SeekRowid` point-lookup `SELECT` statements.
//!
//! Recognized once at [`crate::vdbe::builder::ProgramBuilder::build_prepared_program`] time when
//! the emitted VDBE bytecode is an exact read-only `MAIN_DB_ID` single-cursor `SeekRowid` lookup
//! that emits at most one row and halts cleanly. Execution still goes through the real versioned
//! storage B-link tree, durable snapshot pinning, strict-serializability (SSI) checks, and
//! [`crate::vdbe::ValueIteratorExt`] record decoding — eliminating only per-step VDBE dispatch,
//! cursor rebinding churn, and `Value::Text`/`Value::Blob` register reallocations across resets.

use std::num::NonZero;

use crate::error::LimboError;
use crate::numeric::{nonnan::NonNan, Numeric};
use crate::translate::collate::CollationSeq;
use crate::translate::emitter::TransactionMode;
use crate::types::ValueIterator;
use crate::vdbe::builder::{CursorKey, CursorType};
use crate::vdbe::execute::{apply_column_default, apply_real_affinity};
use crate::vdbe::insn::Insn;
use crate::vdbe::{BranchOffset, Register, ValueIteratorExt};
use crate::{Result, Value, ValueRef, MAIN_DB_ID};
use amphora_engine_parser::ast::SortOrder;

/// How [`RowidPointLookupPlan`] reaches its row: directly by table rowid, or in two hops
/// through a [`crate::storage::versioned::cursor::KeyOrder::UniqueIntBe8`] index tree whose
/// 8-byte value gives the table rowid.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum PointLookupRoute {
    Rowid { table_root: i64 },
    UniqueIntIndex { index_root: i64, table_root: i64 },
}

/// Source of the integer key probed by [`RowidPointLookupPlan`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RowidKeySource {
    /// Bound 1-based SQL parameter (`Insn::Variable`).
    Param(NonZero<usize>),
    /// Constant integer literal (`Insn::Integer` or `Insn::Int64`).
    Const(i64),
}

/// One output register populated from the sought row before `ResultRow`.
#[derive(Debug, Clone)]
pub(crate) enum RowidOutputOp {
    /// Populates `dest` with the table row's integer rowid.
    RowId { dest: usize },
    /// Populates `dest` with the probed integer index key (equal to rowid on 1-hop plans).
    IndexKey { dest: usize },
    /// Decodes record column `column` into `dest`, falling back to `default` when the record is
    /// shorter than `column + 1`.
    Column {
        column: usize,
        dest: usize,
        default: Option<Value>,
    },
    /// Applies a REAL column's affinity (`Insn::RealAffinity`) to `dest`, which the `Column`
    /// before it wrote.
    RealAffinity { dest: usize },
}

/// Where a result column's value comes from: the last `RowId`, `IndexKey`, or `Column` op writing
/// its register.
#[derive(Debug, Clone)]
pub(crate) enum RowidOutputSource {
    RowId,
    IndexKey,
    Column {
        column: usize,
        default: Option<Value>,
    },
}

/// A result column as its register ends: its source, and whether a REAL affinity follows the op
/// that wrote it.
#[derive(Debug, Clone)]
pub(crate) struct ResolvedOutput {
    source: RowidOutputSource,
    real_affinity: bool,
}

/// Verified bytecode plan for a single-table read-only `SeekRowid` or 2-hop `UniqueIntBe8`
/// index point lookup.
#[derive(Debug, Clone)]
pub(crate) struct RowidPointLookupPlan {
    pub(crate) route: PointLookupRoute,
    pub(crate) schema_cookie: u32,
    pub(crate) key: RowidKeySource,
    pub(crate) start_reg: usize,
    pub(crate) count: usize,
    pub(crate) outputs: Box<[RowidOutputOp]>,
    /// Each result column resolved from `outputs` once, in result order (`count` of them).
    results: Box<[ResolvedOutput]>,
}

fn branch_pc(offset: BranchOffset, len: usize) -> Option<usize> {
    if !offset.is_offset() {
        return None;
    }
    let pc = usize::try_from(offset.as_offset_int()).ok()?;
    if pc < len {
        Some(pc)
    } else {
        None
    }
}

/// Verifies that `start_pc` reaches a clean `Halt { err_code: 0, on_error: None, description_reg: None }`
/// through only optional `Noop`, `Close` on the plan's cursor(s), or forward `Goto` instructions.
fn reaches_clean_halt(
    insns: &[(Insn, usize)],
    start_pc: usize,
    cursor_a: usize,
    cursor_b: Option<usize>,
) -> bool {
    let mut pc = start_pc;
    for _ in 0..insns.len() {
        let Some((insn, _)) = insns.get(pc) else {
            return false;
        };
        match insn {
            Insn::Noop => {
                let Some(next) = pc.checked_add(1) else {
                    return false;
                };
                pc = next;
            }
            Insn::Close { cursor_id: cid } if *cid == cursor_a || cursor_b == Some(*cid) => {
                let Some(next) = pc.checked_add(1) else {
                    return false;
                };
                pc = next;
            }
            Insn::Goto { target_pc } => {
                let Some(next) = branch_pc(*target_pc, insns.len()) else {
                    return false;
                };
                if next <= pc {
                    return false;
                }
                pc = next;
            }
            Insn::Halt {
                err_code: 0,
                on_error: None,
                description_reg: None,
                ..
            } => return true,
            _ => return false,
        }
    }
    false
}

/// Parsed `Init` -> `Transaction(Read, MAIN_DB_ID)` -> optional hoisted key -> `Goto` epilogue.
struct InitEpilogue {
    body_pc: usize,
    schema_cookie: u32,
    hoisted_key: Option<(RowidKeySource, usize)>,
}

/// Parses Step 1 (`Init` -> `Transaction(Read, MAIN_DB_ID)` -> optional hoisted key -> `Goto`).
fn parse_init_epilogue(insns: &[(Insn, usize)]) -> Option<InitEpilogue> {
    let Some((Insn::Init { target_pc }, _)) = insns.first() else {
        return None;
    };
    let mut init_pc = branch_pc(*target_pc, insns.len())?;
    while matches!(insns.get(init_pc), Some((Insn::Noop, _))) {
        init_pc = init_pc.checked_add(1)?;
    }
    let Some((
        Insn::Transaction {
            db: MAIN_DB_ID,
            tx_mode: TransactionMode::Read,
            schema_cookie,
        },
        _,
    )) = insns.get(init_pc)
    else {
        return None;
    };
    let schema_cookie = *schema_cookie;
    let mut after_tx = init_pc.checked_add(1)?;
    let mut hoisted_key: Option<(RowidKeySource, usize)> = None;
    let pc = loop {
        match insns.get(after_tx)? {
            (Insn::Noop, _) => {
                after_tx = after_tx.checked_add(1)?;
            }
            (Insn::Variable { index, dest }, _) if hoisted_key.is_none() => {
                hoisted_key = Some((RowidKeySource::Param(*index), *dest));
                after_tx = after_tx.checked_add(1)?;
            }
            (Insn::Integer { value, dest }, _) if hoisted_key.is_none() => {
                hoisted_key = Some((RowidKeySource::Const(*value), *dest));
                after_tx = after_tx.checked_add(1)?;
            }
            (Insn::Int64 { out_reg, value, .. }, _) if hoisted_key.is_none() => {
                hoisted_key = Some((RowidKeySource::Const(*value), *out_reg));
                after_tx = after_tx.checked_add(1)?;
            }
            (Insn::Goto { target_pc }, _) => {
                break branch_pc(*target_pc, insns.len())?;
            }
            _ => return None,
        }
    };
    Some(InitEpilogue {
        body_pc: pc,
        schema_cookie,
        hoisted_key,
    })
}

fn load_inline_key(
    insns: &[(Insn, usize)],
    pc: &mut usize,
    hoisted_key: Option<(RowidKeySource, usize)>,
) -> Option<(RowidKeySource, usize)> {
    while matches!(insns.get(*pc), Some((Insn::Noop, _))) {
        *pc = pc.checked_add(1)?;
    }
    if let Some(hoisted) = hoisted_key {
        return Some(hoisted);
    }
    let loaded = match insns.get(*pc)? {
        (Insn::Variable { index, dest }, _) => (RowidKeySource::Param(*index), *dest),
        (Insn::Integer { value, dest }, _) => (RowidKeySource::Const(*value), *dest),
        (Insn::Int64 { out_reg, value, .. }, _) => (RowidKeySource::Const(*value), *out_reg),
        _ => return None,
    };
    *pc = pc.checked_add(1)?;
    Some(loaded)
}

fn resolve_outputs(
    outputs: &[RowidOutputOp],
    start_reg: usize,
    count: usize,
    max_registers: usize,
) -> Option<Box<[ResolvedOutput]>> {
    if count == 0 || start_reg.checked_add(count)? > max_registers {
        return None;
    }
    let mut results: Vec<Option<ResolvedOutput>> = vec![None; count];
    for op in outputs {
        let (dest, source) = match op {
            RowidOutputOp::RowId { dest } => (*dest, Some(RowidOutputSource::RowId)),
            RowidOutputOp::IndexKey { dest } => (*dest, Some(RowidOutputSource::IndexKey)),
            RowidOutputOp::Column {
                column,
                dest,
                default,
            } => (
                *dest,
                Some(RowidOutputSource::Column {
                    column: *column,
                    default: default.clone(),
                }),
            ),
            RowidOutputOp::RealAffinity { dest } => (*dest, None),
        };
        let slot = results.get_mut(dest.checked_sub(start_reg)?)?;
        match source {
            Some(source) => {
                *slot = Some(ResolvedOutput {
                    source,
                    real_affinity: false,
                })
            }
            None => slot.as_mut()?.real_affinity = true,
        }
    }
    results.into_iter().collect::<Option<Box<[_]>>>()
}

/// Whether `affinities` is a single-column affinity string that leaves `Value::Integer` untouched
/// (`Numeric` `'C'`, `Integer` `'D'`, or `Blob`/`NONE` `'A'`).
fn affinity_is_int_noop(affinities: &str) -> bool {
    matches!(
        affinities.as_bytes(),
        [b'A' | b'a' | b'C' | b'c' | b'D' | b'd']
    )
}

impl RowidPointLookupPlan {
    /// Analyzes `insns` once at program build time and returns `Some(plan)` iff the program is a
    /// pure single-table `MAIN_DB_ID` `SeekRowid` point-lookup `SELECT` or a 2-hop
    /// `UniqueIntBe8`-candidate index -> `DeferredSeek` -> table point-lookup `SELECT`.
    pub(crate) fn for_program(
        insns: &[(Insn, usize)],
        cursor_ref: &[(Option<CursorKey>, CursorType)],
        max_registers: usize,
    ) -> Option<Self> {
        if insns.len() < 5 {
            return None;
        }
        match cursor_ref {
            [(_, CursorType::BTreeTable(table))] if table.has_rowid => {
                Self::for_rowid_program(insns, max_registers)
            }
            [(_, first), (_, second)] => {
                Self::for_two_hop_program(insns, first, second, max_registers)
            }
            _ => None,
        }
    }

    fn for_rowid_program(insns: &[(Insn, usize)], max_registers: usize) -> Option<Self> {
        let InitEpilogue {
            body_pc: mut pc,
            schema_cookie,
            hoisted_key,
        } = parse_init_epilogue(insns)?;

        // Step 2: `OpenRead { cursor_id: 0, root_page, db: MAIN_DB_ID }`.
        while matches!(insns.get(pc), Some((Insn::Noop, _))) {
            pc = pc.checked_add(1)?;
        }
        let Some((
            Insn::OpenRead {
                cursor_id,
                root_page,
                db: MAIN_DB_ID,
            },
            _,
        )) = insns.get(pc)
        else {
            return None;
        };
        if *cursor_id != 0 || *root_page <= 0 {
            return None;
        }
        let cursor_id = *cursor_id;
        let table_root = *root_page;
        pc = pc.checked_add(1)?;

        // Step 3: Load rowid key from parameter or integer constant.
        let (key, key_reg) = load_inline_key(insns, &mut pc, hoisted_key)?;

        // Step 4: Optional `IsNull` / `MustBeInt` guards on `key_reg`, then `SeekRowid`.
        let mut guard_miss: Option<usize> = None;
        let _seek_miss = loop {
            let (insn, _) = insns.get(pc)?;
            match insn {
                Insn::Noop => {
                    pc = pc.checked_add(1)?;
                }
                Insn::IsNull { reg, target_pc } if *reg == key_reg => {
                    let target = branch_pc(*target_pc, insns.len())?;
                    if !reaches_clean_halt(insns, target, cursor_id, None) {
                        return None;
                    }
                    guard_miss = Some(target);
                    pc = pc.checked_add(1)?;
                }
                Insn::MustBeInt {
                    reg,
                    target_pc: Some(target_pc),
                } if *reg == key_reg => {
                    let target = branch_pc(*target_pc, insns.len())?;
                    if !reaches_clean_halt(insns, target, cursor_id, None) {
                        return None;
                    }
                    guard_miss = Some(target);
                    pc = pc.checked_add(1)?;
                }
                Insn::SeekRowid {
                    cursor_id: cid,
                    src_reg,
                    target_pc,
                } if *cid == cursor_id && *src_reg == key_reg => {
                    let target = branch_pc(*target_pc, insns.len())?;
                    if !reaches_clean_halt(insns, target, cursor_id, None) {
                        return None;
                    }
                    if let Some(prev) = guard_miss {
                        if prev != target && !reaches_clean_halt(insns, prev, cursor_id, None) {
                            return None;
                        }
                    }
                    pc = pc.checked_add(1)?;
                    break target;
                }
                _ => return None,
            }
        };

        // Step 5: Collect output-populating ops up to `ResultRow`.
        let mut outputs = Vec::new();
        let (start_reg, count) = loop {
            let (insn, _) = insns.get(pc)?;
            match insn {
                Insn::Noop => {}
                Insn::RowId {
                    cursor_id: cid,
                    dest,
                } if *cid == cursor_id => {
                    outputs.push(RowidOutputOp::RowId { dest: *dest });
                }
                Insn::Copy {
                    src_reg,
                    dst_reg,
                    extra_amount: 0,
                } if *src_reg == key_reg => {
                    outputs.push(RowidOutputOp::RowId { dest: *dst_reg });
                }
                Insn::Column {
                    cursor_id: cid,
                    column,
                    dest,
                    default,
                } if *cid == cursor_id => {
                    outputs.push(RowidOutputOp::Column {
                        column: *column,
                        dest: *dest,
                        default: default.clone(),
                    });
                }
                Insn::ColumnRange {
                    cursor_id: cid,
                    start_column,
                    dest,
                    defaults,
                } if *cid == cursor_id => {
                    for (offset, default) in defaults.iter().enumerate() {
                        outputs.push(RowidOutputOp::Column {
                            column: start_column.checked_add(offset)?,
                            dest: dest.checked_add(offset)?,
                            default: default.clone(),
                        });
                    }
                }
                Insn::RealAffinity { register }
                    if outputs.iter().any(
                        |op| matches!(op, RowidOutputOp::Column { dest, .. } if dest == register),
                    ) =>
                {
                    outputs.push(RowidOutputOp::RealAffinity { dest: *register });
                }
                Insn::ResultRow { start_reg, count } => {
                    pc = pc.checked_add(1)?;
                    break (*start_reg, *count);
                }
                _ => return None,
            }
            pc = pc.checked_add(1)?;
        };

        // Step 6: Tail after `ResultRow` must reach clean `Halt` with no loop back.
        if !reaches_clean_halt(insns, pc, cursor_id, None) {
            return None;
        }
        let results = resolve_outputs(&outputs, start_reg, count, max_registers)?;

        Some(Self {
            route: PointLookupRoute::Rowid { table_root },
            schema_cookie,
            key,
            start_reg,
            count,
            outputs: outputs.into_boxed_slice(),
            results,
        })
    }

    fn for_two_hop_program(
        insns: &[(Insn, usize)],
        first: &CursorType,
        second: &CursorType,
        max_registers: usize,
    ) -> Option<Self> {
        let (table_cid, table, idx_cid, index) = match (first, second) {
            (CursorType::BTreeTable(t), CursorType::BTreeIndex(idx)) => (0usize, t, 1usize, idx),
            (CursorType::BTreeIndex(idx), CursorType::BTreeTable(t)) => (1usize, t, 0usize, idx),
            _ => return None,
        };
        if !table.has_rowid
            || !index.unique
            || index.ephemeral
            || !index.has_rowid
            || index.is_backing_btree_index()
            || index.where_clause.is_some()
        {
            return None;
        }
        let [idx_col] = index.columns.as_slice() else {
            return None;
        };
        if idx_col.expr.is_some()
            || idx_col.order != SortOrder::Asc
            || !matches!(
                idx_col.collation.unwrap_or_default(),
                CollationSeq::Unset | CollationSeq::Binary
            )
        {
            return None;
        }

        let InitEpilogue {
            body_pc: mut pc,
            schema_cookie,
            hoisted_key,
        } = parse_init_epilogue(insns)?;

        // Step 2: Two `OpenRead` instructions on `MAIN_DB_ID` (in either order) opening the table
        // and the unique index.
        let mut table_root: Option<i64> = None;
        let mut index_root: Option<i64> = None;
        for _ in 0..2 {
            while matches!(insns.get(pc), Some((Insn::Noop, _))) {
                pc = pc.checked_add(1)?;
            }
            let Some((
                Insn::OpenRead {
                    cursor_id,
                    root_page,
                    db: MAIN_DB_ID,
                },
                _,
            )) = insns.get(pc)
            else {
                return None;
            };
            if *root_page <= 0 {
                return None;
            }
            if *cursor_id == table_cid && table_root.is_none() {
                table_root = Some(*root_page);
            } else if *cursor_id == idx_cid && index_root.is_none() {
                index_root = Some(*root_page);
            } else {
                return None;
            }
            pc = pc.checked_add(1)?;
        }
        let table_root = table_root?;
        let index_root = index_root?;

        // Step 3: Load index key from parameter or integer constant.
        let (key, key_reg) = load_inline_key(insns, &mut pc, hoisted_key)?;

        // Step 4: Optional `IsNull` / `MustBeInt` / int-no-op `Affinity`, then `SeekGE` + `IdxGT`.
        loop {
            let (insn, _) = insns.get(pc)?;
            match insn {
                Insn::Noop => {
                    pc = pc.checked_add(1)?;
                }
                Insn::IsNull { reg, target_pc } if *reg == key_reg => {
                    let target = branch_pc(*target_pc, insns.len())?;
                    if !reaches_clean_halt(insns, target, table_cid, Some(idx_cid)) {
                        return None;
                    }
                    pc = pc.checked_add(1)?;
                }
                Insn::MustBeInt {
                    reg,
                    target_pc: Some(target_pc),
                } if *reg == key_reg => {
                    let target = branch_pc(*target_pc, insns.len())?;
                    if !reaches_clean_halt(insns, target, table_cid, Some(idx_cid)) {
                        return None;
                    }
                    pc = pc.checked_add(1)?;
                }
                Insn::Affinity {
                    start_reg,
                    count,
                    affinities,
                } if *start_reg == key_reg
                    && count.get() == 1
                    && affinity_is_int_noop(affinities) =>
                {
                    pc = pc.checked_add(1)?;
                }
                Insn::SeekGE {
                    is_index: true,
                    cursor_id,
                    start_reg,
                    num_regs: 1,
                    target_pc,
                    null_matching_mask,
                    ..
                } if *cursor_id == idx_cid
                    && *start_reg == key_reg
                    && null_matching_mask.is_empty() =>
                {
                    let target = branch_pc(*target_pc, insns.len())?;
                    if !reaches_clean_halt(insns, target, table_cid, Some(idx_cid)) {
                        return None;
                    }
                    pc = pc.checked_add(1)?;
                    break;
                }
                _ => return None,
            }
        }

        while matches!(insns.get(pc), Some((Insn::Noop, _))) {
            pc = pc.checked_add(1)?;
        }
        let idx_gt_pc = pc;
        let Some((
            Insn::IdxGT {
                cursor_id,
                start_reg,
                num_regs: 1,
                target_pc,
            },
            _,
        )) = insns.get(pc)
        else {
            return None;
        };
        if *cursor_id != idx_cid || *start_reg != key_reg {
            return None;
        }
        let gt_target = branch_pc(*target_pc, insns.len())?;
        if !reaches_clean_halt(insns, gt_target, table_cid, Some(idx_cid)) {
            return None;
        }
        pc = pc.checked_add(1)?;

        // Step 5: `DeferredSeek` + output-populating ops up to `ResultRow`.
        let mut deferred_seek_seen = false;
        let mut outputs = Vec::new();
        let (start_reg, count) = loop {
            let (insn, _) = insns.get(pc)?;
            match insn {
                Insn::Noop => {}
                Insn::DeferredSeek {
                    index_cursor_id,
                    table_cursor_id,
                } if !deferred_seek_seen
                    && *index_cursor_id == idx_cid
                    && *table_cursor_id == table_cid =>
                {
                    deferred_seek_seen = true;
                }
                Insn::RowId {
                    cursor_id: cid,
                    dest,
                } if deferred_seek_seen && *cid == table_cid => {
                    outputs.push(RowidOutputOp::RowId { dest: *dest });
                }
                Insn::IdxRowId {
                    cursor_id: cid,
                    dest,
                } if *cid == idx_cid => {
                    outputs.push(RowidOutputOp::RowId { dest: *dest });
                }
                Insn::Column {
                    cursor_id: cid,
                    column: 0,
                    dest,
                    ..
                } if *cid == idx_cid => {
                    outputs.push(RowidOutputOp::IndexKey { dest: *dest });
                }
                Insn::Copy {
                    src_reg,
                    dst_reg,
                    extra_amount: 0,
                } if *src_reg == key_reg => {
                    outputs.push(RowidOutputOp::IndexKey { dest: *dst_reg });
                }
                Insn::Column {
                    cursor_id: cid,
                    column,
                    dest,
                    default,
                } if deferred_seek_seen && *cid == table_cid => {
                    outputs.push(RowidOutputOp::Column {
                        column: *column,
                        dest: *dest,
                        default: default.clone(),
                    });
                }
                Insn::ColumnRange {
                    cursor_id: cid,
                    start_column,
                    dest,
                    defaults,
                } if deferred_seek_seen && *cid == table_cid => {
                    for (offset, default) in defaults.iter().enumerate() {
                        outputs.push(RowidOutputOp::Column {
                            column: start_column.checked_add(offset)?,
                            dest: dest.checked_add(offset)?,
                            default: default.clone(),
                        });
                    }
                }
                Insn::RealAffinity { register }
                    if outputs.iter().any(
                        |op| matches!(op, RowidOutputOp::Column { dest, .. } if dest == register),
                    ) =>
                {
                    outputs.push(RowidOutputOp::RealAffinity { dest: *register });
                }
                Insn::ResultRow { start_reg, count } => {
                    pc = pc.checked_add(1)?;
                    break (*start_reg, *count);
                }
                _ => return None,
            }
            pc = pc.checked_add(1)?;
        };

        // Step 6: Optional `Next(idx_cid) -> idx_gt_pc` (guaranteed single match by unique key),
        // then clean `Halt`.
        while matches!(insns.get(pc), Some((Insn::Noop, _))) {
            pc = pc.checked_add(1)?;
        }
        if let Some((
            Insn::Next {
                cursor_id,
                pc_if_next,
                ..
            },
            _,
        )) = insns.get(pc)
        {
            if *cursor_id != idx_cid || branch_pc(*pc_if_next, insns.len()) != Some(idx_gt_pc) {
                return None;
            }
            pc = pc.checked_add(1)?;
        }
        if !reaches_clean_halt(insns, pc, table_cid, Some(idx_cid)) {
            return None;
        }
        let results = resolve_outputs(&outputs, start_reg, count, max_registers)?;

        Some(Self {
            route: PointLookupRoute::UniqueIntIndex {
                index_root,
                table_root,
            },
            schema_cookie,
            key,
            start_reg,
            count,
            outputs: outputs.into_boxed_slice(),
            results,
        })
    }

    /// Decodes a validated record payload directly into `registers` using the VDBE's own
    /// [`ValueIteratorExt::nth_into_register`] decoder (reusing existing `Value::Text`/`Value::Blob`
    /// allocations in place).
    #[inline]
    pub(crate) fn decode_row(
        &self,
        key: i64,
        rowid: i64,
        record_bytes: &[u8],
        registers: &mut [Register],
    ) -> Result<()> {
        // Fast path for the common 2-column `(INTEGER PRIMARY KEY, short TEXT)` rowid record:
        // single-byte header `[3, 0 (NULL pk alias), st1 (odd TEXT serial type 13..=127)]`
        // reusing an existing `Value::Text` register allocation with full UTF-8 validation.
        if let [RowidOutputOp::RowId { dest: rowid_dest }, RowidOutputOp::Column {
            column: 1,
            dest: col_dest,
            ..
        }] = self.outputs.as_ref()
        {
            if let Some(&[3u8, 0u8, st1]) = record_bytes.get(..3) {
                if (13..=127).contains(&st1) && (st1 & 1) == 1 {
                    let text_len = usize::from(st1.saturating_sub(13) >> 1);
                    if let Some(end) = 3usize.checked_add(text_len) {
                        if let Some(text_data) = record_bytes.get(3..end) {
                            if let Some(Register::Value(Value::Text(_))) = registers.get(*col_dest)
                            {
                                if *rowid_dest != *col_dest && *rowid_dest < registers.len() {
                                    if let Some(r_id) = registers.get_mut(*rowid_dest) {
                                        r_id.set_int(rowid);
                                    }
                                    if let Some(Register::Value(Value::Text(existing))) =
                                        registers.get_mut(*col_dest)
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
        let mut iter: Option<(ValueIterator<'_>, usize)> = None;
        for op in self.outputs.iter() {
            match op {
                RowidOutputOp::RowId { dest } => {
                    let reg = registers.get_mut(*dest).ok_or_else(|| {
                        LimboError::InternalError(
                            "rowid point lookup: output register out of range".into(),
                        )
                    })?;
                    reg.set_int(rowid);
                }
                RowidOutputOp::IndexKey { dest } => {
                    let reg = registers.get_mut(*dest).ok_or_else(|| {
                        LimboError::InternalError(
                            "rowid point lookup: output register out of range".into(),
                        )
                    })?;
                    reg.set_int(key);
                }
                RowidOutputOp::Column {
                    column,
                    dest,
                    default,
                } => {
                    let reg = registers.get_mut(*dest).ok_or_else(|| {
                        LimboError::InternalError(
                            "rowid point lookup: column register out of range".into(),
                        )
                    })?;
                    let needs_fresh = match &iter {
                        Some((_, next_col)) => *column < *next_col,
                        None => true,
                    };
                    if needs_fresh {
                        iter = Some((ValueIterator::new(record_bytes)?, 0));
                    }
                    let Some((it, next_col)) = iter.as_mut() else {
                        return Err(LimboError::InternalError(
                            "rowid point lookup: missing record iterator".into(),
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
                RowidOutputOp::RealAffinity { dest } => {
                    let reg = registers.get_mut(*dest).ok_or_else(|| {
                        LimboError::InternalError(
                            "rowid point lookup: affinity register out of range".into(),
                        )
                    })?;
                    apply_real_affinity(reg);
                }
            }
        }
        Ok(())
    }

    /// Hands `visit` each result column of the row `rowid` whose record is `record_bytes`, in
    /// result order, borrowed from the record (or from the plan, for a column's default): the
    /// values [`RowidPointLookupPlan::decode_row`] leaves in the result registers, with nothing
    /// allocated.
    pub(crate) fn visit_row(
        &self,
        key: i64,
        rowid: i64,
        record_bytes: &[u8],
        mut visit: impl FnMut(usize, ValueRef<'_>) -> Result<()>,
    ) -> Result<()> {
        let mut iter: Option<(ValueIterator<'_>, usize)> = None;
        for (index, result) in self.results.iter().enumerate() {
            let value = match &result.source {
                RowidOutputSource::RowId => ValueRef::Numeric(Numeric::Integer(rowid)),
                RowidOutputSource::IndexKey => ValueRef::Numeric(Numeric::Integer(key)),
                RowidOutputSource::Column { column, default } => {
                    let needs_fresh = match &iter {
                        Some((_, next_col)) => *column < *next_col,
                        None => true,
                    };
                    if needs_fresh {
                        iter = Some((ValueIterator::new(record_bytes)?, 0));
                    }
                    let Some((it, next_col)) = iter.as_mut() else {
                        return Err(LimboError::InternalError(
                            "rowid point lookup: missing record iterator".into(),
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
            };
            let value = match value {
                ValueRef::Numeric(Numeric::Integer(i)) if result.real_affinity => {
                    ValueRef::Numeric(Numeric::Float(NonNan::new(i as f64).ok_or_else(|| {
                        LimboError::InternalError(
                            "rowid point lookup: an integer's REAL affinity is not a number".into(),
                        )
                    })?))
                }
                other => other,
            };
            visit(index, value)?;
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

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
            stmt.get_program().rowid_point_lookup.is_some(),
            "expected RowidPointLookupPlan for SELECT id, val FROM kv WHERE id = ?, insns={:#?}",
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
        assert!(const_stmt.get_program().rowid_point_lookup.is_some());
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
        assert!(with_extra.get_program().rowid_point_lookup.is_some());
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
}
