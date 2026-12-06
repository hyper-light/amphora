//! Amphora (query speed step 7, QT.7): a scan loop's body run over a whole batch.
//!
//! A scan loop (`Rewind c; body; Next c` back to the body) whose body only reads the scanned
//! cursor's columns, filters them (comparisons, ranges, IN lists, IS NULL, AND and OR, which the
//! code generator lowers to comparisons and forward jumps) and steps COUNT, SUM, TOTAL, AVG, MIN
//! or MAX is fused: when its Next lands on a row of a decoded batch, the body runs over the rest
//! of the batch at once instead of once a row. Each body instruction gets the selection of rows
//! that reach it, a bit per row: a filter splits its selection between its jump target and the
//! instruction after it, so AND, OR and IN need nothing of their own; an aggregate step folds
//! its whole selection into its accumulator. Rows reach every instruction in ascending order,
//! so order-sensitive aggregates (a float sum, the first of equal minima) fold as row-at-a-time.
//!
//! SQL's semantics stay in one place (CLAUDE.md §13): each comparison is the comparison
//! opcodes' own `comparison_jumps`, a REAL column's affinity is `apply_real_affinity`, and each
//! aggregate step is the opcode's `agg_step_fast` with its slow path `op_agg_step_slow` for
//! what that doesn't take (a first row, text, an overflow: SUM's exact integer overflow error).
//! A row the batch left out (its record spills to overflow pages) ends the fused run before it
//! and is read row-at-a-time.
//!
//! A hash GROUP BY's step (`GroupFind`, its aggregate steps, `GroupSave`) runs as one step over
//! its selection, row by row in order, through the opcodes' own `op_group_find` and
//! `op_group_save`. Between consecutive rows of one group (keys identical value for value, so
//! equal under any collation) the save and the next find are skipped: the group's accumulators
//! stay in their registers. A row the full group table refuses ends the run before it: the
//! cursor stops on the row before, and that row runs row-at-a-time on to the sorter's insert,
//! which no batch runs. So in such a loop no step with an effect stands outside the group step.

use std::borrow::Cow;

use super::{BatchPlan, LeafBatch, LeafBatches, Slot};
use crate::error::LimboError;
use crate::function::{AccumulatorFunc, AggFunc, Func};
use crate::numeric::Numeric;
use crate::storage::btree::TableLeafUnderCursor;
use crate::storage::pager::Pager;
use crate::sync::Arc;
use crate::translate::collate::CollationSeq;
use crate::types::{AggContext, AsValueRef};
use crate::vdbe::copy_patch::{
    self, exact_i64_to_f64,
    vdbe_loop::{
        analyze_fused_leaf_loop, cell_to_value, kernel_error_to_limbo, pg_int8_op,
        step_vdbe_agg_slow, AggTarget, AggTargetKind, CompiledStage, InputSource, LoopKind,
        VdbeJitLoop, VdbeJitLoopState,
    },
    AggState, Batch, Cell, ColumnType, CompiledKernel, Dialect, Executor, InPlaceOutcome,
    ScanSession, TierStats,
};
use crate::vdbe::execute::{
    agg_step_fast, apply_real_affinity, comparison_jumps, init_agg_payload, op_agg_step_slow,
    op_group_find, op_group_save, InsnFunctionStepResult, InsnResult,
};
use crate::vdbe::insn::{CmpInsFlags, GroupFindData, Insn};
use crate::vdbe::value::ComparisonOp;
use crate::vdbe::{BranchOffset, Program, ProgramState, Register};
use crate::{RealSums, Result, Value, ValueRef};

/// A fused scan loop, found once when the program is built.
#[derive(Debug, Clone)]
pub struct FusedLoop {
    cursor_id: usize,
    /// The body's first instruction (the Next's target).
    head: usize,
    /// The Next's address.
    next_pc: usize,
    /// The columns the body reads, each into its own register.
    vectors: Box<[Vector]>,
    /// One step per body instruction, `head..next_pc`.
    steps: Box<[Step]>,
    /// The hash GROUP BY's step, when the body has one.
    group: Option<GroupStep>,
}

impl FusedLoop {
    pub(crate) fn next_pc(&self) -> usize {
        self.next_pc
    }
}

/// A hash GROUP BY's step in a fused loop: `GroupFind` to `GroupSave`.
#[derive(Debug, Clone)]
struct GroupStep {
    find_pc: usize,
    save_pc: usize,
    /// The first of GroupFind's value registers, and each one's operand, the keys first.
    values_start: usize,
    values: Box<[Operand]>,
    keys: usize,
    /// The block's aggregate steps in order: each one's address and argument.
    aggs: Box<[(usize, Operand)]>,
}

/// Where a body's group step lies (`emit_hash_group_step`): its GroupFind, the GroupSave that
/// closes it, then a Goto past the sorter's insert, which only a row the table refused reaches.
#[derive(Debug, Clone, Copy)]
struct GroupBounds {
    find: usize,
    save: usize,
    /// GroupFind's jump for a refused row: the sorter's insert, `full..after`.
    full: usize,
    /// The Goto's target, past the sorter's insert.
    after: usize,
}

impl GroupBounds {
    fn at(insns: &[(Insn, usize)], find: usize, data: &GroupFindData) -> Option<Self> {
        let full = offset(&data.target_pc_full)?;
        let save = full.checked_sub(2)?;
        match insns.get(save) {
            Some((
                Insn::GroupSave {
                    table_id,
                    acc_start,
                    num_accs,
                },
                _,
            )) if *table_id == data.table_id
                && *acc_start == data.acc_start
                && *num_accs == data.num_accs => {}
            _ => return None,
        }
        let Some((Insn::Goto { target_pc }, _)) = insns.get(save.checked_add(1)?) else {
            return None;
        };
        let after = offset(target_pc)?;
        if find < save && after > full {
            Some(Self {
                find,
                save,
                full,
                after,
            })
        } else {
            None
        }
    }

    /// Between GroupFind and GroupSave: the aggregate steps and their arguments' columns.
    fn inside(&self, pc: usize) -> bool {
        pc > self.find && pc < self.save
    }

    /// The sorter's insert, which only a refused row reaches.
    fn refused_only(&self, pc: usize) -> bool {
        pc >= self.full && pc < self.after
    }

    /// Whether a filter's jump may not land on `target`: in the block, on the Goto after it, or
    /// in the sorter's insert.
    fn closed_to(&self, target: usize) -> bool {
        (target > self.find && self.save.checked_add(1).is_none_or(|goto| target <= goto))
            || self.refused_only(target)
    }
}

#[derive(Debug, Clone)]
struct Vector {
    /// The register the body's Column writes.
    reg: usize,
    /// The Column's address.
    pc: usize,
    column: usize,
    /// The value a record that ends before the column reads (`ALTER TABLE ... ADD COLUMN`).
    default: Value,
    /// A RealAffinity follows the Column.
    real: bool,
}

#[derive(Debug, Clone, Copy)]
enum Operand {
    /// A column vector, by index into `vectors`.
    Vector(usize),
    /// A register the body doesn't write (a constant, a parameter).
    Register(usize),
}

#[derive(Debug, Clone, Copy)]
enum Step {
    /// Column or RealAffinity: the vector is already there.
    Fall,
    Goto(usize),
    Compare {
        lhs: Operand,
        rhs: Operand,
        target: usize,
        flags: CmpInsFlags,
        collation: Option<CollationSeq>,
        op: ComparisonOp,
    },
    Null {
        operand: Operand,
        target: usize,
        jump_if_null: bool,
    },
    /// The AggStep at this address, its argument read from `arg`.
    Agg {
        pc: usize,
        arg: Operand,
    },
    /// The GroupFind that opens the loop's group step.
    Group,
    /// Within the group step, which runs it: nothing of its own.
    Inner,
    /// The sorter's insert after a group step, which a batch never runs.
    Refused,
}

/// The program's fused loops, ascending by their Next's address. None only when memory for
/// them can't be had.
pub(super) fn loops(insns: &[(Insn, usize)], plan: &BatchPlan) -> Option<Vec<FusedLoop>> {
    let mut out = Vec::new();
    for (pc, (insn, _)) in insns.iter().enumerate() {
        let Insn::Rewind { cursor_id, .. } = insn else {
            continue;
        };
        if plan.columns(*cursor_id).is_none() {
            continue;
        }
        if let Some(fused) = loop_at(insns, *cursor_id, pc.checked_add(1)?) {
            out.try_reserve(1).ok()?;
            out.push(fused);
        }
    }
    out.sort_unstable_by_key(|fused| fused.next_pc);
    Some(out)
}

fn offset(target: &BranchOffset) -> Option<usize> {
    match target {
        BranchOffset::Offset(at) => usize::try_from(*at).ok(),
        _ => None,
    }
}

/// A comparison opcode's operands, jump target, flags, collation and operator.
type Comparison<'a> = (
    usize,
    usize,
    &'a BranchOffset,
    CmpInsFlags,
    Option<CollationSeq>,
    ComparisonOp,
);

fn comparison(insn: &Insn) -> Option<Comparison<'_>> {
    Some(match insn {
        Insn::Eq {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        } => (*lhs, *rhs, target_pc, *flags, *collation, ComparisonOp::Eq),
        Insn::Ne {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        } => (*lhs, *rhs, target_pc, *flags, *collation, ComparisonOp::Ne),
        Insn::Lt {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        } => (*lhs, *rhs, target_pc, *flags, *collation, ComparisonOp::Lt),
        Insn::Le {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        } => (*lhs, *rhs, target_pc, *flags, *collation, ComparisonOp::Le),
        Insn::Gt {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        } => (*lhs, *rhs, target_pc, *flags, *collation, ComparisonOp::Gt),
        Insn::Ge {
            lhs,
            rhs,
            target_pc,
            flags,
            collation,
        } => (*lhs, *rhs, target_pc, *flags, *collation, ComparisonOp::Ge),
        _ => return None,
    })
}

/// The loop whose body starts at `head`, when its body is one this module runs.
fn loop_at(insns: &[(Insn, usize)], cursor_id: usize, head: usize) -> Option<FusedLoop> {
    if let Some(fused) = classic_loop_at(insns, cursor_id, head) {
        return Some(fused);
    }
    expr_agg_loop_at(insns, cursor_id, head)
}

/// Expression-aggregate loop (arithmetic, PG `pg_proc_*` `int8` ops, multi-predicate `AND`/`OR`/
/// `NOT`/`If`/`IfNot`/`ZeroOrNull`, constants, parameters) executed over decoded leaf batches via
/// `copy_patch` + 4-wide SIMD aggregators, falling back cleanly to VDBE row-at-a-time on dynamic
/// type mismatches or ineligible shapes.
fn expr_agg_loop_at(insns: &[(Insn, usize)], cursor_id: usize, head: usize) -> Option<FusedLoop> {
    let mut next_pc = None;
    let mut has_agg = false;
    let mut vectors: Vec<Vector> = Vec::new();
    let mut columns_at: Option<usize> = None;

    for (pc, (insn, _)) in insns.iter().enumerate().skip(head) {
        let mut columns_since = None;
        match insn {
            Insn::Next {
                cursor_id: c,
                pc_if_next,
                ..
            } if *c == cursor_id => {
                if offset(pc_if_next)? != head {
                    return None;
                }
                next_pc = Some(pc);
                break;
            }
            Insn::Column {
                cursor_id: c,
                column,
                dest,
                default,
                ..
            } if *c == cursor_id => {
                if !vectors.iter().any(|v| v.column == *column) {
                    vectors.try_reserve(1).ok()?;
                    vectors.push(Vector {
                        reg: *dest,
                        pc,
                        column: *column,
                        default: default.clone().unwrap_or(Value::Null),
                        real: false,
                    });
                }
                columns_since = Some(pc);
            }
            Insn::ColumnRange {
                cursor_id: c,
                start_column,
                dest,
                defaults,
                ..
            } if *c == cursor_id => {
                for (at, default) in defaults.iter().enumerate() {
                    let col = start_column.checked_add(at)?;
                    if !vectors.iter().any(|v| v.column == col) {
                        vectors.try_reserve(1).ok()?;
                        vectors.push(Vector {
                            reg: dest.checked_add(at)?,
                            pc,
                            column: col,
                            default: default.clone().unwrap_or(Value::Null),
                            real: false,
                        });
                    }
                }
                columns_since = Some(pc);
            }
            Insn::RealAffinity { register } => {
                if let Some(from) = columns_at {
                    if let Some(vec) = vectors
                        .iter_mut()
                        .find(|v| v.reg == *register && v.pc == from)
                    {
                        vec.real = true;
                    }
                    columns_since = Some(from);
                }
            }
            Insn::RowId { cursor_id: c, .. } if *c == cursor_id => {}
            Insn::Noop
            | Insn::Integer { .. }
            | Insn::Real { .. }
            | Insn::Null { .. }
            | Insn::Variable { .. }
            | Insn::Copy { .. }
            | Insn::Move { .. }
            | Insn::Add { .. }
            | Insn::Subtract { .. }
            | Insn::Multiply { .. }
            | Insn::Divide { .. }
            | Insn::And { .. }
            | Insn::Or { .. }
            | Insn::Not { .. }
            | Insn::ZeroOrNull { .. }
            | Insn::If { .. }
            | Insn::IfNot { .. }
            | Insn::IsNull { .. }
            | Insn::NotNull { .. }
            | Insn::Goto { .. } => {}
            Insn::Function { func, .. } => match &func.func {
                Func::Dialect(name) if pg_int8_op(name, func.arg_count).is_some() => {}
                _ => return None,
            },
            Insn::AggStep { data } => {
                let AccumulatorFunc::Agg(
                    AggFunc::Count
                    | AggFunc::Count0
                    | AggFunc::Sum
                    | AggFunc::Total
                    | AggFunc::Avg
                    | AggFunc::Min
                    | AggFunc::Max,
                ) = data.func
                else {
                    return None;
                };
                has_agg = true;
            }
            other if comparison(other).is_some() => {}
            _ => return None,
        }
        columns_at = columns_since;
    }

    let next_pc = next_pc?;
    if !has_agg || next_pc <= head {
        return None;
    }
    Some(FusedLoop {
        cursor_id,
        head,
        next_pc,
        vectors: vectors.into_boxed_slice(),
        steps: Box::default(),
        group: None,
    })
}

/// The classic fused loop (columns, comparisons, nulls, aggregates, optional hash GROUP BY).
fn classic_loop_at(insns: &[(Insn, usize)], cursor_id: usize, head: usize) -> Option<FusedLoop> {
    let mut written: Vec<usize> = Vec::new();
    let mut next_pc = None;
    let mut group: Option<GroupBounds> = None;
    for (pc, (insn, _)) in insns.iter().enumerate().skip(head) {
        if group.is_some_and(|group| group.refused_only(pc)) {
            continue;
        }
        let inside = group.is_some_and(|group| group.inside(pc));
        match insn {
            Insn::Next {
                cursor_id: c,
                pc_if_next,
                ..
            } if *c == cursor_id => {
                if offset(pc_if_next)? != head {
                    return None;
                }
                next_pc = Some(pc);
                break;
            }
            Insn::Column {
                cursor_id: c, dest, ..
            } if *c == cursor_id => {
                written.try_reserve(1).ok()?;
                written.push(*dest);
            }
            Insn::ColumnRange {
                cursor_id: c,
                dest,
                defaults,
                ..
            } if *c == cursor_id => {
                written.try_reserve(defaults.len()).ok()?;
                for at in 0..defaults.len() {
                    written.push(dest.checked_add(at)?);
                }
            }
            Insn::AggStep { data } => {
                written.try_reserve(1).ok()?;
                written.push(data.acc_reg);
            }
            Insn::RealAffinity { .. } => {}
            Insn::GroupFind { data } if group.is_none() => {
                let bounds = GroupBounds::at(insns, pc, data)?;
                written.try_reserve(data.num_accs).ok()?;
                for at in 0..data.num_accs {
                    written.push(data.acc_start.checked_add(at)?);
                }
                group = Some(bounds);
            }
            Insn::GroupSave { .. } if group.is_some_and(|group| group.save == pc) => {}
            Insn::Goto { .. } | Insn::IsNull { .. } | Insn::NotNull { .. } if !inside => {}
            other if !inside && comparison(other).is_some() => {}
            _ => return None,
        }
    }
    let next_pc = next_pc?;
    if next_pc <= head || group.is_some_and(|group| group.after > next_pc) {
        return None;
    }
    // Pass 2: each instruction's step, its operands resolved.
    let mut vectors: Vec<Vector> = Vec::new();
    let mut steps: Vec<Step> = Vec::new();
    let mut group_step: Option<GroupStep> = None;
    let mut aggs: Vec<(usize, Operand)> = Vec::new();
    steps.try_reserve_exact(next_pc.checked_sub(head)?).ok()?;
    let resolve = |vectors: &[Vector], reg: usize| -> Option<Operand> {
        if let Some(at) = vectors.iter().position(|vector| vector.reg == reg) {
            return Some(Operand::Vector(at));
        }
        // Written in the body but not (yet) a column: read before its Column, or an
        // accumulator.
        if written.contains(&reg) {
            None
        } else {
            Some(Operand::Register(reg))
        }
    };
    let forward = |pc: usize, target: &BranchOffset| -> Option<usize> {
        offset(target).filter(|target| {
            *target > pc
                && *target <= next_pc
                && !group.is_some_and(|group| group.closed_to(*target))
        })
    };
    // The Column or ColumnRange a RealAffinity may follow: the last one, with only
    // RealAffinity since.
    let mut columns_at: Option<usize> = None;
    for pc in head..next_pc {
        let (insn, _) = insns.get(pc)?;
        let in_group = group.is_some_and(|group| group.inside(pc) || group.save == pc);
        let mut columns_since = None;
        let step = match insn {
            _ if group.is_some_and(|group| group.refused_only(pc)) => Step::Refused,
            Insn::Column {
                column,
                dest,
                default,
                ..
            } => {
                push_vector(&mut vectors, *dest, pc, *column, default)?;
                columns_since = Some(pc);
                Step::Fall
            }
            Insn::ColumnRange {
                start_column,
                dest,
                defaults,
                ..
            } => {
                for (at, default) in defaults.iter().enumerate() {
                    push_vector(
                        &mut vectors,
                        dest.checked_add(at)?,
                        pc,
                        start_column.checked_add(at)?,
                        default,
                    )?;
                }
                columns_since = Some(pc);
                Step::Fall
            }
            Insn::RealAffinity { register } => {
                let from = columns_at?;
                let vector = vectors
                    .iter_mut()
                    .find(|vector| vector.reg == *register && vector.pc == from)?;
                vector.real = true;
                columns_since = Some(from);
                Step::Fall
            }
            Insn::Goto { target_pc } => Step::Goto(forward(pc, target_pc)?),
            Insn::IsNull { reg, target_pc } | Insn::NotNull { reg, target_pc } => Step::Null {
                operand: resolve(&vectors, *reg)?,
                target: forward(pc, target_pc)?,
                jump_if_null: matches!(insn, Insn::IsNull { .. }),
            },
            Insn::AggStep { data } => {
                let AccumulatorFunc::Agg(
                    AggFunc::Count
                    | AggFunc::Count0
                    | AggFunc::Sum
                    | AggFunc::Total
                    | AggFunc::Avg
                    | AggFunc::Min
                    | AggFunc::Max,
                ) = data.func
                else {
                    return None;
                };
                let arg = resolve(&vectors, data.col)?;
                if in_group {
                    aggs.try_reserve(1).ok()?;
                    aggs.push((pc, arg));
                    Step::Inner
                } else if group.is_some() {
                    // A step with an effect outside the group step would run for rows past
                    // where a refused row ends the run.
                    return None;
                } else {
                    Step::Agg { pc, arg }
                }
            }
            Insn::GroupFind { data } => {
                if group.map(|group| group.find) != Some(pc) || data.num_keys > data.num_values {
                    return None;
                }
                let mut values = Vec::new();
                values.try_reserve_exact(data.num_values).ok()?;
                for at in 0..data.num_values {
                    values.push(resolve(&vectors, data.values_start.checked_add(at)?)?);
                }
                group_step = Some(GroupStep {
                    find_pc: pc,
                    save_pc: group.map(|group| group.save)?,
                    values_start: data.values_start,
                    values: values.into_boxed_slice(),
                    keys: data.num_keys,
                    aggs: Box::default(),
                });
                Step::Group
            }
            Insn::GroupSave { .. } => Step::Inner,
            other => {
                let (lhs, rhs, target, flags, collation, op) = comparison(other)?;
                Step::Compare {
                    lhs: resolve(&vectors, lhs)?,
                    rhs: resolve(&vectors, rhs)?,
                    target: forward(pc, target)?,
                    flags,
                    collation,
                    op,
                }
            }
        };
        columns_at = columns_since;
        steps.push(if in_group && matches!(step, Step::Fall) {
            Step::Inner
        } else {
            step
        });
    }
    if let Some(step) = group_step.as_mut() {
        step.aggs = aggs.into_boxed_slice();
    }
    if group.is_some() != group_step.is_some() {
        return None;
    }
    Some(FusedLoop {
        cursor_id,
        head,
        next_pc,
        vectors: vectors.into_boxed_slice(),
        steps: steps.into_boxed_slice(),
        group: group_step,
    })
}

/// A column vector the body's Column (or one column of its ColumnRange) writes into `reg`.
fn push_vector(
    vectors: &mut Vec<Vector>,
    reg: usize,
    pc: usize,
    column: usize,
    default: &Option<Value>,
) -> Option<()> {
    if vectors.iter().any(|vector| vector.reg == reg) {
        return None;
    }
    vectors.try_reserve(1).ok()?;
    vectors.push(Vector {
        reg,
        pc,
        column,
        default: default.clone().unwrap_or(Value::Null),
        real: false,
    });
    Some(())
}

/// Reusable per-loop buffers, copy-and-patch batches, and ski-rental state stored on
/// `ProgramState::jit_loops` at key `fused.next_pc` (strictly disjoint from `rewind_pc` keys).
#[derive(Debug, Default)]
pub(crate) struct FusedLeafCache {
    /// Pre-resolved `LeafBatch` slot indices for `fused.vectors`.
    slots: Vec<usize>,
    /// Reusable bitmask scratch for the scalar `Step` fallback path.
    reach: Vec<u64>,
    /// Reusable selected-row scratch for scalar `Step` / `GROUP BY` fallback.
    selected: Vec<usize>,
    /// Reusable register scratch for exact `eval_tier0_ops_row` deopt fallback.
    regs: Vec<Cell>,
    /// Lazily lowered copy-and-patch SIMD execution plan for this loop.
    jit: Option<FusedJitState>,
}

#[derive(Debug)]
enum FusedJitState {
    Ineligible,
    Eligible(Box<FusedJitPlan>),
}

#[derive(Debug)]
struct FusedJitPlan {
    loop_plan: VdbeJitLoop,
    filter_col_slots: Vec<Option<usize>>,
    eval_col_slots: Vec<Option<usize>>,
    filter_batch: Option<Batch>,
    eval_batch: Batch,
    filter_interp_ns: u64,
    filter_kernel: Option<CompiledKernel>,
    filter_batches_run: usize,
    eval_interp_ns: u64,
    eval_kernel: Option<CompiledKernel>,
    eval_batches_run: usize,
    chunks_run: usize,
    passed_rows: Vec<usize>,
}

#[derive(Clone, Copy)]
enum IntToReal {
    Forbid,
    ExactOnly,
    LossyAffinity,
}

#[derive(Clone, Copy)]
enum RowSelection<'a> {
    Contiguous { start_cell: usize, len: usize },
    Indexed { base_cell: usize, rows: &'a [usize] },
}

impl RowSelection<'_> {
    fn len(self) -> usize {
        match self {
            RowSelection::Contiguous { len, .. } => len,
            RowSelection::Indexed { rows, .. } => rows.len(),
        }
    }
}

/// Runs `fused`'s body over the batch from the row under its cursor: as many rows as the batch
/// holds from there, up to a row it left out, a row its full group table refused, or (`until`,
/// a skipping scan's candidate run: lane skip-5, T-SKU.4) the last row whose rowid is at most
/// `until`. Leaves the cursor on the last row it ran and returns how many it ran: none when the
/// row under the cursor isn't in a batch or is refused (it runs row-at-a-time).
pub(crate) fn run(
    program: &Program,
    state: &mut ProgramState,
    fused: &FusedLoop,
    pager: &Arc<Pager>,
    until: Option<i64>,
) -> Result<usize> {
    let mut batches = std::mem::take(&mut state.leaf_batches);
    let mut cache = match state.jit_loops.remove(&fused.next_pc) {
        Some(VdbeJitLoopState::FusedLeaf(cache)) => cache,
        _ => Box::new(FusedLeafCache::default()),
    };
    let ran = run_batch(
        program,
        state,
        &mut batches,
        &mut cache,
        fused,
        pager,
        until,
    );
    state
        .jit_loops
        .insert(fused.next_pc, VdbeJitLoopState::FusedLeaf(cache));
    state.leaf_batches = batches;
    ran
}

fn internal(what: &str) -> LimboError {
    LimboError::InternalError(format!("fused scan: {what}"))
}

fn check_cancelled(program: &Program, state: &ProgramState, pager: &Pager) -> bool {
    if state.is_interrupted() || program.connection.is_interrupted() {
        return true;
    }
    state
        .query_deadline
        .is_some_and(|deadline| pager.io.current_time_monotonic() >= deadline)
}

fn loop_insns(fused: &FusedLoop) -> usize {
    fused
        .next_pc
        .saturating_sub(fused.head)
        .saturating_add(1)
        .max(1)
}

fn resolve_stage_col_slots(stage: &CompiledStage, columns: &[usize]) -> Option<Vec<Option<usize>>> {
    let mut out = Vec::new();
    out.try_reserve_exact(stage.inputs.len()).ok()?;
    for (src, _) in &stage.inputs {
        match src {
            InputSource::Column { column, .. } => {
                let slot = columns.binary_search(column).ok()?;
                out.push(Some(slot));
            }
            InputSource::RowId
            | InputSource::InvariantReg(_)
            | InputSource::Param(_)
            | InputSource::ConstReal(_) => out.push(None),
        }
    }
    Some(out)
}

fn encode_value_bits(val: &Value, want: ColumnType, int_to_real: IntToReal) -> Option<(u64, u8)> {
    match (val, want) {
        (Value::Null, _) => Some((0, 1)),
        (Value::Numeric(Numeric::Integer(i)), ColumnType::Int) => Some((i.cast_unsigned(), 0)),
        (Value::Numeric(Numeric::Float(f)), ColumnType::Real) => Some((f64::from(*f).to_bits(), 0)),
        (Value::Numeric(Numeric::Integer(i)), ColumnType::Real) => match int_to_real {
            IntToReal::Forbid => None,
            IntToReal::ExactOnly => exact_i64_to_f64(*i).map(|f| (f.to_bits(), 0)),
            IntToReal::LossyAffinity => {
                let mut reg = Register::Value(Value::from_i64(*i));
                apply_real_affinity(&mut reg);
                match reg.get_value() {
                    Value::Numeric(Numeric::Float(f)) => Some((f64::from(*f).to_bits(), 0)),
                    _ => None,
                }
            }
        },
        _ => None,
    }
}

struct PackInputCtx<'a> {
    stage: &'a CompiledStage,
    col_slots: &'a [Option<usize>],
    leaf_batch: &'a LeafBatch,
    leaf_for_rowid: Option<&'a TableLeafUnderCursor<'a>>,
    registers: &'a [Register],
    parameters: &'a [Value],
    track_realloc: bool,
    stats: &'a TierStats,
}

fn pack_stage_inputs(
    ctx: &PackInputCtx<'_>,
    selection: RowSelection<'_>,
    dst: &mut Batch,
) -> Result<bool> {
    let stage = ctx.stage;
    let col_slots = ctx.col_slots;
    let leaf_batch = ctx.leaf_batch;
    let leaf_for_rowid = ctx.leaf_for_rowid;
    let registers = ctx.registers;
    let parameters = ctx.parameters;
    let track_realloc = ctx.track_realloc;
    let stats = ctx.stats;
    let count = selection.len();
    let realloced = dst
        .prepare_rows_tracking(count)
        .map_err(|e| internal(&format!("batch resize: {e:?}")))?;
    if track_realloc && realloced {
        TierStats::bump(&stats.fused_leaf_batch_reallocs);
    }
    for (slot_idx, ((src, want), &leaf_slot)) in
        stage.inputs.iter().zip(col_slots.iter()).enumerate()
    {
        let (vals, nulls) = dst
            .slot_slices_mut(slot_idx)
            .ok_or_else(|| internal("batch input slot out of range"))?;
        match src {
            InputSource::Column {
                default,
                real_affinity,
                ..
            } => {
                let Some(col_slot) = leaf_slot else {
                    return Ok(false);
                };
                let int_to_real = if *real_affinity {
                    IntToReal::LossyAffinity
                } else {
                    IntToReal::Forbid
                };
                let default_val = default.as_ref().unwrap_or(&Value::Null);
                match selection {
                    RowSelection::Contiguous { start_cell, len } => {
                        for ((out_v, out_n), offset) in
                            vals.iter_mut().zip(nulls.iter_mut()).zip(0..len)
                        {
                            let cell_idx = start_cell
                                .checked_add(offset)
                                .ok_or_else(|| internal("cell index overflow"))?;
                            let val = match leaf_batch.slot(col_slot, cell_idx) {
                                Some(Slot::Value(v)) => v,
                                Some(Slot::PastEnd) => default_val,
                                _ => return Ok(false),
                            };
                            let Some((bits, is_null)) = encode_value_bits(val, *want, int_to_real)
                            else {
                                return Ok(false);
                            };
                            *out_v = bits;
                            *out_n = is_null;
                        }
                    }
                    RowSelection::Indexed { base_cell, rows } => {
                        for ((out_v, out_n), &rel_row) in
                            vals.iter_mut().zip(nulls.iter_mut()).zip(rows.iter())
                        {
                            let cell_idx = base_cell
                                .checked_add(rel_row)
                                .ok_or_else(|| internal("cell index overflow"))?;
                            let val = match leaf_batch.slot(col_slot, cell_idx) {
                                Some(Slot::Value(v)) => v,
                                Some(Slot::PastEnd) => default_val,
                                _ => return Ok(false),
                            };
                            let Some((bits, is_null)) = encode_value_bits(val, *want, int_to_real)
                            else {
                                return Ok(false);
                            };
                            *out_v = bits;
                            *out_n = is_null;
                        }
                    }
                }
            }
            InputSource::RowId => {
                let Some(leaf) = leaf_for_rowid else {
                    return Ok(false);
                };
                match selection {
                    RowSelection::Contiguous { start_cell, len } => {
                        for ((out_v, out_n), offset) in
                            vals.iter_mut().zip(nulls.iter_mut()).zip(0..len)
                        {
                            let cell_idx = start_cell
                                .checked_add(offset)
                                .ok_or_else(|| internal("cell index overflow"))?;
                            let rowid = leaf.contents.cell_table_leaf_read_rowid(cell_idx)?;
                            let Some((bits, is_null)) = encode_value_bits(
                                &Value::from_i64(rowid),
                                *want,
                                IntToReal::ExactOnly,
                            ) else {
                                return Ok(false);
                            };
                            *out_v = bits;
                            *out_n = is_null;
                        }
                    }
                    RowSelection::Indexed { base_cell, rows } => {
                        for ((out_v, out_n), &rel_row) in
                            vals.iter_mut().zip(nulls.iter_mut()).zip(rows.iter())
                        {
                            let cell_idx = base_cell
                                .checked_add(rel_row)
                                .ok_or_else(|| internal("cell index overflow"))?;
                            let rowid = leaf.contents.cell_table_leaf_read_rowid(cell_idx)?;
                            let Some((bits, is_null)) = encode_value_bits(
                                &Value::from_i64(rowid),
                                *want,
                                IntToReal::ExactOnly,
                            ) else {
                                return Ok(false);
                            };
                            *out_v = bits;
                            *out_n = is_null;
                        }
                    }
                }
            }
            InputSource::InvariantReg(reg) => {
                let val = registers
                    .get(*reg)
                    .ok_or_else(|| internal("invariant register out of range"))?
                    .get_value();
                let Some((bits, is_null)) = encode_value_bits(val, *want, IntToReal::ExactOnly)
                else {
                    return Ok(false);
                };
                vals.fill(bits);
                nulls.fill(is_null);
            }
            InputSource::Param(index) => {
                let val = index
                    .get()
                    .checked_sub(1)
                    .and_then(|i| parameters.get(i))
                    .unwrap_or(&Value::Null);
                let Some((bits, is_null)) = encode_value_bits(val, *want, IntToReal::ExactOnly)
                else {
                    return Ok(false);
                };
                vals.fill(bits);
                nulls.fill(is_null);
            }
            InputSource::ConstReal(f) => {
                if *want != ColumnType::Real {
                    return Ok(false);
                }
                vals.fill(f.to_bits());
                nulls.fill(0);
            }
        }
    }
    Ok(true)
}

fn ensure_agg_payload<'a>(
    state: &'a mut ProgramState,
    acc_reg: usize,
    agg_func: &AggFunc,
    exact_sums: bool,
) -> Result<&'a mut crate::alloc::Vec<Value>> {
    let reg = state
        .registers
        .get_mut(acc_reg)
        .ok_or_else(|| internal("accumulator out of range"))?;
    if !matches!(reg, Register::Aggregate(_)) {
        let mut payload = crate::alloc::vec![];
        init_agg_payload(agg_func, &mut payload)?;
        if exact_sums && matches!(agg_func, AggFunc::Sum | AggFunc::Total) {
            payload.try_reserve_exact(1)?;
            payload.push(Value::from_i64(1));
        }
        *reg = Register::Aggregate(AggContext::Builtin(payload));
    }
    match reg {
        Register::Aggregate(AggContext::Builtin(payload)) => Ok(payload),
        _ => Err(internal("expected builtin aggregate payload")),
    }
}

/// Steps one VDBE `AggStep` at `agg_pc` with an already-evaluated `Cell` value (`None` for
/// `COUNT(*)`), preserving exact VDBE `agg_step_fast` / `op_agg_step_slow` semantics.
fn step_agg_cell(
    program: &Program,
    state: &mut ProgramState,
    agg_pc: usize,
    cell: Option<Cell>,
) -> Result<()> {
    let Some((Insn::AggStep { data }, _)) = program.insns.get(agg_pc) else {
        return Err(internal("target pc is not AggStep"));
    };
    let val = cell.map(cell_to_value);
    let number = match &val {
        Some(Value::Numeric(n)) => Some(*n),
        _ => None,
    };
    let acc = state
        .registers
        .get_mut(data.acc_reg)
        .ok_or_else(|| internal("accumulator out of range"))?;
    if agg_step_fast(data, number, acc) {
        return Ok(());
    }
    if let Some(v) = val {
        let reg = state
            .registers
            .get_mut(data.col)
            .ok_or_else(|| internal("aggregate argument register out of range"))?;
        *reg = Register::Value(v);
    }
    step_vdbe_agg_slow(program, state, data).map_err(|e| *e)
}

/// Checks whether every target in a `FusedAgg` loop can accept a pure-integer batch merge,
/// returning the carried integer `SUM` accumulator value if so (or `None` if an existing
/// accumulator is already float/overflowed/exact-sum/non-integer).
fn fused_int_carried_sum(
    program: &Program,
    state: &ProgramState,
    targets: &[AggTarget],
) -> Option<i64> {
    let exact_sums = program.connection.real_sums() == RealSums::Exact;
    let mut carried_sum: Option<i64> = None;
    for target in targets {
        let reg = state.registers.get(target.acc_reg)?;
        match target.kind {
            AggTargetKind::CountStar | AggTargetKind::CountInvariant(_) | AggTargetKind::Count => {
                match reg {
                    Register::Value(Value::Null) => {}
                    Register::Aggregate(AggContext::Builtin(payload))
                        if matches!(payload.first(), Some(Value::Numeric(Numeric::Integer(_)))) => {
                    }
                    _ => return None,
                }
            }
            AggTargetKind::Sum => {
                if exact_sums {
                    return None;
                }
                let s = match reg {
                    Register::Value(Value::Null) => 0i64,
                    Register::Aggregate(AggContext::Builtin(payload)) => {
                        let [acc, _, approx, ovrfl, count] = payload.as_slice() else {
                            return None;
                        };
                        if !matches!(approx, Value::Numeric(Numeric::Integer(0)))
                            || !matches!(ovrfl, Value::Numeric(Numeric::Integer(0)))
                            || !matches!(count, Value::Numeric(Numeric::Integer(_)))
                        {
                            return None;
                        }
                        match acc {
                            Value::Null => 0i64,
                            Value::Numeric(Numeric::Integer(i)) => *i,
                            _ => return None,
                        }
                    }
                    _ => return None,
                };
                if let Some(prev) = carried_sum {
                    if prev != s {
                        return None;
                    }
                }
                carried_sum = Some(s);
            }
            AggTargetKind::Min | AggTargetKind::Max => match reg {
                Register::Value(Value::Null) => {}
                Register::Aggregate(AggContext::Builtin(payload))
                    if matches!(
                        payload.first(),
                        Some(Value::Null | Value::Numeric(Numeric::Integer(_)))
                    ) => {}
                _ => return None,
            },
        }
    }
    Some(carried_sum.unwrap_or(0))
}

/// Merges a clean pure-integer `FusedAgg` batch delta into VDBE accumulator registers in place.
fn merge_fused_int_agg(
    program: &Program,
    state: &mut ProgramState,
    targets: &[AggTarget],
    batch_agg: &AggState,
) -> Result<()> {
    let exact_sums = program.connection.real_sums() == RealSums::Exact;
    let delta_cstar =
        i64::try_from(batch_agg.count_star()).map_err(|_| LimboError::IntegerOverflow)?;
    let delta_cnt = i64::try_from(batch_agg.count()).map_err(|_| LimboError::IntegerOverflow)?;
    let new_sum = i64::try_from(batch_agg.int_sum()).map_err(|_| LimboError::IntegerOverflow)?;
    for target in targets {
        match target.kind {
            AggTargetKind::CountStar => {
                if delta_cstar == 0 {
                    continue;
                }
                let payload =
                    ensure_agg_payload(state, target.acc_reg, &AggFunc::Count0, exact_sums)?;
                let Some(Value::Numeric(Numeric::Integer(cur))) = payload.first_mut() else {
                    return Err(internal("Count0 payload is not integer"));
                };
                *cur = cur
                    .checked_add(delta_cstar)
                    .ok_or(LimboError::IntegerOverflow)?;
            }
            AggTargetKind::CountInvariant(inv_reg) => {
                let is_null = state
                    .registers
                    .get(inv_reg)
                    .is_none_or(|r| matches!(r.get_value(), Value::Null));
                if delta_cstar == 0 || is_null {
                    continue;
                }
                let payload =
                    ensure_agg_payload(state, target.acc_reg, &AggFunc::Count, exact_sums)?;
                let Some(Value::Numeric(Numeric::Integer(cur))) = payload.first_mut() else {
                    return Err(internal("Count payload is not integer"));
                };
                *cur = cur
                    .checked_add(delta_cstar)
                    .ok_or(LimboError::IntegerOverflow)?;
            }
            AggTargetKind::Count => {
                if delta_cnt == 0 {
                    continue;
                }
                let payload =
                    ensure_agg_payload(state, target.acc_reg, &AggFunc::Count, exact_sums)?;
                let Some(Value::Numeric(Numeric::Integer(cur))) = payload.first_mut() else {
                    return Err(internal("Count payload is not integer"));
                };
                *cur = cur
                    .checked_add(delta_cnt)
                    .ok_or(LimboError::IntegerOverflow)?;
            }
            AggTargetKind::Sum => {
                if delta_cnt == 0 {
                    continue;
                }
                let payload = ensure_agg_payload(state, target.acc_reg, &AggFunc::Sum, exact_sums)?;
                let [acc, _, _, _, count_val] = payload.as_mut_slice() else {
                    return Err(internal("Sum payload shape mismatch"));
                };
                let Value::Numeric(Numeric::Integer(cur_cnt)) = count_val else {
                    return Err(internal("Sum count is not integer"));
                };
                *cur_cnt = cur_cnt
                    .checked_add(delta_cnt)
                    .ok_or(LimboError::IntegerOverflow)?;
                *acc = Value::from_i64(new_sum);
            }
            AggTargetKind::Min => {
                let Cell::Int(batch_min) = batch_agg.min_cell() else {
                    continue;
                };
                let payload = ensure_agg_payload(state, target.acc_reg, &AggFunc::Min, exact_sums)?;
                let Some(slot) = payload.first_mut() else {
                    return Err(internal("Min payload empty"));
                };
                match slot {
                    Value::Null => *slot = Value::from_i64(batch_min),
                    Value::Numeric(Numeric::Integer(cur)) => {
                        if batch_min < *cur {
                            *cur = batch_min;
                        }
                    }
                    _ => return Err(internal("Min payload type mismatch")),
                }
            }
            AggTargetKind::Max => {
                let Cell::Int(batch_max) = batch_agg.max_cell() else {
                    continue;
                };
                let payload = ensure_agg_payload(state, target.acc_reg, &AggFunc::Max, exact_sums)?;
                let Some(slot) = payload.first_mut() else {
                    return Err(internal("Max payload empty"));
                };
                match slot {
                    Value::Null => *slot = Value::from_i64(batch_max),
                    Value::Numeric(Numeric::Integer(cur)) => {
                        if batch_max > *cur {
                            *cur = batch_max;
                        }
                    }
                    _ => return Err(internal("Max payload type mismatch")),
                }
            }
        }
    }
    Ok(())
}

/// 4-wide auto-vectorizable SIMD `COUNT(*)` over an optional predicate slot.
fn simd_count_pred(rows: usize, pred: Option<(&[u64], &[u8])>) -> u64 {
    let Some((pv, pn)) = pred else {
        return u64::try_from(rows).unwrap_or(u64::MAX);
    };
    let mut c0 = 0u64;
    let mut c1 = 0u64;
    let mut c2 = 0u64;
    let mut c3 = 0u64;
    let (pvc, pvr) = pv.as_chunks::<4>();
    let (pnc, pnr) = pn.as_chunks::<4>();
    for (&[v0, v1, v2, v3], &[n0, n1, n2, n3]) in pvc.iter().zip(pnc.iter()) {
        c0 = c0.wrapping_add(u64::from(n0 == 0 && v0 != 0));
        c1 = c1.wrapping_add(u64::from(n1 == 0 && v1 != 0));
        c2 = c2.wrapping_add(u64::from(n2 == 0 && v2 != 0));
        c3 = c3.wrapping_add(u64::from(n3 == 0 && v3 != 0));
    }
    for (&v, &n) in pvr.iter().zip(pnr.iter()) {
        c0 = c0.wrapping_add(u64::from(n == 0 && v != 0));
    }
    c0.wrapping_add(c1).wrapping_add(c2).wrapping_add(c3)
}

/// 4-wide auto-vectorizable SIMD `COUNT(col)` over a typed column and optional predicate.
fn simd_count_col(
    pred: Option<(&[u64], &[u8])>,
    vv: &[u64],
    vn: &[u8],
    ty: ColumnType,
    dialect: Dialect,
) -> u64 {
    let mut c0 = 0u64;
    let mut c1 = 0u64;
    let mut c2 = 0u64;
    let mut c3 = 0u64;
    let treat_nan_null = ty == ColumnType::Real && dialect == Dialect::Sqlite;
    let non_null = |bits: u64, null: u8| -> bool {
        null == 0 && (!treat_nan_null || !f64::from_bits(bits).is_nan())
    };
    match pred {
        None => {
            let (vvc, vvr) = vv.as_chunks::<4>();
            let (vnc, vnr) = vn.as_chunks::<4>();
            for (&[v0, v1, v2, v3], &[n0, n1, n2, n3]) in vvc.iter().zip(vnc.iter()) {
                c0 = c0.wrapping_add(u64::from(non_null(v0, n0)));
                c1 = c1.wrapping_add(u64::from(non_null(v1, n1)));
                c2 = c2.wrapping_add(u64::from(non_null(v2, n2)));
                c3 = c3.wrapping_add(u64::from(non_null(v3, n3)));
            }
            for (&v, &n) in vvr.iter().zip(vnr.iter()) {
                c0 = c0.wrapping_add(u64::from(non_null(v, n)));
            }
        }
        Some((pv, pn)) => {
            let (pvc, pvr) = pv.as_chunks::<4>();
            let (pnc, pnr) = pn.as_chunks::<4>();
            let (vvc, vvr) = vv.as_chunks::<4>();
            let (vnc, vnr) = vn.as_chunks::<4>();
            for (
                (&[p0, p1, p2, p3], &[np0, np1, np2, np3]),
                (&[v0, v1, v2, v3], &[nv0, nv1, nv2, nv3]),
            ) in pvc.iter().zip(pnc.iter()).zip(vvc.iter().zip(vnc.iter()))
            {
                c0 = c0.wrapping_add(u64::from(np0 == 0 && p0 != 0 && non_null(v0, nv0)));
                c1 = c1.wrapping_add(u64::from(np1 == 0 && p1 != 0 && non_null(v1, nv1)));
                c2 = c2.wrapping_add(u64::from(np2 == 0 && p2 != 0 && non_null(v2, nv2)));
                c3 = c3.wrapping_add(u64::from(np3 == 0 && p3 != 0 && non_null(v3, nv3)));
            }
            for ((&p, &np), (&v, &nv)) in pvr.iter().zip(pnr.iter()).zip(vvr.iter().zip(vnr.iter()))
            {
                c0 = c0.wrapping_add(u64::from(np == 0 && p != 0 && non_null(v, nv)));
            }
        }
    }
    c0.wrapping_add(c1).wrapping_add(c2).wrapping_add(c3)
}

/// 4-wide auto-vectorizable SIMD `SUM(i64)` returning `(wrapping_sum, saturating_abs_sum, count)`.
fn simd_sum_i64(pred: Option<(&[u64], &[u8])>, vv: &[u64], vn: &[u8]) -> (i64, u64, u64) {
    let mut s0 = 0i64;
    let mut s1 = 0i64;
    let mut s2 = 0i64;
    let mut s3 = 0i64;
    let mut a0 = 0u64;
    let mut a1 = 0u64;
    let mut a2 = 0u64;
    let mut a3 = 0u64;
    let mut c0 = 0u64;
    let mut c1 = 0u64;
    let mut c2 = 0u64;
    let mut c3 = 0u64;

    match pred {
        None => {
            let (vvc, vvr) = vv.as_chunks::<4>();
            let (vnc, vnr) = vn.as_chunks::<4>();
            for (&[v0, v1, v2, v3], &[n0, n1, n2, n3]) in vvc.iter().zip(vnc.iter()) {
                let m0 = if n0 == 0 { v0.cast_signed() } else { 0 };
                let m1 = if n1 == 0 { v1.cast_signed() } else { 0 };
                let m2 = if n2 == 0 { v2.cast_signed() } else { 0 };
                let m3 = if n3 == 0 { v3.cast_signed() } else { 0 };
                s0 = s0.wrapping_add(m0);
                s1 = s1.wrapping_add(m1);
                s2 = s2.wrapping_add(m2);
                s3 = s3.wrapping_add(m3);
                a0 = a0.saturating_add(m0.unsigned_abs());
                a1 = a1.saturating_add(m1.unsigned_abs());
                a2 = a2.saturating_add(m2.unsigned_abs());
                a3 = a3.saturating_add(m3.unsigned_abs());
                c0 = c0.wrapping_add(u64::from(n0 == 0));
                c1 = c1.wrapping_add(u64::from(n1 == 0));
                c2 = c2.wrapping_add(u64::from(n2 == 0));
                c3 = c3.wrapping_add(u64::from(n3 == 0));
            }
            for (&v, &n) in vvr.iter().zip(vnr.iter()) {
                if n == 0 {
                    let x = v.cast_signed();
                    s0 = s0.wrapping_add(x);
                    a0 = a0.saturating_add(x.unsigned_abs());
                    c0 = c0.wrapping_add(1);
                }
            }
        }
        Some((pv, pn)) => {
            let (pvc, pvr) = pv.as_chunks::<4>();
            let (pnc, pnr) = pn.as_chunks::<4>();
            let (vvc, vvr) = vv.as_chunks::<4>();
            let (vnc, vnr) = vn.as_chunks::<4>();
            for (
                (&[p0, p1, p2, p3], &[np0, np1, np2, np3]),
                (&[v0, v1, v2, v3], &[nv0, nv1, nv2, nv3]),
            ) in pvc.iter().zip(pnc.iter()).zip(vvc.iter().zip(vnc.iter()))
            {
                let ok0 = np0 == 0 && p0 != 0 && nv0 == 0;
                let ok1 = np1 == 0 && p1 != 0 && nv1 == 0;
                let ok2 = np2 == 0 && p2 != 0 && nv2 == 0;
                let ok3 = np3 == 0 && p3 != 0 && nv3 == 0;
                let m0 = if ok0 { v0.cast_signed() } else { 0 };
                let m1 = if ok1 { v1.cast_signed() } else { 0 };
                let m2 = if ok2 { v2.cast_signed() } else { 0 };
                let m3 = if ok3 { v3.cast_signed() } else { 0 };
                s0 = s0.wrapping_add(m0);
                s1 = s1.wrapping_add(m1);
                s2 = s2.wrapping_add(m2);
                s3 = s3.wrapping_add(m3);
                a0 = a0.saturating_add(m0.unsigned_abs());
                a1 = a1.saturating_add(m1.unsigned_abs());
                a2 = a2.saturating_add(m2.unsigned_abs());
                a3 = a3.saturating_add(m3.unsigned_abs());
                c0 = c0.wrapping_add(u64::from(ok0));
                c1 = c1.wrapping_add(u64::from(ok1));
                c2 = c2.wrapping_add(u64::from(ok2));
                c3 = c3.wrapping_add(u64::from(ok3));
            }
            for ((&p, &np), (&v, &nv)) in pvr.iter().zip(pnr.iter()).zip(vvr.iter().zip(vnr.iter()))
            {
                if np == 0 && p != 0 && nv == 0 {
                    let x = v.cast_signed();
                    s0 = s0.wrapping_add(x);
                    a0 = a0.saturating_add(x.unsigned_abs());
                    c0 = c0.wrapping_add(1);
                }
            }
        }
    }

    (
        s0.wrapping_add(s1).wrapping_add(s2).wrapping_add(s3),
        a0.saturating_add(a1).saturating_add(a2).saturating_add(a3),
        c0.wrapping_add(c1).wrapping_add(c2).wrapping_add(c3),
    )
}

/// 4-wide auto-vectorizable SIMD `MIN`/`MAX` over `i64`.
fn simd_minmax_i64(pred: Option<(&[u64], &[u8])>, vv: &[u64], vn: &[u8]) -> Option<(i64, i64)> {
    let mut lo0 = i64::MAX;
    let mut lo1 = i64::MAX;
    let mut lo2 = i64::MAX;
    let mut lo3 = i64::MAX;
    let mut hi0 = i64::MIN;
    let mut hi1 = i64::MIN;
    let mut hi2 = i64::MIN;
    let mut hi3 = i64::MIN;
    let mut any = false;

    match pred {
        None => {
            let (vvc, vvr) = vv.as_chunks::<4>();
            let (vnc, vnr) = vn.as_chunks::<4>();
            for (&[v0, v1, v2, v3], &[n0, n1, n2, n3]) in vvc.iter().zip(vnc.iter()) {
                if n0 == 0 {
                    let x = v0.cast_signed();
                    lo0 = lo0.min(x);
                    hi0 = hi0.max(x);
                    any = true;
                }
                if n1 == 0 {
                    let x = v1.cast_signed();
                    lo1 = lo1.min(x);
                    hi1 = hi1.max(x);
                    any = true;
                }
                if n2 == 0 {
                    let x = v2.cast_signed();
                    lo2 = lo2.min(x);
                    hi2 = hi2.max(x);
                    any = true;
                }
                if n3 == 0 {
                    let x = v3.cast_signed();
                    lo3 = lo3.min(x);
                    hi3 = hi3.max(x);
                    any = true;
                }
            }
            for (&v, &n) in vvr.iter().zip(vnr.iter()) {
                if n == 0 {
                    let x = v.cast_signed();
                    lo0 = lo0.min(x);
                    hi0 = hi0.max(x);
                    any = true;
                }
            }
        }
        Some((pv, pn)) => {
            let (pvc, pvr) = pv.as_chunks::<4>();
            let (pnc, pnr) = pn.as_chunks::<4>();
            let (vvc, vvr) = vv.as_chunks::<4>();
            let (vnc, vnr) = vn.as_chunks::<4>();
            for (
                (&[p0, p1, p2, p3], &[np0, np1, np2, np3]),
                (&[v0, v1, v2, v3], &[nv0, nv1, nv2, nv3]),
            ) in pvc.iter().zip(pnc.iter()).zip(vvc.iter().zip(vnc.iter()))
            {
                if np0 == 0 && p0 != 0 && nv0 == 0 {
                    let x = v0.cast_signed();
                    lo0 = lo0.min(x);
                    hi0 = hi0.max(x);
                    any = true;
                }
                if np1 == 0 && p1 != 0 && nv1 == 0 {
                    let x = v1.cast_signed();
                    lo1 = lo1.min(x);
                    hi1 = hi1.max(x);
                    any = true;
                }
                if np2 == 0 && p2 != 0 && nv2 == 0 {
                    let x = v2.cast_signed();
                    lo2 = lo2.min(x);
                    hi2 = hi2.max(x);
                    any = true;
                }
                if np3 == 0 && p3 != 0 && nv3 == 0 {
                    let x = v3.cast_signed();
                    lo3 = lo3.min(x);
                    hi3 = hi3.max(x);
                    any = true;
                }
            }
            for ((&p, &np), (&v, &nv)) in pvr.iter().zip(pnr.iter()).zip(vvr.iter().zip(vnr.iter()))
            {
                if np == 0 && p != 0 && nv == 0 {
                    let x = v.cast_signed();
                    lo0 = lo0.min(x);
                    hi0 = hi0.max(x);
                    any = true;
                }
            }
        }
    }

    if any {
        Some((
            lo0.min(lo1).min(lo2).min(lo3),
            hi0.max(hi1).max(hi2).max(hi3),
        ))
    } else {
        None
    }
}

/// 4-wide auto-vectorizable SIMD `MIN`/`MAX` over `f64`, preserving exact first-seen `-0.0` vs
/// `+0.0` sign bits and skipping `NaN` in SQLite (returning `Err(())` on `NaN` in PostgreSQL so
/// the caller runs exact PG ordering).
fn simd_minmax_f64(
    pred: Option<(&[u64], &[u8])>,
    vv: &[u64],
    vn: &[u8],
    dialect: Dialect,
) -> std::result::Result<Option<(f64, f64)>, ()> {
    let mut lo0 = f64::INFINITY;
    let mut lo1 = f64::INFINITY;
    let mut lo2 = f64::INFINITY;
    let mut lo3 = f64::INFINITY;
    let mut hi0 = f64::NEG_INFINITY;
    let mut hi1 = f64::NEG_INFINITY;
    let mut hi2 = f64::NEG_INFINITY;
    let mut hi3 = f64::NEG_INFINITY;
    let mut any = false;

    let mut update = |bits: u64, lo: &mut f64, hi: &mut f64| -> std::result::Result<(), ()> {
        let x = f64::from_bits(bits);
        if x.is_nan() {
            return if dialect == Dialect::Postgres {
                Err(())
            } else {
                Ok(())
            };
        }
        if x < *lo {
            *lo = x;
        }
        if x > *hi {
            *hi = x;
        }
        any = true;
        Ok(())
    };

    match pred {
        None => {
            let (vvc, vvr) = vv.as_chunks::<4>();
            let (vnc, vnr) = vn.as_chunks::<4>();
            for (&[v0, v1, v2, v3], &[n0, n1, n2, n3]) in vvc.iter().zip(vnc.iter()) {
                if n0 == 0 {
                    update(v0, &mut lo0, &mut hi0)?;
                }
                if n1 == 0 {
                    update(v1, &mut lo1, &mut hi1)?;
                }
                if n2 == 0 {
                    update(v2, &mut lo2, &mut hi2)?;
                }
                if n3 == 0 {
                    update(v3, &mut lo3, &mut hi3)?;
                }
            }
            for (&v, &n) in vvr.iter().zip(vnr.iter()) {
                if n == 0 {
                    update(v, &mut lo0, &mut hi0)?;
                }
            }
        }
        Some((pv, pn)) => {
            let (pvc, pvr) = pv.as_chunks::<4>();
            let (pnc, pnr) = pn.as_chunks::<4>();
            let (vvc, vvr) = vv.as_chunks::<4>();
            let (vnc, vnr) = vn.as_chunks::<4>();
            for (
                (&[p0, p1, p2, p3], &[np0, np1, np2, np3]),
                (&[v0, v1, v2, v3], &[nv0, nv1, nv2, nv3]),
            ) in pvc.iter().zip(pnc.iter()).zip(vvc.iter().zip(vnc.iter()))
            {
                if np0 == 0 && p0 != 0 && nv0 == 0 {
                    update(v0, &mut lo0, &mut hi0)?;
                }
                if np1 == 0 && p1 != 0 && nv1 == 0 {
                    update(v1, &mut lo1, &mut hi1)?;
                }
                if np2 == 0 && p2 != 0 && nv2 == 0 {
                    update(v2, &mut lo2, &mut hi2)?;
                }
                if np3 == 0 && p3 != 0 && nv3 == 0 {
                    update(v3, &mut lo3, &mut hi3)?;
                }
            }
            for ((&p, &np), (&v, &nv)) in pvr.iter().zip(pnr.iter()).zip(vvr.iter().zip(vnr.iter()))
            {
                if np == 0 && p != 0 && nv == 0 {
                    update(v, &mut lo0, &mut hi0)?;
                }
            }
        }
    }

    if !any {
        return Ok(None);
    }
    let mut lo = lo0;
    for cand in [lo1, lo2, lo3] {
        if cand < lo {
            lo = cand;
        }
    }
    let mut hi = hi0;
    for cand in [hi1, hi2, hi3] {
        if cand > hi {
            hi = cand;
        }
    }
    // Preserve exact first-seen `-0.0` vs `+0.0` bit pattern whenever an extremum equals zero.
    if lo == 0.0 || hi == 0.0 {
        let first_zero = match pred {
            None => vv.iter().zip(vn.iter()).find_map(|(&v, &n)| {
                (n == 0 && f64::from_bits(v) == 0.0).then_some(f64::from_bits(v))
            }),
            Some((pv, pn)) => pv
                .iter()
                .zip(pn.iter())
                .zip(vv.iter().zip(vn.iter()))
                .find_map(|((&p, &np), (&v, &nv))| {
                    (np == 0 && p != 0 && nv == 0 && f64::from_bits(v) == 0.0)
                        .then_some(f64::from_bits(v))
                }),
        };
        if let Some(z) = first_zero {
            if lo == 0.0 {
                lo = z;
            }
            if hi == 0.0 {
                hi = z;
            }
        }
    }
    Ok(Some((lo, hi)))
}

fn replay_agg_from_batch(
    program: &Program,
    state: &mut ProgramState,
    agg_pc: usize,
    pred: Option<(&[u64], &[u8])>,
    val_slot: Option<(usize, ColumnType)>,
    batch: &Batch,
    start_row: usize,
) -> Result<()> {
    let rows = batch.rows();
    for row in start_row..rows {
        if let Some((pv, pn)) = pred {
            let pass = pn.get(row).copied() == Some(0) && pv.get(row).copied() != Some(0);
            if !pass {
                continue;
            }
        }
        let cell = val_slot.map(|(slot, _)| batch.read_cell(slot, row));
        step_agg_cell(program, state, agg_pc, cell)?;
    }
    Ok(())
}

struct FoldExprAggCtx<'a> {
    eval_stage: &'a CompiledStage,
    batch: &'a Batch,
    pred_out_idx: Option<usize>,
    steps: &'a [(usize, Option<usize>)],
    dialect: Dialect,
    stats: &'a TierStats,
}

/// Folds `ExprAgg` steps directly over `batch`'s contiguous slots using 4-wide SIMD aggregators
/// (`COUNT(*)`, `COUNT(col)`, `SUM(i64)`, `MIN`, `MAX`) and ascending exact KBN `SUM(f64)`.
fn fold_expr_agg_simd(
    program: &Program,
    state: &mut ProgramState,
    ctx: &FoldExprAggCtx<'_>,
) -> Result<()> {
    let eval_stage = ctx.eval_stage;
    let batch = ctx.batch;
    let pred_out_idx = ctx.pred_out_idx;
    let steps = ctx.steps;
    let dialect = ctx.dialect;
    let stats = ctx.stats;
    let exact_sums = program.connection.real_sums() == RealSums::Exact;
    let pred = match pred_out_idx {
        Some(idx) => {
            let slot = *eval_stage
                .out_slots
                .get(idx)
                .ok_or_else(|| internal("predicate out slot missing"))?;
            Some(
                batch
                    .slot_slices(slot)
                    .ok_or_else(|| internal("predicate batch slot out of range"))?,
            )
        }
        None => None,
    };
    let rows = batch.rows();
    let mut used_simd_agg = false;

    for &(agg_pc, arg_out_idx) in steps {
        let Some((Insn::AggStep { data }, _)) = program.insns.get(agg_pc) else {
            return Err(internal("expr agg pc is not AggStep"));
        };
        let AccumulatorFunc::Agg(agg_func) = &data.func else {
            return Err(internal("expr agg is not builtin"));
        };
        let acc_reg = data.acc_reg;
        let val_slot = match arg_out_idx {
            Some(idx) => {
                let slot = *eval_stage
                    .out_slots
                    .get(idx)
                    .ok_or_else(|| internal("agg arg out slot missing"))?;
                let ty = eval_stage
                    .plan
                    .slot_type(slot)
                    .ok_or_else(|| internal("agg arg slot type missing"))?;
                Some((slot, ty))
            }
            None => None,
        };

        match agg_func {
            AggFunc::Count0 => {
                used_simd_agg = true;
                let delta = i64::try_from(simd_count_pred(rows, pred))
                    .map_err(|_| LimboError::IntegerOverflow)?;
                if delta > 0 {
                    let payload = ensure_agg_payload(state, acc_reg, &AggFunc::Count0, exact_sums)?;
                    let Some(Value::Numeric(Numeric::Integer(cur))) = payload.first_mut() else {
                        return Err(internal("Count0 payload is not integer"));
                    };
                    *cur = cur.checked_add(delta).ok_or(LimboError::IntegerOverflow)?;
                }
            }
            AggFunc::Count => {
                let Some((slot, ty)) = val_slot else {
                    replay_agg_from_batch(program, state, agg_pc, pred, None, batch, 0)?;
                    continue;
                };
                used_simd_agg = true;
                let (vv, vn) = batch
                    .slot_slices(slot)
                    .ok_or_else(|| internal("agg value slot out of range"))?;
                let delta = i64::try_from(simd_count_col(pred, vv, vn, ty, dialect))
                    .map_err(|_| LimboError::IntegerOverflow)?;
                if delta > 0 {
                    let payload = ensure_agg_payload(state, acc_reg, &AggFunc::Count, exact_sums)?;
                    let Some(Value::Numeric(Numeric::Integer(cur))) = payload.first_mut() else {
                        return Err(internal("Count payload is not integer"));
                    };
                    *cur = cur.checked_add(delta).ok_or(LimboError::IntegerOverflow)?;
                }
            }
            AggFunc::Sum | AggFunc::Total => {
                if exact_sums {
                    replay_agg_from_batch(program, state, agg_pc, pred, val_slot, batch, 0)?;
                    continue;
                }
                let Some((slot, ty)) = val_slot else {
                    replay_agg_from_batch(program, state, agg_pc, pred, None, batch, 0)?;
                    continue;
                };
                let (vv, vn) = batch
                    .slot_slices(slot)
                    .ok_or_else(|| internal("sum value slot out of range"))?;
                match ty {
                    ColumnType::Int => {
                        let existing = match state.registers.get(acc_reg) {
                            Some(Register::Value(Value::Null)) => Some(0i64),
                            Some(Register::Aggregate(AggContext::Builtin(payload))) => {
                                match payload.as_slice() {
                                    [acc, _, approx, ovrfl, count]
                                        if matches!(
                                            approx,
                                            Value::Numeric(Numeric::Integer(0))
                                        ) && matches!(
                                            ovrfl,
                                            Value::Numeric(Numeric::Integer(0))
                                        ) && matches!(
                                            count,
                                            Value::Numeric(Numeric::Integer(_))
                                        ) =>
                                    {
                                        match acc {
                                            Value::Null => Some(0i64),
                                            Value::Numeric(Numeric::Integer(i)) => Some(*i),
                                            _ => None,
                                        }
                                    }
                                    _ => None,
                                }
                            }
                            _ => None,
                        };
                        let Some(existing_sum) = existing else {
                            replay_agg_from_batch(
                                program, state, agg_pc, pred, val_slot, batch, 0,
                            )?;
                            continue;
                        };
                        used_simd_agg = true;
                        let (batch_sum, batch_abs, batch_cnt) = simd_sum_i64(pred, vv, vn);
                        if batch_cnt == 0 {
                            continue;
                        }
                        const I64_BOUND: u64 = 1u64 << 63;
                        if existing_sum.unsigned_abs().saturating_add(batch_abs) >= I64_BOUND {
                            replay_agg_from_batch(
                                program, state, agg_pc, pred, val_slot, batch, 0,
                            )?;
                            continue;
                        }
                        let delta_cnt =
                            i64::try_from(batch_cnt).map_err(|_| LimboError::IntegerOverflow)?;
                        let payload = ensure_agg_payload(state, acc_reg, agg_func, false)?;
                        let [acc, _, _, _, count_val] = payload.as_mut_slice() else {
                            return Err(internal("Sum payload shape mismatch"));
                        };
                        let Value::Numeric(Numeric::Integer(cur_cnt)) = count_val else {
                            return Err(internal("Sum count is not integer"));
                        };
                        *cur_cnt = cur_cnt
                            .checked_add(delta_cnt)
                            .ok_or(LimboError::IntegerOverflow)?;
                        *acc = Value::from_i64(existing_sum.wrapping_add(batch_sum));
                    }
                    ColumnType::Real => {
                        let seed = match state.registers.get(acc_reg) {
                            Some(Register::Value(Value::Null)) => Some((0.0f64, 0.0f64)),
                            Some(Register::Aggregate(AggContext::Builtin(payload))) => {
                                match payload.as_slice() {
                                    [acc, r_err, approx, ovrfl, count]
                                        if matches!(ovrfl, Value::Numeric(Numeric::Integer(0)))
                                            && matches!(
                                                count,
                                                Value::Numeric(Numeric::Integer(_))
                                            ) =>
                                    {
                                        match (acc, approx) {
                                            (Value::Null, Value::Numeric(Numeric::Integer(0))) => {
                                                Some((0.0f64, 0.0f64))
                                            }
                                            (
                                                Value::Numeric(Numeric::Float(f)),
                                                Value::Numeric(Numeric::Integer(1)),
                                            ) if f64::from(*f).is_finite() => {
                                                Some((f64::from(*f), r_err.to_float_or_zero()))
                                            }
                                            _ => None,
                                        }
                                    }
                                    _ => None,
                                }
                            }
                            _ => None,
                        };
                        let Some((mut sum, mut r_err)) = seed else {
                            replay_agg_from_batch(
                                program, state, agg_pc, pred, val_slot, batch, 0,
                            )?;
                            continue;
                        };
                        used_simd_agg = true;
                        let mut added = 0u64;
                        let mut bail_at: Option<usize> = None;
                        for row in 0..rows {
                            if let Some((pv, pn)) = pred {
                                if pn.get(row).copied() != Some(0)
                                    || pv.get(row).copied() == Some(0)
                                {
                                    continue;
                                }
                            }
                            if vn.get(row).copied() != Some(0) {
                                continue;
                            }
                            let x = f64::from_bits(vv.get(row).copied().unwrap_or(0));
                            if x.is_nan() {
                                if dialect == Dialect::Postgres {
                                    bail_at = Some(row);
                                    break;
                                }
                                continue;
                            }
                            if !x.is_finite() {
                                bail_at = Some(row);
                                break;
                            }
                            let t = sum + x;
                            if !t.is_finite() {
                                bail_at = Some(row);
                                break;
                            }
                            r_err += if sum.abs() > x.abs() {
                                (sum - t) + x
                            } else {
                                (x - t) + sum
                            };
                            sum = t;
                            added = added.wrapping_add(1);
                        }
                        if added > 0 {
                            let delta_cnt =
                                i64::try_from(added).map_err(|_| LimboError::IntegerOverflow)?;
                            let payload = ensure_agg_payload(state, acc_reg, agg_func, false)?;
                            let [acc, r_err_val, approx_val, ovrfl_val, count_val] =
                                payload.as_mut_slice()
                            else {
                                return Err(internal("Real Sum payload shape mismatch"));
                            };
                            let Value::Numeric(Numeric::Integer(cur_cnt)) = count_val else {
                                return Err(internal("Real Sum count is not integer"));
                            };
                            *cur_cnt = cur_cnt
                                .checked_add(delta_cnt)
                                .ok_or(LimboError::IntegerOverflow)?;
                            *acc = Value::from_f64(sum);
                            *r_err_val = Value::from_f64(r_err);
                            *approx_val = Value::from_i64(1);
                            *ovrfl_val = Value::from_i64(0);
                        }
                        if let Some(start_row) = bail_at {
                            replay_agg_from_batch(
                                program, state, agg_pc, pred, val_slot, batch, start_row,
                            )?;
                        }
                    }
                }
            }
            AggFunc::Min | AggFunc::Max => {
                let is_min = matches!(agg_func, AggFunc::Min);
                let Some((slot, ty)) = val_slot else {
                    replay_agg_from_batch(program, state, agg_pc, pred, None, batch, 0)?;
                    continue;
                };
                let (vv, vn) = batch
                    .slot_slices(slot)
                    .ok_or_else(|| internal("minmax value slot out of range"))?;
                match ty {
                    ColumnType::Int => {
                        let compat = match state.registers.get(acc_reg) {
                            Some(Register::Value(Value::Null)) => true,
                            Some(Register::Aggregate(AggContext::Builtin(payload))) => matches!(
                                payload.first(),
                                Some(Value::Null | Value::Numeric(Numeric::Integer(_)))
                            ),
                            _ => false,
                        };
                        if !compat {
                            replay_agg_from_batch(
                                program, state, agg_pc, pred, val_slot, batch, 0,
                            )?;
                            continue;
                        }
                        used_simd_agg = true;
                        let Some((lo, hi)) = simd_minmax_i64(pred, vv, vn) else {
                            continue;
                        };
                        let chosen = if is_min { lo } else { hi };
                        let payload = ensure_agg_payload(state, acc_reg, agg_func, exact_sums)?;
                        let Some(slot_val) = payload.first_mut() else {
                            return Err(internal("Min/Max payload empty"));
                        };
                        match slot_val {
                            Value::Null => *slot_val = Value::from_i64(chosen),
                            Value::Numeric(Numeric::Integer(cur)) => {
                                if (is_min && chosen < *cur) || (!is_min && chosen > *cur) {
                                    *cur = chosen;
                                }
                            }
                            _ => return Err(internal("Min/Max payload type mismatch")),
                        }
                    }
                    ColumnType::Real => {
                        let compat = match state.registers.get(acc_reg) {
                            Some(Register::Value(Value::Null)) => true,
                            Some(Register::Aggregate(AggContext::Builtin(payload))) => matches!(
                                payload.first(),
                                Some(Value::Null | Value::Numeric(Numeric::Float(_)))
                            ),
                            _ => false,
                        };
                        if !compat {
                            replay_agg_from_batch(
                                program, state, agg_pc, pred, val_slot, batch, 0,
                            )?;
                            continue;
                        }
                        used_simd_agg = true;
                        let Ok(minmax) = simd_minmax_f64(pred, vv, vn, dialect) else {
                            replay_agg_from_batch(
                                program, state, agg_pc, pred, val_slot, batch, 0,
                            )?;
                            continue;
                        };
                        let Some((lo, hi)) = minmax else {
                            continue;
                        };
                        let chosen = if is_min { lo } else { hi };
                        let payload = ensure_agg_payload(state, acc_reg, agg_func, exact_sums)?;
                        let Some(slot_val) = payload.first_mut() else {
                            return Err(internal("Real Min/Max payload empty"));
                        };
                        match slot_val {
                            Value::Null => *slot_val = Value::from_f64(chosen),
                            Value::Numeric(Numeric::Float(cur)) => {
                                let cur_f = f64::from(*cur);
                                if (is_min && chosen < cur_f) || (!is_min && chosen > cur_f) {
                                    *slot_val = Value::from_f64(chosen);
                                }
                            }
                            _ => return Err(internal("Real Min/Max payload type mismatch")),
                        }
                    }
                }
            }
            _ => {
                replay_agg_from_batch(program, state, agg_pc, pred, val_slot, batch, 0)?;
            }
        }
    }

    if used_simd_agg {
        TierStats::bump(&stats.fused_leaf_simd_agg_execs);
    }
    Ok(())
}

struct LeafBatchWindow<'a> {
    columns: &'a [usize],
    leaf_batch: &'a LeafBatch,
    cell: usize,
    rows: usize,
}

/// Executes a decoded `LeafBatch` range via `copy_patch` (4-wide NEON Tier 1 or portable 4-wide
/// SIMD Tier 0) and 4-wide SIMD batch aggregators over L2-derived chunks with zero steady-state
/// heap allocations. Returns `Ok(Some(ran))` if at least one row ran, or `Ok(None)` to let the
/// scalar `Step` fallback or row-at-a-time VDBE run cleanly.
fn try_run_copy_patch_batch(
    program: &Program,
    state: &mut ProgramState,
    cache: &mut FusedLeafCache,
    fused: &FusedLoop,
    pager: &Arc<Pager>,
    window: &LeafBatchWindow<'_>,
) -> Result<Option<usize>> {
    let columns = window.columns;
    let leaf_batch = window.leaf_batch;
    let cell = window.cell;
    let rows = window.rows;
    if program.is_subprogram || fused.group.is_some() {
        return Ok(None);
    }

    // Lazily lower the loop once per prepared statement and size reusable batches from
    // `MachineProfile::l2_bytes` bounded by `statement_memory_budget()` and the B-tree page limit.
    if cache.jit.is_none() {
        let Some(rewind_pc) = fused.head.checked_sub(1) else {
            cache.jit = Some(FusedJitState::Ineligible);
            return Ok(None);
        };
        let Some(loop_plan) = analyze_fused_leaf_loop(program, rewind_pc) else {
            cache.jit = Some(FusedJitState::Ineligible);
            return Ok(None);
        };
        if loop_plan.cursor_id != fused.cursor_id
            || loop_plan.next_pc != fused.next_pc
            || matches!(loop_plan.kind, LoopKind::Project { .. })
        {
            cache.jit = Some(FusedJitState::Ineligible);
            return Ok(None);
        }
        let Some(eval_col_slots) = resolve_stage_col_slots(&loop_plan.eval_stage, columns) else {
            cache.jit = Some(FusedJitState::Ineligible);
            return Ok(None);
        };
        let filter_col_slots = match &loop_plan.filter_stage {
            Some(stage) => match resolve_stage_col_slots(stage, columns) {
                Some(s) => s,
                None => {
                    cache.jit = Some(FusedJitState::Ineligible);
                    return Ok(None);
                }
            },
            None => Vec::new(),
        };
        let max_slots = loop_plan
            .filter_stage
            .as_ref()
            .map_or(0, |s| s.plan.slots())
            .max(loop_plan.eval_stage.plan.slots());
        let l2_rows = Executor::l2_batch_rows(max_slots, pager.statement_memory_budget());
        if l2_rows == 0 {
            return Ok(None);
        }
        let page_bytes = usize::try_from(pager.get_page_size_unchecked().get()).unwrap_or(4096);
        let max_leaf_cells = page_bytes
            .checked_div(std::mem::size_of::<u16>())
            .unwrap_or(rows)
            .max(rows);
        let init_rows = l2_rows.min(max_leaf_cells).max(1);
        let filter_batch = match &loop_plan.filter_stage {
            Some(stage) => Some(
                Batch::new(&stage.plan, init_rows)
                    .map_err(|e| internal(&format!("filter batch alloc: {e:?}")))?,
            ),
            None => None,
        };
        let eval_batch = Batch::new(&loop_plan.eval_stage.plan, init_rows)
            .map_err(|e| internal(&format!("eval batch alloc: {e:?}")))?;
        let mut passed_rows = Vec::new();
        if filter_batch.is_some() {
            passed_rows
                .try_reserve_exact(init_rows)
                .map_err(super::alloc_error)?;
        }
        cache
            .regs
            .try_reserve_exact(max_slots)
            .map_err(super::alloc_error)?;
        cache.jit = Some(FusedJitState::Eligible(Box::new(FusedJitPlan {
            loop_plan,
            filter_col_slots,
            eval_col_slots,
            filter_batch,
            eval_batch,
            filter_interp_ns: 0,
            filter_kernel: None,
            filter_batches_run: 0,
            eval_interp_ns: 0,
            eval_kernel: None,
            eval_batches_run: 0,
            chunks_run: 0,
            passed_rows,
        })));
    }

    let Some(FusedJitState::Eligible(plan)) = cache.jit.as_mut() else {
        return Ok(None);
    };

    let max_slots = plan
        .loop_plan
        .filter_stage
        .as_ref()
        .map_or(0, |s| s.plan.slots())
        .max(plan.loop_plan.eval_stage.plan.slots());
    let l2_rows = Executor::l2_batch_rows(max_slots, pager.statement_memory_budget());
    if l2_rows == 0 {
        return Ok(None);
    }

    let executor = program.connection.db.jit_executor();
    let stats = executor.stats();
    let dialect = plan.loop_plan.dialect;
    let needs_rowid = plan.loop_plan.filter_stage.as_ref().is_some_and(|s| {
        s.inputs
            .iter()
            .any(|(src, _)| matches!(src, InputSource::RowId))
    }) || plan
        .loop_plan
        .eval_stage
        .inputs
        .iter()
        .any(|(src, _)| matches!(src, InputSource::RowId));

    let mut offset = 0usize;
    while offset < rows {
        if check_cancelled(program, state, pager) {
            break;
        }
        let chunk_rows = rows.saturating_sub(offset).min(l2_rows);
        let start_cell = cell
            .checked_add(offset)
            .ok_or_else(|| internal("chunk cell overflow"))?;
        let track_realloc = plan.chunks_run > 0;

        let leaf_guard = if needs_rowid {
            match state.cursors.get(fused.cursor_id) {
                Some(Some(crate::types::Cursor::BTree(cursor, ..))) => {
                    cursor.table_leaf_under_cursor()
                }
                _ => None,
            }
        } else {
            None
        };

        if let (Some(filter_stage), Some(filter_batch)) = (
            plan.loop_plan.filter_stage.as_ref(),
            plan.filter_batch.as_mut(),
        ) {
            let packed = pack_stage_inputs(
                &PackInputCtx {
                    stage: filter_stage,
                    col_slots: &plan.filter_col_slots,
                    leaf_batch,
                    leaf_for_rowid: leaf_guard.as_ref(),
                    registers: &state.registers,
                    parameters: &state.parameters,
                    track_realloc,
                    stats,
                },
                RowSelection::Contiguous {
                    start_cell,
                    len: chunk_rows,
                },
                filter_batch,
            )?;
            if !packed {
                break;
            }
            let mut session = ScanSession::with_carry(
                &executor,
                &filter_stage.plan,
                dialect,
                plan.filter_interp_ns,
                plan.filter_kernel,
                true,
            );
            session.set_batches_run(plan.filter_batches_run);
            let outcome = session
                .step_batch_in_place(filter_batch)
                .map_err(|e| kernel_error_to_limbo(e, dialect))?;
            plan.filter_interp_ns = session.cumulative_interp_ns();
            plan.filter_kernel = session.compiled_kernel();
            plan.filter_batches_run = session.batches_run();
            TierStats::bump(&stats.fused_leaf_copy_patch_execs);

            plan.passed_rows.clear();
            let pred_slot = *filter_stage
                .out_slots
                .first()
                .ok_or_else(|| internal("filter stage missing predicate slot"))?;
            match outcome {
                InPlaceOutcome::Ran => {
                    let (pv, pn) = filter_batch
                        .slot_slices(pred_slot)
                        .ok_or_else(|| internal("filter pred slot out of range"))?;
                    for (r, (&v, &n)) in pv.iter().zip(pn.iter()).enumerate() {
                        if n == 0 && v != 0 {
                            plan.passed_rows.push(r);
                        }
                    }
                }
                InPlaceOutcome::NeedScalar => {
                    for r in 0..chunk_rows {
                        copy_patch::eval_tier0_ops_row(
                            &filter_stage.plan,
                            filter_batch,
                            r,
                            dialect,
                            &mut cache.regs,
                        )
                        .map_err(|e| kernel_error_to_limbo(e, dialect))?;
                        let cell_val = cache.regs.get(pred_slot).copied().unwrap_or(Cell::Null);
                        if copy_patch::truthy(cell_val) {
                            plan.passed_rows.push(r);
                        }
                    }
                }
            }

            if plan.passed_rows.is_empty() {
                offset = offset.saturating_add(chunk_rows);
                plan.chunks_run = plan.chunks_run.saturating_add(1);
                continue;
            }

            let eval_packed = pack_stage_inputs(
                &PackInputCtx {
                    stage: &plan.loop_plan.eval_stage,
                    col_slots: &plan.eval_col_slots,
                    leaf_batch,
                    leaf_for_rowid: leaf_guard.as_ref(),
                    registers: &state.registers,
                    parameters: &state.parameters,
                    track_realloc,
                    stats,
                },
                RowSelection::Indexed {
                    base_cell: start_cell,
                    rows: &plan.passed_rows,
                },
                &mut plan.eval_batch,
            )?;
            drop(leaf_guard);
            if !eval_packed {
                break;
            }

            let LoopKind::ExprAgg { steps, .. } = &plan.loop_plan.kind else {
                return Ok(None);
            };
            if plan.loop_plan.eval_stage.plan.ops_len() > 0 {
                let mut session = ScanSession::with_carry(
                    &executor,
                    &plan.loop_plan.eval_stage.plan,
                    dialect,
                    plan.eval_interp_ns,
                    plan.eval_kernel,
                    true,
                );
                session.set_batches_run(plan.eval_batches_run);
                let outcome = session
                    .step_batch_in_place(&mut plan.eval_batch)
                    .map_err(|e| kernel_error_to_limbo(e, dialect))?;
                plan.eval_interp_ns = session.cumulative_interp_ns();
                plan.eval_kernel = session.compiled_kernel();
                plan.eval_batches_run = session.batches_run();
                TierStats::bump(&stats.fused_leaf_copy_patch_execs);
                match outcome {
                    InPlaceOutcome::Ran => {
                        fold_expr_agg_simd(
                            program,
                            state,
                            &FoldExprAggCtx {
                                eval_stage: &plan.loop_plan.eval_stage,
                                batch: &plan.eval_batch,
                                pred_out_idx: None,
                                steps,
                                dialect,
                                stats,
                            },
                        )?;
                    }
                    InPlaceOutcome::NeedScalar => {
                        let passed_len = plan.passed_rows.len();
                        for r in 0..passed_len {
                            copy_patch::eval_tier0_ops_row(
                                &plan.loop_plan.eval_stage.plan,
                                &plan.eval_batch,
                                r,
                                dialect,
                                &mut cache.regs,
                            )
                            .map_err(|e| kernel_error_to_limbo(e, dialect))?;
                            for &(agg_pc, arg_out_idx) in steps {
                                let cell_val = match arg_out_idx {
                                    Some(idx) => {
                                        let slot = *plan
                                            .loop_plan
                                            .eval_stage
                                            .out_slots
                                            .get(idx)
                                            .ok_or_else(|| internal("agg out slot missing"))?;
                                        Some(cache.regs.get(slot).copied().unwrap_or(Cell::Null))
                                    }
                                    None => None,
                                };
                                step_agg_cell(program, state, agg_pc, cell_val)?;
                            }
                        }
                    }
                }
            } else {
                fold_expr_agg_simd(
                    program,
                    state,
                    &FoldExprAggCtx {
                        eval_stage: &plan.loop_plan.eval_stage,
                        batch: &plan.eval_batch,
                        pred_out_idx: None,
                        steps,
                        dialect,
                        stats,
                    },
                )?;
            }
        } else {
            let eval_packed = pack_stage_inputs(
                &PackInputCtx {
                    stage: &plan.loop_plan.eval_stage,
                    col_slots: &plan.eval_col_slots,
                    leaf_batch,
                    leaf_for_rowid: leaf_guard.as_ref(),
                    registers: &state.registers,
                    parameters: &state.parameters,
                    track_realloc,
                    stats,
                },
                RowSelection::Contiguous {
                    start_cell,
                    len: chunk_rows,
                },
                &mut plan.eval_batch,
            )?;
            drop(leaf_guard);
            if !eval_packed {
                break;
            }

            match &plan.loop_plan.kind {
                LoopKind::FusedAgg { targets } => {
                    let agg_where = plan
                        .loop_plan
                        .eval_stage
                        .plan
                        .agg()
                        .ok_or_else(|| internal("FusedAgg plan missing AggWhere"))?;
                    if let Some(carried_sum) = fused_int_carried_sum(program, state, targets) {
                        let mut session = ScanSession::with_carry(
                            &executor,
                            &plan.loop_plan.eval_stage.plan,
                            dialect,
                            plan.eval_interp_ns,
                            plan.eval_kernel,
                            true,
                        );
                        session.set_batches_run(plan.eval_batches_run);
                        session.set_carried_int_sum(carried_sum);
                        let outcome = session
                            .step_batch_in_place(&mut plan.eval_batch)
                            .map_err(|e| kernel_error_to_limbo(e, dialect))?;
                        plan.eval_interp_ns = session.cumulative_interp_ns();
                        plan.eval_kernel = session.compiled_kernel();
                        plan.eval_batches_run = session.batches_run();
                        TierStats::bump(&stats.fused_leaf_copy_patch_execs);
                        match outcome {
                            InPlaceOutcome::Ran => {
                                merge_fused_int_agg(program, state, targets, session.agg_state())?;
                                TierStats::bump(&stats.fused_leaf_simd_agg_execs);
                            }
                            InPlaceOutcome::NeedScalar => {
                                for r in 0..chunk_rows {
                                    copy_patch::eval_tier0_ops_row(
                                        &plan.loop_plan.eval_stage.plan,
                                        &plan.eval_batch,
                                        r,
                                        dialect,
                                        &mut cache.regs,
                                    )
                                    .map_err(|e| kernel_error_to_limbo(e, dialect))?;
                                    let pred_cell = cache
                                        .regs
                                        .get(usize::from(agg_where.pred))
                                        .copied()
                                        .unwrap_or(Cell::Null);
                                    if !copy_patch::truthy(pred_cell) {
                                        continue;
                                    }
                                    let val_cell = cache
                                        .regs
                                        .get(usize::from(agg_where.val))
                                        .copied()
                                        .unwrap_or(Cell::Null);
                                    for target in targets {
                                        match target.kind {
                                            AggTargetKind::CountStar => {
                                                step_agg_cell(program, state, target.agg_pc, None)?;
                                            }
                                            AggTargetKind::CountInvariant(inv_reg) => {
                                                let is_null =
                                                    state.registers.get(inv_reg).is_none_or(|r| {
                                                        matches!(r.get_value(), Value::Null)
                                                    });
                                                let arg =
                                                    if is_null { Cell::Null } else { Cell::Int(1) };
                                                step_agg_cell(
                                                    program,
                                                    state,
                                                    target.agg_pc,
                                                    Some(arg),
                                                )?;
                                            }
                                            _ => {
                                                step_agg_cell(
                                                    program,
                                                    state,
                                                    target.agg_pc,
                                                    Some(val_cell),
                                                )?;
                                            }
                                        }
                                    }
                                }
                            }
                        }
                    } else {
                        for r in 0..chunk_rows {
                            copy_patch::eval_tier0_ops_row(
                                &plan.loop_plan.eval_stage.plan,
                                &plan.eval_batch,
                                r,
                                dialect,
                                &mut cache.regs,
                            )
                            .map_err(|e| kernel_error_to_limbo(e, dialect))?;
                            let pred_cell = cache
                                .regs
                                .get(usize::from(agg_where.pred))
                                .copied()
                                .unwrap_or(Cell::Null);
                            if !copy_patch::truthy(pred_cell) {
                                continue;
                            }
                            let val_cell = cache
                                .regs
                                .get(usize::from(agg_where.val))
                                .copied()
                                .unwrap_or(Cell::Null);
                            for target in targets {
                                match target.kind {
                                    AggTargetKind::CountStar => {
                                        step_agg_cell(program, state, target.agg_pc, None)?;
                                    }
                                    AggTargetKind::CountInvariant(inv_reg) => {
                                        let is_null = state
                                            .registers
                                            .get(inv_reg)
                                            .is_none_or(|r| matches!(r.get_value(), Value::Null));
                                        let arg = if is_null { Cell::Null } else { Cell::Int(1) };
                                        step_agg_cell(program, state, target.agg_pc, Some(arg))?;
                                    }
                                    _ => {
                                        step_agg_cell(
                                            program,
                                            state,
                                            target.agg_pc,
                                            Some(val_cell),
                                        )?;
                                    }
                                }
                            }
                        }
                    }
                }
                LoopKind::ExprAgg {
                    pred_out_idx,
                    steps,
                } => {
                    if plan.loop_plan.eval_stage.plan.ops_len() > 0 {
                        let mut session = ScanSession::with_carry(
                            &executor,
                            &plan.loop_plan.eval_stage.plan,
                            dialect,
                            plan.eval_interp_ns,
                            plan.eval_kernel,
                            true,
                        );
                        session.set_batches_run(plan.eval_batches_run);
                        let outcome = session
                            .step_batch_in_place(&mut plan.eval_batch)
                            .map_err(|e| kernel_error_to_limbo(e, dialect))?;
                        plan.eval_interp_ns = session.cumulative_interp_ns();
                        plan.eval_kernel = session.compiled_kernel();
                        plan.eval_batches_run = session.batches_run();
                        TierStats::bump(&stats.fused_leaf_copy_patch_execs);
                        match outcome {
                            InPlaceOutcome::Ran => {
                                fold_expr_agg_simd(
                                    program,
                                    state,
                                    &FoldExprAggCtx {
                                        eval_stage: &plan.loop_plan.eval_stage,
                                        batch: &plan.eval_batch,
                                        pred_out_idx: *pred_out_idx,
                                        steps,
                                        dialect,
                                        stats,
                                    },
                                )?;
                            }
                            InPlaceOutcome::NeedScalar => {
                                for r in 0..chunk_rows {
                                    copy_patch::eval_tier0_ops_row(
                                        &plan.loop_plan.eval_stage.plan,
                                        &plan.eval_batch,
                                        r,
                                        dialect,
                                        &mut cache.regs,
                                    )
                                    .map_err(|e| kernel_error_to_limbo(e, dialect))?;
                                    if let Some(pidx) = pred_out_idx {
                                        let pslot = *plan
                                            .loop_plan
                                            .eval_stage
                                            .out_slots
                                            .get(*pidx)
                                            .ok_or_else(|| internal("pred out slot missing"))?;
                                        let pcell =
                                            cache.regs.get(pslot).copied().unwrap_or(Cell::Null);
                                        if !copy_patch::truthy(pcell) {
                                            continue;
                                        }
                                    }
                                    for &(agg_pc, arg_out_idx) in steps {
                                        let cell_val = match arg_out_idx {
                                            Some(idx) => {
                                                let slot = *plan
                                                    .loop_plan
                                                    .eval_stage
                                                    .out_slots
                                                    .get(idx)
                                                    .ok_or_else(|| {
                                                        internal("agg out slot missing")
                                                    })?;
                                                Some(
                                                    cache
                                                        .regs
                                                        .get(slot)
                                                        .copied()
                                                        .unwrap_or(Cell::Null),
                                                )
                                            }
                                            None => None,
                                        };
                                        step_agg_cell(program, state, agg_pc, cell_val)?;
                                    }
                                }
                            }
                        }
                    } else {
                        fold_expr_agg_simd(
                            program,
                            state,
                            &FoldExprAggCtx {
                                eval_stage: &plan.loop_plan.eval_stage,
                                batch: &plan.eval_batch,
                                pred_out_idx: *pred_out_idx,
                                steps,
                                dialect,
                                stats,
                            },
                        )?;
                    }
                }
                LoopKind::Project { .. } => return Ok(None),
            }
        }

        offset = offset.saturating_add(chunk_rows);
        plan.chunks_run = plan.chunks_run.saturating_add(1);
    }

    if offset == 0 {
        return Ok(None);
    }

    let last = offset
        .checked_sub(1)
        .ok_or_else(|| internal("empty copy_patch run"))?;
    let last_cell = cell
        .checked_add(last)
        .ok_or_else(|| internal("last cell overflow"))?;
    let moved = match state.cursors.get_mut(fused.cursor_id) {
        Some(Some(crate::types::Cursor::BTree(cursor, ..))) => {
            cursor.advance_within_leaf_to(last_cell)
        }
        _ => false,
    };
    if !moved {
        return Err(internal("the cursor can't move to the run's last row"));
    }

    TierStats::bump(&stats.fused_leaf_batches);
    TierStats::add(
        &stats.fused_leaf_rows,
        u64::try_from(offset).unwrap_or(u64::MAX),
    );
    let batched_steps = u64::try_from(offset.saturating_mul(loop_insns(fused))).unwrap_or(u64::MAX);
    state.charge_batched_vm_steps(batched_steps);
    #[cfg(test)]
    super::tests::note_fused(offset);
    Ok(Some(offset))
}

fn run_batch(
    program: &Program,
    state: &mut ProgramState,
    batches: &mut LeafBatches,
    cache: &mut FusedLeafCache,
    fused: &FusedLoop,
    pager: &Arc<Pager>,
    until: Option<i64>,
) -> Result<usize> {
    if check_cancelled(program, state, pager) {
        return Ok(0);
    }
    let Some(plan) = program.leaf_batch_plan.as_deref() else {
        return Ok(0);
    };
    let Some(columns) = plan.columns(fused.cursor_id) else {
        return Ok(0);
    };
    let cursor = match state.cursors.get_mut(fused.cursor_id) {
        Some(Some(crate::types::Cursor::BTree(cursor, ..))) => cursor,
        _ => return Ok(0),
    };
    let Some(cell) = super::window(
        batches,
        plan,
        fused.cursor_id,
        super::ScanCursor::Pager(cursor),
        until,
    )?
    else {
        return Ok(0);
    };
    let batch = batches
        .by_cursor
        .get(fused.cursor_id)
        .ok_or_else(|| internal("no batch"))?;
    if cache.slots.len() != fused.vectors.len() {
        cache.slots.clear();
        cache
            .slots
            .try_reserve_exact(fused.vectors.len())
            .map_err(super::alloc_error)?;
        for vector in fused.vectors.iter() {
            cache.slots.push(
                columns
                    .binary_search(&vector.column)
                    .map_err(|_| internal("a column not in the batch"))?,
            );
        }
    }
    // The rows from the cursor's to the batch's end or the first row it left out.
    let end = batch.first.saturating_add(batch.rows);
    let mut rows = 0usize;
    'rows: for at in cell..end {
        for slot in &cache.slots {
            if !matches!(batch.slot(*slot, at), Some(Slot::Value(_) | Slot::PastEnd)) {
                break 'rows;
            }
        }
        rows = rows
            .checked_add(1)
            .ok_or_else(|| internal("too many rows"))?;
    }
    // Lane skip-5 (T-SKU.4): a skipping scan's run stops at its candidate run's last rowid. A
    // leaf's rowids ascend, so the rows up to `until` are a prefix: found by halving. A window
    // decoded for this run already ends there (lane skip-7, T-SKU.9); one decoded before it (the
    // same cursor's earlier walk in this run of the program, under other bounds) may not.
    if let Some(until) = until {
        let leaf = cursor
            .table_leaf_under_cursor()
            .ok_or_else(|| internal("no table leaf under a skipping cursor"))?;
        let (mut keep, mut over) = (0usize, rows);
        while keep < over {
            let mid = over
                .checked_sub(keep)
                .and_then(|span| keep.checked_add(span.checked_div(2)?))
                .ok_or_else(|| internal("a halving out of range"))?;
            let at = cell
                .checked_add(mid)
                .ok_or_else(|| internal("a row out of range"))?;
            if leaf.contents.cell_table_leaf_read_rowid(at)? <= until {
                keep = mid
                    .checked_add(1)
                    .ok_or_else(|| internal("a halving out of range"))?;
            } else {
                over = mid;
            }
        }
        rows = keep;
    }
    // Respect progress-handler cadence so callbacks fire at the same VDBE step granularity.
    let progress_ops = program.connection.progress_ops();
    if progress_ops > 0 {
        let max_rows = usize::try_from(progress_ops)
            .unwrap_or(usize::MAX)
            .checked_div(loop_insns(fused))
            .unwrap_or(0);
        if max_rows == 0 {
            return Ok(0);
        }
        rows = rows.min(max_rows);
    }
    // The cursor moves once the body has run, to the last row it ran: a refused row ends the
    // run short of the batch's end.
    let Some(last_row) = rows.checked_sub(1) else {
        return Ok(0);
    };
    let last_cell = cell
        .checked_add(last_row)
        .ok_or_else(|| internal("a row out of range"))?;
    if !cursor.can_advance_within_leaf_to(last_cell) {
        return Ok(0);
    }

    // Fast path: run decoded leaf columns directly through copy-and-patch + 4-wide SIMD kernels.
    if let Some(ran) = try_run_copy_patch_batch(
        program,
        state,
        cache,
        fused,
        pager,
        &LeafBatchWindow {
            columns,
            leaf_batch: batch,
            cell,
            rows,
        },
    )? {
        return Ok(ran);
    }
    // Expression-only loops have no scalar `Step` table: hand back to row-at-a-time VDBE cleanly.
    if fused.steps.is_empty() {
        return Ok(0);
    }

    let reader = Reader {
        fused,
        slots: &cache.slots,
        batch,
        cell,
    };
    // The selection of each body instruction, `words` bits a row, and one for the Next.
    let words = rows.div_ceil(64);
    let stride = fused
        .steps
        .len()
        .checked_add(1)
        .ok_or_else(|| internal("too many steps"))?;
    let reach_len = stride
        .checked_mul(words)
        .ok_or_else(|| internal("selection overflows"))?;
    cache.reach.clear();
    cache
        .reach
        .try_reserve(reach_len)
        .map_err(super::alloc_error)?;
    cache.reach.resize(reach_len, 0);
    let reach = cache.reach.as_mut_slice();
    for row in 0..rows {
        set(reach, 0, words, row)?;
    }
    cache.selected.clear();
    cache
        .selected
        .try_reserve(rows)
        .map_err(super::alloc_error)?;
    let selected = &mut cache.selected;
    // The rows the run covers: all of them, or those before the row a full group table refused.
    let mut ran = rows;
    for (index, step) in fused.steps.iter().enumerate() {
        selected.clear();
        let base = index
            .checked_mul(words)
            .ok_or_else(|| internal("selection overflows"))?;
        for (word, mut bits) in reach.iter().copied().skip(base).take(words).enumerate() {
            while bits != 0 {
                let row = word
                    .checked_mul(64)
                    .and_then(|first| first.checked_add(bits.trailing_zeros() as usize))
                    .ok_or_else(|| internal("a row out of range"))?;
                selected.push(row);
                // Clears the lowest set bit; `bits != 0` here, so it never wraps.
                bits &= bits.wrapping_sub(1);
            }
        }
        if selected.is_empty() {
            continue;
        }
        let next = index
            .checked_add(1)
            .ok_or_else(|| internal("too many steps"))?;
        match *step {
            Step::Fall => {
                for row in selected.iter() {
                    set(reach, next, words, *row)?;
                }
            }
            Step::Inner => {}
            Step::Refused => return Err(internal("a row reached the sorter's insert")),
            Step::Goto(target) => {
                let to = step_index(target, fused.head)?;
                for row in selected.iter() {
                    set(reach, to, words, *row)?;
                }
            }
            Step::Compare {
                lhs,
                rhs,
                target,
                flags,
                collation,
                op,
            } => {
                let to = step_index(target, fused.head)?;
                for row in selected.iter() {
                    let jumps = comparison_jumps(
                        program,
                        &*reader.value(lhs, *row, &state.registers)?,
                        &*reader.value(rhs, *row, &state.registers)?,
                        flags,
                        collation,
                        op,
                    )?;
                    set(reach, if jumps { to } else { next }, words, *row)?;
                }
            }
            Step::Null {
                operand,
                target,
                jump_if_null,
            } => {
                let to = step_index(target, fused.head)?;
                for row in selected.iter() {
                    let null =
                        matches!(*reader.value(operand, *row, &state.registers)?, Value::Null);
                    set(
                        reach,
                        if null == jump_if_null { to } else { next },
                        words,
                        *row,
                    )?;
                }
            }
            Step::Agg { pc, arg } => {
                for row in selected.iter() {
                    agg_row(program, state, &reader, pc, arg, *row)?;
                }
                for row in selected.iter() {
                    set(reach, next, words, *row)?;
                }
            }
            Step::Group => {
                let group = fused
                    .group
                    .as_ref()
                    .ok_or_else(|| internal("no group step"))?;
                let (stepped, refused) =
                    group_rows(program, state, pager, &reader, group, selected)?;
                // The rows it stepped went through the block and on to the Goto after it.
                let after = |pc: usize| {
                    pc.checked_add(1)
                        .ok_or_else(|| internal("address out of range"))
                        .and_then(|pc| step_index(pc, fused.head))
                };
                let first = after(group.find_pc)?;
                let goto = after(group.save_pc)?;
                for row in selected.iter().take(stepped) {
                    for index in first..=goto {
                        set(reach, index, words, *row)?;
                    }
                }
                #[cfg(test)]
                super::tests::note_cut(refused.is_some_and(|row| row > 0));
                if let Some(row) = refused {
                    ran = row;
                }
            }
        }
    }
    let Some(last) = ran.checked_sub(1) else {
        return Ok(0);
    };
    let last_cell = cell
        .checked_add(last)
        .ok_or_else(|| internal("a row out of range"))?;
    let moved = match state.cursors.get_mut(fused.cursor_id) {
        Some(Some(crate::types::Cursor::BTree(cursor, ..))) => {
            cursor.advance_within_leaf_to(last_cell)
        }
        _ => false,
    };
    if !moved {
        return Err(internal("the cursor can't move to the run's last row"));
    }
    let batched_steps = u64::try_from(ran.saturating_mul(loop_insns(fused))).unwrap_or(u64::MAX);
    state.charge_batched_vm_steps(batched_steps);
    #[cfg(test)]
    super::tests::note_fused(ran);
    // The last row leaves its columns in their registers, as row-at-a-time does.
    for (at, vector) in fused.vectors.iter().enumerate() {
        let index = step_index(vector.pc, fused.head)?;
        if get(reach, index, words, last)? {
            let read = reader
                .value(Operand::Vector(at), last, &state.registers)?
                .into_owned();
            if let Some(reg) = state.registers.get_mut(vector.reg) {
                *reg = Register::Value(read);
            }
        }
    }
    Ok(ran)
}

/// One row's step of the AggStep at `pc`: the fast path, else the opcode's own slow path.
fn agg_row(
    program: &Program,
    state: &mut ProgramState,
    reader: &Reader<'_>,
    pc: usize,
    arg: Operand,
    row: usize,
) -> Result<()> {
    let Some((Insn::AggStep { data }, _)) = program.insns.get(pc) else {
        return Err(internal("not an aggregate step"));
    };
    let number = match arg {
        Operand::Register(reg) => match state.registers.get(reg) {
            Some(Register::Value(Value::Numeric(number))) => Some(*number),
            _ => None,
        },
        Operand::Vector(_) => match &*reader.value(arg, row, &state.registers)? {
            Value::Numeric(number) => Some(*number),
            _ => None,
        },
    };
    let acc = state
        .registers
        .get_mut(data.acc_reg)
        .ok_or_else(|| internal("accumulator out of range"))?;
    if agg_step_fast(data, number, acc) {
        return Ok(());
    }
    if let Operand::Vector(_) = arg {
        let read = reader.value(arg, row, &state.registers)?.into_owned();
        let reg = state
            .registers
            .get_mut(data.col)
            .ok_or_else(|| internal("argument out of range"))?;
        *reg = Register::Value(read);
    }
    let pc = state.pc;
    let stepped = op_agg_step_slow(program, state, data)?;
    state.pc = pc;
    if !matches!(stepped, InsnFunctionStepResult::Step) {
        return Err(internal("an aggregate step waited on I/O"));
    }
    Ok(())
}

/// The group step over `selected`, in order: each row's group found (or made) by the opcode's
/// own GroupFind, its aggregates stepped, and its group saved back by GroupSave before a row of
/// another group and at the end; a row of the group just stepped skips the save and the find.
/// Returns how many of `selected` it stepped, and the row a full table refused, which the run
/// ends before.
fn group_rows(
    program: &Program,
    state: &mut ProgramState,
    pager: &Arc<Pager>,
    reader: &Reader<'_>,
    group: &GroupStep,
    selected: &[usize],
) -> Result<(usize, Option<usize>)> {
    let (Some((find, _)), Some((save, _))) = (
        program.insns.get(group.find_pc),
        program.insns.get(group.save_pc),
    ) else {
        return Err(internal("no group step"));
    };
    let found = group
        .find_pc
        .checked_add(1)
        .and_then(|pc| u32::try_from(pc).ok())
        .ok_or_else(|| internal("address out of range"))?;
    let pc = state.pc;
    let mut loaded: Option<usize> = None;
    let mut refused = None;
    let mut stepped = 0usize;
    for row in selected {
        let same = match loaded {
            Some(prev) => same_keys(reader, group, prev, *row, &state.registers)?,
            None => false,
        };
        #[cfg(test)]
        super::tests::note_same_group(same);
        if !same {
            if loaded.take().is_some() {
                group_op(op_group_save, program, state, pager, save, group.save_pc)?;
            }
            for (at, operand) in group.values.iter().enumerate() {
                if let Operand::Vector(_) = operand {
                    let read = reader.value(*operand, *row, &state.registers)?.into_owned();
                    let reg = group
                        .values_start
                        .checked_add(at)
                        .and_then(|reg| state.registers.get_mut(reg))
                        .ok_or_else(|| internal("a group value out of range"))?;
                    *reg = Register::Value(read);
                }
            }
            group_op(op_group_find, program, state, pager, find, group.find_pc)?;
            if state.pc != found {
                refused = Some(*row);
                break;
            }
            loaded = Some(*row);
        }
        for (agg_pc, arg) in group.aggs.iter() {
            agg_row(program, state, reader, *agg_pc, *arg, *row)?;
        }
        stepped = stepped
            .checked_add(1)
            .ok_or_else(|| internal("too many rows"))?;
    }
    if loaded.is_some() {
        group_op(op_group_save, program, state, pager, save, group.save_pc)?;
    }
    state.pc = pc;
    Ok((stepped, refused))
}

/// Runs a group opcode as the instruction at `at`.
fn group_op(
    op: fn(&Program, &mut ProgramState, &Insn, &Arc<Pager>) -> InsnResult,
    program: &Program,
    state: &mut ProgramState,
    pager: &Arc<Pager>,
    insn: &Insn,
    at: usize,
) -> Result<()> {
    state.pc = u32::try_from(at).map_err(|_| internal("address out of range"))?;
    match op(program, state, insn, pager)? {
        InsnFunctionStepResult::Step => Ok(()),
        _ => Err(internal("a group step waited")),
    }
}

/// Whether rows `prev` and `row` have identical GROUP BY keys.
fn same_keys(
    reader: &Reader<'_>,
    group: &GroupStep,
    prev: usize,
    row: usize,
    registers: &[Register],
) -> Result<bool> {
    for operand in group.values.iter().take(group.keys) {
        let (a, b) = (
            reader.value(*operand, prev, registers)?,
            reader.value(*operand, row, registers)?,
        );
        if !identical(&a, &b) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Whether two values are the same value of the same storage class, bit for bit: then they
/// are one group under any collation a GROUP BY compares with, each being reflexive. Values
/// equal only under a collation, or across classes, take the find.
fn identical(a: &Value, b: &Value) -> bool {
    match (a, b) {
        (Value::Null, Value::Null) => true,
        (Value::Numeric(Numeric::Integer(x)), Value::Numeric(Numeric::Integer(y))) => x == y,
        (Value::Numeric(Numeric::Float(x)), Value::Numeric(Numeric::Float(y))) => {
            f64::from(*x).to_bits() == f64::from(*y).to_bits()
        }
        (Value::Text(x), Value::Text(y)) => x.as_str() == y.as_str(),
        _ => matches!(
            (a.as_value_ref(), b.as_value_ref()),
            (ValueRef::Blob(x), ValueRef::Blob(y)) if x == y
        ),
    }
}

/// Reads a body's operands for a row of the batch.
struct Reader<'a> {
    fused: &'a FusedLoop,
    slots: &'a [usize],
    batch: &'a super::LeafBatch,
    cell: usize,
}

impl<'a> Reader<'a> {
    fn value<'r>(
        &self,
        operand: Operand,
        row: usize,
        registers: &'r [Register],
    ) -> Result<Cow<'r, Value>>
    where
        'a: 'r,
    {
        match operand {
            Operand::Register(reg) => Ok(Cow::Borrowed(
                registers
                    .get(reg)
                    .ok_or_else(|| internal("register out of range"))?
                    .get_value(),
            )),
            Operand::Vector(at) => {
                let vector: &'a Vector = self
                    .fused
                    .vectors
                    .get(at)
                    .ok_or_else(|| internal("no vector"))?;
                let slot = self.slots.get(at).ok_or_else(|| internal("no slot"))?;
                let at = self
                    .cell
                    .checked_add(row)
                    .ok_or_else(|| internal("a row out of range"))?;
                let read: &'a Value = match self.batch.slot(*slot, at) {
                    Some(Slot::Value(value)) => value,
                    Some(Slot::PastEnd) => &vector.default,
                    _ => return Err(internal("a row left out of the batch")),
                };
                if vector.real
                    && matches!(read, Value::Numeric(crate::numeric::Numeric::Integer(_)))
                {
                    let mut register = Register::Value(read.clone());
                    apply_real_affinity(&mut register);
                    return Ok(Cow::Owned(register.get_value().clone()));
                }
                Ok(Cow::Borrowed(read))
            }
        }
    }
}

/// The step a body address runs as: its offset from the loop's head.
fn step_index(pc: usize, head: usize) -> Result<usize> {
    pc.checked_sub(head)
        .ok_or_else(|| internal("an address before the body"))
}

/// The word of `reach` holding `row`'s bit of step `index`.
fn word_at(index: usize, words: usize, row: usize) -> Result<usize> {
    index
        .checked_mul(words)
        .and_then(|base| base.checked_add(row / 64))
        .ok_or_else(|| internal("selection overflows"))
}

fn set(reach: &mut [u64], index: usize, words: usize, row: usize) -> Result<()> {
    if let Some(word) = reach.get_mut(word_at(index, words, row)?) {
        *word |= 1 << (row % 64);
    }
    Ok(())
}

fn get(reach: &[u64], index: usize, words: usize, row: usize) -> Result<bool> {
    Ok(reach
        .get(word_at(index, words, row)?)
        .is_some_and(|word| word & (1 << (row % 64)) != 0))
}
