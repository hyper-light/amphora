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
use crate::translate::emitter::TransactionMode;
use crate::types::ValueIterator;
use crate::vdbe::builder::{CursorKey, CursorType};
use crate::vdbe::execute::apply_column_default;
use crate::vdbe::insn::Insn;
use crate::vdbe::{BranchOffset, Register, ValueIteratorExt};
use crate::{Result, Value, MAIN_DB_ID};

/// Source of the integer rowid probed by [`RowidPointLookupPlan`].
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
    /// Populates `dest` with the row's integer rowid.
    RowId { dest: usize },
    /// Decodes record column `column` into `dest`, falling back to `default` when the record is
    /// shorter than `column + 1`.
    Column {
        column: usize,
        dest: usize,
        default: Option<Value>,
    },
}

/// Verified bytecode plan for a single-table read-only `SeekRowid` point lookup.
#[derive(Debug, Clone)]
pub(crate) struct RowidPointLookupPlan {
    pub(crate) root_page: i64,
    pub(crate) schema_cookie: u32,
    pub(crate) key: RowidKeySource,
    pub(crate) start_reg: usize,
    pub(crate) count: usize,
    pub(crate) outputs: Box<[RowidOutputOp]>,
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
/// through only optional `Noop`, `Close { cursor_id }`, or forward `Goto` instructions.
fn reaches_clean_halt(insns: &[(Insn, usize)], start_pc: usize, cursor_id: usize) -> bool {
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
            Insn::Close { cursor_id: cid } if *cid == cursor_id => {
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

impl RowidPointLookupPlan {
    /// Analyzes `insns` once at program build time and returns `Some(plan)` iff the program is a
    /// pure single-table `MAIN_DB_ID` `SeekRowid` point-lookup `SELECT`.
    pub(crate) fn for_program(
        insns: &[(Insn, usize)],
        cursor_ref: &[(Option<CursorKey>, CursorType)],
        max_registers: usize,
    ) -> Option<Self> {
        if cursor_ref.len() != 1 || insns.len() < 5 {
            return None;
        }
        let Some((_, CursorType::BTreeTable(table))) = cursor_ref.first() else {
            return None;
        };
        if !table.has_rowid {
            return None;
        }

        // Step 1: pc 0 must be `Init { target_pc }` jumping to `Transaction(Read, db=0)` + `Goto`.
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
        let mut pc = loop {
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
        let root_page = *root_page;
        pc = pc.checked_add(1)?;

        // Step 3: Load rowid key from parameter or integer constant (either hoisted into the
        // `Init` epilogue above or emitted inline right after `OpenRead`).
        while matches!(insns.get(pc), Some((Insn::Noop, _))) {
            pc = pc.checked_add(1)?;
        }
        let (key, key_reg) = if let Some(hoisted) = hoisted_key {
            hoisted
        } else {
            let loaded = match insns.get(pc)? {
                (Insn::Variable { index, dest }, _) => (RowidKeySource::Param(*index), *dest),
                (Insn::Integer { value, dest }, _) => (RowidKeySource::Const(*value), *dest),
                (Insn::Int64 { out_reg, value, .. }, _) => {
                    (RowidKeySource::Const(*value), *out_reg)
                }
                _ => return None,
            };
            pc = pc.checked_add(1)?;
            loaded
        };

        // Step 4: Optional `IsNull` / `MustBeInt` guards on `key_reg` that jump to clean halt,
        // followed immediately by `SeekRowid`.
        let mut guard_miss: Option<usize> = None;
        let seek_miss = loop {
            let (insn, _) = insns.get(pc)?;
            match insn {
                Insn::Noop => {
                    pc = pc.checked_add(1)?;
                }
                Insn::IsNull { reg, target_pc } if *reg == key_reg => {
                    let target = branch_pc(*target_pc, insns.len())?;
                    if !reaches_clean_halt(insns, target, cursor_id) {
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
                    if !reaches_clean_halt(insns, target, cursor_id) {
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
                    if !reaches_clean_halt(insns, target, cursor_id) {
                        return None;
                    }
                    if let Some(prev) = guard_miss {
                        if prev != target && !reaches_clean_halt(insns, prev, cursor_id) {
                            return None;
                        }
                    }
                    pc = pc.checked_add(1)?;
                    break target;
                }
                _ => return None,
            }
        };
        let _ = seek_miss;

        // Step 5: Collect output-populating ops (`RowId`, `Column`, `ColumnRange`, or `Copy` of
        // `key_reg`) up to `ResultRow`.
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
                Insn::ResultRow { start_reg, count } => {
                    pc = pc.checked_add(1)?;
                    break (*start_reg, *count);
                }
                _ => return None,
            }
            pc = pc.checked_add(1)?;
        };

        if count == 0 || start_reg.checked_add(count)? > max_registers {
            return None;
        }
        // Step 6: Tail after `ResultRow` must reach clean `Halt` with no loop back.
        if !reaches_clean_halt(insns, pc, cursor_id) {
            return None;
        }
        // Step 7: Every output op must target `[start_reg .. start_reg + count)` and every slot in
        // `[start_reg .. start_reg + count)` must be written so stale registers are never exposed.
        let mut written = vec![false; count];
        for op in &outputs {
            let dest = match op {
                RowidOutputOp::RowId { dest } | RowidOutputOp::Column { dest, .. } => *dest,
            };
            let rel = dest.checked_sub(start_reg)?;
            let slot = written.get_mut(rel)?;
            *slot = true;
        }
        if written.iter().any(|&w| !w) {
            return None;
        }

        Some(Self {
            root_page,
            schema_cookie,
            key,
            start_reg,
            count,
            outputs: outputs.into_boxed_slice(),
        })
    }

    /// Decodes a validated record payload directly into `registers` using the VDBE's own
    /// [`ValueIteratorExt::nth_into_register`] decoder (reusing existing `Value::Text`/`Value::Blob`
    /// allocations in place).
    #[inline]
    pub(crate) fn decode_row(
        &self,
        rowid: i64,
        record_bytes: &[u8],
        registers: &mut [Register],
    ) -> Result<()> {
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
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroUsize;
    use std::sync::Arc;

    use crate::{
        ConnectOpts, Database, DatabaseOpts, OpenOptions, PlatformIO, SqliteDialect, StepResult,
        Value,
    };

    #[test]
    fn rowid_point_lookup_fast_path_matches_vdbe_across_all_edge_cases() {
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
        let big = "x".repeat(6000);
        conn.execute(&format!(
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
        // Warm fast path across varying text lengths + empty string + missing rowid.
        for (id, want) in [
            (1i64, Some("short")),
            (2, Some("a-much-longer-payload-value")),
            (3, Some("")),
            (1, Some("short")),
            (999, None),
            (4, Some(big.as_str())), // overflow row fallback
            (2, Some("a-much-longer-payload-value")),
        ] {
            stmt.reset().unwrap();
            stmt.bind_at(p1, Value::from_i64(id)).unwrap();
            let rows = stmt.run_collect_rows().unwrap();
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
        assert!(stmt.run_collect_rows().unwrap().is_empty());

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
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(1), Value::from_text("short")]]
        );

        // PRAGMA synchronous = OFF must fall back cleanly and observe latest writes.
        conn.execute("PRAGMA synchronous = OFF").unwrap();
        conn.execute("UPDATE kv SET val = 'off-sync' WHERE id = 1")
            .unwrap();
        stmt.reset().unwrap();
        stmt.bind_at(p1, Value::from_i64(1)).unwrap();
        assert_eq!(
            stmt.run_collect_rows().unwrap(),
            vec![vec![Value::from_i64(1), Value::from_text("off-sync")]]
        );
        conn.execute("PRAGMA synchronous = FULL").unwrap();

        // Constant key plan.
        let mut const_stmt = conn.prepare("SELECT id, val FROM kv WHERE id = 2").unwrap();
        assert!(const_stmt.get_program().rowid_point_lookup.is_some());
        assert_eq!(
            const_stmt.run_collect_rows().unwrap(),
            vec![vec![
                Value::from_i64(2),
                Value::from_text("a-much-longer-payload-value")
            ]]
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
        assert_eq!(
            with_extra.run_collect_rows().unwrap(),
            vec![vec![
                Value::from_i64(1),
                Value::from_text("off-sync"),
                Value::from_text("def"),
            ]]
        );
    }
}
